"""One HaaS binary running as a real process, which a test can stop or kill. Start at Process;
`stop_every` stops several as one cleanup, and `run_services` runs several around a workload.
It imports `diagram` for the traces it returns."""

import json
import os
import signal
import subprocess
import time
from collections.abc import Awaitable, Callable, Iterable
from functools import cache
from pathlib import Path

from .diagram import Recorded
from .postgres import ScratchDatabase

ROOT = Path(__file__).resolve().parents[3]
# Where `bun run setup` builds OpenCode and its thread plugin, as source.json places them.
OPENCODE = json.loads((ROOT / "third_party/opencode/source.json").read_text())
OPENCODE_DIRECTORY = ROOT / OPENCODE["directory"]
# Where the tests keep guest images without HAAS_QEMU_IMAGE_ROOT, as images.json places them.
IMAGES = json.loads((ROOT / "tests/support/images.json").read_text())

# What Rust prints when a thread panics.
PANIC = "panicked at"

# The binary that runs each service, or all of them.
BINARIES = {
    "all": "haas",
    "api": "haas-api",
    "harness": "haas-harness",
    "workspace": "haas-workspace",
}


@cache
def binary(name: str) -> Path:
    """Builds the binary once per test session and returns its path."""
    build = subprocess.run(
        ["cargo", "build", "--locked", "--bin", name, "--message-format=json"],
        cwd=ROOT,
        check=True,
        stdout=subprocess.PIPE,
    )
    for line in build.stdout.decode().splitlines():
        message = json.loads(line)
        if message.get("executable") and message["target"]["name"] == name:
            return Path(message["executable"])
    raise RuntimeError(f"cargo built no {name} executable")


class Process:
    """A HaaS binary on a Postgres database and file store. One that serves the API takes a
    free port when it first starts, and start() waits until the trace reports it listening.

    stop() and start() restart it on the same port. It runs in its own process group with the
    Codex, OpenCode and QEMU processes it starts, and kill() acts on the whole group, as when
    the machine or container running it dies. Its output goes to `log`, which
    panicked() reads, so a panic is seen even after the process is gone, and its span trace to
    `trace`, across restarts.
    """

    def __init__(
        self,
        name: str,
        *,
        database: str,
        store: Path,
        log: Path,
        env: dict[str, str] | None = None,
        serves_api: bool = True,
    ) -> None:
        self.name = name
        self.database = database
        self.store = store
        self.log = log
        self.trace = log.with_suffix(".trace.jsonl")
        # The API's port, once its first start has taken one.
        self.port: int | None = None
        self._env = env or {}
        # Whether it serves the API, so start() waits for it to listen.
        self.serves_api = serves_api
        self._process: subprocess.Popen[bytes] | None = None

    @classmethod
    def service(
        cls,
        service: str,
        name: str,
        directory: Path,
        database: str,
        env: dict[str, str] | None = None,
    ) -> "Process":
        """`service`, one of BINARIES, as the process `name`, with `env` added to its
        environment. It shares the Postgres database at the URL `database` and the file store
        in `directory` with every other process given them; its log is `<name>.log` and its
        workspaces are under `<name>-workspaces`.

        Assumptions: `bun run setup` ran and QEMU is on PATH. Guest images are kept in
        HAAS_QEMU_IMAGE_ROOT, or without it in the `directory` images.json names in this
        checkout. HAAS_QEMU_IMAGE, when set, names the built-in image workspaces boot.
        """
        defaults = {"RUST_LOG": "info"}
        if service in ("all", "harness"):
            defaults |= {
                "HAAS_HARNESS_OPENCODE_BIN": str(
                    OPENCODE_DIRECTORY / OPENCODE["binary"]
                ),
                "HAAS_HARNESS_OPENCODE_PLUGIN": str(OPENCODE_DIRECTORY / "thread.js"),
                "HAAS_HARNESS_CONTEXT_LIMIT": "200000",
                "HAAS_HARNESS_OUTPUT_LIMIT": "32000",
                "HAAS_HARNESS_CODEX_ROOT": str(ROOT),
            }
        if service in ("all", "workspace"):
            defaults |= {
                "HAAS_WORKSPACE_IMAGE_ROOT": os.environ.get(
                    "HAAS_QEMU_IMAGE_ROOT", str(ROOT / IMAGES["directory"])
                ),
                "HAAS_WORKSPACE_ROOT": str(directory / f"{name}-workspaces"),
                "HAAS_WORKSPACE_CPUS": "4",
                "HAAS_WORKSPACE_MEMORY_MIB": "16384",
            }
            if "HAAS_QEMU_IMAGE" in os.environ:
                defaults["HAAS_WORKSPACE_DEFAULT_IMAGE"] = os.environ["HAAS_QEMU_IMAGE"]
        return cls(
            BINARIES[service],
            database=database,
            store=directory / "store",
            log=directory / f"{name}.log",
            env=defaults | (env or {}),
            serves_api=service in ("all", "api"),
        )

    @property
    def url(self) -> str:
        """Where it serves the API. Assumptions: it serves the API and has started."""
        assert self.port is not None
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        """Starts the process and, if it serves the API, waits until it listens.

        Errors: RuntimeError if it exits or doesn't listen in time; its group is killed
        first."""
        traced = self.trace.stat().st_size if self.trace.exists() else 0
        with self.log.open("ab") as output:
            self._process = subprocess.Popen(
                [binary(self.name)],
                env={
                    **os.environ,
                    "HAAS_DATABASE_URL": self.database,
                    "HAAS_FILE_STORE": str(self.store),
                    "HAAS_API_LISTEN": f"127.0.0.1:{self.port or 0}",
                    "HAAS_TRACE_FILE": str(self.trace),
                    **self._env,
                },
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        if not self.serves_api:
            return
        try:
            self._wait_until_listening(traced)
        except BaseException:
            self.kill()
            raise

    def _wait_until_listening(self, traced: int) -> None:
        """Waits for the API's `API listening` event in the trace past byte `traced`, where
        this start's lines begin, and takes the port it reports."""
        assert self._process is not None
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self._process.poll() is not None:
                raise RuntimeError(
                    f"{self.name} exited with {self._process.returncode}; see {self.log}"
                )
            lines = []
            if self.trace.exists():
                with self.trace.open("rb") as trace:
                    trace.seek(traced)
                    lines = trace.read().decode().split("\n")[:-1]
            for line in lines:
                fields = json.loads(line)["fields"]
                if fields.get("message") == "API listening":
                    self.port = int(fields["address"].rsplit(":", 1)[1])
                    return
            time.sleep(0.05)
        raise RuntimeError(f"{self.name} didn't start listening; see {self.log}")

    def stop(self) -> None:
        """Shuts down gracefully, then kills whatever the group left running, also when the
        process doesn't exit in time.

        Errors: subprocess.TimeoutExpired if it didn't exit within 10s of SIGTERM."""
        if self._process is None:
            return
        try:
            self._process.terminate()
            self._process.wait(timeout=10)
        finally:
            self._signal(signal.SIGKILL)
            self._process.wait()
            self._process = None

    def kill(self) -> None:
        """Die at once, as in a crash."""
        if self._process is not None:
            self._signal(signal.SIGKILL)
            self._process.wait()
            self._process = None

    def _signal(self, number: signal.Signals) -> None:
        assert self._process is not None
        try:
            os.killpg(self._process.pid, number)
        except ProcessLookupError:
            pass

    def panicked(self) -> list[str]:
        """The log lines that report a panic."""
        if not self.log.exists():
            return []
        lines = self.log.read_text(errors="replace").splitlines()
        return [line for line in lines if PANIC in line]


def stop_every(processes: Iterable[Process], failure: BaseException | None) -> None:
    """Stops every process, even after one fails to stop. With `failure`, the error that ended
    the run, each stop's error is attached to it as a note for the caller to re-raise.

    Errors: without `failure`, the first stop's error, with any later ones attached."""
    errors: list[BaseException] = []
    for process in processes:
        try:
            process.stop()
        except (subprocess.TimeoutExpired, OSError) as error:
            errors.append(error)
    first = failure
    if first is None and errors:
        first = errors.pop(0)
    for error in errors:
        assert first is not None
        first.add_note(f"Stopping a process also failed: {error!r}")
    if failure is None and first is not None:
        raise first


async def run_services(
    services: dict[str, str],
    directory: Path,
    env: dict[str, str],
    workload: Callable[[dict[str, Process]], Awaitable[list[Recorded]]],
) -> list[Recorded]:
    """Starts a process for each of `services`, a BINARIES key by process name, all sharing
    a fresh database, dropped afterwards, and the file store in `directory`, with `env`
    added, awaits `workload` with them, stops them, checks that none panicked, and returns
    what the workload recorded and every process's span trace.

    Errors: what Process.start and stop_every raise, after stopping every process.

    Assumptions: what Process.service and ScratchDatabase assume.
    """
    with ScratchDatabase() as database:
        processes = {
            name: Process.service(service, name, directory, database, env)
            for name, service in services.items()
        }
        try:
            for process in processes.values():
                process.start()
            recorded = await workload(processes)
        except BaseException as failure:
            stop_every(processes.values(), failure)
            raise
        stop_every(processes.values(), None)
    panics = [line for process in processes.values() for line in process.panicked()]
    assert not panics, "\n".join(panics)

    return recorded + [
        entry
        for name, process in processes.items()
        for entry in Recorded.in_trace(process.trace, name)
    ]
