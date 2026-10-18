"""The replay package format: a recorded run as the files a replay plays back. An exporter, which
knows where the run was recorded, writes one with `Package.create`; `replay` reads it. Start at
`Package`."""

from __future__ import annotations

import gzip
import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from .._api import Consistency, NetworkConfig, Recipe, ResourcesConfig, VmUsage

MANIFEST = "replay.json"
THREADS = "threads"
BLOBS = "blobs"


class _Value(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class WorkspaceSpec(_Value):
    """How the run's workspace was created, as `Haas.create_workspace` takes it. `archive` is
    the package path of the gzip tarball it was created from, byte for byte."""

    archive: str
    setup: str | None
    image: Recipe | None
    resources: ResourcesConfig | None
    network: NetworkConfig | None
    consistency: Consistency | None


class ThreadSpec(_Value):
    """One of the run's threads, as `Workspace.create_thread` takes it. A subagent has a
    `parent` and its spawn's `prompt`, which ends its first model request; haas creates it
    when the parent's recorded spawn call runs, so a replay creates only the root."""

    id: int
    parent: int | None
    prompt: str | None
    harness: str
    model: str
    harness_options: dict[str, str]
    tools: list[dict[str, Any]]


class GitService(_Value):
    """A Git remote the workspace reached at a route: the repository `name` (as its URL's path
    names it) as `bundle`, a package path, held it when the run began."""

    kind: Literal["git"]
    name: str
    bundle: str


class ExternalService(_Value):
    """A service the run's workspace reached at a route that a replay doesn't serve itself; the
    replay's caller routes it, to a stub of `name` such as one serving recorded answers."""

    kind: Literal["external"]
    name: str


Service = Annotated[GitService | ExternalService, Field(discriminator="kind")]


class Manifest(_Value):
    """A package's `replay.json`. `source` says what was recorded, for people. `vm_usage` is
    the recorded workspace VM's usage at the run's end, which a replay's is compared with."""

    format: Literal[1]
    source: dict[str, str]
    workspace: WorkspaceSpec
    threads: list[ThreadSpec]
    services: dict[str, Service]
    vm_usage: VmUsage


class ModelResponse(_Value):
    """A thread's next model response. `events` is the blob of its Responses API stream events,
    played back unchanged; `started_s` when the model began generating it, in seconds after it
    began the run's first response; `generation_s` how long the model took to generate it;
    `calls` the `call_id`s of the tool calls it made, whose outputs the thread's next model
    request carries."""

    kind: Literal["model"]
    events: str
    started_s: float
    generation_s: float
    calls: list[str]


class ClientAnswer(_Value):
    """A thread's next client tool call's answer."""

    kind: Literal["client"]
    name: str
    output: str


class Command(_Value):
    """A workspace request a tool call made: `order` is its place among every thread's
    commands as the workspace took them, `request` the request as the log holds it, `result`
    the blob of its response's result, and `step_ms` how long it ran."""

    kind: Literal["command"]
    call_id: str
    order: int
    request: dict[str, Any]
    result: str
    step_ms: int


class Input(_Value):
    """A user message from outside the run, sent once the thread has had `after` model
    responses. Messages between threads aren't inputs: haas sends them again."""

    kind: Literal["input"]
    text: str
    after: int


Event = Annotated[
    ModelResponse | ClientAnswer | Command | Input, Field(discriminator="kind")
]

_EVENT: TypeAdapter[Event] = TypeAdapter(Event)


class Package:
    """A replay package: a directory holding `replay.json` (the `Manifest`),
    `threads/<id>.jsonl` (each thread's `Event`s in the order they happened, one per line)
    and `blobs/` (large contents, gzip-compressed and named by their SHA-256), beside the
    files the manifest names by package path."""

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    @classmethod
    def create(cls, directory: str | Path) -> Package:
        """An empty package in a new directory.

        Errors:
        - FileExistsError: the directory exists.
        """
        package = cls(directory)
        package.directory.mkdir(parents=True)
        (package.directory / THREADS).mkdir()
        (package.directory / BLOBS).mkdir()
        return package

    def put(self, data: bytes) -> str:
        """Stores `data` once, however often it's put, and returns its name."""
        name = hashlib.sha256(data).hexdigest()
        path = self._blob(name)
        if not path.exists():
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(gzip.compress(data, compresslevel=6))
        return name

    def get(self, name: str) -> bytes:
        return gzip.decompress(self._blob(name).read_bytes())

    def write(self, manifest: Manifest, events: Mapping[int, Sequence[Event]]) -> None:
        """Writes each thread's events, then the manifest, which makes the package complete.

        Assumptions: `events` has a key for every thread in the manifest, and every blob and
        file the manifest and events name is in the package."""
        for thread, thread_events in events.items():
            with (self.directory / THREADS / f"{thread}.jsonl").open("w") as file:
                for event in thread_events:
                    file.write(_EVENT.dump_json(event).decode() + "\n")
        (self.directory / MANIFEST).write_text(
            manifest.model_dump_json(indent=2) + "\n"
        )

    def manifest(self) -> Manifest:
        """Errors:
        - OSError, pydantic.ValidationError: the directory holds no complete package."""
        return Manifest.model_validate_json((self.directory / MANIFEST).read_text())

    def events(self, thread: int) -> list[Event]:
        with (self.directory / THREADS / f"{thread}.jsonl").open() as file:
            return [_EVENT.validate_json(line) for line in file]

    def path(self, name: str) -> Path:
        """The file a package path names."""
        return self.directory / name

    def summary(self) -> str:
        """What the package holds, per thread: its model responses with their total generation
        time, client answers, commands and inputs."""
        manifest = self.manifest()
        lines = [f"{self.directory}: {json.dumps(manifest.source)}"]
        for spec in manifest.threads:
            events = self.events(spec.id)
            responses = [e for e in events if isinstance(e, ModelResponse)]
            counts = {
                kind: sum(isinstance(e, kind) for e in events)
                for kind in (ClientAnswer, Command, Input)
            }
            lines.append(
                f"thread {spec.id} (parent {spec.parent}): {len(responses)} model responses"
                f" ({sum(r.generation_s for r in responses):.0f} s generating),"
                f" {counts[ClientAnswer]} client answers, {counts[Command]} commands,"
                f" {counts[Input]} inputs"
            )
        size = sum(p.stat().st_size for p in self.directory.rglob("*") if p.is_file())
        lines.append(f"{size / 2**20:.0f} MiB on disk")
        return "\n".join(lines)

    def _blob(self, name: str) -> Path:
        return self.directory / BLOBS / name[:2] / f"{name}.gz"
