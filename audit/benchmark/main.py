"""Benchmarks the haas at `HAAS_URL`, whose database is at `HAAS_POSTGRES_URL`, by running a plan,
from `--plan` or generated from the plan options. Each tenant starts a session and has its
conversation, sending each message once the agent has answered the last, and sessions are forked
where the plan says. A session is frozen once its conversation ends, which frees its worker's room
for the next. The agents call the benchmark's own model at 127.0.0.1, which answers as the plan
says. The sessions' VMs run the reference images, which `images/<name>/build.sh` builds in
`target/images/<name>`."""

import argparse
import json
import os
import statistics
import threading
import time
from collections import defaultdict
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

import psycopg
from haas import Client
from model import Model, message, message_number
from plan import MAX_SLEEP_SECONDS, Config, Plan, generate

ANSWER_TIMEOUT = 600
"""How many seconds an agent gets to answer a message, and a checkpoint gets to finish."""

MODEL = "open-test-model"
"""The model name Codex is started with. The benchmark's own model answers whatever it's called."""

CONTEXT_WINDOW = 272_000

IMAGES = Path(__file__).parents[2] / "target/images"
"""Where the reference images are built."""

VM_KINDS = ("firecracker", "qemu")
"""The kinds of VM a session's agent and workspace can run in."""

VM_SIZE = {"cpus": 1, "memory_mib": 1024}
"""How large each session's agent and workspace VMs are, in either kind, so layouts compare."""

QEMU_DISK_GIB = 1
"""How much a QEMU VM's disk grows its image's by. A Firecracker VM's disk is its image's, as haas
has no disk size for it."""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--plan", type=Path, help="runs this plan file instead of generating one"
    )
    parser.add_argument("--save-plan", type=Path, help="writes the generated plan here")
    parser.add_argument(
        "--harness-vm",
        choices=VM_KINDS,
        default="firecracker",
        help="the kind of VM each session's agent, with its harness, runs in",
    )
    parser.add_argument(
        "--workspace-vm",
        choices=VM_KINDS,
        default="qemu",
        help="the kind of VM each session's workspace, where the agent's commands run, is",
    )
    options = parser.add_argument_group(
        "plan options",
        "generate a plan when there's no --plan, with the defaults in plan.Config",
    )
    options.add_argument("--tenants", type=int)
    options.add_argument("--active", type=int)
    options.add_argument("--messages-per-tenant", type=int)
    options.add_argument("--seed", type=int)
    options.add_argument("--forks", type=int)
    options.add_argument("--tool-call-chance", type=float)
    options.add_argument("--max-tool-calls-per-turn", type=int)
    options.add_argument("--sleep-seconds", type=float, nargs=2, metavar=("MIN", "MAX"))
    options.add_argument("--file-bytes", type=int, nargs=2, metavar=("MIN", "MAX"))
    arguments = vars(parser.parse_args())
    plan_file = arguments.pop("plan")
    save_plan = arguments.pop("save_plan")
    harness_vm = arguments.pop("harness_vm")
    workspace_vm = arguments.pop("workspace_vm")
    given = {name: value for name, value in arguments.items() if value is not None}

    if plan_file is not None:
        if given or save_plan is not None:
            parser.error("--plan can't be given with plan options or --save-plan")
        plan = Plan.load(plan_file)
    else:
        missing = [
            f"--{name.replace('_', '-')}"
            for name in ("tenants", "active", "messages_per_tenant")
            if name not in given
        ]
        if missing:
            parser.error(f"without --plan, {', '.join(missing)} must be given")
        if "sleep_seconds" in given and given["sleep_seconds"][1] > MAX_SLEEP_SECONDS:
            parser.error(f"--sleep-seconds can't be longer than {MAX_SLEEP_SECONDS}")
        plan = generate(Config(**given))
        if save_plan is not None:
            plan.save(save_plan)

    run(plan, harness_vm, workspace_vm)


def vm_config(kind: str) -> dict:
    """The API's `VmConfig` JSON for a `kind` VM of `VM_SIZE` that runs `kind`'s reference
    image."""
    if kind == "qemu":
        resources = {**VM_SIZE, "disk_gib": QEMU_DISK_GIB}
        return {"Qemu": {"image": str(IMAGES / "alpine-qemu"), "resources": resources}}

    return {
        "Firecracker": {
            "image": str(IMAGES / "alpine-firecracker"),
            "resources": VM_SIZE,
        }
    }


def run(plan: Plan, harness_vm: str, workspace_vm: str) -> None:
    haas = Client(os.environ["HAAS_URL"])
    postgres = os.environ["HAAS_POSTGRES_URL"]
    forks_at: dict[tuple[int, int, int], list[int]] = defaultdict(list)
    """The forks made at each session's turn and call."""
    for session, planned in enumerate(plan.sessions):
        if planned.fork is not None:
            point = planned.fork
            forks_at[(point.parent, point.turn, point.call)].append(session)
    haas_sessions: dict[int, int] = {}
    """Each session's haas session."""
    conversations: list[tuple[int, Future[list[float]]]] = []
    """Each session's conversation, in the order they start. A fork's starts before its parent's
    ends."""
    fork_times: list[float] = []
    lock = threading.Lock()

    with (
        Model(plan) as model,
        ThreadPoolExecutor(max_workers=plan.config.active) as pool,
    ):

        def create_session(session: int) -> int:
            """Creates `session`'s haas session, frozen."""
            haas_session = haas.create_session()
            with lock:
                haas_sessions[session] = haas_session

            return haas_session

        def listen_for_history(haas_session: int) -> psycopg.Connection:
            """A connection that hears each change to `haas_session`'s history, as
            `_wait_for_answer` waits on."""
            history_changes = psycopg.connect(postgres, autocommit=True)
            history_changes.execute("LISTEN agent_history_changed")

            return history_changes

        def tenant(session: int) -> list[float]:
            started_at = time.monotonic()
            haas_session = create_session(session)
            workspace = haas.add_instance(haas_session, vm_config(workspace_vm))
            agent = haas.add_instance(haas_session, vm_config(harness_vm))
            haas.configure_codex_harness(
                haas_session,
                agent,
                workspace,
                {
                    "model": MODEL,
                    "reasoning_effort": None,
                    "context_window": CONTEXT_WINDOW,
                    "mcp_servers": {},
                    "model_request_handler": {
                        "remote": {"url": model.url, "credentials": "benchmark"}
                    },
                },
            )
            history_changes = listen_for_history(haas_session)
            haas.unfreeze(haas_session)

            return converse(session, haas_session, history_changes, started_at)

        def converse(
            session: int,
            haas_session: int,
            history_changes: psycopg.Connection,
            started_at: float | None = None,
        ) -> list[float]:
            """Has `session`'s conversation, hearing its answers on `history_changes`, then freezes
            its haas session. Gives how many seconds its agent took to answer each of its messages,
            the first counted from `started_at` when it's given."""
            planned = plan.sessions[session]
            first_turn, _ = plan.start(session)
            answer_times = []
            with history_changes:
                if planned.fork is not None:
                    # A fork's first turn is the rest of its parent's, which it has no message for.
                    _wait_for_answer(haas, history_changes, haas_session, first_turn)
                for turn in range(planned.fork is not None, len(planned.turns)):
                    sent_at = time.monotonic()
                    if started_at is not None and not answer_times:
                        sent_at = started_at
                    haas.send_message(haas_session, message(first_turn + turn, session))
                    _wait_for_answer(
                        haas, history_changes, haas_session, first_turn + turn
                    )
                    answer_times.append(time.monotonic() - sent_at)
            haas.freeze(haas_session)

            print(f"Session {session} is done", flush=True)
            return answer_times

        def fork(parent: int, turn: int, call: int) -> None:
            """Makes the forks the plan has at `parent`'s `call` in `turn`, the first time the call
            is made."""
            with lock:
                children = forks_at.pop((parent, turn, call), [])
                parent_haas_session = haas_sessions[parent]
            if not children:
                return

            started_at = time.monotonic()
            with psycopg.connect(postgres, autocommit=True) as checkpoint_events:
                checkpoint_events.execute("LISTEN checkpoint")
                checkpoint = haas.checkpoint(parent_haas_session)
                for event in checkpoint_events.notifies(timeout=ANSWER_TIMEOUT):
                    released = json.loads(event.payload).get("BarrierRelease", {})
                    if released.get("session") == parent_haas_session:
                        break
                else:
                    raise TimeoutError(f"Session {parent}'s checkpoint didn't finish")

            for child in children:
                haas_session = create_session(child)
                history_changes = listen_for_history(haas_session)
                # The parent is unfrozen, so this unfreezes the fork too.
                haas.restore(haas_session, checkpoint, from_session=parent_haas_session)
                fork_times.append(time.monotonic() - started_at)
                with lock:
                    conversations.append(
                        (
                            child,
                            pool.submit(converse, child, haas_session, history_changes),
                        )
                    )

        model.before_answering = fork
        started_at = time.monotonic()
        with lock:
            for session in range(plan.config.tenants):
                conversations.append((session, pool.submit(tenant, session)))
        answer_times: dict[int, list[float]] = {}
        while True:
            with lock:
                if len(answer_times) == len(conversations):
                    break
                session, conversation = conversations[len(answer_times)]
            answer_times[session] = conversation.result()
        took = time.monotonic() - started_at

    print(
        f"{len(plan.sessions)} sessions, {plan.config.forks} of them forks,"
        f" {plan.config.active} at a time, with the harness in {harness_vm} and the workspace in"
        f" {workspace_vm}, took {took:.1f}s and {model.calls} model calls"
    )
    tenants = plan.config.tenants
    _summarize(
        "First answers, which include starting the session",
        [
            times[0]
            for session, times in answer_times.items()
            if session < tenants and times
        ],
    )
    _summarize(
        "Later answers",
        [
            answer
            for session, times in answer_times.items()
            for answer in (times[1:] if session < tenants else times)
        ],
    )
    _summarize("Forks, from checkpointing the parent to restoring the fork", fork_times)


def _wait_for_answer(
    haas: Client,
    history_changes: psycopg.Connection,
    haas_session: int,
    number: int,
) -> None:
    """Waits on `history_changes`, which listens on `agent_history_changed`, until
    `haas_session`'s history is all committed and holds the message numbered `number`, which a fork
    may have from the session it's forked from. The harness adds a turn's entries, its message
    among them, when the turn ends and commits them at the next checkpoint
    (`crates/harness/harness/SPEC.md`), so that is once the agent answered the message. The channel
    is also notified for every checkpoint that completes, so a notification for `haas_session` is
    only a reason to read its history again."""
    for change in history_changes.notifies(timeout=ANSWER_TIMEOUT):
        if change.payload != str(haas_session):
            continue
        history = haas.history(haas_session)
        sent = [
            message_number(content.get("text", ""))
            for entry in history
            if entry["item"]["type"] == "message" and entry["item"]["role"] == "user"
            for content in entry["item"]["content"]
        ]
        if all(entry["committed"] for entry in history) and number in sent:
            return

    raise TimeoutError(f"Session {haas_session} didn't answer message {number}")


def _summarize(name: str, seconds: list[float]) -> None:
    if seconds:
        print(
            f"{name}: median {statistics.median(seconds):.1f}s, max {max(seconds):.1f}s"
        )


if __name__ == "__main__":
    main()
