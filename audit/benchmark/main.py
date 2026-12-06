"""Benchmarks the haas at `HAAS_URL`, whose database is at `HAAS_POSTGRES_URL`, by running a plan,
from `--plan` or generated from the plan options. Each tenant starts a session and has its
conversation, sending each message once the agent has answered the last, and sessions are forked
where the plan says. The agents call the benchmark's own model at 127.0.0.1, which answers as the
plan says."""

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
from model import Model, message
from plan import MAX_SLEEP_SECONDS, Config, Plan, generate

ANSWER_TIMEOUT = 600
"""How many seconds an agent gets to answer a message, and a checkpoint gets to finish."""

MODEL = "open-test-model"
"""The model name Codex is started with. The benchmark's own model answers whatever it's called."""

CONTEXT_WINDOW = 272_000


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--plan", type=Path, help="runs this plan file instead of generating one"
    )
    parser.add_argument("--save-plan", type=Path, help="writes the generated plan here")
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

    run(plan)


def run(plan: Plan) -> None:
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

        def start_session(
            session: int, *, frozen: bool
        ) -> tuple[int, psycopg.Connection]:
            """Creates `session`'s haas session, and a connection that hears each time its agent
            answers."""
            haas_session = haas.create_session(
                model=MODEL,
                model_url=model.url,
                model_credentials="benchmark",
                context_window=CONTEXT_WINDOW,
                memory_gbs=1,
                cpus=1,
                disk_gbs=1,
                frozen=frozen,
            )
            with lock:
                haas_sessions[session] = haas_session
            model.add_session(haas_session, session)
            answers = psycopg.connect(postgres, autocommit=True)
            # The agent's history changes each time it ends a turn, which is when it has answered.
            answers.execute("LISTEN agent_history_changed")

            return haas_session, answers

        def tenant(session: int) -> list[float]:
            started_at = time.monotonic()
            haas_session, answers = start_session(session, frozen=False)

            return converse(session, haas_session, answers, started_at)

        def converse(
            session: int,
            haas_session: int,
            answers: psycopg.Connection,
            started_at: float | None = None,
        ) -> list[float]:
            """Has `session`'s conversation. Gives how many seconds its agent took to answer each of
            its messages, the first counted from `started_at` when it's given."""
            planned = plan.sessions[session]
            first_turn, _ = plan.start(session)
            answer_times = []
            with answers:
                if planned.fork is not None:
                    # A fork's first turn is the rest of its parent's, which it has no message for.
                    _wait_for_answer(answers, haas_session)
                for turn in range(planned.fork is not None, len(planned.turns)):
                    sent_at = time.monotonic()
                    if started_at is not None and not answer_times:
                        sent_at = started_at
                    haas.send_message(haas_session, message(first_turn + turn))
                    _wait_for_answer(answers, haas_session)
                    answer_times.append(time.monotonic() - sent_at)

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
                haas_session, answers = start_session(child, frozen=True)
                haas.restore(haas_session, checkpoint, from_session=parent_haas_session)
                fork_times.append(time.monotonic() - started_at)
                with lock:
                    conversations.append(
                        (child, pool.submit(converse, child, haas_session, answers))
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
        f" {plan.config.active} at a time, took {took:.1f}s and {model.calls} model calls"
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


def _wait_for_answer(answers: psycopg.Connection, haas_session: int) -> None:
    for notification in answers.notifies(timeout=ANSWER_TIMEOUT):
        if notification.payload == str(haas_session):
            return

    raise TimeoutError(f"Session {haas_session} didn't answer")


def _summarize(name: str, seconds: list[float]) -> None:
    if seconds:
        print(
            f"{name}: median {statistics.median(seconds):.1f}s, max {max(seconds):.1f}s"
        )


if __name__ == "__main__":
    main()
