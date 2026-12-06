"""What a benchmark run does: its sessions, which of them are forked from which and at which model
call, and how the model answers each session's calls. A plan is generated at random from a
`Config`, and can be saved so a run can be repeated."""

import json
import random
import string
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Self

MAX_SLEEP_SECONDS = 25
"""The longest a tool call can sleep. Codex waits at most 30 seconds for a command before it answers
that the command is still running, which a plan doesn't script."""


@dataclass(frozen=True)
class Config:
    tenants: int
    """How many sessions the run starts, each the root of a tree."""
    active: int
    """How many sessions have their conversations at once."""
    messages_per_tenant: int
    """How many messages each session sends its agent, forks included."""
    seed: int = 0
    """Seeds everything the plan picks at random."""
    forks: int = 0
    """How many sessions are made by forking another, beyond the tenants."""
    tool_call_chance: float = 0.0
    """The chance each model response is a tool call."""
    max_tool_calls_per_turn: int = 3
    sleep_seconds: tuple[float, float] = (1.0, 5.0)
    """The shortest and longest sleep a tool call runs."""
    file_bytes: tuple[int, int] = (100, 1_000)
    """The smallest and largest file a tool call writes."""


@dataclass(frozen=True)
class Turn:
    commands: list[str]
    """The commands the model runs, one for each of the turn's calls, before it answers the turn's
    last call with text."""


@dataclass(frozen=True)
class ForkPoint:
    parent: int
    turn: int
    call: int
    """The parent's call in `turn` whose answer waits while the fork is made, counted from 0."""


@dataclass(frozen=True)
class Session:
    fork: ForkPoint | None
    """Where the session is forked from, or `None` for a tenant's session."""
    turns: list[Turn]
    """A tenant's session sends a message for each of its turns. A fork's first turn is the rest of
    the parent's turn it's forked in, from the call it's forked at, and it sends a message for each
    turn after."""


@dataclass(frozen=True)
class Plan:
    config: Config
    sessions: list[Session]
    """The tenants' sessions, then the forks, each after its parent. A session's index is its ID."""

    def save(self, path: Path) -> None:
        path.write_text(json.dumps(asdict(self), indent=2))

    @classmethod
    def load(cls, path: Path) -> Self:
        plan = json.loads(path.read_text())
        config = plan["config"]
        config["sleep_seconds"] = tuple(config["sleep_seconds"])
        config["file_bytes"] = tuple(config["file_bytes"])

        return cls(
            Config(**config),
            [
                Session(
                    ForkPoint(**session["fork"]) if session["fork"] else None,
                    [Turn(**turn) for turn in session["turns"]],
                )
                for session in plan["sessions"]
            ],
        )

    def start(self, session: int) -> tuple[int, int]:
        """Where `session` starts: the number of its first turn, counting the turns of the sessions
        it's forked from, and how many of that turn's calls were made before its first."""
        fork = self.sessions[session].fork
        if fork is None:
            return 0, 0
        parent_turn, parent_call = self.start(fork.parent)

        return parent_turn + fork.turn, fork.call + (
            parent_call if fork.turn == 0 else 0
        )


def generate(config: Config) -> Plan:
    """A plan from `config`. Each fork's parent is picked uniformly from the sessions before it, and
    the call it's forked at uniformly from its parent's calls."""
    rng = random.Random(config.seed)
    plan = Plan(config, [])
    files_at_calls: list[list[list[tuple[str, ...]]]] = []
    """For each session, turn and call, the files in the session's workspace when the call is
    made."""

    for session in range(config.tenants + config.forks):
        if session < config.tenants:
            fork = None
            files = []
        else:
            parent = rng.randrange(session)
            turn, call = rng.choice(
                [
                    (turn, call)
                    for turn, files_at in enumerate(files_at_calls[parent])
                    for call in range(len(files_at))
                ]
            )
            fork = ForkPoint(parent, turn, call)
            files = list(files_at_calls[parent][turn][call])
        turns = []
        plan.sessions.append(Session(fork, turns))
        _, first_call = plan.start(session)
        files_at_calls.append([])

        for turn in range(config.messages_per_tenant + (fork is not None)):
            tool_calls = config.max_tool_calls_per_turn - (
                first_call if turn == 0 else 0
            )
            commands = []
            files_at_calls[session].append([tuple(files)])
            while len(commands) < tool_calls and rng.random() < config.tool_call_chance:
                commands.append(_command(rng, config, files))
                files_at_calls[session][turn].append(tuple(files))
            turns.append(Turn(commands))

    return plan


def _command(rng: random.Random, config: Config, files: list[str]) -> str:
    """A command that sleeps, writes a new file, or reads one of `files`, picked uniformly from
    those it can do. A file it writes is added to `files`."""
    kind = rng.choice(["sleep", "write", "cat"] if files else ["sleep", "write"])
    if kind == "sleep":
        return f"sleep {round(rng.uniform(*config.sleep_seconds), 1)}"
    if kind == "write":
        path = f"benchmark-{len(files)}.txt"
        size = rng.randint(*config.file_bytes)
        files.append(path)

        return (
            f"printf %s {''.join(rng.choices(string.ascii_lowercase, k=size))} > {path}"
        )

    return f"cat {rng.choice(files)}"
