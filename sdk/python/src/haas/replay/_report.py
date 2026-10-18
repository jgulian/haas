"""What a replay reports: how far its threads got, where it fell out of step with the recording,
and how each recorded command's replayed result compares with the recorded one. Start at
`Report`."""

from __future__ import annotations

import json
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from .._api import VmUsage


class _Value(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


Verdict = Literal["same", "same_exit", "different", "not_run"]


class CommandDrift(_Value):
    """A recorded command beside its replay. `same`: equal exit code and output; `same_exit`:
    equal exit code; `different`; `not_run`: the replay never ran it. A file read compares
    the file's size, since its store key differs every run."""

    thread: int
    call_id: str
    order: int
    tool: str
    verdict: Verdict
    recorded_ms: int
    replayed_ms: int | None

    @staticmethod
    def verdict_of(
        recorded: dict[str, Any], replayed: dict[str, Any] | None
    ) -> Verdict:
        if replayed is None:
            return "not_run"
        recorded_exit, recorded_output = _outcome(recorded)
        replayed_exit, replayed_output = _outcome(replayed)
        if recorded_exit != replayed_exit:
            return "different"
        return "same" if recorded_output == replayed_output else "same_exit"


class Desync(_Value):
    """A model request the recording couldn't answer: one whose thread replays no recorded
    thread (`thread` none), or one without the outputs of every call the thread's previous
    recorded response made, which `missing` lists. `response` is the recorded response the
    request would have had."""

    replay_thread: int
    thread: int | None
    response: int
    missing: list[str]


class ThreadReport(_Value):
    """How far a recorded thread got: its model responses played back of those recorded before
    the cut, and the order of its first command whose result differed, none if every one was
    `same`."""

    thread: int
    replay_thread: int | None
    recorded_responses: int
    replayed_responses: int
    first_divergence: int | None


class Report(_Value):
    """A replay's result. `cut_s` is how much of the run it replayed, as `replay` takes it;
    `commands` holds only the commands of responses before the cut. `gate_timeouts` are the
    commands whose response was sent before every earlier command's, after waiting a minute
    for them."""

    wall_s: float
    paced: bool
    cut_s: float | None
    threads: list[ThreadReport]
    commands: list[CommandDrift]
    desyncs: list[Desync]
    gate_timeouts: list[int]
    recorded_vm_usage: VmUsage
    replayed_vm_usage: VmUsage

    def summary(self) -> str:
        """The report on one screen."""
        verdicts = {
            verdict: sum(c.verdict == verdict for c in self.commands)
            for verdict in ("same", "same_exit", "different", "not_run")
        }
        recorded, replayed = self.recorded_vm_usage, self.replayed_vm_usage
        lines = [
            f"{'paced' if self.paced else 'compressed'} replay, {self.wall_s:.0f} s"
            + (
                "" if self.cut_s is None else f", of the run's first {self.cut_s:.0f} s"
            ),
            "commands: " + ", ".join(f"{n} {v}" for v, n in verdicts.items()),
            f"desyncs: {len(self.desyncs)}, gate timeouts: {len(self.gate_timeouts)}",
            (
                f"VM CPU {replayed.cpu_ms / 1000:.0f} s"
                f" (recorded {recorded.cpu_ms / 1000:.0f} s),"
                f" peak memory {replayed.memory_peak_bytes / 2**30:.2f} GiB"
                f" (recorded {recorded.memory_peak_bytes / 2**30:.2f} GiB)"
            ),
        ]
        for thread in self.threads:
            lines.append(
                f"thread {thread.thread} as {thread.replay_thread}:"
                f" {thread.replayed_responses}/{thread.recorded_responses} responses,"
                f" first divergence at command {thread.first_divergence}"
            )
        return "\n".join(lines)


def _outcome(result: dict[str, Any]) -> tuple[int | None, Any]:
    """A workspace result's exit code and what else of it a replay should reproduce."""
    if "command" in result:
        command = result["command"]
        return command.get("exit_code"), command.get("output")
    if "file" in result:
        return None, result["file"]["size"]
    return None, json.dumps(result, sort_keys=True)
