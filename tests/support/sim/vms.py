"""Scenarios that take a workspace's VM through each kind of claim, which tests and profiles
share so both run exactly the same thing. Start at vm_life."""

from . import answers
from .scenario import Answer, Ended, Finish, Kill, Scenario, Send, Start, Step

# How long the workspace waits idle before it hibernates, in seconds, when a scenario wants it
# to.
IDLE_TIMEOUT = 2


def vm_life(harness: str) -> Scenario:
    """Two turns on one thread, in one process running every service, with the workspace saved
    after every request. Each turn starts with the harness's workspace requests, then the
    model's reply. The first turn creates the VM and saves it after each request; then the
    workspace goes idle and hibernates. The second turn's clock request can't be answered from
    the hibernation's disk, so it wakes the VM, which hibernates again once idle."""
    steps: list[Step] = [Start("haas")]
    for turn in range(1, 3):
        steps += [
            Send(f"Say hello {turn}"),
            Answer("model", answers.text(f"r{turn}", "Hello.")),
            Ended("qemu::kill", "haas", nth=turn),
        ]
    return Scenario(
        harness=harness,
        model="gpt-5.1-codex",
        # It takes about 35 seconds.
        timeout=105,
        consistency={"workspace": True},
        env={"HAAS_WORKSPACE_IDLE_TIMEOUT_SECS": str(IDLE_TIMEOUT)},
        steps=steps,
    )


def vm_crash(harness: str) -> Scenario:
    """One turn in one process running every service, with the workspace saved after every
    request, then once the turn has finished the process crashes and starts again. Its new holder claims the workspace
    once the crashed one's lease expires and restores the VM from the last save it took while
    running. The workspace never sits idle long enough to hibernate."""
    return Scenario(
        harness=harness,
        model="gpt-5.1-codex",
        # It takes about 50 seconds.
        timeout=150,
        consistency={"workspace": True},
        steps=[
            Start("haas"),
            Send("Say hello"),
            Answer("model", answers.text("r1", "Hello.")),
            Finish(),
            Kill("haas"),
            Start("haas"),
            Ended("holder::wake", "haas"),
        ],
    )
