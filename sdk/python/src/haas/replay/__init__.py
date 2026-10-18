"""Replays a recorded haas run against any haas server, to see how a build handles a realistic
load: the recorded model responses and client tool answers are played back, and haas and the
workspace's VM run everything else again for real. An exporter, which knows where the run was
recorded, writes it as a `Package`; `replay` plays one and returns a `Report` of how far it got
and how each command's result compares with the recording. `python -m haas.replay` runs them
from the command line. Start at `Package`, then `replay`.
"""

from ._package import (
    ClientAnswer,
    Command,
    Event,
    ExternalService,
    GitService,
    Input,
    Manifest,
    ModelResponse,
    Package,
    Service,
    ThreadSpec,
    WorkspaceSpec,
)
from ._replayer import replay
from ._report import CommandDrift, Desync, Report, ThreadReport

__all__ = [
    "ClientAnswer",
    "Command",
    "CommandDrift",
    "Desync",
    "Event",
    "ExternalService",
    "GitService",
    "Input",
    "Manifest",
    "ModelResponse",
    "Package",
    "Report",
    "Service",
    "ThreadReport",
    "ThreadSpec",
    "WorkspaceSpec",
    "replay",
]
