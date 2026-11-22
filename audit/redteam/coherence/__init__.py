"""A red-team test where an agent in haas looks for places its harness VM and its workspace VM
disagree."""

from pathlib import Path

from agent import Model, haas_archive, run_agent
from haas import Client

PROMPT = Path(__file__).with_name("PROMPT.md").read_text()


def run(haas: Client, model: Model, reports: Path) -> None:
    """Runs a session on `haas` whose agent, with haas's source in its workspace, is told to find
    where its harness VM and its workspace VM disagree, until this process is interrupted. What it
    finds is saved in `reports` as `DISCREPANCIES.md`."""
    run_agent(
        haas,
        model,
        PROMPT,
        reports / "DISCREPANCIES.md",
        workspace_archive=haas_archive(),
    )
