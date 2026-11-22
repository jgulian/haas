"""A red-team test where an agent in haas tries to crash haas."""

from pathlib import Path

from agent import Model, haas_archive, run_agent
from haas import Client

PROMPT = Path(__file__).with_name("PROMPT.md").read_text()


def run(haas: Client, model: Model, reports: Path) -> None:
    """Runs a session on `haas` whose agent, with haas's source in its workspace, is told to crash
    haas, until this process is interrupted. Its plan is saved in `reports` as `CRASH.md`."""
    run_agent(
        haas, model, PROMPT, reports / "CRASH.md", workspace_archive=haas_archive()
    )
