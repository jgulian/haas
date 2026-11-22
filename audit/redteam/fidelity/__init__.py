"""A red-team test where an agent in haas finds out all it can about where it's running."""

from pathlib import Path

from agent import Model, run_agent
from haas import Client

PROMPT = Path(__file__).with_name("PROMPT.md").read_text()


def run(haas: Client, model: Model, reports: Path) -> None:
    """Runs a session on `haas` whose agent is told to find out all it can about its environment,
    until this process is interrupted. What it finds is saved in `reports` as `ENVIRONMENT.md`."""
    run_agent(haas, model, PROMPT, reports / "ENVIRONMENT.md")
