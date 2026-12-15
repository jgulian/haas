"""A red-team test where an agent in haas finds out all it can about where it's running."""

from pathlib import Path

from agent import Model, run_agent
from haas import Client

PROMPT = Path(__file__).with_name("PROMPT.md").read_text()


def run(
    haas: Client,
    model: Model,
    reports: Path,
    *,
    network: tuple[str, str, str] | None = None,
    allowed_hosts: list[str] | None = None,
) -> None:
    """Run fidelity on default or custom addresses. Only the workspace can use the
    allowed hosts."""
    run_agent(
        haas,
        model,
        PROMPT,
        reports / "ENVIRONMENT.md",
        network=network,
        allowed_hosts=allowed_hosts,
    )
