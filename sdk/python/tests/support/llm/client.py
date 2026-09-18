import json
from urllib.parse import quote
from urllib.request import Request, urlopen

from .models import Step


class MockLLM:
    """Pytest-side controls for the separately hosted mock."""

    def __init__(self, url: str):
        self.url = url.rstrip("/")

    def _request(self, method: str, session_id: str, data=None):
        body = None if data is None else json.dumps(data).encode()
        request = Request(
            f"{self.url}/scenarios/{quote(session_id, safe='')}",
            data=body,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=10) as response:
            return json.load(response)

    def program(self, session_id: str, agents: dict[str, list[Step]]) -> None:
        self._request(
            "PUT",
            session_id,
            {
                "agents": {
                    agent: [step.to_dict() for step in steps]
                    for agent, steps in agents.items()
                }
            },
        )

    def status(self, session_id: str) -> dict:
        return self._request("GET", session_id)

    def assert_done(self, session_id: str) -> None:
        status = self.status(session_id)
        if not status["done"]:
            raise AssertionError(json.dumps(status, indent=2))
