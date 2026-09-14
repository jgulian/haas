"""Python-controlled mock LLM with a scoped HTTP listener."""

from contextlib import ExitStack
from types import TracebackType
from src.shared.server import serve
from .tools import MockTools
from .api import create_app
from .llm import LLMReplay, MockLLM
from .steps import Step


class MockLLMServer:
    def __init__(self):
        self.mock = MockLLM()
        self._tools = MockTools(self.mock)
        self._stack: ExitStack | None = None
        self._url: str | None = None

    @property
    def url(self) -> str:
        if self._url is None:
            raise RuntimeError("Mock LLM server is not running")
        return self._url

    def add_session(
        self, session_id: str, completions: dict[str, list[Step]]
    ) -> LLMReplay:
        return self.mock.add_session(session_id, completions)

    def __enter__(self) -> "MockLLMServer":
        if self._stack is not None:
            raise RuntimeError("Mock LLM server is already running")
        with ExitStack() as stack:
            application = create_app(self.mock)
            application.include_router(self._tools.router())
            self._url = stack.enter_context(serve(application))
            self._stack = stack.pop_all()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            if self._stack is not None:
                self._stack.close()
        finally:
            self._stack = None
            self._url = None
