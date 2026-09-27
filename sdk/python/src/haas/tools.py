from collections.abc import Callable
from dataclasses import dataclass
from inspect import getdoc
from typing import Generic, ParamSpec, TypeVar, overload

P = ParamSpec("P")
R = TypeVar("R")

EMPTY_PARAMETERS = '{"type": "object", "properties": {}}'


@dataclass(frozen=True)
class Tool(Generic[P, R]):
    """A callable tool definition; execution and schema generation are separate.

    parameters is the tool's JSON schema as a string, sent to the server verbatim.
    """

    name: str
    description: str
    handler: Callable[P, R]
    parameters: str = EMPTY_PARAMETERS

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self.handler(*args, **kwargs)


@overload
def tool(
    handler: Callable[P, R],
    *,
    name: str | None = None,
    description: str | None = None,
    parameters: str = EMPTY_PARAMETERS,
) -> Tool[P, R]: ...


@overload
def tool(
    *,
    name: str | None = None,
    description: str | None = None,
    parameters: str = EMPTY_PARAMETERS,
) -> Callable[[Callable[P, R]], Tool[P, R]]: ...


def tool(
    handler: Callable[P, R] | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
    parameters: str = EMPTY_PARAMETERS,
) -> Tool[P, R] | Callable[[Callable[P, R]], Tool[P, R]]:
    """Wrap a function using its name and cleaned docstring by default.

    Supports @tool, @tool(), and @tool(name=..., description=..., parameters=...).
    Missing docstrings become an empty description, and omitted parameters an
    empty object schema. Explicit overrides are kept as-is.
    Async functions remain callable and return their original awaitable.
    """

    def decorate(function: Callable[P, R]) -> Tool[P, R]:
        return Tool(
            name=function.__name__ if name is None else name,
            description=(getdoc(function) or "")
            if description is None
            else description,
            handler=function,
            parameters=parameters,
        )

    if handler is None:
        return decorate

    return decorate(handler)
