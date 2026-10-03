"""Client tools: functions in this program that a thread's model can call. `@tool` turns an async
function into a `Tool`, which `Workspace.create_thread` offers to the model and a `Responder`
answers with. Start at `tool`.
"""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, get_type_hints

from pydantic import BaseModel, create_model

if TYPE_CHECKING:
    from .client import Thread, Workspace


@dataclass(frozen=True)
class ToolContext:
    """What a tool gets besides its arguments when its first parameter is typed ToolContext: the
    workspace and thread the call came from, and the call's request ID."""

    workspace: Workspace
    thread: Thread
    request_id: int


@dataclass(frozen=True)
class Tool:
    """A tool offered to a thread's model, and the function that answers it. Build one with
    `@tool`; `parameters` is the JSON Schema the model is shown for the arguments."""

    name: str
    description: str
    parameters: dict[str, Any]
    function: Callable[..., Awaitable[str]]
    arguments: type[BaseModel]
    takes_context: bool

    async def call(self, arguments: Any, context: ToolContext) -> str:
        """Run the function on the model's arguments.

        Errors:
        - pydantic.ValidationError: the arguments don't match the schema.
        - Whatever the function raises.
        """
        parsed = self.arguments.model_validate(arguments)
        values = {name: getattr(parsed, name) for name in type(parsed).model_fields}
        if self.takes_context:
            return await self.function(context, **values)
        return await self.function(**values)


def tool(function: Callable[..., Awaitable[str]]) -> Tool:
    """Make an async function a tool. Its name is the tool's name, its docstring the
    description, and its parameters' type hints the argument schema, with descriptions from
    `Annotated[..., Field(description=...)]`. A first parameter typed ToolContext receives the
    call's context and is left out of the schema.

    Errors:
    - TypeError: the function isn't async, has no docstring, or has a parameter without a type
      hint.
    """
    if not inspect.iscoroutinefunction(function):
        raise TypeError(f"Tool {function.__name__} must be an async function")
    description = inspect.getdoc(function)
    if not description:
        raise TypeError(
            f"Tool {function.__name__} needs a docstring: it is the tool's description"
        )
    hints = get_type_hints(function, include_extras=True)
    parameters = list(inspect.signature(function).parameters.values())
    takes_context = bool(parameters) and hints.get(parameters[0].name) is ToolContext
    fields: dict[str, Any] = {}
    for parameter in parameters[takes_context:]:
        if parameter.name not in hints:
            raise TypeError(
                f"Parameter {parameter.name} of tool {function.__name__} needs a type hint"
            )
        default = ... if parameter.default is parameter.empty else parameter.default
        fields[parameter.name] = (hints[parameter.name], default)
    arguments = create_model(function.__name__, **fields)
    return Tool(
        name=function.__name__,
        description=description,
        parameters=arguments.model_json_schema(),
        function=function,
        arguments=arguments,
        takes_context=takes_context,
    )
