"""Client tools: functions in this program that a thread's model can call. `@tool` turns an async
function into a `Tool`, which `Workspace.create_thread` offers to the model and a `Responder`
answers with. Start at `tool`.
"""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, get_type_hints

from pydantic import BaseModel, create_model

from .client import Workspace


@dataclass(frozen=True)
class Tool:
    """A tool offered to a thread's model, and the function that answers it. Build one with
    `@tool`; `parameters` is the JSON Schema the model is shown for the arguments."""

    name: str
    description: str
    parameters: dict[str, Any]
    function: Callable[..., Awaitable[str]]
    arguments: type[BaseModel]
    takes_workspace: bool

    async def call(self, arguments: Any, workspace: Workspace) -> str:
        """Run the function on the model's arguments.

        Errors:
        - pydantic.ValidationError: the arguments don't match the schema.
        - Whatever the function raises.
        """
        parsed = self.arguments.model_validate(arguments)
        values = {name: getattr(parsed, name) for name in type(parsed).model_fields}
        if self.takes_workspace:
            return await self.function(workspace, **values)
        return await self.function(**values)


def tool(function: Callable[..., Awaitable[str]]) -> Tool:
    """Make an async function a tool. Its name is the tool's name, its docstring the
    description, and its parameters' type hints the argument schema, with descriptions from
    `Annotated[..., Field(description=...)]`. A first parameter typed `Workspace` receives the
    workspace the call came from, bound to the calling thread, and is left out of the schema.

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
    takes_workspace = bool(parameters) and hints.get(parameters[0].name) is Workspace
    fields: dict[str, Any] = {}
    for parameter in parameters[takes_workspace:]:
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
        takes_workspace=takes_workspace,
    )
