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

from ._models import ToolContext


@dataclass(frozen=True)
class Tool:
    """A tool offered to a thread's model, and the function that answers it. Build one with
    `@tool`; `parameters` is the JSON Schema the model is shown for the arguments."""

    name: str
    description: str
    parameters: dict[str, Any]
    function: Callable[..., Awaitable[str]]
    arguments: type[BaseModel]

    async def call(self, arguments: Any, ctx: ToolContext) -> str:
        """Run the function on `ctx` and the model's arguments.

        Errors:
        - pydantic.ValidationError: the arguments don't match the schema.
        - Whatever the function raises.
        """
        parsed = self.arguments.model_validate(arguments)
        values = {name: getattr(parsed, name) for name in type(parsed).model_fields}
        return await self.function(ctx, **values)


def tool(function: Callable[..., Awaitable[str]]) -> Tool:
    """Make an async function a tool. Its name is the tool's name, its docstring the
    description, and its parameters' type hints the argument schema, with descriptions from
    `Annotated[..., Field(description=...)]`. The first parameter is the call's `ToolContext`,
    which the schema leaves out. What the function raises goes back to the model as a tool
    error.

    ```python
    TICKETS = {"ENG-12": "Login fails when the password contains a space."}


    @haas.tool
    async def lookup_ticket(
        ctx: haas.ToolContext,
        ticket_id: Annotated[str, Field(description="Tracker ID, such as ENG-12")],
    ) -> str:
        "Return the text of a bug ticket."
        return TICKETS[ticket_id]


    result = await client.query(
        "Fix ENG-12.",
        source="./my-repo",
        model=MODEL,
        system_prompt="Look tickets up with lookup_ticket before changing code.",
        tools=[lookup_ticket],
    )
    ```

    Errors:
    - TypeError: the function isn't async, has no docstring, doesn't take a `ToolContext` first,
      or has another parameter without a type hint.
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
    if not parameters or hints.get(parameters[0].name) is not ToolContext:
        raise TypeError(f"Tool {function.__name__} must take a ToolContext first")
    fields: dict[str, Any] = {}
    for parameter in parameters[1:]:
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
    )
