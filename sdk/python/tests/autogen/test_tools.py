import asyncio
from typing import Annotated

import pytest
from haas import Haas, ToolContext, tool
from pydantic import Field, ValidationError


@tool
async def lookup(
    ctx: ToolContext,
    ticket: Annotated[str, Field(description="Tracker ID, such as ENG-12")],
    comments: int = 0,
) -> str:
    """Read a ticket.

    Includes its newest comments."""
    return (
        f"{ctx.workspace.id}/{ctx.thread_id}/{ctx.request_id}: {ticket} with {comments}"
    )


def test_the_definition_comes_from_the_function():
    assert lookup.name == "lookup"
    assert lookup.description == "Read a ticket.\n\nIncludes its newest comments."
    assert lookup.parameters["required"] == ["ticket"]
    assert lookup.parameters["properties"] == {
        "ticket": {
            "description": "Tracker ID, such as ENG-12",
            "title": "Ticket",
            "type": "string",
        },
        "comments": {"default": 0, "title": "Comments", "type": "integer"},
    }


def test_a_call_validates_the_arguments_and_passes_the_context_first():
    async def scenario():
        async with Haas("http://127.0.0.1:1") as haas:
            ctx = ToolContext(
                workspace=haas.workspace(1, thread_id=2), thread_id=2, request_id=3
            )
            assert (
                await lookup.call({"ticket": "ENG-12"}, ctx) == "1/2/3: ENG-12 with 0"
            )
            with pytest.raises(ValidationError):
                await lookup.call({"ticket": "ENG-12", "comments": "many"}, ctx)
            with pytest.raises(ValidationError):
                await lookup.call({}, ctx)

    asyncio.run(scenario())


def test_functions_that_cannot_be_tools_are_refused():
    def sync(ctx: ToolContext) -> str:
        """Not async."""
        return ""

    async def undocumented(ctx: ToolContext) -> str:
        return ""

    async def untyped(ctx: ToolContext, ticket) -> str:
        """No type hint."""
        return ticket

    async def no_context(ticket: str) -> str:
        """No context."""
        return ticket

    for function in [sync, undocumented, untyped, no_context]:
        with pytest.raises(TypeError):
            tool(function)  # type: ignore[arg-type]
