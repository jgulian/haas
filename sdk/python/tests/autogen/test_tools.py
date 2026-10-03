import asyncio
from typing import Annotated

import pytest
from haas import Haas, ToolContext, tool
from pydantic import Field, ValidationError


@tool
async def lookup(
    context: ToolContext,
    ticket: Annotated[str, Field(description="Tracker ID, such as ENG-12")],
    comments: int = 0,
) -> str:
    """Read a ticket.

    Includes its newest comments."""
    return f"{context.thread.id}/{context.request_id}: {ticket} with {comments}"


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
            context = ToolContext(
                workspace=haas.workspace(1), thread=haas.thread(2), request_id=3
            )
            assert await lookup.call({"ticket": "ENG-12"}, context) == (
                "2/3: ENG-12 with 0"
            )
            with pytest.raises(ValidationError):
                await lookup.call({"ticket": "ENG-12", "comments": "many"}, context)
            with pytest.raises(ValidationError):
                await lookup.call({}, context)

    asyncio.run(scenario())


def test_functions_that_cannot_be_tools_are_refused():
    def sync() -> str:
        """Not async."""
        return ""

    async def undocumented() -> str:
        return ""

    async def untyped(ticket) -> str:
        """No type hint."""
        return ticket

    for function in [sync, undocumented, untyped]:
        with pytest.raises(TypeError):
            tool(function)  # type: ignore[arg-type]
