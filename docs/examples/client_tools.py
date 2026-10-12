"""Client tools

Give the agent a tool that runs in this program rather than in the workspace. `@haas.tool` takes the
tool's name from the function, its description from the docstring, and its argument schema from the
type hints. Every tool takes a `haas.ToolContext` first: the workspace its call came from, and ids
that stay the same if the call is delivered again. The client's responder calls it whenever the
model does; whatever it raises goes back to the model as a tool error.
"""

import asyncio
from typing import Annotated

import haas
from haas.openai import OpenAIModel
from pydantic import Field

TICKETS = {"ENG-12": "Login fails when the password contains a space."}


@haas.tool
async def lookup_ticket(
    ctx: haas.ToolContext,
    ticket_id: Annotated[str, Field(description="Tracker ID, such as ENG-12")],
) -> str:
    """Return the text of a bug ticket."""
    return TICKETS[ticket_id]


async def main() -> None:
    async with haas.Haas() as client:
        result = await client.query(
            "Fix ENG-12.",
            source="./my-repo",
            model=OpenAIModel("gpt-5", base_url="https://api.openai.com/v1"),
            system_prompt="Look tickets up with lookup_ticket before changing code.",
            tools=[lookup_ticket],
        )
    print(result.text)


asyncio.run(main())
