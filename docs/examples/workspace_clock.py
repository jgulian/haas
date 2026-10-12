"""The workspace's clock

Read the time the agent sees. The harness gives the model the workspace's clock, never this
machine's, so dates the agent writes, such as "today" in a changelog, follow it. `workspace.clock()`
reads that clock, as a UTC `datetime`, so a tool can stamp its records on the same timeline. It is
queued in the thread's log like the file operations, from a tool's `ctx.workspace` or from
`thread.workspace` once the turn is over.
"""

import asyncio
from typing import Annotated

import haas
from haas.openai import OpenAIModel
from pydantic import Field

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")
PROGRESS: list[str] = []


@haas.tool
async def log_progress(
    ctx: haas.ToolContext,
    note: Annotated[str, Field(description="What was just finished, in one line")],
) -> str:
    """Record a step of progress for the user."""
    now = await ctx.workspace.clock()
    PROGRESS.append(f"{now:%Y-%m-%d %H:%M:%S} {note}")
    return "Logged."


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace("my-repo.tar.gz")
        thread = await workspace.create_thread(
            model=MODEL.name,
            system_prompt="Call log_progress after each step you finish.",
            tools=[log_progress],
        )
        async with client.responder([workspace], model=MODEL, tools=[log_progress]):
            result = await thread.run(
                "Add a CHANGELOG entry dated today for the 2.0 release."
            )
        print(result.text)
        print("\n".join(PROGRESS))
        print(
            f"The agent's clock read {await thread.workspace.clock():%Y-%m-%d %H:%M} UTC"
        )

        await workspace.delete()


asyncio.run(main())
