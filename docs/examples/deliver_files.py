"""Let the agent hand files back while it works.

A tool whose first parameter is a `haas.ToolContext` gets the workspace the call came from as
`ctx.workspace`. Here the agent calls `deliver` with the paths it wants to hand over, and the
handler downloads them as one gzip tarball. Nothing is transferred until the handler asks, so a
tool that only needs a file's name pays nothing for its size.
"""

import asyncio
from pathlib import Path

import haas
from haas.openai import OpenAIModel

OUT = Path("deliveries")


@haas.tool
async def deliver(ctx: haas.ToolContext, paths: list[str]) -> str:
    """Hand finished files to the user. Paths are relative to the working directory."""
    archive = await ctx.workspace.download(
        OUT / f"{ctx.request_id}.tar.gz", paths=paths
    )
    return f"Delivered {len(paths)} paths ({archive.stat().st_size} bytes)."


async def main() -> None:
    OUT.mkdir(exist_ok=True)
    async with haas.Haas() as client:
        result = await client.query(
            "Plot sales.csv by month as a PNG and deliver it.",
            source="./reports",
            model=OpenAIModel("gpt-5"),
            tools=[deliver],
        )
    print(result.text)


asyncio.run(main())
