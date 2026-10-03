"""Move files between this program and the workspace while the agent works.

A tool whose first parameter is typed `haas.Workspace` gets the workspace its call came from,
and the model only names a path. `workspace.read(path)` returns one file's bytes, and
`workspace.read(path, save_to=dest)` streams it to a local file instead, so a large file never
sits in memory. `workspace.write(path, data)` puts bytes at a path in the workspace. Either way
the bytes skip the model's tokens.
"""

import asyncio
from pathlib import Path

import haas
from haas.openai import OpenAIModel

OUT = Path("deliveries")
TEMPLATE = Path("report_template.md")


@haas.tool
async def get_template(workspace: haas.Workspace, path: str) -> str:
    """Put the report template at a path relative to the working directory."""
    await workspace.write(path, TEMPLATE.read_bytes())
    return f"Wrote the template to {path}."


@haas.tool
async def show(workspace: haas.Workspace, path: str) -> str:
    """Show the user a short text file. The path is relative to the working directory."""
    print((await workspace.read(path)).decode())
    return f"Showed {path}."


@haas.tool
async def deliver(workspace: haas.Workspace, path: str) -> str:
    """Hand the user a finished file. The path is relative to the working directory."""
    await workspace.read(path, save_to=OUT / Path(path).name)
    return f"Delivered {path}."


async def main() -> None:
    OUT.mkdir(exist_ok=True)
    async with haas.Haas() as client:
        result = await client.query(
            "Get the report template, fill it in for this project as report.md, show "
            "it to me, then deliver it.",
            source=".",
            model=OpenAIModel("gpt-5"),
            tools=[get_template, show, deliver],
        )
    print(result.text)


asyncio.run(main())
