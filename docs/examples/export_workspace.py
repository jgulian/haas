"""Download the workspace as a gzip tarball once the work is done.

`Workspace.download` with no paths packs the whole working directory; with paths, only those.
It streams to a local file, so a large workspace never sits in memory.
"""

import asyncio

import haas
from haas.openai import OpenAIModel


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace(source="./my-repo")
        thread = await workspace.create_thread(model=OpenAIModel("gpt-5"))
        await thread.run("Upgrade the project to Python 3.13 and fix what breaks.")

        await workspace.download("my-repo-upgraded.tar.gz")
        await workspace.download("lockfile.tar.gz", paths=["uv.lock"])
        await workspace.delete()


asyncio.run(main())
