"""Snapshotting the result

Run a task, then snapshot what it produced. Once the turn is over, `thread.workspace.snapshot` packs
the working directory's files into a gzip tarball: those an `include` glob selects, or every one
without any, and no `exclude` glob does. Globs follow `.gitignore`. With `save_to` the tarball
streams to a local file, so a large workspace never sits in memory; without it the bytes come back.
`thread.workspace.read` fetches a single file the same way.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace("my-repo.tar.gz")
        thread = await workspace.create_thread(model=MODEL.name, harness="codex")
        async with client.responder([workspace], model=MODEL):
            result = await thread.run(
                "Upgrade the project to Python 3.13 and fix what breaks."
            )
        print(result.text)

        await thread.workspace.snapshot(
            exclude=[".venv/", "__pycache__/", "*.log"],
            save_to="my-repo-upgraded.tar.gz",
        )
        lockfile = await thread.workspace.read("uv.lock")
        print(f"uv.lock is {len(lockfile)} bytes")

        await workspace.delete()


asyncio.run(main())
