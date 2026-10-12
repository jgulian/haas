"""One-time setup scripts

Install a project's toolchain once, when its workspace is built. `setup` runs as root in the
workspace directory after the project's files are in place and before any thread starts, so every
turn finds Java and uv already installed. It runs once: the workspace's first save holds what it
installed, and a rerun with the same idempotency key reuses the workspace instead of installing
again.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas(state="starter.state") as client:
        workspace = await client.create_workspace(
            "examples/starter",
            setup="apk add --no-cache python3 py3-pip openjdk21 uv",
            idempotency_key="starter",
        )
        thread = await workspace.create_thread(model=MODEL.name)
        async with client.responder([workspace], model=MODEL):
            result = await thread.run(
                "Run `java -version` and `uv --version`, then summarise this project."
            )
        print(result.text)


asyncio.run(main())
