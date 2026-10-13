"""Sizing the VM

Give a workspace's VM more CPUs and memory than the default, for a build or test suite that needs
them. `haas.ResourcesConfig` takes `cpus` and `memory_mib`; each one left out keeps the service's
default. The workspace starts once a host has room for it. The size is fixed when the workspace is
created and kept across hibernation.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace(
            "my-repo.tar.gz",
            resources=haas.ResourcesConfig(cpus=4, memory_mib=8192),
        )
        thread = await workspace.create_thread(model=MODEL.name, harness="codex")
        async with client.responder([workspace], model=MODEL):
            result = await thread.run(
                "Run `nproc` and `free -m`, then run the test suite with one worker "
                "per CPU and report how long it took."
            )
        print(result.text)

        await workspace.delete()


asyncio.run(main())
