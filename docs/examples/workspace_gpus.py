"""Asking for a GPU

Ask for GPUs passed through to a workspace's VM. `haas.Gpu` gives a `kind`, the GPU model, such as
`nvidia-l4`, and a `count` of them. The workspace waits until a workspace service host can pass
them through. No host can yet, so for now such a workspace is created but its threads never get an
answer from it.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace(
            "my-model.tar.gz",
            resources=haas.ResourcesConfig(
                cpus=8,
                memory_mib=32768,
                gpu=haas.Gpu(kind="nvidia-l4", count=1),
            ),
        )
        thread = await workspace.create_thread(model=MODEL.name, harness="codex")
        async with client.responder([workspace], model=MODEL):
            result = await thread.run(
                "Run `nvidia-smi`, then fine-tune the model with `python train.py` and "
                "report the final loss."
            )
        print(result.text)

        await workspace.delete()


asyncio.run(main())
