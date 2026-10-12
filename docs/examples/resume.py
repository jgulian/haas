"""Resuming after a restart

Survive a restart in the middle of a turn. With a state file, a rerun of this script reuses the
workspace and thread its idempotency keys name, and its responder answers the thread's model calls
again. The second `run` with the same key waits on the turn the first run started instead of sending
the message twice.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas(state="nightly.state") as client:
        workspace = await client.create_workspace(
            "./my-repo", idempotency_key="nightly-2026-10-02"
        )
        thread = await workspace.create_thread(
            model=MODEL.name, idempotency_key="upgrade"
        )
        async with client.responder([workspace], model=MODEL):
            result = await thread.run(
                "Upgrade every dependency and fix what breaks.",
                idempotency_key="upgrade-request",
            )
    print(result.text)


asyncio.run(main())
