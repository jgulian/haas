"""Survive a restart in the middle of a turn.

With a state file, a rerun of this script reuses the workspace and thread its idempotency keys
name, and gives the thread its model again so the client's responder answers it. The second
`run` with the same key waits on the turn the first run started instead of sending the message
twice.
"""

import asyncio

import haas
from haas.openai import OpenAIModel


async def main() -> None:
    async with haas.Haas(state="nightly.state") as client:
        workspace = await client.create_workspace(
            source="./my-repo", idempotency_key="nightly-2026-10-02"
        )
        thread = await workspace.create_thread(
            model=OpenAIModel("gpt-5"), idempotency_key="upgrade"
        )
        result = await thread.run(
            "Upgrade every dependency and fix what breaks.",
            idempotency_key="upgrade-request",
        )
    print(result.text)


asyncio.run(main())
