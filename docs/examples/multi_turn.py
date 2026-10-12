"""Multi-turn conversations

Hold a conversation with one thread on a workspace cloned from a Git repository. The SDK clones the
repository on this machine, with this machine's Git credentials, and uploads it with its history.
Each `run` sends a message and waits for the turn to finish; the workspace keeps every file earlier
turns wrote.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace(
            haas.Git("https://github.com/psf/requests", ref="main")
        )
        thread = await workspace.create_thread(
            model=MODEL.name,
            system_prompt="You maintain this repository. Keep changes small.",
        )
        async with client.responder([workspace], model=MODEL):
            plan = await thread.run(
                "Read the README and list three quick improvements."
            )
            print(plan.text)

            done = await thread.run("Do the first one, then run the tests.")
            print(done.text)

        await workspace.delete()


asyncio.run(main())
