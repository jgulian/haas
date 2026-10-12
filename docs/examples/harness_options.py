"""Harness-specific options

Give each harness the settings only it reads, through `harness_options`. OpenCode takes `agent`, the
profile it answers as: `plan` only reads and proposes, while `build`, its default, also edits and
runs commands. Codex takes `reasoning_effort` and `name`. Both threads share one workspace. Needs
`HAAS_URL` and `OPENAI_API_KEY`.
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
        planner = await workspace.create_thread(
            model=MODEL.name,
            harness="opencode",
            harness_options={"agent": "plan"},
        )
        builder = await workspace.create_thread(
            model=MODEL.name,
            harness="codex",
            harness_options={"reasoning_effort": "high", "name": "builder"},
        )
        async with client.responder([workspace], model=MODEL):
            plan = await planner.run(
                "How would you add retries with backoff to `Session.send`?"
            )
            done = await builder.run(
                f"Implement this plan, then run the tests:\n{plan.text}"
            )
            print(done.text)

        await workspace.delete()


asyncio.run(main())
