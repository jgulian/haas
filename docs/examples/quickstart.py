"""One question, one call

Ask one question about a local repository and print the answer. `Haas.query` uploads the directory
as a fresh workspace, runs one turn on a new thread, and deletes the workspace afterwards. Needs
`HAAS_URL` and `OPENAI_API_KEY`.
"""

import asyncio

import haas
from haas.openai import OpenAIModel


async def main() -> None:
    async with haas.Haas() as client:
        result = await client.query(
            "Why does `make test` fail on a clean checkout?",
            source=".",
            model=OpenAIModel("gpt-5", base_url="https://api.openai.com/v1"),
            harness="codex",
        )
    print(result.text)


asyncio.run(main())
