"""Other model providers

Answer the harness's model calls through OpenRouter instead of OpenAI. `OpenAIModel` speaks the
OpenAI Responses API, so any endpoint serving that API works with a `base_url`. OpenRouter stores no
responses, which suits HaaS: the harness resends the history it needs on every call.
"""

import asyncio
import os

import haas
from haas.openai import OpenAIModel

model = OpenAIModel(
    "thinkingmachines/inkling",
    base_url="https://openrouter.ai/api/v1",
    api_key=os.environ["OPENROUTER_API_KEY"],
)


async def main() -> None:
    async with haas.Haas() as client:
        result = await client.query(
            "Summarise what this project does.", source=".", model=model
        )
    print(result.text)


asyncio.run(main())
