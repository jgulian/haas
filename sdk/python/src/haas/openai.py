"""Answers a thread's model calls through any endpoint that serves the OpenAI Responses API, such
as OpenAI or OpenRouter. Needs the `openai` extra, `pip install openhaas[openai]`, so `haas`
doesn't import it. Start at `OpenAIModel`.
"""

from typing import Any

from openai import AsyncOpenAI, AsyncStream

from .models import ModelCall


class OpenAIModel:
    """A model behind a Responses API endpoint. `base_url` and `api_key` default to the OpenAI
    client's own defaults: `OPENAI_BASE_URL`, then OpenAI, and `OPENAI_API_KEY`.

    Errors:
    - openai.OpenAIError: no `api_key` was given and `OPENAI_API_KEY` is unset.
    """

    def __init__(
        self, name: str, *, base_url: str | None = None, api_key: str | None = None
    ) -> None:
        self.name = name
        self._client = AsyncOpenAI(base_url=base_url, api_key=api_key)

    async def respond(self, call: ModelCall) -> list[dict[str, Any]]:
        """Stream the harness's request under this model's name and return its events as the
        endpoint sent them. The body goes as is, so fields this client doesn't know still reach
        the endpoint.

        Errors:
        - openai.APIError: the endpoint refused the request or couldn't be reached, after the
          client's own retries.
        """
        stream = await self._client.post(
            "/responses",
            cast_to=dict[str, Any],
            body={**call.body, "model": self.name, "stream": True},
            stream=True,
            stream_cls=AsyncStream[dict[str, Any]],
        )
        return [event async for event in stream]
