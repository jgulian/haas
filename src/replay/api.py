"""OpenAI-compatible Chat Completions adapter for scripted replay."""

import json
from typing import Annotated, Any
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict
from .llm import MockLLM, ReplayMismatch


class ChatRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    model: str
    messages: list[dict[str, Any]]
    stream: bool = False


def create_app(mock: MockLLM) -> FastAPI:
    app = FastAPI(title="HaaS LLM replay")

    @app.post("/v1/chat/completions")
    def completions(
        body: ChatRequest,
        session_id: Annotated[str, Header(alias="X-HaaS-Session-ID")],
        agent: Annotated[str, Header(alias="X-HaaS-Agent", min_length=1)],
    ):
        try:
            replay = mock.get_session(session_id)
        except KeyError:
            raise HTTPException(404, "Unknown replay session") from None
        try:
            index, completion = replay.take(agent, body.model_dump())
        except ReplayMismatch as error:
            raise HTTPException(409, str(error)) from error

        identity = {
            "id": f"chatcmpl-replay-{session_id}-{index}",
            "created": 0,
            "model": body.model,
        }
        calls = [
            {
                "id": call.id,
                "type": "function",
                "function": {
                    "name": call.name,
                    "arguments": json.dumps(call.arguments),
                },
            }
            for call in completion.tool_calls
        ]
        finish = "tool_calls" if calls else "stop"
        message: dict[str, Any] = {"role": "assistant", "content": completion.text}
        if calls:
            message["tool_calls"] = calls
        if not body.stream:
            replay.complete(index)
            return {
                **identity,
                "object": "chat.completion",
                "choices": [
                    {
                        "index": 0,
                        "message": message,
                        "finish_reason": finish,
                    }
                ],
            }

        def chunk(delta: dict[str, Any], finish: str | None = None) -> str:
            data = {
                **identity,
                "object": "chat.completion.chunk",
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
            }
            return f"data: {json.dumps(data)}\n\n"

        # No timing simulation; boundaries exercise streaming without artificial waits.
        async def stream():
            try:
                yield chunk({"role": "assistant"})
                for offset in range(0, len(completion.text), 64):
                    yield chunk({"content": completion.text[offset : offset + 64]})
                if calls:
                    yield chunk(
                        {
                            "tool_calls": [
                                {"index": i, **call} for i, call in enumerate(calls)
                            ]
                        }
                    )
                yield chunk({}, finish)
                yield "data: [DONE]\n\n"
                replay.complete(index)
            finally:
                replay.interrupted(index)

        return StreamingResponse(stream(), media_type="text/event-stream")

    return app
