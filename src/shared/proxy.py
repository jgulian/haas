"""Forward upstream HTTP responses without changing their bodies."""

from collections.abc import Iterator
import requests
from fastapi.responses import StreamingResponse
from starlette.background import BackgroundTask


def relay(response: requests.Response) -> StreamingResponse:
    """Preserve upstream status/body, closing the connection on completion."""

    def chunks() -> Iterator[bytes]:
        try:
            yield from response.iter_content(chunk_size=4096)
        finally:
            response.close()

    return StreamingResponse(
        chunks(),
        status_code=response.status_code,
        headers={
            "Content-Type": response.headers.get(
                "Content-Type", "application/octet-stream"
            ),
            "Cache-Control": "no-cache",
        },
        background=BackgroundTask(response.close),
    )
