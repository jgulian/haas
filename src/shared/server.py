"""Run a local ASGI server for the lifetime of a Python context."""

from collections.abc import Generator
from contextlib import contextmanager
import threading
import time
from fastapi import FastAPI
import uvicorn


@contextmanager
def serve(application: FastAPI) -> Generator[str]:
    config = uvicorn.Config(application, host="127.0.0.1", port=0, log_level="error")
    with config.bind_socket() as sock:
        server = uvicorn.Server(config)
        thread = threading.Thread(
            target=server.run, kwargs={"sockets": [sock]}, daemon=True
        )
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started:
                if not thread.is_alive() or time.monotonic() > deadline:
                    raise RuntimeError("HTTP server failed to start")
                time.sleep(0.01)
            yield f"http://127.0.0.1:{sock.getsockname()[1]}"
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            if thread.is_alive():
                server.force_exit = True
                thread.join(timeout=2)
                if thread.is_alive():
                    raise RuntimeError("HTTP server did not stop")
