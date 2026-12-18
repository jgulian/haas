"""Starlette HTTP server bridging the chat frontend to the haas API."""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import store
from anyio import to_thread
from haas import Client
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse, Response
from starlette.routing import Route

DEFAULT_TITLE = "New chat"
MAX_TITLE_LENGTH = 60
INDEX_HTML = Path(__file__).with_name("index.html")


@dataclass(frozen=True)
class SessionConfig:
    """Settings used whenever the chat app creates a new haas session. The memory, CPUs and disk
    are its workspace's, the VM the agent's commands run in."""

    model: str
    model_url: str
    model_credentials: str
    context_window: int
    memory_gbs: int = 2
    cpus: int = 2
    disk_gbs: int = 4
    reasoning_effort: str | None = None

    def start_session(self, haas: Client, image: Path | None) -> int:
        """Creates and unfreezes a session whose agent runs in a Firecracker VM, and whose
        workspace is a QEMU VM whose root is the OCI image tar `image`'s, uploaded to `haas`, or
        the root of the image haas gives QEMU VMs without one. Returns the session's ID.

        The upload is left in haas, as the worker reads it whenever it creates the workspace
        without a checkpoint, which it can do until the session's first checkpoint."""
        upload = (
            None if image is None else {"OciImage": haas.upload(image.read_bytes())}
        )
        session = haas.create_session()
        workspace = haas.add_instance(
            session,
            {
                "Qemu": {
                    "resources": {
                        "cpus": self.cpus,
                        "memory_mib": self.memory_gbs * 1024,
                        "disk_gib": self.disk_gbs,
                    },
                    "upload": upload,
                }
            },
        )
        agent = haas.add_instance(
            session,
            {
                "Firecracker": {
                    "resources": {"cpus": 1, "memory_mib": 1024, "disk_gib": 1},
                }
            },
        )
        haas.configure_codex_harness(
            session,
            agent,
            workspace,
            {
                "model": self.model,
                "reasoning_effort": self.reasoning_effort,
                "context_window": self.context_window,
                "mcp_servers": {},
                "model_request_handler": {
                    "remote": {
                        "url": self.model_url,
                        "credentials": self.model_credentials,
                    }
                },
            },
        )
        haas.unfreeze(session)

        return session


def create_app(
    haas: Client,
    session_config: SessionConfig,
    state_file: Path,
    images: Mapping[str, Path],
) -> Starlette:
    """Builds the Starlette app serving the chat UI and JSON endpoints backed by `haas` and
    persisting chat metadata in `state_file`. A new chat's workspace can boot from one of `images`,
    OCI image tars by name."""

    async def index(_request: Request) -> Response:
        return FileResponse(INDEX_HTML)

    async def list_images(_request: Request) -> Response:
        return JSONResponse({"images": sorted(images)})

    async def list_chats(_request: Request) -> Response:
        chats = store.load_chats(state_file)
        return JSONResponse({"chats": [chat.to_dict() for chat in chats]})

    async def create_chat(request: Request) -> Response:
        body, error = await _read_json_object(request, allow_empty=True)
        if error is not None:
            return error

        raw_title = body.get("title", DEFAULT_TITLE)
        if not isinstance(raw_title, str):
            return JSONResponse({"error": "`title` must be a string"}, status_code=400)

        image = body.get("image")
        if not (image is None or (isinstance(image, str) and image in images)):
            return JSONResponse(
                {
                    "error": "`image` must be null or the name of one of the app's images"
                },
                status_code=400,
            )

        title = raw_title.strip() or DEFAULT_TITLE
        session = await to_thread.run_sync(
            lambda: session_config.start_session(
                haas, None if image is None else images[image]
            )
        )
        chat = store.new_chat(session, title, image)
        store.add_chat(state_file, chat)
        return JSONResponse(chat.to_dict(), status_code=201)

    async def get_chat(request: Request) -> Response:
        session = int(request.path_params["session"])
        chat = store.find_chat(state_file, session)
        if chat is None:
            return JSONResponse({"error": "Chat not found"}, status_code=404)

        history = await to_thread.run_sync(haas.history, session)
        return JSONResponse({"chat": chat.to_dict(), "history": history})

    async def send_message(request: Request) -> Response:
        session = int(request.path_params["session"])
        chat = store.find_chat(state_file, session)
        if chat is None:
            return JSONResponse({"error": "Chat not found"}, status_code=404)

        body, error = await _read_json_object(request, allow_empty=False)
        if error is not None:
            return error

        text = body.get("text")
        if not isinstance(text, str) or not text.strip():
            return JSONResponse(
                {"error": "`text` must be a non-empty string"}, status_code=400
            )

        await to_thread.run_sync(haas.send_message, session, text)
        if chat.title == DEFAULT_TITLE:
            updated = store.set_title(state_file, session, _title_from_message(text))
            if updated is not None:
                chat = updated

        return JSONResponse({"chat": chat.to_dict()})

    async def interrupt_chat(request: Request) -> Response:
        session = int(request.path_params["session"])
        if store.find_chat(state_file, session) is None:
            return JSONResponse({"error": "Chat not found"}, status_code=404)

        await to_thread.run_sync(haas.interrupt, session)
        return Response(status_code=204)

    return Starlette(
        routes=[
            Route("/", index),
            Route("/api/images", list_images, methods=["GET"]),
            Route("/api/chats", list_chats, methods=["GET"]),
            Route("/api/chats", create_chat, methods=["POST"]),
            Route("/api/chats/{session:int}", get_chat, methods=["GET"]),
            Route("/api/chats/{session:int}/messages", send_message, methods=["POST"]),
            Route(
                "/api/chats/{session:int}/interrupt", interrupt_chat, methods=["POST"]
            ),
        ]
    )


async def _read_json_object(
    request: Request, *, allow_empty: bool
) -> tuple[dict[str, Any], JSONResponse | None]:
    """Reads a JSON object from `request`, returning a 400 response if the body is invalid."""
    raw = await request.body()
    if not raw.strip():
        if allow_empty:
            return {}, None

        return {}, JSONResponse(
            {"error": "Request body must be a JSON object"}, status_code=400
        )

    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}, JSONResponse(
            {"error": "Request body is not valid JSON"}, status_code=400
        )

    if not isinstance(parsed, dict):
        return {}, JSONResponse(
            {"error": "Request body must be a JSON object"}, status_code=400
        )

    return parsed, None


def _title_from_message(text: str) -> str:
    """Derives a short single-line chat title from the user's first message."""
    first_line = text.strip().splitlines()[0].strip()
    if len(first_line) <= MAX_TITLE_LENGTH:
        return first_line

    return f"{first_line[: MAX_TITLE_LENGTH - 1].rstrip()}…"
