"""Runs a minimal LLM chat web UI backed by the haas server at `HAAS_URL`, calling an Open
Responses model endpoint with `MODEL_API_KEY`. A new chat's workspace can boot from one of the OCI
image tars in `--images`, like those `images/build.sh` saves."""

import argparse
import os
from pathlib import Path

import uvicorn
from haas import Client
from server import SessionConfig, create_app

REASONING_EFFORTS = ("none", "low", "medium", "high", "xhigh")


def main() -> None:
    """Parses CLI flags and environment variables and serves the chat web app."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", required=True, help="e.g. openai/gpt-5-mini")
    parser.add_argument(
        "--model-url",
        default=os.environ.get("MODEL_URL"),
        required="MODEL_URL" not in os.environ,
        help="defaults to MODEL_URL, e.g. https://openrouter.ai/api/v1/responses",
    )
    parser.add_argument("--context-window", type=int, required=True)
    parser.add_argument("--reasoning-effort", choices=REASONING_EFFORTS, default=None)
    parser.add_argument("--memory-gbs", type=int, default=2)
    parser.add_argument("--cpus", type=int, default=2)
    parser.add_argument(
        "--disk-gbs",
        type=int,
        default=4,
        help="how much the workspace's disk grows its image's by",
    )
    parser.add_argument(
        "--images",
        type=Path,
        help="folder of OCI image tars a new chat can pick from, each named by its file name",
    )
    parser.add_argument(
        "--state",
        type=Path,
        default=Path("chats.json"),
        help="JSON file storing local chat metadata",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    arguments = parser.parse_args()

    haas = Client(os.environ["HAAS_URL"])
    session_config = SessionConfig(
        model=arguments.model,
        model_url=arguments.model_url,
        model_credentials=os.environ["MODEL_API_KEY"],
        context_window=arguments.context_window,
        memory_gbs=arguments.memory_gbs,
        cpus=arguments.cpus,
        disk_gbs=arguments.disk_gbs,
        reasoning_effort=arguments.reasoning_effort,
    )
    images = {}
    if arguments.images is not None:
        images = {tar.stem: tar for tar in arguments.images.glob("*.tar")}
    app = create_app(haas, session_config, arguments.state, images)
    uvicorn.run(app, host=arguments.host, port=arguments.port)


if __name__ == "__main__":
    main()
