"""Run the executor worker with per-session backends."""

import argparse
from pathlib import Path
import uvicorn
import requests
from .api import create_app
from .config import ExecutorConfig
from .sessions import ExecutorSessions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument(
        "--coordinator-url",
        required=True,
        help="Register once with this coordinator",
    )
    parser.add_argument(
        "--workspaces-dir",
        help="Parent directory for separate per-session workspaces",
        type=Path,
        default=Path(__file__).resolve().parents[2] / ".haas" / "workspaces",
    )
    args = parser.parse_args()

    sessions = ExecutorSessions(ExecutorConfig(workspaces_dir=args.workspaces_dir))
    application = create_app(sessions)
    config = uvicorn.Config(application, host="127.0.0.1", port=args.port)
    with config.bind_socket() as sock:
        url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        response = requests.post(
            f"{args.coordinator_url.rstrip('/')}/internal/workers/register",
            json={"role": "executor", "url": url},
            timeout=5,
        )
        response.raise_for_status()
        uvicorn.Server(config).run(sockets=[sock])


if __name__ == "__main__":
    main()
