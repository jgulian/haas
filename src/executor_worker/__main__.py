"""Run the executor_worker API skeleton."""

import argparse
import uvicorn
import requests
from .api import create_app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument(
        "--coordinator-url",
        required=True,
        help="Register once with this coordinator",
    )
    args = parser.parse_args()
    config = uvicorn.Config(create_app(), host="127.0.0.1", port=args.port)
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
