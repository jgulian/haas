"""Run one OpenCode runtime and the harness worker API."""

import argparse
from pathlib import Path
import signal
import requests
import uvicorn
from .api import create_app
from .harnesses.opencode import OpenCodeConfig, OpenCodeHarness, OpenCodeRuntime

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--coordinator-url", required=True)
    parser.add_argument("--state-dir", type=Path, default=ROOT / ".haas" / "state")
    parser.add_argument(
        "--opencode-bin", type=Path, default=ROOT / ".haas" / "bin" / "opencode"
    )
    args = parser.parse_args()

    settings = OpenCodeConfig(
        state_dir=args.state_dir,
        binary=args.opencode_bin,
        plugin=ROOT / ".haas" / "build" / "plugin.js",
        coordinator_url=args.coordinator_url,
    )
    harness = OpenCodeHarness(OpenCodeRuntime(settings))
    application = create_app(harness)
    config = uvicorn.Config(application, host="127.0.0.1", port=args.port)

    # Let the outer finally run when Uvicorn replays its shutdown signal.
    def stop(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        harness.start()
        with config.bind_socket() as sock:
            url = f"http://127.0.0.1:{sock.getsockname()[1]}"
            response = requests.post(
                f"{args.coordinator_url.rstrip('/')}/internal/workers/register",
                json={"role": "harness", "url": url},
                timeout=5,
            )
            response.raise_for_status()
            uvicorn.Server(config).run(sockets=[sock])
    except KeyboardInterrupt:
        pass
    finally:
        harness.stop()


if __name__ == "__main__":
    main()
