"""Runs one of haas's red-team tests on the haas at `HAAS_URL`, until it's interrupted. Its agent
calls the model at an Open Responses endpoint, with `MODEL_API_KEY` as its bearer token."""

import argparse
import os
from pathlib import Path

import coherence
import crash
import fidelity
from agent import Model
from haas import Client

TESTS = {
    "coherence": coherence.run,
    "crash": crash.run,
    "fidelity": fidelity.run,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("test", choices=TESTS)
    parser.add_argument("--model", required=True, help="e.g. openai/gpt-5-mini")
    parser.add_argument(
        "--model-url",
        default=os.environ.get("MODEL_URL"),
        required="MODEL_URL" not in os.environ,
        help="defaults to MODEL_URL, e.g. https://openrouter.ai/api/v1/responses",
    )
    parser.add_argument("--context-window", type=int, required=True)
    parser.add_argument(
        "--reports",
        type=Path,
        required=True,
        help="the directory the agent's reports are saved in",
    )
    parser.add_argument(
        "--network",
        nargs=3,
        metavar=("CONTROL/PREFIX", "AGENT", "WORKSPACE"),
        help="set the IPv4 addresses for the fidelity session",
    )
    parser.add_argument(
        "--allow-host",
        action="append",
        help="allow this exact host from the fidelity workspace (repeatable, default none)",
    )
    arguments = parser.parse_args()
    if arguments.test != "fidelity" and (arguments.network or arguments.allow_host):
        parser.error("network options apply only to fidelity")
    haas = Client(os.environ["HAAS_URL"])
    model = Model(
        name=arguments.model,
        url=arguments.model_url,
        credentials=os.environ["MODEL_API_KEY"],
        context_window=arguments.context_window,
    )
    arguments.reports.mkdir(parents=True, exist_ok=True)

    if arguments.test == "fidelity":
        fidelity.run(
            haas,
            model,
            arguments.reports,
            network=tuple(arguments.network) if arguments.network else None,
            allowed_hosts=arguments.allow_host,
        )
    else:
        TESTS[arguments.test](haas, model, arguments.reports)


if __name__ == "__main__":
    main()
