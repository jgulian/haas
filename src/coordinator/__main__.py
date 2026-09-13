"""Run the coordinator API skeleton."""

import argparse
import os
import uvicorn
from .api import create_app
from .database import MemoryDatabase
from .discovery import RegistrationDiscovery
from .routers.llm import LLMConfig


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument(
        "--llm-base-url",
        required=True,
        help="Upstream OpenAI-compatible base URL, including /v1",
    )
    args = parser.parse_args()
    database = MemoryDatabase()
    discovery = RegistrationDiscovery()
    llm_config = LLMConfig(
        base_url=args.llm_base_url,
        api_key=os.environ.get("HAAS_LLM_API_KEY"),
    )
    application = create_app(database, discovery, llm_config)
    uvicorn.run(application, host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
