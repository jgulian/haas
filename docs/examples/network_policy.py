"""Limiting network access

Choose which names a workspace's guest may connect to. An allowlist admits only the names it
lists; a connection to anything else, or to a bare IP address, is reset. A denylist resets
connections to the names it lists and lets everything else through. Names are read from each
connection's TLS server name or HTTP `Host` and matched exactly, so allowing `github.com` doesn't
allow `api.github.com`. `haas.PYTHON_NETWORK_ALLOW`, `haas.ALPINE_NETWORK_ALLOW` and their
siblings hold the domains each package ecosystem installs from, to add to an allowlist.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas() as client:
        allowlisted = await client.create_workspace(
            "my-repo.tar.gz",
            network=haas.NetworkConfig(
                allow=[
                    "api.github.com",
                    *haas.PYTHON_NETWORK_ALLOW,
                    *haas.ALPINE_NETWORK_ALLOW,
                ]
            ),
        )
        denylisted = await client.create_workspace(
            "my-repo.tar.gz",
            network=haas.NetworkConfig(deny=["example.com"]),
        )

        prompt = (
            "Run `pip download requests`, `curl -sI https://example.com` and "
            "`curl -sI https://api.github.com`, and report which succeeded."
        )
        async with client.responder([allowlisted, denylisted], model=MODEL):
            for name, workspace in [("allow", allowlisted), ("deny", denylisted)]:
                thread = await workspace.create_thread(model=MODEL.name)
                result = await thread.run(prompt)
                print(f"{name}: {result.text}")

        await allowlisted.delete()
        await denylisted.delete()


asyncio.run(main())
