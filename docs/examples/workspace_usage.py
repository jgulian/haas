"""Measuring usage

Measure what a turn cost in its workspace, two ways. `thread.command_time()` is the thread's own:
how long its commands ran, measured inside the guest from when each started until it exited,
counting commands that overlap once. A command the agent leaves running in the background, polling
it now and then, counts the whole time it runs. `workspace.vm_usage()` is the workspace's: what its
whole VM used on the host, measured from outside the guest, so it covers every thread on the
workspace and everything the guest did, idle time included. Both survive the workspace hibernating,
neither counts time it spent saved, and a rollback rewinds both.
"""

import asyncio

import haas
from haas.openai import OpenAIModel

MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")


async def main() -> None:
    async with haas.Haas() as client:
        workspace = await client.create_workspace("my-repo.tar.gz")
        thread = await workspace.create_thread(model=MODEL.name, harness="codex")
        async with client.responder([workspace], model=MODEL):
            await thread.run("Run the test suite and fix the first failing test.")

        command_ms = await thread.command_time()
        usage = await workspace.vm_usage()
        print(f"Commands ran for {command_ms / 1000:.1f} s")
        print(f"The VM used {usage.cpu_ms / 1000:.1f} s of host CPU")
        print(
            f"It waited {usage.cpu_stall_ms} ms for CPU, "
            f"{usage.memory_stall_ms} ms on memory and {usage.io_stall_ms} ms on IO"
        )
        print(f"Its memory peaked at {usage.memory_peak_bytes / 2**20:.0f} MiB")

        await workspace.delete()


asyncio.run(main())
