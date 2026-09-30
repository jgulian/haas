import asyncio
import json

from haas import Haas, Tool


def run(scenario):
    return asyncio.run(scenario())


async def response(harness, thread_id, request_id, timeout=10.0):
    """Waits for the response answering a request."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while (data := harness.response_to(thread_id, request_id)) is None:
        assert loop.time() < deadline, f"request {request_id} was never answered"
        await asyncio.sleep(0.05)
    return data


async def thread_on_new_workspace(haas):
    workspace = await haas.create_workspace()
    thread = await workspace.create_thread(
        tools=[Tool("slow", "Waits"), Tool("fail", "Fails")]
    )
    return workspace, thread


def test_handlers_run_concurrently_and_failures_become_errors(server, harness):
    async def scenario():
        release = asyncio.Event()

        async def slow(arguments, call):
            await release.wait()
            return "done"

        async def fail(arguments, call):
            raise RuntimeError("no such ticket")

        async def model(call):
            return [{"type": "response.completed"}]

        async with Haas(server.url) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            tools = {"slow": slow, "fail": fail}
            async with haas.responder([workspace], model=model, tools=tools):
                slow_request = harness.request_tool(thread.id, "slow", {})
                model_request = harness.request_model(thread.id, {})
                failing = harness.request_tool(thread.id, "fail", {})
                unknown = harness.request_tool(thread.id, "unknown", {})

                assert (await response(harness, thread.id, model_request))["type"] == (
                    "model_result"
                )
                assert await response(harness, thread.id, failing) == {
                    "type": "tool_result",
                    "error": "no such ticket",
                }
                assert harness.response_to(thread.id, slow_request) is None
                release.set()
                assert await response(harness, thread.id, slow_request) == {
                    "type": "tool_result",
                    "output": "done",
                }
                assert harness.response_to(thread.id, unknown) is None

    run(scenario)


def test_an_interrupt_cancels_the_running_handler(server, harness):
    async def scenario():
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def slow(arguments, call):
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
            return "never reached"

        async with Haas(server.url) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            async with haas.responder([workspace], tools={"slow": slow}):
                request = harness.request_tool(thread.id, "slow", {})
                await asyncio.wait_for(started.wait(), 10)
                await thread.interrupt()
                await asyncio.wait_for(cancelled.wait(), 10)
            assert harness.response_to(thread.id, request) is None

    run(scenario)


def test_a_newer_responder_takes_over_and_the_older_one_stops(server, harness):
    async def scenario():
        async def model(call):
            return [{"type": "response.completed"}]

        async with Haas(server.url) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            first = asyncio.create_task(haas.responder([workspace], model=model).run())
            await asyncio.sleep(0.5)
            async with haas.responder([workspace], model=model):
                await asyncio.wait_for(first, 10)
                request = harness.request_model(thread.id, {})
                await response(harness, thread.id, request)

    run(scenario)


def test_a_responder_rides_out_an_api_restart(server, harness):
    async def scenario():
        started = asyncio.Event()
        release = asyncio.Event()
        calls = []

        async def slow(arguments, call):
            calls.append(call.request_id)
            started.set()
            await release.wait()
            return "done"

        async with Haas(server.url) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            async with haas.responder([workspace], tools={"slow": slow}):
                request = harness.request_tool(thread.id, "slow", {})
                await asyncio.wait_for(started.wait(), 10)
                server.stop()
                # The handler finishes while the API is down; its answer waits for the reconnect.
                release.set()
                await asyncio.sleep(0.5)
                await asyncio.to_thread(server.start)
                assert await response(harness, thread.id, request) == {
                    "type": "tool_result",
                    "output": "done",
                }
            assert calls == [request], (
                "the re-sent request doesn't run the handler again"
            )

    run(scenario)


def test_a_restarted_client_sends_a_saved_answer_without_running_the_handler(
    server, harness, tmp_path
):
    state = tmp_path / "agent.json"

    async def first_run():
        async def lookup(arguments, call):
            # The API goes down before the answer can be sent, and the program then dies.
            await asyncio.to_thread(server.stop)
            return "ticket 12"

        async with Haas(server.url, state=state) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            async with haas.responder([workspace], tools={"slow": lookup}):
                request = harness.request_tool(thread.id, "slow", {})
                loop = asyncio.get_running_loop()
                deadline = loop.time() + 10
                while not (state.exists() and json.loads(state.read_text())["answers"]):
                    assert loop.time() < deadline, "the answer was never saved"
                    await asyncio.sleep(0.05)
            return workspace.id, thread.id, request

    workspace_id, thread_id, request = run(first_run)
    assert json.loads(state.read_text())["answers"] == {
        f"{thread_id}/{request}": {"type": "tool_result", "output": "ticket 12"}
    }
    server.start()

    async def restarted():
        async def never(arguments, call):
            raise AssertionError("the saved answer should be sent instead")

        async with (
            Haas(server.url, state=state) as haas,
            haas.responder([workspace_id], tools={"slow": never}),
        ):
            assert await response(harness, thread_id, request) == {
                "type": "tool_result",
                "output": "ticket 12",
            }
            await asyncio.sleep(0.3)
        assert json.loads(state.read_text())["answers"] == {}

    run(restarted)
