import asyncio
import base64
import json

import httpx
from haas import Haas, ToolContext, tool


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


class Completes:
    """A model whose every response is just a completion."""

    name = "test-model"

    async def respond(self, call):
        return [{"type": "response.completed"}]


async def thread_on_new_workspace(haas, tools=()):
    workspace = await haas.create_workspace()
    thread = await workspace.create_thread(model="gpt-5", tools=tools)
    return workspace, thread


def test_handlers_run_concurrently_and_failures_become_errors(server, harness):
    async def scenario():
        release = asyncio.Event()

        @tool
        async def slow(ctx: ToolContext) -> str:
            """Waits."""
            await release.wait()
            return "done"

        @tool
        async def fail(ctx: ToolContext) -> str:
            """Fails."""
            raise RuntimeError("no such ticket")

        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace, thread = await thread_on_new_workspace(haas, [slow, fail])
            async with haas.responder(
                [workspace], model=Completes(), tools=[slow, fail]
            ):
                slow_request = harness.request_tool(thread.id, "slow", {})
                model_request = harness.request_model(thread.id, {})
                failing = harness.request_tool(thread.id, "fail", {})
                unknown = harness.request_tool(thread.id, "unknown", {})

                assert (await response(harness, thread.id, model_request))["type"] == (
                    "model"
                )
                assert await response(harness, thread.id, failing) == {
                    "type": "client",
                    "error": "no such ticket",
                }
                assert harness.response_to(thread.id, slow_request) is None
                release.set()
                assert await response(harness, thread.id, slow_request) == {
                    "type": "client",
                    "output": "done",
                }
                assert harness.response_to(thread.id, unknown) is None

    run(scenario)


def test_an_interrupt_cancels_the_running_handler(server, harness):
    async def scenario():
        started = asyncio.Event()
        cancelled = asyncio.Event()

        @tool
        async def slow(ctx: ToolContext) -> str:
            """Waits until cancelled."""
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
            return "never reached"

        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace, thread = await thread_on_new_workspace(haas, [slow])
            async with haas.responder([workspace], tools=[slow]):
                request = harness.request_tool(thread.id, "slow", {})
                await asyncio.wait_for(started.wait(), 10)
                await thread.interrupt()
                await asyncio.wait_for(cancelled.wait(), 10)
            assert harness.response_to(thread.id, request) is None

    run(scenario)


def test_a_newer_responder_takes_over_and_the_older_one_stops(server, harness):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            first = asyncio.create_task(
                haas.responder([workspace], model=Completes()).run()
            )
            await asyncio.sleep(0.5)
            async with haas.responder([workspace], model=Completes()):
                await asyncio.wait_for(first, 10)
                request = harness.request_model(thread.id, {})
                await response(harness, thread.id, request)

    run(scenario)


def test_a_responder_rides_out_an_api_restart(server, harness):
    async def scenario():
        started = asyncio.Event()
        release = asyncio.Event()
        calls = []

        @tool
        async def slow(ctx: ToolContext) -> str:
            """Waits."""
            calls.append(1)
            started.set()
            await release.wait()
            return "done"

        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace, thread = await thread_on_new_workspace(haas, [slow])
            async with haas.responder([workspace], tools=[slow]):
                request = harness.request_tool(thread.id, "slow", {})
                await asyncio.wait_for(started.wait(), 10)
                server.stop()
                # The handler finishes while the API is down; its answer waits for the reconnect.
                release.set()
                await asyncio.sleep(0.5)
                await asyncio.to_thread(server.start)
                assert await response(harness, thread.id, request) == {
                    "type": "client",
                    "output": "done",
                }
            assert calls == [1], "the re-sent request doesn't run the handler again"

    run(scenario)


def test_a_restarted_client_sends_a_saved_answer_without_running_the_handler(
    server, harness, tmp_path
):
    state = tmp_path / "agent.json"

    async def first_run():
        @tool
        async def slow(ctx: ToolContext) -> str:
            """Looks a ticket up."""
            # The API goes down before the answer can be sent, and the program then dies.
            await asyncio.to_thread(server.stop)
            return "ticket 12"

        async with Haas(server.url, poll_interval=0.05, state=state) as haas:
            workspace, thread = await thread_on_new_workspace(haas, [slow])
            async with haas.responder([workspace], tools=[slow]):
                request = harness.request_tool(thread.id, "slow", {})
                loop = asyncio.get_running_loop()
                deadline = loop.time() + 10
                while not (state.exists() and json.loads(state.read_text())["answers"]):
                    assert loop.time() < deadline, "the answer was never saved"
                    await asyncio.sleep(0.05)
            return workspace.id, thread.id, request

    workspace_id, thread_id, request = run(first_run)
    assert json.loads(state.read_text())["answers"] == {
        f"{thread_id}/{request}": {"type": "client", "output": "ticket 12"}
    }
    server.start()

    async def restarted():
        @tool
        async def slow(ctx: ToolContext) -> str:
            """Never runs."""
            raise AssertionError("the saved answer should be sent instead")

        async with (
            Haas(server.url, poll_interval=0.05, state=state) as haas,
            haas.responder([workspace_id], tools=[slow]),
        ):
            assert await response(harness, thread_id, request) == {
                "type": "client",
                "output": "ticket 12",
            }
            await asyncio.sleep(0.3)
        assert json.loads(state.read_text())["answers"] == {}

    run(restarted)


def test_a_tool_gets_validated_arguments_and_its_calls_context(server, harness):
    async def scenario():
        @tool
        async def lookup(ctx: ToolContext, ticket: str) -> str:
            """Read a ticket."""
            return f"{ctx.workspace.id}/{ctx.thread_id}/{ctx.request_id}: {ticket}"

        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace, thread = await thread_on_new_workspace(haas, [lookup])
            async with haas.responder([workspace], tools=[lookup]):
                good = harness.request_tool(thread.id, "lookup", {"ticket": "ENG-12"})
                bad = harness.request_tool(thread.id, "lookup", {"ticket": 12})
                assert await response(harness, thread.id, good) == {
                    "type": "client",
                    "output": f"{workspace.id}/{thread.id}/{good}: ENG-12",
                }
                answer = await response(harness, thread.id, bad)
                assert answer["type"] == "client"
                assert "ticket" in answer["error"]

    run(scenario)


class Records:
    """A model that keeps the body of each request it answers."""

    name = "test-model"

    def __init__(self):
        self.bodies = []

    async def respond(self, call):
        self.bodies.append(call.body)
        return [{"type": "response.completed"}]


def test_the_model_gets_images_in_place_of_their_references(server, harness):
    async def scenario():
        async with httpx.AsyncClient(base_url=server.url) as http:
            uploaded = await http.post("/files", content=b"png bytes")
        key = uploaded.json()["key"]
        reference = f"haas-file:image/png;{key}"
        url = f"data:image/png;base64,{base64.b64encode(b'png bytes').decode()}"
        body = {
            "input": [
                {"type": "input_image", "image_url": reference},
                {"type": "input_text", "text": reference + " no"},
            ]
        }
        model = Records()
        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            async with haas.responder([workspace], model=model):
                request = harness.request_model(thread.id, body)
                await response(harness, thread.id, request)
                # A later request that repeats the image takes it from the responder's cache.
                (server.store / key).unlink()
                request = harness.request_model(thread.id, body)
                await response(harness, thread.id, request)
        expanded = {
            "input": [
                {"type": "input_image", "image_url": url},
                {"type": "input_text", "text": reference + " no"},
            ]
        }
        assert model.bodies == [expanded, expanded]

    run(scenario)


def test_a_model_request_over_a_mebibyte_is_answered(server, harness):
    async def scenario():
        image = "data:image/png;base64," + "A" * (2 * 1024 * 1024)
        body = {
            "input": [
                {
                    "role": "user",
                    "content": [{"type": "input_image", "image_url": image}],
                }
            ]
        }
        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace, thread = await thread_on_new_workspace(haas)
            async with haas.responder([workspace], model=Completes()):
                request = harness.request_model(thread.id, body)
                assert (await response(harness, thread.id, request))["type"] == "model"

    run(scenario)
