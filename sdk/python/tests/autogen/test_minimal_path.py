import asyncio

from haas import Haas, ModelCall


def test_a_responder_answers_a_model_call_and_the_log_shows_it(server, harness):
    calls = []

    class Echo:
        name = "echo"

        async def respond(self, call: ModelCall):
            calls.append(call)
            return [{"type": "response.completed", "echo": call.body["input"]}]

    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace = await haas.create_workspace()
            thread = await workspace.create_thread(model="gpt-5")
            message = await thread.send("Say hi")

            rows = thread.follow()
            first = await anext(rows)
            assert (first.event_id, first.type, first.data["text"]) == (
                message,
                "response",
                "Say hi",
            )

            async with haas.responder([workspace], model=Echo()):
                request = harness.request_model(thread.id, {"input": "hi"})
                assert (await anext(rows)).event_id == request
                answer = await anext(rows)

            assert answer.responds_to == request
            assert answer.data == {
                "type": "model",
                "events": [{"type": "response.completed", "echo": "hi"}],
            }
            assert [call.request_id for call in calls] == [request]
            assert calls[0].thread_id == thread.id
            await rows.aclose()

    asyncio.run(scenario())
