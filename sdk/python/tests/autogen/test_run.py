import asyncio
from contextlib import suppress

import pytest
from haas import Haas, ThreadBusy, TurnFailed, TurnResult
from haas.events import Completed, Interrupted
from support.common import content, finished, new_thread, started
from support.poll import eventually


async def user_messages(thread):
    page = await thread.read(limit=1000)
    return [
        row.event_id
        for row in page.rows
        if row.type == "response" and row.data["type"] == "user_message"
    ]


async def next_message(thread, seen=()):
    """Waits for a user message not in `seen` and returns its event ID."""

    async def new():
        return next(
            (
                event_id
                for event_id in await user_messages(thread)
                if event_id not in seen
            ),
            None,
        )

    return await eventually(new, "a new user message")


def scenario_with_thread(server, scenario):
    async def run():
        async with Haas(server.url, poll_interval=0.05) as haas:
            _, thread = await new_thread(haas)
            await scenario(thread)

    asyncio.run(run())


def test_run_returns_the_last_text_of_the_turn_its_message_starts(server, harness):
    async def scenario(thread):
        run = asyncio.create_task(thread.run("Fix it"))
        await next_message(thread)
        for event in [
            started(),
            content("Looking"),
            content("Thinking", kind="reasoning"),
            content("Done."),
            finished(),
        ]:
            harness.log(thread.id, event)

        assert await run == TurnResult(
            text="Done.", outcome=Completed(type="completed")
        )

    scenario_with_thread(server, scenario)


def test_an_interrupted_turn_returns_and_a_failed_turn_raises(server, harness):
    async def scenario(thread):
        run = asyncio.create_task(thread.run("Stop soon"))
        await next_message(thread)
        harness.log(thread.id, started())
        harness.log(thread.id, finished("interrupted", reason=None))
        assert await run == TurnResult(
            text=None, outcome=Interrupted(type="interrupted", reason=None)
        )

        run = asyncio.create_task(thread.run("Try again"))
        first = (await user_messages(thread))[0]
        await next_message(thread, seen={first})
        harness.log(thread.id, started())
        harness.log(thread.id, finished("failed", message="The model stopped"))
        with pytest.raises(TurnFailed, match="The model stopped"):
            await run

    scenario_with_thread(server, scenario)


def test_run_on_a_busy_thread_raises_and_sends_nothing(server, harness):
    async def scenario(thread):
        harness.log(thread.id, started())

        with pytest.raises(ThreadBusy):
            await thread.run("Hi")
        assert await user_messages(thread) == []

    scenario_with_thread(server, scenario)


def test_text_a_rollback_deletes_is_not_the_answer(server, harness):
    async def scenario(thread):
        run = asyncio.create_task(thread.run("Fix it"))
        await next_message(thread)
        harness.log(thread.id, started())
        draft = harness.log(thread.id, content("Draft"))
        harness.rollback(thread.id, draft)
        harness.log(thread.id, finished())

        assert (await run).text is None

    scenario_with_thread(server, scenario)


def test_a_rolled_back_message_is_sent_again_once_the_reopened_turn_ends(
    server, harness
):
    async def scenario(thread):
        harness.log(thread.id, started())
        earlier_end = harness.log(thread.id, finished())
        run = asyncio.create_task(thread.run("Fix it"))
        await next_message(thread)

        # The earlier turn's end and the message are rolled back, so that turn runs again.
        harness.rollback(thread.id, earlier_end)
        await asyncio.sleep(1)
        assert await user_messages(thread) == []

        harness.log(thread.id, finished())
        resent = await next_message(thread)
        harness.log(thread.id, started())
        harness.log(thread.id, content("Fixed."))
        harness.log(thread.id, finished())

        assert (await run).text == "Fixed."
        assert await user_messages(thread) == [resent]

    scenario_with_thread(server, scenario)


def test_a_rerun_with_the_same_key_waits_on_the_first_runs_turn(server, harness):
    async def scenario(thread):
        first = asyncio.create_task(thread.run("Hi", idempotency_key="greet"))
        message = await next_message(thread)
        first.cancel()
        with suppress(asyncio.CancelledError):
            await first

        harness.log(thread.id, started())
        rerun = asyncio.create_task(thread.run("Hi", idempotency_key="greet"))
        harness.log(thread.id, content("Hello"))
        harness.log(thread.id, finished())

        assert (await rerun).text == "Hello"
        assert await user_messages(thread) == [message]

    scenario_with_thread(server, scenario)
