import asyncio
from contextlib import suppress

import pytest
from haas import Haas, ThreadBusy, TurnFailed, TurnResult
from haas.events import Completed, Interrupted


def log(harness, thread, event):
    return harness.write(thread.id, "log", {"event": event, "native": None})


def started():
    return {"type": "turn_started"}


def finished(outcome="completed", **fields):
    return {"type": "turn_finished", "outcome": {"type": outcome, **fields}}


def content(text, kind="text"):
    return {
        "type": "content",
        "message_id": "m",
        "part_id": text,
        "kind": kind,
        "text": text,
    }


async def user_messages(thread):
    page = await thread.read(limit=1000)
    return [
        row.event_id
        for row in page.rows
        if row.type == "response" and row.data["type"] == "user_message"
    ]


async def next_message(thread, seen=()):
    """Waits for a user message not in `seen` and returns its event ID."""
    while True:
        for event_id in await user_messages(thread):
            if event_id not in seen:
                return event_id
        await asyncio.sleep(0.05)


def scenario_with_thread(server, scenario):
    async def run():
        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace = await haas.create_workspace()
            thread = await workspace.create_thread(model="gpt-5")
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
            log(harness, thread, event)

        assert await run == TurnResult(
            text="Done.", outcome=Completed(type="completed")
        )

    scenario_with_thread(server, scenario)


def test_an_interrupted_turn_returns_and_a_failed_turn_raises(server, harness):
    async def scenario(thread):
        run = asyncio.create_task(thread.run("Stop soon"))
        await next_message(thread)
        log(harness, thread, started())
        log(harness, thread, finished("interrupted", reason=None))
        assert await run == TurnResult(
            text=None, outcome=Interrupted(type="interrupted", reason=None)
        )

        run = asyncio.create_task(thread.run("Try again"))
        first = (await user_messages(thread))[0]
        await next_message(thread, seen={first})
        log(harness, thread, started())
        log(harness, thread, finished("failed", message="The model stopped"))
        with pytest.raises(TurnFailed, match="The model stopped"):
            await run

    scenario_with_thread(server, scenario)


def test_run_on_a_busy_thread_raises_and_sends_nothing(server, harness):
    async def scenario(thread):
        log(harness, thread, started())

        with pytest.raises(ThreadBusy):
            await thread.run("Hi")
        assert await user_messages(thread) == []

    scenario_with_thread(server, scenario)


def test_text_a_rollback_deletes_is_not_the_answer(server, harness):
    async def scenario(thread):
        run = asyncio.create_task(thread.run("Fix it"))
        await next_message(thread)
        log(harness, thread, started())
        draft = log(harness, thread, content("Draft"))
        harness.rollback(thread.id, draft)
        log(harness, thread, finished())

        assert (await run).text is None

    scenario_with_thread(server, scenario)


def test_a_rolled_back_message_is_sent_again_once_the_reopened_turn_ends(
    server, harness
):
    async def scenario(thread):
        log(harness, thread, started())
        earlier_end = log(harness, thread, finished())
        run = asyncio.create_task(thread.run("Fix it"))
        await next_message(thread)

        # The earlier turn's end and the message are rolled back, so that turn runs again.
        harness.rollback(thread.id, earlier_end)
        await asyncio.sleep(1)
        assert await user_messages(thread) == []

        log(harness, thread, finished())
        resent = await next_message(thread)
        log(harness, thread, started())
        log(harness, thread, content("Fixed."))
        log(harness, thread, finished())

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

        log(harness, thread, started())
        rerun = asyncio.create_task(thread.run("Hi", idempotency_key="greet"))
        log(harness, thread, content("Hello"))
        log(harness, thread, finished())

        assert (await rerun).text == "Hello"
        assert await user_messages(thread) == [message]

    scenario_with_thread(server, scenario)
