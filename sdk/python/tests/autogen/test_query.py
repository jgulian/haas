import asyncio
import sqlite3
import tarfile

from haas import Haas, ModelCall, TurnResult
from haas.events import Completed


class Silent:
    name = "gpt-5"

    async def respond(self, call: ModelCall) -> list[dict]:
        return []


def log(harness, thread_id, event):
    return harness.write(thread_id, "log", {"event": event, "native": None})


async def only_thread(server):
    """Waits for the one thread the query creates and returns its ID."""
    while True:
        with sqlite3.connect(server.database) as connection:
            rows = connection.execute("SELECT id FROM threads").fetchall()
        if rows:
            [(thread_id,)] = rows
            return thread_id
        await asyncio.sleep(0.05)


async def sent_message(haas, thread_id):
    thread = haas.thread(thread_id)
    while True:
        page = await thread.read(limit=1000)
        for row in page.rows:
            if row.type == "response" and row.data["type"] == "user_message":
                return row.data
        await asyncio.sleep(0.05)


def test_query_runs_one_turn_on_a_workspace_of_the_directory_then_deletes_it(
    server, harness, tmp_path
):
    source = tmp_path / "repo"
    (source / "sub").mkdir(parents=True)
    (source / "a.txt").write_text("a")
    (source / "sub" / "b.txt").write_text("b")

    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            query = asyncio.create_task(
                haas.query(
                    "What is here?",
                    source=source,
                    model=Silent(),
                    system_prompt="Be brief.",
                )
            )
            thread_id = await only_thread(server)
            message = await sent_message(haas, thread_id)
            assert "What is here?" in str(message)

            [archive] = (server.store / "archives").iterdir()
            with tarfile.open(archive) as tarball:
                names = sorted(m.name for m in tarball.getmembers() if m.isfile())
            assert names == ["a.txt", "sub/b.txt"]

            for event in [
                {"type": "turn_started"},
                {
                    "type": "content",
                    "message_id": "m",
                    "part_id": "p",
                    "kind": "text",
                    "text": "Two files.",
                },
                {"type": "turn_finished", "outcome": {"type": "completed"}},
            ]:
                log(harness, thread_id, event)
            assert await query == TurnResult(
                text="Two files.", outcome=Completed(type="completed")
            )

        with sqlite3.connect(server.database) as connection:
            [(state,)] = connection.execute("SELECT state FROM workspaces").fetchall()
        assert state == "dead"

    asyncio.run(scenario())
