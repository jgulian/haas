import asyncio

import psycopg
from haas import Haas, ModelCall, TurnResult
from haas.events import Completed
from support.common import archive_files, content, finished, started
from support.poll import eventually


class Silent:
    name = "gpt-5"

    async def respond(self, call: ModelCall) -> list[dict]:
        return []


async def only_thread(server):
    """Waits for the one thread the query creates and returns its ID."""

    async def threads():
        with psycopg.connect(server.database) as connection:
            return connection.execute("SELECT id FROM threads").fetchall() or None

    [(thread_id,)] = await eventually(threads, "the query's thread")
    return thread_id


async def sent_message(haas, thread_id):
    thread = haas.thread(thread_id)

    async def message():
        page = await thread.read(limit=1000)
        return next(
            (
                row.data
                for row in page.rows
                if row.type == "response" and row.data["type"] == "user_message"
            ),
            None,
        )

    return await eventually(message, "the query's message")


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
            assert message == {
                "type": "user_message",
                "text": "What is here?",
                "idempotency_key": message["idempotency_key"],
            }
            with psycopg.connect(server.database) as connection:
                [(prompt,)] = connection.execute(
                    "SELECT system_prompt FROM threads"
                ).fetchall()
            assert prompt == "Be brief."

            [archive] = (server.store / "archives").iterdir()
            assert archive_files(archive) == ["a.txt", "sub/b.txt"]

            for event in [
                started(),
                content("Two files.", part_id="p"),
                finished(),
            ]:
                harness.log(thread_id, event)
            assert await query == TurnResult(
                text="Two files.", outcome=Completed(type="completed")
            )

        with psycopg.connect(server.database) as connection:
            [(state,)] = connection.execute("SELECT state FROM workspaces").fetchall()
        assert state == "dead"

    asyncio.run(scenario())
