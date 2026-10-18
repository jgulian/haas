import asyncio
import json

import pytest
from haas import Consistency, Haas, ModelCall, NetworkConfig, VmUsage
from haas.replay import (
    ClientAnswer,
    Command,
    CommandDrift,
    GitService,
    Input,
    Manifest,
    ModelResponse,
    Package,
    ThreadSpec,
    WorkspaceSpec,
)
from haas.replay._replayer import Playback, matching_child, unanswered

USAGE = VmUsage(
    cpu_ms=1, cpu_stall_ms=0, io_stall_ms=0, memory_peak_bytes=1, memory_stall_ms=0
)


def spec(id, parent=None, prompt=None):
    return ThreadSpec(
        id=id,
        parent=parent,
        prompt=prompt,
        harness="codex",
        model="m",
        harness_options={"name": f"t{id}"},
        tools=[{"name": "check_usage", "parameters": {"type": "object"}}],
    )


def stream(text):
    return [{"type": "response.output_text.delta", "delta": text}]


def response(package, text, calls=(), started_s=0.0):
    return ModelResponse(
        kind="model",
        events=package.put(json.dumps(stream(text)).encode()),
        started_s=started_s,
        generation_s=0.0,
        calls=list(calls),
    )


def command(package, call_id, order):
    return Command(
        kind="command",
        call_id=call_id,
        order=order,
        request={"tool": "shell", "native": call_id},
        result=package.put(b'{"command": {"exit_code": 0, "output": "ok"}}'),
        step_ms=5,
    )


def manifest(threads):
    return Manifest(
        format=1,
        source={"run": "test"},
        workspace=WorkspaceSpec(
            archive="workspace.tar.gz",
            setup="true",
            image=None,
            resources=None,
            network=NetworkConfig(routes=["10.0.0.5:9418"]),
            consistency=Consistency(),
        ),
        threads=threads,
        services={
            "10.0.0.5:9418": GitService(kind="git", name="r.git", bundle="r.bundle")
        },
        vm_usage=USAGE,
    )


def call(thread_id, input=()):
    return ModelCall(
        workspace_id=1, thread_id=thread_id, request_id=0, body={"input": list(input)}
    )


def output(call_id):
    return {"type": "function_call_output", "call_id": call_id, "output": "ok"}


def said(text):
    return {"role": "user", "content": [{"type": "input_text", "text": text}]}


def test_a_package_round_trips_its_manifest_events_and_blobs(tmp_path):
    package = Package.create(tmp_path / "p")
    events = {
        1: [
            Input(kind="input", text="go", after=0),
            response(package, "hi", ["c1"]),
            command(package, "c1", 1),
            ClientAnswer(kind="client", name="check_usage", output="{}"),
        ]
    }
    written = manifest([spec(1)])
    package.write(written, events)

    read = Package(tmp_path / "p")
    assert read.manifest() == written
    assert read.events(1) == events[1]
    assert json.loads(read.get(events[1][1].events)) == stream("hi")
    assert package.put(b"same") == package.put(b"same")


def test_unanswered_lists_the_calls_a_request_carries_no_output_for():
    body = {
        "input": [
            said("x"),
            output("a"),
            {"type": "custom_tool_call_output", "call_id": "b"},
        ]
    }

    assert unanswered(body, ["a", "b", "c"]) == ["c"]


def test_a_subagent_is_matched_by_its_spawn_prompt():
    children = [spec(2, 1, "first prompt"), spec(3, 1, "second prompt")]

    assert matching_child({"input": [said("second prompt")]}, children) == children[1]
    assert matching_child({"input": [said("other")]}, children) is None


@pytest.mark.parametrize(
    ("replayed", "verdict"),
    [
        (None, "not_run"),
        ({"command": {"exit_code": 0, "output": "ok"}}, "same"),
        ({"command": {"exit_code": 0, "output": "changed"}}, "same_exit"),
        ({"command": {"exit_code": 1, "output": "ok"}}, "different"),
    ],
)
def test_a_command_result_is_compared_by_exit_code_then_output(replayed, verdict):
    recorded = {"command": {"exit_code": 0, "output": "ok"}}

    assert CommandDrift.verdict_of(recorded, replayed) == verdict


def test_a_file_read_is_compared_by_size_not_its_store_key():
    recorded = {"file": {"key": "files/a", "size": 3}}

    assert (
        CommandDrift.verdict_of(recorded, {"file": {"key": "files/b", "size": 3}})
        == "same"
    )


def test_a_response_waits_until_every_earlier_command_has_been_sent(tmp_path):
    package = Package.create(tmp_path / "p")
    package.write(
        manifest([spec(1), spec(2, 1, "child")]),
        {
            1: [
                response(package, "r0"),
                response(package, "r1", ["late"]),
                command(package, "late", 2),
            ],
            2: [
                response(package, "c0", ["early"]),
                command(package, "early", 1),
                response(package, "c1"),
            ],
        },
    )
    playback = Playback(
        Haas("http://127.0.0.1:1"),
        package,
        package.manifest(),
        paced=False,
        strict=False,
        cut_s=None,
    )
    playback.threads[10] = 1

    async def scenario():
        assert await playback.respond(call(10)) == stream("r0")
        root = asyncio.create_task(playback.respond(call(10)))
        # Shows the root's response isn't sent while the child's earlier command is unsent.
        await asyncio.sleep(0.05)
        assert not root.done()

        assert await playback.respond(call(20, [said("child")])) == stream("c0")
        assert await asyncio.wait_for(root, 1) == stream("r1")

    asyncio.run(scenario())
    assert playback.threads == {10: 1, 20: 2}


def test_a_thread_past_the_cut_gets_its_turn_ending_response_and_ends_the_replay(
    tmp_path,
):
    package = Package.create(tmp_path / "p")
    package.write(
        manifest([spec(1)]),
        {
            1: [
                response(package, "r0", ["a"]),
                response(package, "r1", started_s=5.0),
                response(package, "r2", ["b"], started_s=20.0),
                command(package, "b", 1),
            ]
        },
    )
    playback = Playback(
        Haas("http://127.0.0.1:1"),
        package,
        package.manifest(),
        paced=False,
        strict=False,
        cut_s=10.0,
    )
    playback.threads[10] = 1

    async def scenario():
        assert await playback.respond(call(10)) == stream("r0")
        assert await playback.respond(call(10, [output("a")])) == stream("r1")
        assert not playback.finished.is_set()

        assert await playback.respond(call(10)) == stream("r1")
        assert playback.finished.is_set()

    asyncio.run(scenario())
    report = playback.report({}, USAGE, 1.0)
    assert [(t.recorded_responses, t.replayed_responses) for t in report.threads] == [
        (2, 2)
    ]
    assert report.commands == []
