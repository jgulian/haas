"""Exact VM interactions for SDK tests; recorded commands never execute."""


def exec_step(command, *, output="", stdin=b"", exit_code=0, stderr=""):
    return {
        "request": {"type": "exec", "command": command, "stdin": list(stdin)},
        "result": {
            "type": "output",
            "stdout": output,
            "stderr": stderr,
            "exit_code": exit_code,
        },
    }


def read_input():
    return exec_step(
        "cd '/workspace' && sh -c 'cat input.txt'", output="Hello from workspace\n"
    )


def round_trip(token):
    command = f"printf '%s' '{token}' > session-state.txt; printf '%s' 'stored-{token}'"
    quoted = "'" + command.replace("'", "'\\''") + "'"
    return [
        exec_step(f"cd '/workspace' && sh -c {quoted}", output=f"stored-{token}"),
        exec_step("cd '/workspace' && sh -c 'cat session-state.txt'", output=token),
    ]


def workspace_scenario(archive, tools):
    setup = [
        exec_step("command -v git", output="/usr/bin/git\n"),
        exec_step(
            'doas -n mkdir -p /workspace /workspace-input && doas -n chown "$(id -u):$(id -g)" /workspace /workspace-input'
        ),
        {
            "request": {
                "type": "upload",
                "destination": "/workspace-input/workspace.tar.gz",
                "content": list(archive.read_bytes()),
            },
            "result": {"type": "uploaded"},
        },
        exec_step("tar -xzf /workspace-input/workspace.tar.gz -C /workspace"),
    ]
    metadata = exec_step(
        "LC_ALL=C git -C /workspace rev-parse --show-toplevel",
        exit_code=128,
        stderr="fatal: not a git repository",
    )
    # Each workspace follows its selected token's sequence. The other sequences
    # stay untouched; sharing a VM would make the identical reads ambiguous.
    sequences = tools if isinstance(tools, dict) else {"tools": tools}
    metadata_reads = 2 * max((len(steps) for steps in sequences.values()), default=0)
    return {
        "version": 1,
        "platform": "linux",
        "sequences": [
            {"name": "setup", "steps": setup},
            *[{"name": name, "steps": steps} for name, steps in sequences.items()],
            # Each turn has a model tool request followed by its text response.
            {"name": "metadata", "steps": [metadata] * metadata_reads},
        ],
    }
