# Haas

Haas (Harness as a Service) runs a coding agent and its workspace in VMs, usually one each, so you can checkpoint both together and resume the session or fork it into a new one.

## Getting started

You need Python 3.11+ and the URL of a running Haas API. Install the [Python SDK](sdk/python) from the repository root.

```sh
python -m pip install ./sdk/python
```

Set `HAAS_URL` to your service's API URL. To run the full example, also set the [model variables](#run-a-task-with-codex) before starting Python.

```python
import os
from haas import Client

client = Client(os.environ["HAAS_URL"])
session = client.create_session()
print(session)
```

## Usage

### Add a workspace and an agent

New sessions start frozen. Each VM requires a positive `disk_gib`, the number of GiB to add to its base disk.

```python
resources = {"cpus": 1, "memory_mib": 1024, "disk_gib": 1}
workspace = client.add_instance(session, {"Qemu": {"resources": resources}})
agent = client.add_instance(session, {"Firecracker": {"resources": resources}})
```

VMs have no internet access by default. Before the session first starts, name the hosts each VM can reach over HTTP and HTTPS:

```python
client.configure_allowed_hosts(session, workspace, ["dl-cdn.alpinelinux.org"])
```

The workspace is optional. Without one, pass `None` as the `workspace` below, and the agent's commands run in its own VM. They can then also call your model and MCP servers.

### Run a task with Codex

Use a model that supports tool calls. The SDK sends the model configuration, including the token, to Haas. Your provider may charge for requests.

| Variable | Value |
| --- | --- |
| `MODEL_URL` | Full Responses API endpoint reachable from the worker, such as `https://model.example/v1/responses`. Codex calls it with its own requests, so it must accept streaming requests and `namespace` tools. |
| `MODEL_API_KEY` | Bearer token for that endpoint, without the `Bearer` prefix |
| `MODEL_NAME` | Model ID |
| `MODEL_CONTEXT_WINDOW` | Context window in tokens |

```python
client.configure_codex_harness(session, agent, workspace, {
    "model": os.environ["MODEL_NAME"],
    "context_window": int(os.environ["MODEL_CONTEXT_WINDOW"]),
    "mcp_servers": {},
    "model_request_handler": {
        "remote": {
            "url": os.environ["MODEL_URL"],
            "credentials": os.environ["MODEL_API_KEY"],
        }
    },
})
client.unfreeze(session)
client.send_message(session, "Write hello to a file, then read it back")
```

### Inspect the result

`send_message` returns before the turn finishes. History includes the command, its output, and the agent's reply. Look for `hello` in the command output.

```python
from pprint import pp

pp(client.history(session))
```

### Fork a session

Wait until the reply appears with `'committed': True`. Freezing discards work since the last committed checkpoint. On a frozen session, `checkpoint` returns that checkpoint immediately.

```python
client.freeze(session)
checkpoint = client.checkpoint(session)
fork = client.create_session()
client.restore(fork, checkpoint)
client.unfreeze(fork)
```

Once the fork starts, `pp(client.history(fork))` shows the same turn under a new session ID. The fork inherits the workspace, including the file. The original stays frozen until you call `client.unfreeze(session)`. Use `client.freeze(fork)` when finished.

## Administration

### Self-host Haas

Use an x86-64 Linux host with Docker Engine, Docker Compose, access to `/dev/kvm` and `/dev/net/tun`, and internet access for the build and first Codex download.

```sh
docker compose up --build -d
```

The local API URL is `http://127.0.0.1:8080`. Haas has no built-in authentication. Restrict access to trusted clients. `docker compose down` preserves sessions, checkpoints, and tunnel keys. Adding `-v` deletes them.

Compose uses the bundled images by default. To select other image directories on the workers, configure the API with these flags or environment variables. The API records the chosen image when it adds each instance.

| API flag | Environment variable |
| --- | --- |
| `--qemu-image` | `HAAS_QEMU_IMAGE` |
| `--firecracker-image` | `HAAS_FIRECRACKER_IMAGE` |

```text
Python SDK → HTTP API → Postgres ← Worker → Checkpoint files
                                    ├── Firecracker VM (Agent VM or Workspace VM)
                                    └── QEMU VM (Agent VM or Workspace VM)
```

[MIT license](LICENSE)
