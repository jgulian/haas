"""The OpenHaaS Python SDK: an asyncio client for persistent harness threads on workspace VMs.

`Haas` connects to the API and creates a `Workspace` from a directory, archive or Git source;
each `Thread` on it runs an OpenCode or Codex harness. A `Responder` answers the threads' model
calls, through a `Model` such as `haas.openai.OpenAIModel`, and their client `Tool`s. A thread's
log is a list of `LogRow`s whose events are in `haas.events`. A workspace's `Tunnel` carries
`Stream`s between this machine and its guest. Start at `Haas`.

Ask one question about a local repository and print the answer. It needs `HAAS_URL` and
`OPENAI_API_KEY`:

```python
import asyncio

import haas
from haas.openai import OpenAIModel


async def main() -> None:
    async with haas.Haas() as client:
        result = await client.query(
            "Why does `make test` fail on a clean checkout?",
            source=".",
            model=OpenAIModel("gpt-5", base_url="https://api.openai.com/v1"),
            harness="codex",
        )
    print(result.text)


asyncio.run(main())
```

The other examples in these docs run inside such an `async with`, with
`MODEL = OpenAIModel("gpt-5", base_url="https://api.openai.com/v1")`.
"""

from ._api import Consistency, Gpu, NetworkConfig, Recipe, ResourcesConfig, VmUsage
from ._client import Haas, Thread, Workspace
from ._domains import (
    ALPINE_NETWORK_ALLOW,
    CARGO_NETWORK_ALLOW,
    GO_NETWORK_ALLOW,
    NPM_NETWORK_ALLOW,
    PYTHON_NETWORK_ALLOW,
)
from ._models import (
    ApiUnavailable,
    CommandTime,
    Conflict,
    Git,
    HaasError,
    InvalidRequest,
    LogPage,
    LogRow,
    Model,
    ModelCall,
    NotFound,
    ThreadBusy,
    ToolContext,
    TurnFailed,
    TurnResult,
)
from ._responder import Responder
from ._tools import Tool, tool
from ._tunnel import Stream, Target, Tunnel

__all__ = [
    "ALPINE_NETWORK_ALLOW",
    "CARGO_NETWORK_ALLOW",
    "GO_NETWORK_ALLOW",
    "NPM_NETWORK_ALLOW",
    "PYTHON_NETWORK_ALLOW",
    "ApiUnavailable",
    "CommandTime",
    "Conflict",
    "Consistency",
    "Git",
    "Gpu",
    "Haas",
    "HaasError",
    "InvalidRequest",
    "LogPage",
    "LogRow",
    "Model",
    "ModelCall",
    "NetworkConfig",
    "NotFound",
    "Recipe",
    "ResourcesConfig",
    "Responder",
    "Stream",
    "Target",
    "Thread",
    "ThreadBusy",
    "Tool",
    "ToolContext",
    "Tunnel",
    "TurnFailed",
    "TurnResult",
    "VmUsage",
    "Workspace",
    "tool",
]
