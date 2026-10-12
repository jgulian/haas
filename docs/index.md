# OpenHaaS

OpenHaaS runs coding-agent harnesses, OpenCode and Codex, as persistent threads on workspace VMs
that hibernate and restore between turns. Your program answers the threads' model and tool calls
through the SDK.

## Quickstart

```python
--8<-- "docs/examples/quickstart.py"
```

## Where to go next

- [Examples](examples.md): runnable scripts for tools, files, setup, resuming and usage.
- [Python SDK](python/index.md): the reference for the `haas` package.
- [HTTP API](/api/): the routes and websocket the SDK is built on, for other languages.
- [Architecture](/haas/): how the service works, from its units and database to the life of a
  turn.
