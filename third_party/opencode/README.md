# OpenCode integration

This is the retained foundation for the project rebuild. The previous Python
services, SDK, replay library, and QEMU integration have been removed. Benchmark
data remains under `benchmark/`.

## Commands

```sh
bun run setup          # Build the plugin and patched OpenCode executable
bun run build          # Build only the plugin
bun run typecheck
bun test               # Run the standalone plugin tests against the built bundle
bun run format         # Format retained TypeScript, JSON, and documentation
bun run format --check
python3 third_party/opencode/build.py  # Build only the patched runtime
```

Plugin development uses Bun 1.4.2. The runtime build uses upstream's pinned Bun
1.3.14 compiler through Bun's cache. The runtime build helper requires Python 3
and only its standard library; there is no Python project or `uv` dependency.
Benchmark data is excluded from formatting.

## Files

- `plugin.ts` forwards tool calls, adds session/agent headers to model requests,
  and replaces environment metadata in system prompts.
- `bridge.ts` validates callback responses and replaces the environment block.
- `hooks.ts` describes the additional hook types supplied by our runtime patch.
- `patches/` contains the tool-dispatch patch, including MCP origin metadata.
- `source.json` pins the source commit, patches, and upstream compiler.
- `release.json`, `package.json`, and `bun.lock` record the upstream/SDK versions.
- `scripts/` contains plugin bundling, editor types, type checking, and formatting.
  Root `package.json` commands are shortcuts to these scripts.
- `build.py` fetches, patches, builds, and installs the runtime under `.haas/`.

The plugin expects `HAAS_COORDINATOR_URL` and JSON callback endpoints at
`/internal/tools` and `/internal/metadata`. Those services are no longer included;
these are contracts for the replacement architecture. Session metadata must
contain `haas_session_id`.

The override intercepts built-in, custom, and MCP tool execution. It sends origin,
arguments, and session/message/call IDs to the tool endpoint. A remote result
replaces local execution; a remote error does not fall back to local execution.
MCP origin preserves the registered server name and original tool name. The
plugin does not itself implement an executor or MCP client.

The standalone Bun tests in `third_party/opencode/plugin.test.ts` exercise the
plugin with local HTTP callbacks. They do not start a complete HaaS service.

`.haas/bin`, `.haas/build`, `.haas/types`, and `.haas/upstream` are generated,
ignored OpenCode build artifacts. Upstream build dependencies live under
`.haas/upstream`; no upstream checkout is committed.
