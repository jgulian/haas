# Codex's exec-server API

Codex runs a thread's commands and file operations in an *environment*, which it reaches through
an exec-server. HaaS's exec-server (`../exec_server.rs`) is the only environment Codex is given, so
this is the whole interface between Codex and the workspace.

This reference comes from Codex's own documentation on `main`, not from Codex 0.163, which HaaS
runs, so a field may differ:

- [exec-server README](https://raw.githubusercontent.com/openai/codex/main/codex-rs/exec-server/README.md)
- [protocol crate](https://raw.githubusercontent.com/openai/codex/main/codex-rs/exec-server-protocol/src/protocol.rs),
  which is the authority where the README leaves fields out
- `codex-rs/exec-server/src/local_process.rs` and `rpc.rs`, for how Codex's own server behaves

## Transport

- One JSON-RPC message per WebSocket message, without the `jsonrpc` field.
- Codex connects to the URL in `CODEX_HOME/environments.toml`. Direct WebSocket listeners can
  require `Authorization: Bearer <token>`.
- Codex's own server runs requests one at a time unless it's started with
  `--concurrent-requests <count>`.
- When the connection closes, Codex's own server kills the connection's processes.
- There is no protocol version. Optional features are named in `environmentInfo.capabilities`,
  and Codex only uses a capability-gated method when its flag is set.

## Session

The client sends `initialize`, waits for its answer, sends `initialized`, then makes any other call.

| Method | Kind | Params | Result | HaaS today |
| --- | --- | --- | --- | --- |
| `initialize` | request | `clientName`, `resumeSessionId?` | `sessionId`, `environmentInfo` | Answered, without `environmentInfo` |
| `initialized` | notification, Codex → server | ignored | — | Ignored |
| `environment/info` | request | none | `environmentInfo` | Not supported |
| `environment/status` | request | none | `{status: "ready"}`, a liveness check | Not supported |
| `environmentConfig/read` | request, needs `environmentConfigRead` | `cwd`, `configPaths`, `requirementsPaths` (TOML key paths) | `userHomeDir?`, `codexHomeDir`, `hostname?`, `config` and `requirements` layer stacks | Not supported |

`environmentInfo` holds:

- `shell` (`{name, path}`), `executorVersion` (`"0.0.0"` when unknown), `providerId?`
- `cwd?`, `userHomeDir?`, `platformOs?`, `prependPathDirs`, `temporaryDirectories?`, `tempDir?`
- `capabilities`, whose flags are `networkProxyLaunch`, `credentialMasking`,
  `capabilityDiscoverySandbox`, `capabilityDiscoveryV2`, `environmentConfigRead`,
  `httpHeaderEnvVars`, `sandboxedFileStreaming`, `fileWriteStreaming`, `shellSnapshotV2`,
  `windowsMxc`, `linuxRootWritePreservesDevices` and
  `linuxApprovedRootWritePreservesRestrictions`

## Processes

| Method | Kind | Params | Result | HaaS today |
| --- | --- | --- | --- | --- |
| `process/start` | request | see below | `processId`, `sandboxType?` | Runs the command to completion as one workspace `shell` request |
| `process/read` | request | `processId`, `afterSeq?`, `maxBytes?`, `waitMs?` | see below | Not supported |
| `process/write` | request | `processId`, `chunk` (base64), `writeId` | `status`: `accepted`, `unknownProcess`, `stdinClosed` or `starting` | Answers `stdinClosed` or `unknownProcess` |
| `process/signal` | request | `processId`, `signal`, whose only value is `interrupt` | `{}` | Not supported |
| `process/terminate` | request | `processId` | `running` | Refused while the command runs |
| `process/output` | notification, server → Codex | `processId`, `seq`, `stream` (`stdout`, `stderr` or `pty`), `chunk` (base64) | — | Sent once, with all of the output, after the command exits |
| `process/exited` | notification, server → Codex | `processId`, `seq`, `exitCode`, `sandboxDenied?` | — | Sent |
| `process/closed` | notification, server → Codex | `processId`, `seq` | — | Sent |

### `process/start`

- `processId`: chosen by Codex, unique on the connection. A reused one is refused with `-32600`.
- `argv`: non-empty, or it's refused with `-32602`.
- `cwd`: a `file:` URI.
- `env`: a map. `envPolicy?` (`inherit`, `ignoreDefaultExcludes`, `exclude`, `set`, `includeOnly`)
  says how it combines with the environment's own.
- `tty`: run in a PTY. `pipeStdin?`: keep standard input writable without a PTY.
- `arg0?`.
- `metadata?`: `{threadId?, toolCallId?}`, the model's call the process runs for. HaaS logs it as
  the request's `native`.
- Also optional: `shellSnapshot?`, `sandbox?`, `enforceManagedNetwork?`, `managedNetwork?`,
  `networkProxy?`.

It returns as soon as the process starts. The process's output arrives later, as `process/output`
or through `process/read`.

### `process/read`

Reading pulls output instead of waiting for it to be pushed.

- It returns the chunks after `afterSeq`, each as `{seq, stream, chunk}`. Without `afterSeq` it
  returns everything Codex's server still keeps.
- `maxBytes` caps the bytes returned, except that the first chunk always comes back.
- Its result is `chunks`, `nextSeq`, `exited`, `exitCode`, `closed`, `failure` (a message, or null)
  and `sandboxDenied`.
- It long-polls. It returns as soon as there's a new chunk, the process has closed, or it has
  exited after the last `seq` the caller saw, or once `waitMs` has passed. Without `waitMs`, it
  returns at once.

### Output, exit and close

- A process's `process/output`, `process/exited` and `process/closed` share one `seq` counter. Exit
  comes before close, and close only comes once the process has exited and its output has ended.
- Codex's own server keeps up to 1 MiB and 50,000 chunks of a process's output, dropping the oldest
  first.
- It forgets a process about 30 seconds after the process exits.

### `process/write`

- It's refused for an unknown process, and answers `stdinClosed` for a process started without a
  PTY or `pipeStdin`.
- `writeId` must be non-empty. A `writeId` that was already accepted is accepted again without
  writing twice; Codex's own server remembers the last 4096 per process.

### `process/signal` and `process/terminate`

- `process/signal` interrupts a running process. It does nothing for a process that has exited, is
  still starting, or is unknown.
- `process/terminate` asks a running process to stop and returns without waiting.
  - `running` is true if the process was running or still starting.
  - It's false if the process had exited or is unknown.
  - The process's exit arrives later, as `process/exited` or through `process/read`.
- Which OS signals these send is decided in Codex's `codex-utils-pty` and isn't part of the API.

## Files

Every path is a `file:` URI; a plain path is refused. Every method also takes an optional
`sandbox`, which runs it under Codex's sandbox.

| Method | Params | Result | HaaS today |
| --- | --- | --- | --- |
| `fs/readFile` | `path`, `followSymlinks?` | `dataBase64` | Answered |
| `fs/writeFile` | `path`, `dataBase64`, `followSymlinks?` | `{}` | Answered |
| `fs/getMetadata` | `path`, `followSymlinks?` | `isDirectory`, `isFile`, `isSymlink`, `size`, `createdAtMs`, `modifiedAtMs` | Answered |
| `fs/readDirectory` | `path` | `entries`, each `{fileName, isDirectory, isFile}` | Answered |
| `fs/createDirectory` | `path`, `recursive?`, `followSymlinks?` | `{}` | Answered |
| `fs/remove` | `path`, `recursive?`, `force?`, `followSymlinks?` | `{}` | Answered |
| `fs/copy` | `sourcePath`, `destinationPath`, `recursive` | `{}` | Answered |
| `fs/canonicalize` | `path` | `path` | Answered |
| `fs/walk` | `path`, `options` | a walk's outcome | Not supported |
| `fs/open` | `handleId`, `path`, `mode?`: `read` (the default) or `replace` (create or truncate, needs `fileWriteStreaming`) | `handleId` | Not supported |
| `fs/readBlock` | `handleId`, `offset`, `len` | `chunk` (base64), `eof` | Not supported |
| `fs/writeBlock` | `handleId`, `offset`, `chunk` (base64, non-empty, at most 1 MiB) | `{}`, once every byte is written | Not supported |
| `fs/close` | `handleId` | `{}` | Not supported |

## HTTP

Requests that Codex wants made from the environment's network, such as MCP over HTTP and OAuth
discovery.

| Method | Kind | Params | Result | HaaS today |
| --- | --- | --- | --- | --- |
| `http/request` | request | `method`, `url`, `headers` (each `{name, value, valueEnvVar?}`), `bodyBase64?`, `timeoutMs?`, `redirectPolicy?` (`follow` or `stop`), `requestId`, `streamResponse?` | `status`, `headers`, `bodyBase64` | Not supported |
| `http/request/bodyDelta` | notification, server → Codex | `requestId`, `seq` (from 1), `deltaBase64` (at most 1 MiB), `done`, `error?` | — | Not supported |

- `requestId` must stay unique on the connection until its last body delta.
- With `streamResponse`, the request returns once the headers arrive, with an empty
  `bodyBase64`, and the body follows as `http/request/bodyDelta` notifications.
- `error` is only set on the final delta.

## Plugins and skills

| Method | Params | Result | HaaS today |
| --- | --- | --- | --- |
| `capabilities/discoverV2`, needs `capabilityDiscoveryV2` | `cwd`, `sandbox?` | `plugins`, `skills`, `warnings` | Not supported |
| `capabilityRoots/discoverV1` | `roots`, each `{id, path, sandbox?}` | `roots`, in the same order, each with its `plugin?`, `skills`, `namespaceManifests`, `warnings` and `error?` | Not supported |

A root that fails to load fails alone, without discarding the others.

## Managed network

Only used for a process started with `networkProxy`.

| Method | Kind | Params | Result | HaaS today |
| --- | --- | --- | --- | --- |
| `network/policyRequest` | request, server → Codex | `processId`, `request` (`{protocol, host, port}`) | `decision`: `allow`, `deny` with a `reason`, or `ask` with a `reason` | Not supported |
| `network/policyDecision` | notification, server → Codex | `processId`, `timestamp`, `scope`, `decision`, `source`, `reason`, `protocol`, `host`, `port`, `method?`, `client?`, `policyOverride` | — | Not supported |

`protocol` is `http`, `https_connect`, `socks5_tcp` or `socks5_udp`. `network/policyDecision` is an
audit event, sent on a best-effort basis.

## Errors

| Code | Meaning |
| --- | --- |
| `-32600` | Invalid request |
| `-32601` | Method not found |
| `-32602` | Invalid params |
| `-32603` | Internal error |
| `-32004` | Not found; Codex reads it as a missing file |
| `-32010` | Session already attached |

When `params` is missing, it's read as `null`.

## Not covered by Codex's docs

- Which OS signals `process/signal` and `process/terminate` send.
- The fields of `fs/walk`'s options and outcome, and of `sandbox`.
- What sets `failure` on a remote process's read.
- Whether Codex 0.163 calls `process/read` against a remote exec-server, or only reads the pushed
  `process/output` notifications.
