# Harness Spec

How a capability that runs a session's agent uses the harness library: when it reads the session's
user messages, when it boots and shuts down its VM, and when the agent's history reaches the
database. The Codex app server capability (`crates/harness/codex`) is the one that does.

## Terms

- **Agent capability:** the capability that runs the agent. It holds the library's `Turns` and
  `History`, and makes their effects.
- **Request:** a `UserMessage` (`Steer` or `Interrupt`) the API recorded for the session in
  `send_message_requests`.
- **Cursor:** the last request read, which `Turns` holds.
- **History end and length:** the last of the agent's history entries in the database, or none
  before the first, and how many there are, which `History` holds. New entries go after the end.
- **Commit the history:** mark the entries from the history end a completed checkpoint saved back
  to the first, those not committed yet, as committed with that checkpoint's ID, and make that end
  the session's. The API reads the session's history back from its end. An entry is a JSON value
  with its `checkpoint`, whether it is `committed`, and its `item` in the Open Responses item
  format.

`Turns` and `History` are plain data, saved with the agent capability. Everything below happens in
its hooks, and a save comes only between hooks.

## The User Message Reader

`UserMessageReader` is a task that reads the first request after the cursor from the database and
passes it to the agent capability as a capability message, one at a time. It does nothing else. It
reads only while `Turns::reading_after` gives a cursor, which is in `Shutdown` and `Running`. A
request passed on while none is read is ignored and passed on again later, and one passed on twice,
as after a restore, is read once.

## State Machine

```mermaid
stateDiagram-v2
    [*] --> Shutdown
    Shutdown --> Booting: steer
    Booting --> Running: agent ready
    Running --> ShuttingDown: turn ended
    ShuttingDown --> Shutdown: checkpoint complete, VM off
```

- **Shutdown:** the VM is off and no turn is running.
- **Booting:** a checkpoint with a boot was requested for a steer, and the agent is not ready yet.
- **Running:** the VM is on and the agent is in a turn.
- **ShuttingDown:** the turn ended, and no completed checkpoint holds the VM shut down yet.

`Turns` makes one checkpoint request at a time, since `Machine::run` forwards only the first
request of a run: a request is outstanding until the next checkpoint completes.

## Action Table

| State | Event | State change | Effects | Notes |
| --- | --- | --- | --- | --- |
| `Shutdown` | Read `Steer` | Move the cursor, become `Booting` with the steer | Request a checkpoint with `Boot`, tell the workspace `Started` | The checkpoint that boots the VM is also the one that records the cursor. |
| `Shutdown` | Read `Interrupt` | Move the cursor | X | There is no turn to end. |
| `Shutdown` | Agent ready | X | X | Something else booted the VM, as a test does. |
| `Shutdown` | Checkpoint complete | X | X | |
| `Booting` | Any request | X | X | Not read. It waits in the database. |
| `Booting` | Checkpoint complete | X | If the VM is off, request a checkpoint with `Boot` again | The request is gone after a restore, or was dropped by the machine. |
| `Booting` | Agent ready | Become `Running` | Give the agent the steer | |
| `Running` | Read `Steer` | Move the cursor | Give the agent the steer, then request a checkpoint unless one is outstanding | The steer joins the running turn. An outstanding checkpoint records it too. |
| `Running` | Read `Interrupt` | Move the cursor | Give the agent the interrupt | The state changes only when the turn ends. |
| `Running` | Checkpoint complete | X | X | |
| `Running` | Turn ended | Become `ShuttingDown` | Request a checkpoint with `Shutdown` and tell the workspace `Ended`, now or once the outstanding checkpoint completes | Same path for a turn that finished and a turn that was interrupted. |
| `ShuttingDown` | Any request | X | X | Not read. It waits in the database. |
| `ShuttingDown` | Checkpoint complete | Become `Shutdown` if the VM is off | If the VM is on, request a checkpoint with `Shutdown`, telling the workspace `Ended` if that is the first request | Any completed checkpoint comes here, so only one that holds the VM shut down ends the shutdown. |

The workspace is the exec server on another instance, which boots and shuts down its own VM with
these messages.

## History

- **When a checkpoint starts** (`CapabilityEvent::CheckpointPreStateChange`), while the VM is on,
  the agent capability reads the agent's history from the agent and adds what is new after the
  history end, not committed. The checkpoint waits for this, so it saves the new end. During a
  turn, that is what the agent has finished so far.
- **When a checkpoint completes** (`CapabilityEvent::CheckpointComplete`), whichever capability
  asked for it, it commits the history.

## Guarantees

### Safety
- The database's history never marks committed an entry that is not in a committed checkpoint.
- No request is read while the VM is booting or shutting down.
- A boot is never requested while a shutdown is outstanding, and the other way round.
- A request is given to the agent at most once after any one checkpoint, because the cursor is
  saved with the agent, and a read is one event with its effects.
- From the first completed checkpoint after a restore, the session's history is the restored
  checkpoint's, whichever session took it.

### Liveness
- Every steer read in `Shutdown` leads to a boot.
- Every turn that ends leads to a shutdown and a committed history.

## Restore

History entries form a tree that is never trimmed: each entry follows its parent, and each session
has an end, the last entry of its history. A checkpoint's save names its history end, so a restore,
into the checkpoint's session or another, needs nothing else: the first completed checkpoint after
it names the restored checkpoint, and its commit makes the saved end the session's. The entries
only later checkpoints hold stay in the tree, for any session restored to one of them. So do the
entries of a checkpoint that was started and never committed.

## Open Questions

1. **Which state change a checkpoint applied.** A capability cannot see whether its request was
   applied, still waits in the machine's queue, or was dropped (the machine discards a run's later
   requests, and the instance drops a forwarded one when a pause wins). `Turns` is told the VM's
   state when a checkpoint completes instead, and requests again a boot or shutdown the checkpoint
   did not make. If the first request was still waiting, the next run forwards it and discards the
   second, unless that run is paused before it takes the second too: then the second is applied a
   checkpoint later, after the state moved on.
2. **A frozen checkpoint's history.** A capability hears of a completed checkpoint at its next
   `Run`. A frozen checkpoint has no next `Run`, so its history is not committed until the session
   is unfrozen. Likewise, a restored session shows its old history, or none, until it is unfrozen.
3. **Requests after a restore.** Every request after the restored cursor is read again, including
   one a later checkpoint of the session already answered. That is right for a lost lease. For a
   restore, they could be skipped, using the `checkpoint` column `send_message_requests` already
   has.
