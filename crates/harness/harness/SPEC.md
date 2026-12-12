# Harness Spec

How the harness capability runs an agent's turns: when it reads the session's user messages, when
it boots and shuts down the VM, and when the agent's history reaches the database.

## Terms

- **Request:** a `UserMessage` (`Steer` or `Interrupt`) the API recorded for the session in
  `send_message_requests`.
- **Cursor:** the last request the harness has read. It is part of the harness's saved state.
- **History count:** how many of the agent's history entries (the steers it was given and what it
  did, as the agent's `TurnEnded` reports them) the harness has added to the database. It is part
  of the harness's saved state.
- **History end:** the last of the agent's history entries in the database, or none before the
  first. The harness adds its next entries after it. It is part of the harness's saved state.
- **Commit the history:** mark the entries from the history end a completed checkpoint saved back
  to the first, those not committed yet, as committed with that checkpoint's ID, and make that end
  the session's. The API reads the session's history back from its end. An entry is a JSON value
  with its `checkpoint`, whether it is `committed`, and its `item` in the Open Responses item
  format.

## Signals

### Going IN to the harness
- **API -> harness (through the database):**
  - The next request after the cursor. The harness reads one only in `Shutdown` and `Running`.
    Its request reader passes the first request after the cursor to the harness as a capability
    message, one at a time, so a read is an event like the others. A request passed on while the
    harness reads none is ignored and passed on again once it reads, and one passed on twice, as
    after a restore, is read once.
- **Agent capability -> harness (`AgentEvent`):**
  - `Ready` (the agent can take a steer after a boot)
  - `TurnEnded` (the agent has no turn running, on its own or after an interrupt), with all of the
    agent's history entries
- **Machine -> harness:**
  - `checkpoint_complete(checkpoint)`: the coordinator committed checkpoint `checkpoint`, which
    holds the harness's save. The VM is as `checkpoint` holds it, and its drive is offline exactly
    while it is shut down, so the harness sees whether `checkpoint` shut it down.

### Coming OUT of the harness
- **Harness -> machine (`Control`):**
  - `request_checkpoint(frozen = false, VmStateChange::{None, Boot, Shutdown})`
- **Harness -> agent capability:**
  - A `UserMessage` (`Steer` or `Interrupt`)
- **Harness -> turn listeners (`TurnEvent`):**
  - `Started` when it requests the checkpoint with `Boot`, and `Ended` when it requests the one
    with `Shutdown`. The listeners are the capabilities named in the harness's configuration, on
    any instance of the session; a Codex harness's is the workspace's exec server, which boots
    and shuts down its own VM with them.
- **Harness -> database:**
  - The agent's new history entries when its turn ends, not committed yet
  - The committed history

## State Machine

```mermaid
stateDiagram-v2
    [*] --> Shutdown
    Shutdown --> Booting: steer
    Booting --> Running: agent ready
    Running --> ShuttingDown: turn ended
    ShuttingDown --> Shutdown: checkpoint complete, VM off
```

- **Shutdown:** the VM is off and no turn is running. Roughly "turn ended".
- **Booting:** a checkpoint with a boot was requested for a steer, and the agent is not ready yet.
- **Running:** the VM is on and the agent is in a turn. Roughly "within a turn".
- **ShuttingDown:** the turn ended, and no completed checkpoint holds the VM shut down yet.

The state, the cursor, the history count, the history end and whether a checkpoint request is
outstanding are saved together as one value.

Every row of the action table is atomic: the harness handles one event at a time under mutual
exclusion, and a save sees the value only between events.

The harness makes one checkpoint request at a time, since `Machine::run` forwards only the first
request of a run: a request is outstanding until the next checkpoint completes.

## Action Table

| State | Event | State change | Effects | Notes |
| --- | --- | --- | --- | --- |
| `Shutdown` | Read `Steer` | Move the cursor, become `Booting` with the steer | Request a checkpoint with `Boot`, tell the turn listeners `Started` | The checkpoint that boots the VM is also the one that records the cursor. |
| `Shutdown` | Read `Interrupt` | Move the cursor | X | There is no turn to end. |
| `Shutdown` | `Ready` | X | X | Something other than the harness booted the VM, as a test does. |
| `Shutdown` | `checkpoint_complete` | X | Commit the history | |
| `Booting` | Any request | X | X | Not read. It waits in the database. |
| `Booting` | `checkpoint_complete` | X | Commit the history. If the VM is off, request a checkpoint with `Boot` again | The request is gone after a restore, or was dropped by the machine. |
| `Booting` | `Ready` | Become `Running` | Give the agent the steer | |
| `Running` | Read `Steer` | Move the cursor | Give the agent the steer, then request a checkpoint unless one is outstanding | The steer joins the running turn. An outstanding checkpoint records it too. |
| `Running` | Read `Interrupt` | Move the cursor | Give the agent the interrupt | The state changes only when the agent answers with `TurnEnded`. |
| `Running` | `checkpoint_complete` | X | Commit the history | Any completed checkpoint does this, not only the one the harness asked for. |
| `Running` | `TurnEnded` | Set the history count to the agent's, become `ShuttingDown` | Add the entries past the old count to the database after the history end, not committed, and move the history end, and the session's, to the last of them. Request a checkpoint with `Shutdown` and tell the turn listeners `Ended`, now or once the outstanding checkpoint completes | Same path for a turn that finished and a turn that was interrupted. |
| `ShuttingDown` | Any request | X | X | Not read. It waits in the database. |
| `ShuttingDown` | `checkpoint_complete` | Become `Shutdown` if the VM is off | Commit the history. If the VM is on, request a checkpoint with `Shutdown`, telling the turn listeners `Ended` if that is the first request | Any completed checkpoint comes here, so only one that holds the VM shut down ends the shutdown. |

## Guarantees

### Safety
- The database's history never marks committed an entry that is not in a committed checkpoint.
  Entries are committed only on `checkpoint_complete`, up to the history end that checkpoint
  saved.
- No request is read while the VM is booting or shutting down.
- A boot is never requested while a shutdown is outstanding, and the other way round.
- A request is given to the agent at most once after any one checkpoint, because the cursor is
  saved in the same value as the state, and a read is one event with its effects.
- From the first `checkpoint_complete` after a restore, the session's history is the restored
  checkpoint's, whichever session took it.

### Liveness
- Every steer read in `Shutdown` leads to a boot.
- Every `TurnEnded` leads to a shutdown and a committed history.

## Restore

History entries form a tree that is never trimmed: each entry follows its parent, and each session
has an end, the last entry of its history. A checkpoint's save names its history end, so a restore,
into the checkpoint's session or another, needs nothing else: the first `checkpoint_complete` after
it names the restored checkpoint, and its commit makes the saved end the session's. The entries
only later checkpoints hold stay in the tree, for any session restored to one of them.

## Scope

This spec covers the harness only. The agent capability's side of `Ready`, `TurnEnded` and the
user messages is handled separately.

## Open Questions

1. **Which state change a checkpoint applied.** A capability cannot see whether its request was
   applied, still waits in the machine's queue, or was dropped (the machine discards a run's later
   requests, and the instance drops a forwarded one when a pause wins). The harness reads the VM's
   state at `checkpoint_complete` instead, and requests again a boot or shutdown the checkpoint did
   not make. If the first request was still waiting, the next run forwards it and discards the
   second, unless that run is paused before it takes the second too: then the second is applied a
   checkpoint later, after the state moved on.
2. **A frozen checkpoint's history.** A capability hears `checkpoint_complete` at its next `Run`. A
   frozen checkpoint has no next `Run`, so its history is not committed until the session is
   unfrozen. Likewise, a restored session shows its old history, or none, until it is unfrozen.
3. **Requests after a restore.** Every request after the restored cursor is read again, including
   one a later checkpoint of the session already answered. That is right for a lost lease. For a
   restore, they could be skipped, using the `checkpoint` column `send_message_requests` already
   has.
