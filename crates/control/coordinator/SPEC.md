# Coordinator Spec

## Signals

### Going IN to `coordinator`
- **API (`CoordinatorClient`):**
  - `create_session()`
  - `freeze_session(session)`
  - `checkpoint_session(session, frozen)`
  - `unfreeze_session(session)`
  - `restore_session(session, checkpoint)`
  - `add_instance(session, vm)`
  - `reconfigure_instances(session, instances: [instance; N], reconfigure: FnOnce([CapabilitiesConfig; N]) -> [CapabilitiesConfig; N])`
  - `delete_instance(session, instance)`
- **Worker lifecycle:**
  - `register_worker(pool, file_store, WorkerConfig)`
- **Instance -> Coordinator (`InstanceHandle` + command replies):**
  - `request_checkpoint(frozen, fault)`
  - `send(CapabilityMessage)` (to the tunnel to the instance it's to)
  - `checkpoint_tunnels(checkpoint_root, file_store)` (before the reply to `PauseAndSave`)
  - `barrier_reached(barrier, kind: BarrierKind)` (reply after `Start` or `PauseAndSave`)
  - `barrier_failed(reason)` (reply after `Start` or `PauseAndSave`)

### Coming OUT of `coordinator`
- **Coordinator -> Instance (`InstanceCommand`):** (`lease` is the instance and its lease's fence, so a
  command names one run of the instance)
  - `Start { lease, config, checkpoint_root, handle, barrier }`
  - `Run { lease, checkpoint }` (`checkpoint` is the checkpoint the session runs on from, or
    `None` if it has none; the instance tells its capabilities about it through
    `Capability::checkpoint_complete` before it runs)
  - `PauseAndSave { lease, checkpoint_root, barrier }`
  - `Stop { lease }`
- **Coordinator -> Instance (`InstanceHandle::receive`):**
  - Incoming `CapabilityMessage` (from the tunnels to the session's other instances)

Everything else — Postgres `NOTIFY`s, lease expiry/renewal timers, barriers, and worker-to-worker QUIC tunnels — stays internal to `coordinator`.

## State Machines

### Session

```mermaid
stateDiagram-v2
    [*] --> Frozen: create
    Unfrozen --> Frozen: freeze
    Frozen --> Unfrozen: unfreeze
    Unfrozen --> Faulted: fault
```

- **Freeze:** `freeze_session` moves a session to `Frozen`; `checkpoint` also moves it to `Frozen` if `freeze` is set.
- **Unfreeze:** only `unfreeze` can unfreeze a session, and only if it has not faulted.
- **Faulted:** represented as `Frozen` with an error.
- **Restore:** does not change frozen status. Restoring over an `Unfrozen` session is rejected.

### Instance

```mermaid
stateDiagram-v2
    [*] --> Paused
    Paused --> Running: run
    Running --> Paused: pause
```

### Machine

```mermaid
stateDiagram-v2
    [*] --> Shutdown
    Shutdown --> Booted: boot
    Booted --> Shutdown: shutdown
```

### Lease

```mermaid
stateDiagram-v2
    state "Leased (worker, fence)" as Leased

    [*] --> Unleased
    Unleased --> Leased: take
    Leased --> Unleased: end / freeze / expire / revoke
```

### Checkpoint

```mermaid
stateDiagram-v2
    [*] --> Taking
    Taking --> Committed
    Taking --> Abandoned
    Committed --> [*]: deleted, once internal and unused
    Abandoned --> [*]: deleted
```

- **User or internal:** a checkpoint is the user's when the user asked for it through `checkpoint_session`, and internal when only the session's instances asked for it through `request_checkpoint`. Requests that join one `Taking` checkpoint make it the user's if any of them was the user's.
- **Deleted:** each commit and restore tells every worker that a checkpoint may no longer be used, and the workers delete every `Abandoned` checkpoint and every internal `Committed` checkpoint no session runs on from: its files, then its row. A checkpoint whose files can't all be deleted keeps its row, and the next commit or restore deletes it. A user checkpoint is never deleted.
- **Runs on from:** a session runs on from one `Committed` checkpoint, the last one it committed or was restored to. A `Committed` checkpoint holds the instances its session had when it committed, and its files are its own, so any session can be restored to it.

## Action Table

### External Actions

| Event | Precondition | Failed precondition | State change | Outgoing commands / effects | Notes |
| --- | --- | --- | --- | --- | --- |
| `create_session()` | X | X | Create session | X | Created session is always Frozen. |
| `freeze_session(session)` | Session is Unfrozen | API request fails | Session becomes Frozen | Revoke leases | Freezing an active session freezes at the previous checkpoint; if the user wants a new checkpoint, call `checkpoint` with `frozen = true`. |
| `checkpoint_session(session, frozen)` | Session is Unfrozen and its start barrier is complete (the only barrier that may be active is a `Taking` checkpoint's), or Frozen with a checkpoint it runs on from | API request fails | Unfrozen: bump barrier and mark checkpoint `Taking` (recording `frozen` on the checkpoint; if already `Taking`, overwrite `frozen`). Frozen: the checkpoint the session runs on from becomes the user's, and is the one returned | Unfrozen: tell leases to checkpoint | Always waits on the barrier so concurrent checkpoint requests coalesce cleanly. **Draft:** a request while instances are still starting is rejected instead of killing the starting instances. |
| `unfreeze_session(session)` | Session is Frozen (not Faulted) | API request fails | Session becomes Unfrozen | Instance available (coordinators take leases and send `Start`) | |
| `restore_session(session, checkpoint)` | Session is Frozen (not Faulted); checkpoint is a `Committed` user checkpoint | API request fails | Session's instances become the checkpoint's, and the session runs on from the checkpoint | X | Instances added to the session since the checkpoint are dropped. **Draft:** restore never clears a fault, so restoring a Faulted session is rejected. Recovering a Faulted session is a later feature. |
| `add_instance(session, vm)` | Session is Frozen | API request fails | Add instance to session, with the session's next instance ID | X | The instance starts with no capabilities; `reconfigure_instances` gives it them. An instance's ID is unique only within its session, so outside it the instance is named by both. |
| `reconfigure_instances(session, instances, reconfigure)` | Instances are distinct; their session is Frozen both when the capabilities are read and when the new ones are stored, and the stored configurations are still the ones `reconfigure` was given | API request fails | Instances' capabilities become what `reconfigure` returns, all together or not at all | X | The VM configurations never change. No transaction is open while `reconfigure` runs. `reconfigure` must be idempotent. |
| `delete_instance(session, instance)` | Session is Frozen | API request fails | Delete instance from session | X | |
| `register_worker(config)` | Address is not used by another worker | Panic | Add worker to workers table | Spawn the worker's lease renewal task (see `renew_lease`) | |
| `request_checkpoint(frozen, fault)` | Instance holds an active lease; session's start barrier is complete | No active lease: relinquish instance. Start barrier incomplete: the request is dropped (**Draft, open:** the instance gets no reply, so its guest may wait forever) | Mark a checkpoint requested in the database; if one is already requested / in progress, overwrite `frozen` | Send checkpoint signal | `fault` is only set if it is a fault. |
| `send(CapabilityMessage)` | The session has the target instance | The message is dropped | X | Send message over peer tunnel to target's `receive` | A lease's tunnels are opened when it's taken, from the checkpoint the session runs on from if it has one. The lease isn't checked, since a tunnel only joins leases of one start. |
| `checkpoint_tunnels(checkpoint_root, file_store)` | Every other instance of the session does it too | Fault: `barrier_failed` | X | Put the instance's ends of its tunnels in the file store | Waits for the other end's mark on each tunnel, so a message on its way is in one end's save. |
| `barrier_reached(barrier, kind)` | Instance holds an active lease and requested barrier number and kind match the active barrier | Relinquish instance | Bump barrier reached count; if final reached, mark barrier complete (commit checkpoint if checkpoint barrier; mark session `Frozen` if frozen) | If barrier is complete: if frozen, stop/end leases; otherwise send `Run` to each lease holder with `checkpoint`: the checkpoint just committed, or for a `Start` barrier the checkpoint the session runs on from, which the instances started from (`None` if the session has none) | `kind` identifies the completed command, `Start` or `PauseAndSave`. `barrier` is the number the command carried; a lease holder's reply always names the session's current barrier (debug assert), since only one barrier is alive at a time. A frozen checkpoint has no `Run`; its capabilities hear about it from the first `Run` after the session is unfrozen, whose `Start` barrier names it. |
| `barrier_failed(reason)` (reply after `Start` or `PauseAndSave`) | Instance holds an active lease | Relinquish instance | Abandon the `Taking` checkpoint if there is one; barrier becomes inactive; session becomes Faulted (`Frozen` with `reason`) | Revoke every lease of the session (`Stop`) | Lets an instance that cannot start or cannot save say so, so a fault never waits on the faulted instance reaching the barrier. The session freezes at its previous committed checkpoint. |

### Internal / Environment Actions

| Event | Precondition | Failed precondition | State change | Outgoing commands / effects | Notes |
| --- | --- | --- | --- | --- | --- |
| `take_lease` | | | | | |
| `renew_lease` | Current lease is active | Relinquish instance | Lease remains taken (expiry extended to 5 minutes from now) | X | **Draft:** a task spawned by `register_worker` renews every lease the worker holds once a minute. |
| `lease_expired` | | | | | |

## Guarantees

### Safety
- At most one active lease per instance.
- At most one active barrier per session at a time.
- No `restore` on an `Unfrozen` session.
- Deleting a checkpoint never breaks another checkpoint or a running session: each checkpoint holds its own copy of every file it needs, and a running instance reads only the checkpoint its session runs on from, which is never deleted.
- The user never gets or uses an internal checkpoint: `checkpoint_session` gives only user checkpoints, and `restore_session` takes only them.
- A `restore` changes no checkpoint, so a `Committed` checkpoint stays restorable.
- A checkpoint only commits once all live instances have saved and exchanged tunnel marks.
- Old or revoked leases never share a tunnel with new leases.
- A command never reaches a lease taken after what it's about: each notification to the workers carries its session's barrier, and is only for the leases taken at that barrier or an earlier one.

### Liveness (Forward Progress)
- Every `Taking` checkpoint eventually becomes `Committed` or `Abandoned`.
- Losing a lease on an `Unfrozen` session never deadlocks at a barrier (it eventually recovers to `Running` or moves to `Faulted`).
- Stopped or expired leases always finish cleanup.
