# Harness modules: responsibility and guarantees

The same shape as [`workspace-modules.md`](workspace-modules.md), left mostly empty for now.
Shared terms, the threat model and HaaS's general guarantees are in
[`haas-modules.md`](haas-modules.md). This follows `unified-harness`: a harness runs unmodified
in a Firecracker microVM, implements `Harness` and `Tree` from `contract`, and the harness
manager does the logging, leasing, checkpoint gating, child creation and delivery for it. Codex
is the only harness today; others, including OpenCode again, should only need a new `Harness`.

The harness's guarantees (proposed):

- **Recovering is continuing**: after any failure, a tree and its workspace resume from a pair
  of states they were really in together (a consistent cut), so neither depends on anything the
  other lost. To the harness, the guest and the user, it's as if the time since that cut never
  happened. Rests on the workspace's *nothing before a checkpoint is lost* and *restoring is
  continuing* (gap today: see *recovery rebuilds trees* below).
- **Only committed things reach the user**: nothing reaches the user until a checkpoint holds
  everything it depends on (see the consistency note in
  [`haas-modules.md`](haas-modules.md#notes)).
- **The model's time never goes backward**, and it doesn't move while HaaS holds the
  workspace up in a way it knew about in advance. Rests on the workspace clock below.

Gaps:

- **Recovery rebuilds trees**: today a restore doesn't give a consistent cut. Each tree with a
  thread whose log holds a workspace answer the checkpoint doesn't is cut back to before it, its
  microVM dropped, and the tree rebuilt by replaying its logs. Replay only gives back the same
  harness if the harness is deterministic, and one driving a model isn't, so the harness
  notices: calls in flight are told they were aborted, outputs are made up for them, and the
  model redoes work differently than before (see the coordinated checkpoints note below).
- **Subagents and cuts**: a cut only rewinds one thread. A subagent started from a result no
  checkpoint holds would keep running after its parent is cut back to before that result, from
  a past that didn't happen. Today this can't happen only because every subagent request waits
  for a checkpoint; any policy that drops that wait has to handle it (see the note below).

Notes:

> **Coordinated checkpoints (proposed).** Snapshot the harness microVM together with the
> workspace, so each workspace checkpoint has a matching snapshot of every tree using it. A
> recovery restores both to their latest matching pair: the harness's own memory goes back too,
> so it has nothing to notice, and children come back with their tree. Model calls after the
> cut are redone, but the user never saw them, since only committed things reach the user. The
> harness no longer has to be deterministic, and the log becomes the record of what was
> committed instead of what we replay from. Open questions:
> - **Pairing**: one workspace can serve many trees, so one workspace checkpoint has to pair
>   with a snapshot of each of them.
> - **Cost**: what a microVM snapshot costs, and whether it's cheap enough to take at every
>   workspace checkpoint.
> - **Time**: how the workspace clock behaves when both are restored together.
>
> The other way to get a consistent cut is for the harness to only ever get workspace answers a
> checkpoint already holds (today's `workspace` consistency). Nothing can be orphaned, but it
> costs a checkpoint per request.

> **Subagents as a consistency boundary (undecided).** Today a subagent request always waits for
> a checkpoint, which makes subagents a consistency boundary. That may be right, but we shouldn't
> bake it in just because a subagent is another thread. We can set our own policy, and should
> weigh two options: rolling back subagents along with their parent (cut every thread started
> from cut state, which might not be that hard), or forcing a checkpoint before a subagent is
> created.

> **The workspace clock (proposed).** One clock per workspace, from the database's
> `now()` (we assume one database). The clock is `now() - frozen_total`, and while the
> workspace is frozen it stays where it stopped. Two columns on the workspace row:
> `frozen_since` and `frozen_total`.
> - **Freezing** is derived: the workspace is frozen while it has an active request but isn't
>   resident. Inserting a request into a workspace that isn't resident sets `frozen_since` in
>   the same transaction; a holder that has the VM resident and starts answering adds
>   `now() - frozen_since` to `frozen_total` and clears it. That hides boots, restores and
>   wakes. A checkpoint's pause uses the same two columns: freeze before pausing, unfreeze after
>   resuming.
>   - The time between `frozen_since` being written and the harness actually freezing its own
>     time has to stay small, so the harness should freeze on a signal (the insertion's
>     notification), not by checking the database.
> - **Freezes only go forward.** A freeze is written before what it hides starts, never after,
>   so the clock never goes backward. Adding frozen time afterward (say, the length of a
>   checkpoint that already happened) would move it backward, so it's not allowed.
> - **The guest's clock is set at the VM level**, not read from the database on every request:
>   whenever the VM starts, restores or resumes, the workspace service sets the guest from the
>   workspace clock, close to how it sets it from the host today. It steps the guest forward
>   when it's behind and slews it when it's ahead, so the guest's time never goes backward.
> - **The model's time** is the workspace clock read at each turn, not the guest's clock.
> - **Gaps**: the guest drifts from the clock between the times the VM sets it; a failure isn't
>   frozen, since we only learn of it when the lease expires and a freeze can't be backdated, so
>   to the model it looks like a slow request; and if the database's clock steps back, so does
>   everything.
> - **KPI: clock desync.** How far the guest's clock and the harness microVM's clock are from
>   the workspace clock, measured whenever HaaS can read both (for example at each request).
>   We want it to be zero; we should be tracking it.

```text
harness
├── codex
│   ├── app_server
│   ├── exec_protocol
│   ├── exec_server
│   ├── openai
│   ├── rebuild
│   ├── rollout
│   ├── tree
│   └── vm
├── contract
├── event
├── firecracker
├── manager
│   └── standard
└── relay
    └── model
```

---

## `harness`

- **Responsibility:**
- **Guarantees:** see the top of this file.

### `harness::codex`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::app_server`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::exec_protocol`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::exec_server`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::openai`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::rebuild`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::rollout`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::tree`

- **Responsibility:**
- **Guarantees:**

#### `harness::codex::vm`

- **Responsibility:**
- **Guarantees:**

### `harness::contract`

- **Responsibility:**
- **Guarantees:**

### `harness::event`

- **Responsibility:**
- **Guarantees:**

### `harness::firecracker`

- **Responsibility:**
- **Guarantees:**

### `harness::manager`

- **Responsibility:**
- **Guarantees:**

#### `harness::manager::standard`

- **Responsibility:**
- **Guarantees:**

### `harness::relay`

- **Responsibility:**
- **Guarantees:**

#### `harness::relay::model`

- **Responsibility:**
- **Guarantees:**
