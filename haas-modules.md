# HaaS modules: responsibility and guarantees

The top of the crate. [`harness`](harness-modules.md) and [`workspace`](workspace-modules.md)
have their own files; every other module is listed here, left empty for now.

This follows the shape on `unified-harness`, not main: main is moving toward it, so harnesses
run unmodified in their own microVMs, work is grouped into trees, and OpenCode is gone for now.
Where the two differ, these files describe the branch.

## Definitions

- **Internal services**: everything that is part of HaaS: the API, the database, the file
  store, the harness manager and the workspace service.
- **External services**: everything outside HaaS that a workspace or a harness reaches. Today
  that's the SDK's ports, reached through a workspace's tunnel, model providers, and the
  general internet.
- **Tree**: a root thread and the child threads its harness starts. One harness manager leases
  a tree at a time and runs its harness in one Firecracker microVM; each thread keeps its own
  log.
- **HaaS failure**: a failure on our side, such as a service crash or restart, a machine
  going down, or a bug.
- **User**: whoever calls the API, usually through the SDK. The top-level guarantees are about
  what the user sees.
- **Guest fault**: anything wrong a guest does, in a workspace VM or a harness microVM. It's
  answered as an error to whoever asked, and is never a HaaS failure.

## Threat model

Both kinds of guest are adversarial: the workspace VM's guest, and the harness microVM, which
runs the harness and whatever the model makes it run. Every internal service is trusted.

> **Note:** a guest may use as much of what it's given as it likes, and HaaS doesn't guarantee
> fairness (below). So functionally HaaS must make sure that:
> - nothing a guest does can make it take and hold a lock inside HaaS, so it can't stall
>   other workspaces or trees; and
> - a VM's usage is measured accurately, so a bad guest at most spends its own user's credits.

## Guarantees

Each guarantee is stated once, where it's provided; one that rests on others names them instead
of restating them.

- **Failures are invisible**: if any part of HaaS goes down, what the user sees through the API
  is what they'd have seen if it hadn't, apart from delay. Rests on the workspace's *nothing
  before a checkpoint is lost* and *restoring is continuing*, and on the harness's *recovering is
  continuing* and *only committed things reach the user*.
- **Guests are contained**: a guest can't read anything outside its own VM's work
  (confidentiality), change anything outside it (integrity), or stop HaaS from making progress
  (availability). Rests on the workspace's *the VM is the guest's boundary* and *the guest can't
  stall the service*, on the two requirements in the threat model's note, and on the harness
  microVM's isolation (TODO: write the harness's guarantee for it).

## Non-guarantees

- **Fairness**: when too few resources are provisioned, requests are served best effort, not
  fairly across workspaces or trees.
- **External services**: a restore doesn't undo what a guest did to an external service, and the
  guest may do it again. That includes model calls a cut tree makes again.
- **Delay**: a failure stalls a tree's requests while another holder restores its workspace or
  rebuilds the tree.
- **Tunnel connections**: the relay's connections aren't in a save, so a restore by another
  holder resets the connections the tunnel carried.

## Gaps

- **Rollbacks are visible**: when a workspace isn't checkpointed after every request, a failure
  rolls back answers since the latest checkpoint, and the user sees a `rollback` row in the
  thread log. The fix is the consistency note below: the user only ever gets committed things,
  so there's nothing to roll back in front of them.
- **Time isn't one clock**: the model reads its time from the harness microVM's clock, and the
  workspace guest's clock is set from whichever host restores it, so the two can disagree, and
  either can go backward across hosts. See the time note in
  [`harness-modules.md`](harness-modules.md).

## Notes

> **Move rollbacks to the harness manager.** Consistency is decided in two places today: the
> workspace checkpoints every request under `consistency.workspace`, and the database makes
> model and client requests wait for a checkpoint. `WorkspaceLease::rollback` also rewrites the
> tree's thread logs and clears the root's lease, which is harness data. The workspace should
> only checkpoint when asked and publish its checkpoints and restores; deciding what waits for a
> checkpoint, and cutting trees after a restore, should move to the harness manager. It needs a
> restore generation in the tree lease's fence so no worker writes on top of a cut log.
>
> **Remove rollback rows; only push committed things to the user.** A result is *committed*
> once a checkpoint holds it. The user (the API's streams, and client tool requests, which go to
> the user's code) only ever gets committed things, so a failure never takes back something the
> user saw, and the log needs no `rollback` row. Uncommitted results still flow inside a tree
> (to the model and to workspace tools), since a cut can redo them.
>
> **One consistency policy, replacing `Consistency`.** Drop `model`, `external_tool` and
> `workspace` consistency for one rule: *anything that leaves a tree waits until a checkpoint
> holds everything it depends on.* Leaving a tree means reaching the user. Children are inside
> their tree, so whether starting one waits is a separate, undecided question (see the children
> note in [`harness-modules.md`](harness-modules.md)). Everything else runs ahead and is cut and
> redone after a failure. Checkpointing every request is then just the harness manager asking for
> one on each request, not a workspace flag.

```text
haas
├── api
│   ├── error
│   ├── files
│   ├── responder
│   ├── threads
│   ├── tunnel
│   └── workspaces
├── database
│   ├── devices
│   ├── records
│   ├── signals
│   ├── tree_lease
│   └── workspace_lease
├── file_store
│   └── local
├── project
├── service
├── timing
├── tools
│   ├── client
│   └── workspace
├── harness                  see harness-modules.md
└── workspace                see workspace-modules.md
```

---

## `api`

- **Responsibility:**
- **Guarantees:**

### `api::error`

- **Responsibility:**
- **Guarantees:**

### `api::files`

- **Responsibility:**
- **Guarantees:**

### `api::responder`

- **Responsibility:**
- **Guarantees:**

### `api::threads`

- **Responsibility:**
- **Guarantees:**

### `api::tunnel`

- **Responsibility:**
- **Guarantees:**

### `api::workspaces`

- **Responsibility:**
- **Guarantees:**

## `database`

- **Responsibility:**
- **Guarantees:**

### `database::devices`

- **Responsibility:**
- **Guarantees:**

### `database::records`

- **Responsibility:**
- **Guarantees:**

### `database::signals`

- **Responsibility:**
- **Guarantees:**

### `database::tree_lease`

- **Responsibility:**
- **Guarantees:**

### `database::workspace_lease`

- **Responsibility:**
- **Guarantees:**

## `file_store`

- **Responsibility:**
- **Guarantees:**

### `file_store::local`

- **Responsibility:**
- **Guarantees:**

## `project`

- **Responsibility:**
- **Guarantees:**

## `service`

- **Responsibility:**
- **Guarantees:**

## `timing`

- **Responsibility:**
- **Guarantees:**

## `tools`

- **Responsibility:**
- **Guarantees:**

### `tools::client`

- **Responsibility:**
- **Guarantees:**

### `tools::workspace`

- **Responsibility:**
- **Guarantees:**
