# Workspace modules: responsibility and guarantees

A proposal for the top of every module doc under `src/workspace`, in the shape the workspace
module now uses. The top-level modules have a first draft; their children are left blank.

Each guarantee is stated once, where it's provided. A guarantee that rests on others names
them, like a function calling another, instead of restating them. Terms, the threat model and
HaaS's general guarantees, which rest on the ones here, are in
[`haas-modules.md`](haas-modules.md).

The workspace's guarantees:

- **Nothing before a checkpoint is lost**: once the service says a workspace is checkpointed up
  to a request, no HaaS failure loses that request's answer or anything before it.
- **Restoring is continuing**: to internal services, a workspace restored from a checkpoint
  behaves the same as one that kept running from it.
- **The VM is the guest's boundary**: the guest reaches outside its VM only through the devices
  its capabilities give it and its channels, and the service treats all it gets from them as
  untrusted input. Whatever the guest does wrong is a guest fault.
- **The guest can't stall the service**: the guest can't stop the service from answering a
  request or shutting the workspace down. (Gap today: no deadlines on guest calls.)

> **KPI: tool call overhead.** The time a workspace request takes beyond what the guest spends
> running it, tracked separately for warm calls (the VM is resident) and cold ones (the call
> waits for a boot, restore or wake). We want both to be zero; we should be tracking them.

```text
workspace
├── claim
│   ├── capacity
│   └── guest_tools          runner + files, merged
├── save
├── channel
│   ├── link
│   └── stream               helper
├── qemu
│   ├── builder
│   │   └── workspace_disk
│   ├── process
│   │   ├── command
│   │   ├── cgroup
│   │   ├── qmp
│   │   ├── qga
│   │   ├── guest
│   │   ├── ram
│   │   └── layout           live files
│   ├── checkpoint
│   │   ├── disk
│   │   ├── memory
│   │   ├── migration
│   │   └── layout           checkpointed files
│   ├── image
│   │   └── recipe
│   ├── config               helper
│   └── host                 helper
└── capabilities
    ├── hibernation
    └── network
        ├── policy
        ├── relay
        │   └── sniff
        ├── relay_handle
        ├── socket
        └── tunnel
```

---

## `workspace::claim`

- **Responsibility:** Acquires leases and drives completion of workspace requests.
- **Guarantees:**

> **Note:** today the service loop in `workspace/mod.rs` takes the lease and then hands the
> workspace to `claim`, so `claim` doesn't acquire leases yet. Taking the lease should move into
> `claim` to match its responsibility.

### `workspace::claim::capacity`

- **Responsibility:** Tracks how much capacity the workspace manager has, and how much it can
  give to additional claims.
- **Guarantees:**
- **Non-guarantees:** capacity isn't measured from the machine. It's the totals passed in at
  startup, so it can be higher than the machine's actual capacity, and nothing stops the
  workspaces from being given more resources than the machine has.

### `workspace::claim::guest_tools`

- **Responsibility:** handles general workspace requests.
- **Guarantees:**

> **Note:** this is a connector: the unit between `claim` and what runs the requests (the guest,
> through `qemu`, and the file store). It stays a module, not a capability.

---

## `workspace::save`

- **Responsibility:** Organizes the files within a save.
- **Guarantees:**

---

## `workspace::channel`

- **Responsibility:** gives each VM named message channels between the host and its guest.
- **Guarantees:** **channels are independent**: one channel's messages never reach or hold up
  another's. Each channel's delivery is `link`'s *delivered once, whole and in order*.

### `workspace::channel::link`

- **Responsibility:** keeps one channel's messages reliable across the guest's reconnects.
- **Guarantees:** **delivered once, whole and in order**: across the guest's reconnects and
  checkpoints, and across restores within one lease. A restore under a new lease, as after a
  restart, clears the channel's messages.

### `workspace::channel::stream` (helper)

- **Responsibility:**
- **Guarantees:**

---

## `workspace::qemu`

- **Responsibility:** Provides VMs on QEMU that can be created, saved and restored.
- **Guarantees:**

> **Note:** `process` now manages the QEMU process and talking to it, so this line no longer
> says that.

### `workspace::qemu::builder`

- **Responsibility:** Creates a new VM from an image and a workspace archive.
- **Guarantees:**

#### `workspace::qemu::builder::workspace_disk`

- **Responsibility:** Builds the workspace disk from the workspace archive.
- **Guarantees:**

### `workspace::qemu::process`

- **Responsibility:** Runs the QEMU process, and communicates with it and with its guest.
- **Guarantees:**

#### `workspace::qemu::process::command`

- **Responsibility:** Builds QEMU's command line.
- **Guarantees:**

#### `workspace::qemu::process::cgroup`

- **Responsibility:** Measures the QEMU process's resource usage from the host.
- **Guarantees:**

#### `workspace::qemu::process::qmp`

- **Responsibility:** Sends commands to QEMU over QMP.
- **Guarantees:**

#### `workspace::qemu::process::qga`

- **Responsibility:** Talks to the guest agent: freezes filesystems, and reads and sets the guest's clock.
- **Guarantees:**

#### `workspace::qemu::process::guest`

- **Responsibility:** Runs commands in the guest over the `exec` channel.
- **Guarantees:**

#### `workspace::qemu::process::ram`

- **Responsibility:** Holds the guest's RAM, which QEMU maps from a memfd this process creates.
- **Guarantees:**

#### `workspace::qemu::process::layout`

- **Responsibility:** Names the files a running VM uses: its sockets and logs.
- **Guarantees:**

### `workspace::qemu::checkpoint`

- **Responsibility:** Snapshots a running VM into a save, and restores a VM from one.
- **Guarantees:**

#### `workspace::qemu::checkpoint::disk`

- **Responsibility:** Grows a save's disk chains, and flattens them for a hibernation.
- **Guarantees:**

#### `workspace::qemu::checkpoint::memory`

- **Responsibility:** Saves the guest's RAM into layers, and loads them back on a restore.
- **Guarantees:**

#### `workspace::qemu::checkpoint::migration`

- **Responsibility:** Moves the VM's device state into and out of a save.
- **Guarantees:**

#### `workspace::qemu::checkpoint::layout`

- **Responsibility:** Names the files a save keeps, and removes the ones no save needs.
- **Guarantees:**

### `workspace::qemu::image`

- **Responsibility:** Builds and caches the images VMs boot from.
- **Guarantees:**

#### `workspace::qemu::image::recipe`

- **Responsibility:** Describes what an image is built from, and renders it.
- **Guarantees:**

### `workspace::qemu::config` (helper)

- **Responsibility:** Holds a VM's settings.
- **Guarantees:**

### `workspace::qemu::host` (helper)

- **Responsibility:** Provides shared host helpers: commands, timeouts, `qemu-img` and durable file writes.
- **Guarantees:**

---

## `workspace::capabilities`

- **Responsibility:** organizes what a VM can do into units, and adds capabilities to the VM.
  Each capability owns its devices, its guest programs and its saved state.
- **Abstraction:** correctness by contract. A capability that provides each phase (launch,
  prepare-for-snapshot, resume, close) with that phase's guarantees keeps the workspace's
  guarantees true with it attached, so each phase's doc says what its implementor must
  guarantee.
- **Guarantees:**

### `workspace::capabilities::hibernation`

- **Responsibility:**
- **Guarantees:**

### `workspace::capabilities::network`

- **Responsibility:**
- **Guarantees:**

#### `workspace::capabilities::network::policy`

- **Responsibility:**
- **Guarantees:**

#### `workspace::capabilities::network::relay`

- **Responsibility:**
- **Guarantees:**

##### `workspace::capabilities::network::relay::sniff`

- **Responsibility:**
- **Guarantees:**

#### `workspace::capabilities::network::socket`

- **Responsibility:**
- **Guarantees:**

#### `workspace::capabilities::network::relay_handle`

- **Responsibility:**
- **Guarantees:**

#### `workspace::capabilities::network::tunnel`

- **Responsibility:** carries a client's tunnel from the API to whichever VM runs the workspace
  now.
- **Guarantees:**
