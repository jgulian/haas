# Workspace modules: responsibility and guarantees

A proposal for the top of every module doc under `src/workspace`, in the shape the workspace
module now uses. The top-level modules have a first draft; their children are left blank.

The workspace's guarantees:

- **Honest checkpoints**: if the service says a workspace is checkpointed up to a request, it is.
- **Invisible restarts**: stopping and starting the service makes no difference on either end.
- **Invisible machine failures**: the guest and the harness are unaware a machine went down.
- **Guest can't block**: the guest can't stop progress toward an answer or a final shutdown.
- **Guest can't break HaaS**: nothing the guest does causes an infrastructure failure.

```text
workspace
├── claim
│   ├── capacity
│   └── guest_tools          runner + files, merged
├── save
├── tunnel                   placement to revisit
├── channel
│   ├── link
│   └── stream               helper
├── qemu
│   ├── builder
│   ├── machine
│   ├── checkpoint
│   │   └── migration
│   ├── memory
│   ├── disk
│   │   ├── chain
│   │   ├── qemu_img         helper
│   │   └── workspace
│   ├── process
│   │   ├── command
│   │   └── cgroup
│   ├── control
│   │   ├── guest
│   │   ├── guest_agent
│   │   └── qmp
│   ├── image
│   │   └── recipe
│   ├── layout               helper
│   ├── config               helper
│   └── host                 helper (takes vm::fs)
└── capabilities
    ├── hibernation
    └── network
        ├── policy
        ├── relay
        │   └── sniff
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

## `workspace::tunnel` (placement to revisit)

- **Responsibility:** carries a client's tunnel from the API to whichever VM runs the workspace
  now.
- **Guarantees:**

---

## `workspace::channel`

- **Responsibility:** gives each VM named message channels between the host and its guest.
- **Guarantees:** messages are delivered once, whole and in order. This rests on `link`.

### `workspace::channel::link`

- **Responsibility:** keeps one channel's messages reliable across the guest's reconnects.
- **Guarantees:** within one VM's life, messages are delivered once, whole and in order.
  Restores aren't covered yet; that's the restart-safety gap.

### `workspace::channel::stream` (helper)

- **Responsibility:**
- **Guarantees:**

---

## `workspace::qemu`

- **Responsibility:** manages the interactions with the QEMU process: starting it, controlling
  it through QMP and the guest agent, and stopping it.
- **Guarantees:**

### `workspace::qemu::builder`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::machine`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::checkpoint`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::checkpoint::migration`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::memory`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::disk`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::disk::chain`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::disk::qemu_img` (helper)

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::disk::workspace`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::process`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::process::command`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::process::cgroup`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::control`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::control::guest`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::control::guest_agent`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::control::qmp`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::image`

- **Responsibility:**
- **Guarantees:**

#### `workspace::qemu::image::recipe`

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::layout` (helper)

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::config` (helper)

- **Responsibility:**
- **Guarantees:**

### `workspace::qemu::host` (helper)

- **Responsibility:**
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

#### `workspace::capabilities::network::tunnel`

- **Responsibility:**
- **Guarantees:**
