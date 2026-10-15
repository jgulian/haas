-- One schema for SQLite and Postgres. `{identity}` is the dialect's auto-assigned
-- primary key column; everything else is portable. Times are milliseconds since the
-- Unix epoch, and JSON is stored as text.

CREATE TABLE IF NOT EXISTS workspaces (
    id {identity},
    state TEXT NOT NULL CHECK (state IN ('requested', 'ready', 'dead', 'deleted')),
    artifact_pointer TEXT,
    -- A shell script the workspace service runs once, after the archive is in place.
    setup TEXT,
    -- The VM's size and the names its guest may connect to, as JSON `vm::DeviceConfig`.
    device_config TEXT NOT NULL,
    -- What the VM is built from, as JSON `vm::qemu::Recipe`; NULL for the workspace service's
    -- default. The service builds the image this recipe names under the current code.
    image TEXT,
    checkpoint_pointer TEXT,
    -- The last sequence index whose request the checkpoint holds the effects of, together
    -- with the file writes answered offline after its save, which its restore replays.
    -- Answers after it are speculative.
    checkpoint_through BIGINT NOT NULL DEFAULT 0,
    -- because sqlx's Any driver can't read SQLite's BOOLEAN.
    model_consistency BIGINT NOT NULL CHECK (model_consistency IN (0, 1)),
    external_tool_consistency BIGINT NOT NULL CHECK (external_tool_consistency IN (0, 1)),
    workspace_consistency BIGINT NOT NULL CHECK (workspace_consistency IN (0, 1)),
    next_sequence_index BIGINT NOT NULL DEFAULT 1,
    -- What the workspace's VM has used on the host as of its newest answer or save, as JSON
    -- `vm::Usage`; zero until the VM first runs.
    vm_usage TEXT NOT NULL,
    -- Identifies one create call, so a retry finds the workspace it already made.
    idempotency_key TEXT UNIQUE,
    -- The API connection that answers this workspace's model and client requests. Each
    -- new subscriber overwrites it.
    responder TEXT,
    lease_expiration BIGINT,
    lease_owner TEXT,
    -- Increases on every claim; every leased write checks it.
    lease_token BIGINT NOT NULL DEFAULT 0,
    -- Where the lease's holder listens for the API to carry the workspace's tunnel. Only
    -- meaningful while the lease is held.
    -- TODO: this is bad and should not be a field. it should be coupled with something else
    -- maybe placed into device config
    tunnel_address TEXT
);

CREATE TABLE IF NOT EXISTS threads (
    id {identity},
    parent_thread_id BIGINT REFERENCES threads (id),
    workspace_id BIGINT NOT NULL REFERENCES workspaces (id),
    harness TEXT NOT NULL CHECK (harness IN ('opencode', 'codex')),
    state TEXT NOT NULL CHECK (state IN ('alive', 'dead')),
    system_prompt TEXT,
    available_tools TEXT NOT NULL,
    -- `ThreadMetadata` as JSON: the model, name, agent and reasoning effort it was created with,
    -- and where a forked child's copy of its parent's log ends.
    metadata TEXT NOT NULL,
    next_event_id BIGINT NOT NULL DEFAULT 1,
    idempotency_key TEXT,
    lease_expiration BIGINT,
    lease_owner TEXT,
    lease_token BIGINT NOT NULL DEFAULT 0,
    UNIQUE (workspace_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS thread_log (
    thread_id BIGINT NOT NULL REFERENCES threads (id),
    event_id BIGINT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('request', 'response', 'log', 'rollback')),
    target TEXT CHECK (target IN ('model', 'workspace', 'client', 'thread')),
    responds_to BIGINT,
    event_data TEXT NOT NULL,
    issuer TEXT NOT NULL DEFAULT 'harness' CHECK (issuer IN ('harness', 'client')),
    PRIMARY KEY (thread_id, event_id),
    UNIQUE (thread_id, responds_to),
    FOREIGN KEY (thread_id, responds_to) REFERENCES thread_log (thread_id, event_id) ON DELETE CASCADE,
    CHECK ((type = 'request') = (target IS NOT NULL)),
    CHECK (responds_to IS NULL OR type = 'response')
);

CREATE TABLE IF NOT EXISTS workspace_events (
    workspace_id BIGINT NOT NULL REFERENCES workspaces (id),
    sequence_index BIGINT NOT NULL,
    thread_id BIGINT NOT NULL,
    request_event_id BIGINT NOT NULL,
    metadata TEXT,
    PRIMARY KEY (workspace_id, sequence_index),
    UNIQUE (thread_id, request_event_id),
    FOREIGN KEY (thread_id, request_event_id) REFERENCES thread_log (thread_id, event_id) ON DELETE CASCADE
);
