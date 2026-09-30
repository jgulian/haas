-- One schema for SQLite and Postgres. `{identity}` is the dialect's auto-assigned
-- primary key column; everything else is portable. Times are milliseconds since the
-- Unix epoch, and JSON is stored as text.

CREATE TABLE IF NOT EXISTS workspaces (
    id {identity},
    state TEXT NOT NULL CHECK (state IN ('requested', 'ready', 'dead')),
    requestor TEXT NOT NULL,
    artifact_pointer TEXT,
    checkpoint_pointer TEXT,
    -- Which kinds of delivered results are never revoked; see `Consistency`. Flags are 0 or 1,
    -- because sqlx's Any driver can't read SQLite's BOOLEAN.
    model_consistency BIGINT NOT NULL CHECK (model_consistency IN (0, 1)),
    external_tool_consistency BIGINT NOT NULL CHECK (external_tool_consistency IN (0, 1)),
    workspace_consistency BIGINT NOT NULL CHECK (workspace_consistency IN (0, 1)),
    -- Only increases, so revoked work never shares a sequence index with new work.
    next_sequence_index BIGINT NOT NULL DEFAULT 1,
    lease_expiration BIGINT,
    lease_owner TEXT,
    -- Increases on every claim; every leased write checks it.
    lease_token BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS threads (
    id {identity},
    parent_thread_id BIGINT REFERENCES threads (id),
    workspace_id BIGINT NOT NULL REFERENCES workspaces (id),
    harness TEXT NOT NULL CHECK (harness IN ('opencode', 'codex')),
    state TEXT NOT NULL CHECK (state IN ('alive', 'dead')),
    system_prompt TEXT,
    available_tools TEXT NOT NULL,
    requestor TEXT NOT NULL,
    -- Only increases, so a revoked event ID is never given to a new event.
    next_event_id BIGINT NOT NULL DEFAULT 1,
    lease_expiration BIGINT,
    lease_owner TEXT,
    lease_token BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS thread_log (
    thread_id BIGINT NOT NULL REFERENCES threads (id),
    event_id BIGINT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('request', 'response', 'log')),
    target TEXT CHECK (target IN ('model', 'workspace', 'client', 'mcp', 'thread')),
    responds_to BIGINT,
    event_data TEXT NOT NULL,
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
