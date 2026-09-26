CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('live', 'swapped')),
    current_slot INTEGER CHECK (current_slot IN (1, 2)),
    generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
    through INTEGER NOT NULL DEFAULT 0 CHECK (through >= 0),
    last_tool_number INTEGER NOT NULL DEFAULT 0 CHECK (last_tool_number >= 0),
    CHECK ((current_slot IS NULL) = (generation = 0)),
    CHECK (state = 'live' OR current_slot IS NOT NULL),
    CHECK (through <= last_tool_number)
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    workspace_id TEXT NOT NULL UNIQUE REFERENCES workspaces(id),
    closed INTEGER NOT NULL DEFAULT 0 CHECK (closed IN (0, 1))
);

CREATE TABLE IF NOT EXISTS threads (
    id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    session_id TEXT NOT NULL REFERENCES sessions(id),
    parent_thread_id TEXT REFERENCES threads(id),
    harness_type TEXT NOT NULL,
    harness_thread_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS threads_session ON threads(session_id);

CREATE TABLE IF NOT EXISTS events (
    thread_id TEXT NOT NULL REFERENCES threads(id),
    cursor INTEGER NOT NULL CHECK (cursor > 0),
    data TEXT NOT NULL CHECK (json_valid(data)),
    PRIMARY KEY (thread_id, cursor)
);

CREATE TABLE IF NOT EXISTS workspace_tool_calls (
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    number INTEGER NOT NULL CHECK (number > 0),
    invocation_id TEXT NOT NULL REFERENCES tool_invocations(id),
    call TEXT NOT NULL CHECK (json_valid(call)),
    analysis TEXT NOT NULL CHECK (json_valid(analysis)),
    PRIMARY KEY (workspace_id, number)
);

CREATE TABLE IF NOT EXISTS tool_invocations (
    id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    thread_id TEXT NOT NULL REFERENCES threads(id),
    call_id TEXT NOT NULL CHECK (length(call_id) > 0),
    input TEXT NOT NULL CHECK (json_valid(input)),
    preparation TEXT CHECK (preparation IS NULL OR json_valid(preparation)),
    outcome TEXT CHECK (outcome IS NULL OR json_valid(outcome)),
    CHECK (preparation IS NOT NULL OR
        (outcome IS NOT NULL AND json_extract(outcome, '$.status') IS 'failed')),
    UNIQUE (thread_id, call_id)
);
CREATE INDEX IF NOT EXISTS workspace_tool_calls_invocation ON workspace_tool_calls(invocation_id);
