CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('live', 'swapped')),
    snapshot_path TEXT,
    last_tool_number INTEGER NOT NULL DEFAULT 0 CHECK (last_tool_number >= 0),
    CHECK ((state = 'live' AND snapshot_path IS NULL)
        OR (state = 'swapped' AND snapshot_path IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    workspace_id TEXT NOT NULL UNIQUE REFERENCES workspaces(id)
);

CREATE TABLE IF NOT EXISTS threads (
    id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    session_id TEXT NOT NULL REFERENCES sessions(id),
    harness_type TEXT NOT NULL,
    harness_thread_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'inactive', 'failed'))
);
CREATE INDEX IF NOT EXISTS threads_session ON threads(session_id);

CREATE TABLE IF NOT EXISTS events (
    thread_id TEXT NOT NULL REFERENCES threads(id),
    cursor INTEGER NOT NULL CHECK (cursor > 0),
    data TEXT NOT NULL CHECK (json_valid(data)),
    PRIMARY KEY (thread_id, cursor)
);

CREATE TABLE IF NOT EXISTS buffered_tool_calls (
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    cursor INTEGER NOT NULL CHECK (cursor > 0),
    call TEXT NOT NULL DEFAULT '{}' CHECK (call = '{}'),
    PRIMARY KEY (workspace_id, cursor)
);

CREATE TABLE IF NOT EXISTS workspace_tool_calls (
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    number INTEGER NOT NULL CHECK (number > 0),
    call TEXT NOT NULL CHECK (json_valid(call)),
    committed INTEGER NOT NULL DEFAULT 0 CHECK (committed IN (0, 1)),
    PRIMARY KEY (workspace_id, number)
);
