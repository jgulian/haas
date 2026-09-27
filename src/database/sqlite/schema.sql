CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('live', 'swapped')),
    current_slot INTEGER CHECK (current_slot IN (1, 2)),
    kind TEXT CHECK (kind IN ('persist', 'hibernate')),
    generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
    through INTEGER NOT NULL DEFAULT 0 CHECK (through >= 0),
    last_tool_number INTEGER NOT NULL DEFAULT 0 CHECK (last_tool_number >= 0),
    CHECK ((current_slot IS NULL) = (generation = 0)),
    CHECK ((current_slot IS NULL) = (kind IS NULL)),
    CHECK (state = 'live' OR kind = 'hibernate'),
    CHECK (through <= last_tool_number)
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    workspace_id TEXT NOT NULL UNIQUE REFERENCES workspaces(id),
    consistency TEXT NOT NULL CHECK (consistency IN ('interactive', 'full')),
    tools TEXT NOT NULL,
    closed INTEGER NOT NULL DEFAULT 0 CHECK (closed IN (0, 1))
);

CREATE TABLE IF NOT EXISTS threads (
    id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    session_id TEXT NOT NULL REFERENCES sessions(id),
    parent_thread_id TEXT REFERENCES threads(id),
    harness_type TEXT NOT NULL,
    harness_thread_id TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 0 CHECK (active IN (0, 1))
);
CREATE INDEX IF NOT EXISTS threads_session ON threads(session_id);

CREATE TABLE IF NOT EXISTS events (
    thread_id TEXT NOT NULL REFERENCES threads(id),
    cursor INTEGER NOT NULL CHECK (cursor > 0),
    event TEXT CHECK (event IS NULL OR json_valid(event)),
    native TEXT CHECK (native IS NULL OR json_valid(native)),
    kind TEXT NOT NULL GENERATED ALWAYS AS (COALESCE(json_extract(event, '$.type'), 'native')) VIRTUAL,
    CHECK (event IS NOT NULL OR native IS NOT NULL),
    PRIMARY KEY (thread_id, cursor)
);
CREATE INDEX IF NOT EXISTS events_kind ON events(thread_id, kind, cursor);
CREATE UNIQUE INDEX IF NOT EXISTS events_tool_call
    ON events(thread_id, json_extract(event, '$.call_id')) WHERE kind = 'tool_requested';

CREATE TABLE IF NOT EXISTS workspace_tool_calls (
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    number INTEGER NOT NULL CHECK (number > 0),
    invocation_id TEXT NOT NULL,
    call TEXT NOT NULL CHECK (json_valid(call)),
    analysis TEXT NOT NULL CHECK (json_valid(analysis)),
    accepted INTEGER NOT NULL DEFAULT 0 CHECK (accepted IN (0, 1)),
    PRIMARY KEY (workspace_id, number)
);

CREATE INDEX IF NOT EXISTS workspace_tool_calls_invocation ON workspace_tool_calls(invocation_id);
