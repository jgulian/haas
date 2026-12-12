CREATE TABLE IF NOT EXISTS send_message_requests (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL,
    request_data JSONB NOT NULL,
    checkpoint BIGINT
);

-- One row per entry of an agent's history. The entries form a tree: each follows its parent, and a
-- history is the path from its last entry back to its first, which has none. No entry is ever
-- removed, so every checkpoint's history stays, whichever sessions run on from it.
CREATE TABLE IF NOT EXISTS history_entries (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    parent BIGINT REFERENCES history_entries,
    -- A HistoryEntry: its checkpoint, whether it's committed, and its Open Responses item.
    entry JSONB NOT NULL
);

-- The last entry of each session's history, for a session with one.
CREATE TABLE IF NOT EXISTS history_ends (
    session BIGINT PRIMARY KEY,
    entry BIGINT NOT NULL REFERENCES history_entries
);
