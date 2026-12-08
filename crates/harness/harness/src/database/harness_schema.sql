CREATE TABLE IF NOT EXISTS send_message_requests (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL,
    request_data JSONB NOT NULL,
    checkpoint BIGINT
);

-- One row per entry of an agent's history, oldest first by id.
CREATE TABLE IF NOT EXISTS history_entries (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    agent BIGINT NOT NULL,
    session BIGINT NOT NULL,
    -- A HistoryEntry: its checkpoint, whether it's committed, and its Open Responses item.
    entry JSONB NOT NULL
);
