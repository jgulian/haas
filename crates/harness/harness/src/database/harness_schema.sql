CREATE TABLE IF NOT EXISTS send_message_requests (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL,
    request_data JSONB NOT NULL,
    checkpoint BIGINT
);

CREATE TABLE IF NOT EXISTS agent_logs (
    agent BIGINT PRIMARY KEY,
    session BIGINT NOT NULL,
    -- JSON Lines: one JSON value per line.
    history TEXT NOT NULL DEFAULT ''
);
