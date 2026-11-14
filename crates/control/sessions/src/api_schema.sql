CREATE TABLE send_message_requests (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL REFERENCES sessions,
    request_data JSONB NOT NULL,
    checkpoint BIGINT REFERENCES checkpoints
);

CREATE TABLE agent_logs (
    agent BIGINT PRIMARY KEY REFERENCES instances,
    session BIGINT NOT NULL REFERENCES sessions,
    -- JSON Lines: one JSON value per line.
    history TEXT NOT NULL DEFAULT ''
);
