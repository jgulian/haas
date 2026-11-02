CREATE TABLE sessions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    restore_barrier BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE workers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('workspace', 'harness')),
    address TEXT NOT NULL,
    memory_gbs BIGINT NOT NULL,
    cpus BIGINT NOT NULL
);

CREATE TABLE checkpoints (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL REFERENCES sessions,
    file_store_base_location TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'taking'
        CHECK (status IN ('taking', 'committed', 'abandoned')),
    resume_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX one_checkpoint_at_a_time ON checkpoints (session)
    WHERE status = 'taking';

CREATE TABLE instances (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL REFERENCES sessions,

    kind TEXT NOT NULL CHECK (kind IN ('workspace', 'agent')),
    memory_gbs BIGINT NOT NULL,
    cpus BIGINT NOT NULL,

    worker BIGINT REFERENCES workers,
    fence BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,

    last_checkpoint BIGINT REFERENCES checkpoints,
    restore_barrier BIGINT NOT NULL DEFAULT 0,
    ended_reason TEXT
);

CREATE TABLE stream_ends (
    session BIGINT NOT NULL REFERENCES sessions,
    name TEXT NOT NULL,
    side SMALLINT NOT NULL CHECK (side IN (0, 1)),
    instance BIGINT NOT NULL REFERENCES instances,
    PRIMARY KEY (session, name, side),
    UNIQUE (session, name, instance)
);
