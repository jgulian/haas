CREATE TABLE sessions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    metadata JSONB NOT NULL,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    restore_barrier BIGINT NOT NULL DEFAULT 0
);

CREATE TYPE worker_kind AS ENUM ('workspace', 'harness');

CREATE TABLE workers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind worker_kind NOT NULL,
    address TEXT NOT NULL,
    memory_gbs BIGINT NOT NULL,
    cpus BIGINT NOT NULL
);

CREATE TYPE checkpoint_status AS ENUM ('taking', 'committed', 'abandoned');

CREATE TABLE checkpoints (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL REFERENCES sessions,
    file_store_base_location TEXT NOT NULL
        GENERATED ALWAYS AS (session::TEXT || '/checkpoint/' || id::TEXT) STORED,
    status checkpoint_status NOT NULL DEFAULT 'taking',
    resume_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX one_checkpoint_at_a_time ON checkpoints (session)
    WHERE status = 'taking';

CREATE TYPE instance_kind AS ENUM ('workspace', 'agent');

CREATE TABLE instances (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL REFERENCES sessions,

    kind instance_kind NOT NULL,
    config JSONB NOT NULL,

    worker BIGINT REFERENCES workers,
    fence BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,

    last_checkpoint BIGINT REFERENCES checkpoints,
    restore_barrier BIGINT NOT NULL DEFAULT 0,
    ended_reason TEXT
);

CREATE TYPE stream_side AS ENUM ('first', 'second');

CREATE TABLE stream_ends (
    session BIGINT NOT NULL REFERENCES sessions,
    name TEXT NOT NULL,
    side stream_side NOT NULL,
    instance BIGINT NOT NULL REFERENCES instances,
    PRIMARY KEY (session, name, side),
    UNIQUE (session, name, instance)
);
