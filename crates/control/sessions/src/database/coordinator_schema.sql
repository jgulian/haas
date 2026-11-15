CREATE TABLE IF NOT EXISTS sessions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    metadata JSONB NOT NULL,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    restore_barrier BIGINT NOT NULL DEFAULT 0
);

-- Postgres has no CREATE TYPE IF NOT EXISTS, so each type is made in a block that ignores one
-- that's already there.
DO $$ BEGIN
    CREATE TYPE worker_kind AS ENUM ('workspace', 'harness');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS workers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind worker_kind NOT NULL,
    address TEXT NOT NULL,
    memory_gbs BIGINT NOT NULL,
    cpus BIGINT NOT NULL
);

DO $$ BEGIN
    CREATE TYPE checkpoint_status AS ENUM ('taking', 'committed', 'abandoned');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS checkpoints (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session BIGINT NOT NULL REFERENCES sessions,
    file_store_base_location TEXT NOT NULL
        GENERATED ALWAYS AS (session::TEXT || '/checkpoint/' || id::TEXT) STORED,
    status checkpoint_status NOT NULL DEFAULT 'taking',
    resume_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS one_checkpoint_at_a_time ON checkpoints (session)
    WHERE status = 'taking';

DO $$ BEGIN
    CREATE TYPE instance_kind AS ENUM ('workspace', 'agent');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS instances (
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

DO $$ BEGIN
    CREATE TYPE stream_side AS ENUM ('first', 'second');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS stream_ends (
    session BIGINT NOT NULL REFERENCES sessions,
    name TEXT NOT NULL,
    side stream_side NOT NULL,
    instance BIGINT NOT NULL REFERENCES instances,
    PRIMARY KEY (session, name, side),
    UNIQUE (session, name, instance)
);
