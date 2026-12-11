CREATE TABLE IF NOT EXISTS sessions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    frozen BOOLEAN NOT NULL DEFAULT TRUE,
    fault TEXT,
    barrier BIGINT NOT NULL DEFAULT 0,
    barrier_active BOOLEAN NOT NULL DEFAULT FALSE,
    -- The ID the session's next added instance gets, so no two of its instances ever have one ID.
    next_instance BIGINT NOT NULL DEFAULT 1
);

-- Postgres has no CREATE TYPE IF NOT EXISTS, so each type is made in a block that ignores one
-- that's already there.
CREATE TABLE IF NOT EXISTS workers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    address TEXT NOT NULL UNIQUE,
    firecracker_memory_gb BIGINT NOT NULL,
    firecracker_cpus BIGINT NOT NULL,
    qemu_memory_gb BIGINT NOT NULL,
    qemu_cpus BIGINT NOT NULL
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
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    fault TEXT,
    -- Whether the user asked for the checkpoint through the API, rather than only the session's
    -- instances asking for it themselves.
    requested_by_user BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX IF NOT EXISTS one_checkpoint_at_a_time ON checkpoints (session)
    WHERE status = 'taking';

DO $$ BEGIN
    CREATE TYPE instance_kind AS ENUM ('qemu', 'firecracker');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

-- An instance's ID is unique only within its session: a copy made by a restore from another
-- session keeps the ID of the instance it copies.
CREATE TABLE IF NOT EXISTS instances (
    id BIGINT NOT NULL,
    session BIGINT NOT NULL REFERENCES sessions,

    kind instance_kind NOT NULL,
    config JSONB NOT NULL,

    worker BIGINT REFERENCES workers,
    fence BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,

    reached_barrier BIGINT,
    ended_reason TEXT,

    PRIMARY KEY (session, id)
);
