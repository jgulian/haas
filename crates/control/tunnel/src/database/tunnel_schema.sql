-- Postgres has no CREATE TYPE IF NOT EXISTS, so the type is made in a block that ignores one
-- that's already there.
DO $$ BEGIN
    CREATE TYPE stream_side AS ENUM ('first', 'second');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS stream_ends (
    name TEXT NOT NULL,
    side stream_side NOT NULL,
    owner BIGINT NOT NULL,
    address TEXT NOT NULL,
    PRIMARY KEY (name, side),
    UNIQUE (name, owner)
);
