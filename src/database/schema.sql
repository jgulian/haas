-- The Postgres schema. Times are milliseconds since the Unix epoch. JSON that haas builds from
-- configuration is JSONB; log rows' data and workspace events' metadata are text, since they
-- carry guest and model output, and JSONB can't hold the `\u0000` such output may.

CREATE TABLE IF NOT EXISTS workspaces (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('requested', 'ready', 'dead', 'deleted')),
    artifact_pointer TEXT,
    -- A shell script the workspace service runs once, after the archive is in place.
    setup TEXT,
    -- The VM's size and the names its guest may connect to, as JSON
    -- `database::DeviceConfig`.
    device_config JSONB NOT NULL,
    -- What the VM is built from, as JSON `workspace::qemu::Recipe`; NULL for the workspace
    -- service's default. The service builds the image this recipe names under the current code.
    image JSONB,
    checkpoint_pointer TEXT,
    -- The last sequence index whose request the checkpoint holds the effects of, together
    -- with the file writes answered offline after its save, which its restore replays.
    -- Answers after it are speculative.
    checkpoint_through BIGINT NOT NULL DEFAULT 0,
    model_consistency BOOLEAN NOT NULL,
    external_tool_consistency BOOLEAN NOT NULL,
    workspace_consistency BOOLEAN NOT NULL,
    next_sequence_index BIGINT NOT NULL DEFAULT 1,
    -- What the workspace's VM has used on the host as of its newest answer or save, as JSON
    -- `database::Usage`; zero until the VM first runs.
    vm_usage JSONB NOT NULL,
    -- Identifies one create call, so a retry finds the workspace it already made.
    idempotency_key TEXT UNIQUE,
    -- The API connection that answers this workspace's model and client requests. Each
    -- new subscriber overwrites it.
    responder TEXT,
    lease_expiration BIGINT,
    lease_owner TEXT,
    -- Increases on every claim; every leased write checks it.
    lease_token BIGINT NOT NULL DEFAULT 0,
    -- Where the lease's holder listens for the API to carry the workspace's tunnel. Only
    -- meaningful while the lease is held.
    -- TODO: this is bad and should not be a field. it should be coupled with something else
    -- maybe placed into device config
    tunnel_address TEXT
);

CREATE TABLE IF NOT EXISTS threads (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    parent_thread_id BIGINT REFERENCES threads (id),
    root_thread_id BIGINT REFERENCES threads (id),
    workspace_id BIGINT NOT NULL REFERENCES workspaces (id),
    harness TEXT NOT NULL CHECK (harness IN ('codex', 'hermes')),
    state TEXT NOT NULL CHECK (state IN ('alive', 'dead')),
    system_prompt TEXT,
    available_tools JSONB NOT NULL,
    -- `ThreadMetadata` as JSON: the model, name, agent and reasoning effort it was created with,
    -- its depth and who makes its model calls.
    metadata JSONB NOT NULL,
    next_event_id BIGINT NOT NULL DEFAULT 1,
    idempotency_key TEXT,
    lease_expiration BIGINT,
    lease_owner TEXT,
    lease_token BIGINT NOT NULL DEFAULT 0,
    UNIQUE (workspace_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS thread_log (
    thread_id BIGINT NOT NULL REFERENCES threads (id),
    event_id BIGINT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('request', 'response', 'log', 'rollback')),
    target TEXT CHECK (target IN ('model', 'workspace', 'client')),
    responds_to BIGINT,
    event_data TEXT NOT NULL,
    -- When the harness did what a `log` row records, on the harness's own clock, if it said.
    harness_time BIGINT,
    issuer TEXT NOT NULL DEFAULT 'harness' CHECK (issuer IN ('harness', 'client')),
    PRIMARY KEY (thread_id, event_id),
    -- Named, as `database::append` reads either one failing as a request answered or
    -- rolled back by a commit it didn't see yet.
    CONSTRAINT one_response_per_request UNIQUE (thread_id, responds_to),
    CONSTRAINT responds_to_a_logged_event FOREIGN KEY (thread_id, responds_to)
        REFERENCES thread_log (thread_id, event_id) ON DELETE CASCADE,
    CHECK ((type = 'request') = (target IS NOT NULL)),
    CHECK (responds_to IS NULL OR type = 'response')
);

CREATE TABLE IF NOT EXISTS workspace_events (
    workspace_id BIGINT NOT NULL REFERENCES workspaces (id),
    sequence_index BIGINT NOT NULL,
    thread_id BIGINT NOT NULL,
    request_event_id BIGINT NOT NULL,
    metadata TEXT,
    PRIMARY KEY (workspace_id, sequence_index),
    UNIQUE (thread_id, request_event_id),
    FOREIGN KEY (thread_id, request_event_id) REFERENCES thread_log (thread_id, event_id) ON DELETE CASCADE
);

-- Each commit announces what it changed on the `changes` channel, so the units wait for the
-- change they need instead of re-reading these tables (`database::signals`). A payload is
-- `thread <workspace_id> <thread_id>` or `workspace <workspace_id>`, and Postgres delivers one
-- of each distinct payload per transaction, after it commits.

CREATE OR REPLACE FUNCTION notify_thread() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('changes', 'thread ' || NEW.workspace_id || ' ' || NEW.id);
    RETURN NULL;
END
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER threads_inserted
    AFTER INSERT ON threads
    FOR EACH ROW EXECUTE FUNCTION notify_thread();

-- A thread's state or lease changed, which can make it claimable.
CREATE OR REPLACE TRIGGER threads_updated
    AFTER UPDATE OF state, lease_owner, lease_token ON threads
    FOR EACH ROW
    WHEN (OLD.state IS DISTINCT FROM NEW.state
        OR OLD.lease_owner IS DISTINCT FROM NEW.lease_owner
        OR OLD.lease_token IS DISTINCT FROM NEW.lease_token)
    EXECUTE FUNCTION notify_thread();

CREATE OR REPLACE FUNCTION notify_thread_log() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify(
        'changes',
        'thread ' || (SELECT workspace_id FROM threads WHERE id = NEW.thread_id)
            || ' ' || NEW.thread_id
    );
    RETURN NULL;
END
$$ LANGUAGE plpgsql;

-- A row joined a thread's log: a request, a response, a harness log or a rollback marker.
CREATE OR REPLACE TRIGGER thread_log_inserted
    AFTER INSERT ON thread_log
    FOR EACH ROW EXECUTE FUNCTION notify_thread_log();

CREATE OR REPLACE FUNCTION notify_workspace() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('changes', 'workspace ' || NEW.id);
    RETURN NULL;
END
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER workspaces_inserted
    AFTER INSERT ON workspaces
    FOR EACH ROW EXECUTE FUNCTION notify_workspace();

-- What decides who holds a workspace, who answers it, where its tunnel is and what its
-- requests wait for.
CREATE OR REPLACE TRIGGER workspaces_updated
    AFTER UPDATE OF state, checkpoint_through, responder, tunnel_address, lease_owner,
        lease_token ON workspaces
    FOR EACH ROW
    WHEN (OLD.state IS DISTINCT FROM NEW.state
        OR OLD.checkpoint_through IS DISTINCT FROM NEW.checkpoint_through
        OR OLD.responder IS DISTINCT FROM NEW.responder
        OR OLD.tunnel_address IS DISTINCT FROM NEW.tunnel_address
        OR OLD.lease_owner IS DISTINCT FROM NEW.lease_owner
        OR OLD.lease_token IS DISTINCT FROM NEW.lease_token)
    EXECUTE FUNCTION notify_workspace();

CREATE OR REPLACE FUNCTION notify_workspace_events() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('changes', 'workspace ' || NEW.workspace_id);
    RETURN NULL;
END
$$ LANGUAGE plpgsql;

-- A request joined a workspace's queue.
CREATE OR REPLACE TRIGGER workspace_events_inserted
    AFTER INSERT ON workspace_events
    FOR EACH ROW EXECUTE FUNCTION notify_workspace_events();
