-- Lab automation: workflow execution.
--
-- A starting point, not a design. The schema is yours: change anything.

CREATE DATABASE executor_db;

\c executor_db

-- One execution of a workflow.
CREATE TABLE runs (
    id            TEXT PRIMARY KEY,
    workflow_name TEXT        NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'pending',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ
);

-- One node of the workflow DAG, for one run.
CREATE TABLE steps (
    run_id      TEXT        NOT NULL REFERENCES runs(id),
    name        TEXT        NOT NULL,
    position    INT         NOT NULL,
    device_id   TEXT        NOT NULL,
    depends_on  TEXT[]      NOT NULL DEFAULT '{}',
    status      TEXT        NOT NULL DEFAULT 'pending',
    attempts    INT         NOT NULL DEFAULT 0,
    retry_at    TIMESTAMPTZ,
    started_at  TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    error       TEXT,
    data_ref    TEXT,
    PRIMARY KEY (run_id, name)
);

-- Commands waiting to be published to a driver. A row is written in the same
-- transaction as the step's move to running, and the relay marks it published
-- only after the publish succeeds.
CREATE TABLE outbox (
    id           BIGSERIAL   PRIMARY KEY,
    run_id       TEXT        NOT NULL,
    step_name    TEXT        NOT NULL,
    device_id    TEXT        NOT NULL,
    attempt      INT         NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    FOREIGN KEY (run_id, step_name) REFERENCES steps(run_id, name)
);

CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- updated_at moves whenever a run or any of its steps changes. The triggers
-- cover every write path, so no query has to remember to set it.
CREATE FUNCTION touch_run_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER runs_touch_updated_at
    BEFORE UPDATE ON runs
    FOR EACH ROW EXECUTE FUNCTION touch_run_updated_at();

CREATE FUNCTION touch_run_from_step() RETURNS trigger AS $$
BEGIN
    UPDATE runs SET updated_at = now() WHERE id = NEW.run_id;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER steps_touch_run
    AFTER INSERT OR UPDATE ON steps
    FOR EACH ROW EXECUTE FUNCTION touch_run_from_step();
