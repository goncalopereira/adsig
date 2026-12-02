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
    job_id       TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    FOREIGN KEY (run_id, step_name) REFERENCES steps(run_id, name)
);

CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
