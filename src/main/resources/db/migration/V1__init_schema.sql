CREATE TABLE job_definitions (
    id                VARCHAR(36) PRIMARY KEY,
    name              VARCHAR(255) NOT NULL,
    handler           VARCHAR(255) NOT NULL,
    payload           TEXT,
    type              VARCHAR(32)  NOT NULL,
    priority          VARCHAR(32)  NOT NULL,
    cron_expression   VARCHAR(128),
    run_at            TIMESTAMPTZ,
    max_attempts      INT          NOT NULL DEFAULT 3,
    initial_backoff_ms BIGINT      NOT NULL DEFAULT 1000,
    max_backoff_ms    BIGINT       NOT NULL DEFAULT 60000,
    backoff_multiplier DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    enabled           BOOLEAN      NOT NULL DEFAULT TRUE,
    next_run_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ  NOT NULL,
    updated_at        TIMESTAMPTZ  NOT NULL,
    version           BIGINT       NOT NULL DEFAULT 0
);

CREATE INDEX idx_job_definitions_due ON job_definitions (enabled, next_run_at);

CREATE TABLE job_instances (
    id               VARCHAR(36) PRIMARY KEY,
    definition_id    VARCHAR(36)  NOT NULL REFERENCES job_definitions (id),
    name             VARCHAR(255) NOT NULL,
    handler          VARCHAR(255) NOT NULL,
    payload          TEXT,
    status           VARCHAR(32)  NOT NULL,
    priority         VARCHAR(32)  NOT NULL,
    attempt          INT          NOT NULL DEFAULT 0,
    max_attempts     INT          NOT NULL DEFAULT 3,
    available_at     TIMESTAMPTZ  NOT NULL,
    execution_token  VARCHAR(64)  NOT NULL,
    worker_id        VARCHAR(128),
    last_error       TEXT,
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ  NOT NULL,
    updated_at       TIMESTAMPTZ  NOT NULL,
    version          BIGINT       NOT NULL DEFAULT 0,
    CONSTRAINT uk_execution_token UNIQUE (execution_token)
);

CREATE INDEX idx_status_available ON job_instances (status, available_at);
CREATE INDEX idx_definition ON job_instances (definition_id);
