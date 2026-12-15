
CREATE TABLE IF NOT EXISTS audit.orchestration_runs (
    orchestration_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,
    execution_mode VARCHAR(30) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'RUNNING'
        CHECK (
            status IN (
                'RUNNING', 'SUCCESS',
                'FAILED', 'ABANDONED'
            )
        ),
    started_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS audit.task_runs (
    task_run_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,
    orchestration_id BIGINT NOT NULL
        REFERENCES audit.orchestration_runs(
            orchestration_id
        ),
    task_name VARCHAR(100) NOT NULL,
    task_order INTEGER NOT NULL,
    status VARCHAR(20) NOT NULL
        CHECK (
            status IN (
                'RUNNING', 'SUCCESS',
                'FAILED', 'SKIPPED', 'ABANDONED'
            )
        ),
    started_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    duration_seconds NUMERIC(12,4),
    error_message TEXT,
    UNIQUE (orchestration_id, task_name)
);

CREATE TABLE IF NOT EXISTS audit.orchestration_quality (
    quality_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,
    orchestration_id BIGINT NOT NULL
        REFERENCES audit.orchestration_runs(
            orchestration_id
        ),
    check_name VARCHAR(150) NOT NULL,
    expected_value TEXT NOT NULL,
    actual_value TEXT NOT NULL,
    status VARCHAR(20) NOT NULL
        CHECK (status IN ('PASSED', 'FAILED')),
    checked_at TIMESTAMPTZ NOT NULL
        DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_orchestration_status
ON audit.orchestration_runs(status, started_at);

CREATE INDEX IF NOT EXISTS idx_task_orchestration
ON audit.task_runs(orchestration_id);

CREATE INDEX IF NOT EXISTS idx_orchestration_quality
ON audit.orchestration_quality(orchestration_id);

