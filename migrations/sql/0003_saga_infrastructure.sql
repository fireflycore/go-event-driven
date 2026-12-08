-- Migration 0003: M2 Message-Driven Saga Infrastructure Tables
-- Tables: sys_saga_instance, sys_saga_step, sys_saga_participant_step
-- Notes:
--   1. All table names are schema-unqualified so callers/tests can target an isolated search_path schema.
--   2. Does not alter 0001 or 0002 tables or checksums.
--   3. Parallel and sequential DAG execution is driven by sys_saga_step rows and depends_on, never a single current_step.

CREATE TABLE sys_saga_instance (
    id                   UUID        PRIMARY KEY,
    operation_id         TEXT        NOT NULL CHECK (btrim(operation_id) <> ''),
    idempotency_key      TEXT        NOT NULL CHECK (btrim(idempotency_key) <> ''),
    workflow_name        TEXT        NOT NULL CHECK (btrim(workflow_name) <> ''),
    workflow_version     INTEGER     NOT NULL CHECK (workflow_version > 0),
    state_schema_version INTEGER     NOT NULL DEFAULT 1 CHECK (state_schema_version > 0),
    orchestrator_app_id  TEXT        NOT NULL CHECK (btrim(orchestrator_app_id) <> ''),
    tenant_id            TEXT        NOT NULL DEFAULT '',
    global_scope         BOOLEAN     NOT NULL DEFAULT FALSE,
    status               TEXT        NOT NULL
                                     CHECK (status IN (
                                         'RUNNING',
                                         'SUCCEEDED',
                                         'COMPENSATING',
                                         'COMPENSATED',
                                         'MANUAL_REQUIRED'
                                     )),
    request_digest       TEXT        NOT NULL CHECK (btrim(request_digest) <> ''),
    input_payload        BYTEA       NOT NULL,
    state_version        BIGINT      NOT NULL DEFAULT 1 CHECK (state_version > 0),
    claim_token          BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),
    locked_until         TIMESTAMPTZ,
    next_wake_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    failure_step         TEXT        NOT NULL DEFAULT '',
    failure_code         TEXT        NOT NULL DEFAULT '',
    last_error           TEXT        NOT NULL DEFAULT '',
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at         TIMESTAMPTZ,

    CONSTRAINT uq_sys_saga_instance_workflow_idempotency
        UNIQUE (workflow_name, idempotency_key),
    CONSTRAINT uq_sys_saga_instance_operation_id
        UNIQUE (operation_id),
    CONSTRAINT chk_sys_saga_instance_scope
        CHECK (
            (global_scope = TRUE AND tenant_id = '') OR
            (global_scope = FALSE AND btrim(tenant_id) <> '')
        ),
    CONSTRAINT chk_sys_saga_instance_lease_token
        CHECK (locked_until IS NULL OR claim_token > 0),
    CONSTRAINT chk_sys_saga_instance_completed_at
        CHECK (status NOT IN ('SUCCEEDED', 'COMPENSATED') OR completed_at IS NOT NULL)
);

CREATE INDEX idx_sys_saga_instance_recovery
    ON sys_saga_instance (status, next_wake_at, locked_until)
    WHERE status IN ('RUNNING', 'COMPENSATING');

CREATE INDEX idx_sys_saga_instance_manual
    ON sys_saga_instance (updated_at)
    WHERE status = 'MANUAL_REQUIRED';

CREATE TABLE sys_saga_step (
    id                   UUID        PRIMARY KEY,
    saga_id              UUID        NOT NULL REFERENCES sys_saga_instance (id) ON DELETE RESTRICT,
    step_name            TEXT        NOT NULL CHECK (btrim(step_name) <> ''),
    step_id              TEXT        NOT NULL CHECK (btrim(step_id) <> ''),
    step_kind            TEXT        NOT NULL CHECK (step_kind IN ('LOCAL', 'REMOTE')),
    step_order           INTEGER     NOT NULL CHECK (step_order >= 0),
    depends_on           JSONB       NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(depends_on) = 'array'),
    participant          TEXT        NOT NULL DEFAULT '',
    expected_source_app  TEXT        NOT NULL DEFAULT '',
    command_event_type   TEXT        NOT NULL DEFAULT '',
    reply_event_type     TEXT        NOT NULL DEFAULT '',
    status               TEXT        NOT NULL
                                     CHECK (status IN (
                                         'PENDING',
                                         'DISPATCHED',
                                         'APPLIED',
                                         'REJECTED',
                                         'UNKNOWN',
                                         'SKIPPED',
                                         'COMPENSATING',
                                         'COMPENSATED',
                                         'CANCELLED',
                                         'COMPENSATION_FAILED'
                                     )),
    request_digest       TEXT        NOT NULL DEFAULT '',
    input_payload        BYTEA,
    ownership_result     TEXT        NOT NULL DEFAULT ''
                                     CHECK (ownership_result IN ('', 'created', 'reused', 'updated', 'none')),
    resource_version     BIGINT      NOT NULL DEFAULT 0 CHECK (resource_version >= 0),
    result_payload       BYTEA,
    forward_attempts     INTEGER     NOT NULL DEFAULT 0 CHECK (forward_attempts >= 0),
    compensate_attempts  INTEGER     NOT NULL DEFAULT 0 CHECK (compensate_attempts >= 0),
    probe_attempts       INTEGER     NOT NULL DEFAULT 0 CHECK (probe_attempts >= 0),
    next_action_at       TIMESTAMPTZ,
    timeout_at           TIMESTAMPTZ,
    error_code           TEXT        NOT NULL DEFAULT '',
    last_error           TEXT        NOT NULL DEFAULT '',
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_sys_saga_step_saga_name
        UNIQUE (saga_id, step_name),
    CONSTRAINT uq_sys_saga_step_saga_step_id
        UNIQUE (saga_id, step_id),
    CONSTRAINT chk_sys_saga_step_remote_fields
        CHECK (
            step_kind <> 'REMOTE' OR (
                btrim(participant) <> '' AND
                btrim(command_event_type) <> '' AND
                btrim(reply_event_type) <> ''
            )
        )
);

CREATE INDEX idx_sys_saga_step_saga_order
    ON sys_saga_step (saga_id, step_order ASC);

CREATE INDEX idx_sys_saga_step_action_due
    ON sys_saga_step (status, next_action_at, timeout_at)
    WHERE status IN ('DISPATCHED', 'UNKNOWN', 'COMPENSATING');

CREATE TABLE sys_saga_participant_step (
    participant_scope    TEXT        NOT NULL CHECK (btrim(participant_scope) <> ''),
    operation_id         TEXT        NOT NULL CHECK (btrim(operation_id) <> ''),
    step_id              TEXT        NOT NULL CHECK (btrim(step_id) <> ''),
    saga_id              UUID        NOT NULL,
    workflow_name        TEXT        NOT NULL CHECK (btrim(workflow_name) <> ''),
    workflow_version     INTEGER     NOT NULL CHECK (workflow_version > 0),
    step_name            TEXT        NOT NULL CHECK (btrim(step_name) <> ''),
    orchestrator_app_id  TEXT        NOT NULL CHECK (btrim(orchestrator_app_id) <> ''),
    tenant_id            TEXT        NOT NULL DEFAULT '',
    global_scope         BOOLEAN     NOT NULL DEFAULT FALSE,
    status               TEXT        NOT NULL
                                     CHECK (status IN (
                                         'APPLIED',
                                         'REJECTED',
                                         'UNKNOWN',
                                         'CANCELLED',
                                         'COMPENSATED',
                                         'COMPENSATION_FAILED'
                                     )),
    request_digest       TEXT        NOT NULL CHECK (btrim(request_digest) <> ''),
    request_payload      BYTEA       NOT NULL,
    ownership_result     TEXT        NOT NULL DEFAULT ''
                                     CHECK (ownership_result IN ('', 'created', 'reused', 'updated', 'none')),
    resource_version     BIGINT      NOT NULL DEFAULT 0 CHECK (resource_version >= 0),
    result_payload       BYTEA,
    compensation_payload BYTEA,
    error_code           TEXT        NOT NULL DEFAULT '',
    error_message        TEXT        NOT NULL DEFAULT '',
    reply_attempt        INTEGER     NOT NULL DEFAULT 1 CHECK (reply_attempt > 0),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (participant_scope, operation_id, step_id),

    CONSTRAINT chk_sys_saga_participant_scope
        CHECK (
            (global_scope = TRUE AND tenant_id = '') OR
            (global_scope = FALSE AND btrim(tenant_id) <> '')
        )
);

CREATE INDEX idx_sys_saga_participant_saga
    ON sys_saga_participant_step (saga_id, step_name);
