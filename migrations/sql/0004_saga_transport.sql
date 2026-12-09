-- Migration 0004: Saga Transport Decoupling (MESSAGE / RPC) & Out-of-Tx Dispatch Fencing
-- Notes:
--   1. Does not alter 0001, 0002, or 0003 files or checksums.
--   2. Backfills existing REMOTE rows to transport='MESSAGE' so in-flight v0.0.3 instances keep recovering via MESSAGE.
--   3. Adds dispatch_token on sys_saga_step to fence stale out-of-transaction RPC invocations across retries and lease takeovers.

ALTER TABLE sys_saga_step
    ADD COLUMN transport TEXT NOT NULL DEFAULT ''
        CHECK (transport IN ('', 'MESSAGE', 'RPC')),
    ADD COLUMN rpc_binding TEXT NOT NULL DEFAULT '',
    ADD COLUMN dispatch_token BIGINT NOT NULL DEFAULT 0
        CHECK (dispatch_token >= 0);

UPDATE sys_saga_step
SET transport = 'MESSAGE'
WHERE step_kind = 'REMOTE' AND transport = '';

ALTER TABLE sys_saga_step
    DROP CONSTRAINT chk_sys_saga_step_remote_fields;

ALTER TABLE sys_saga_step
    ADD CONSTRAINT chk_sys_saga_step_remote_fields
        CHECK (
            (step_kind = 'LOCAL' AND transport = '' AND rpc_binding = '') OR
            (step_kind = 'REMOTE' AND transport = 'MESSAGE' AND rpc_binding = '' AND
                btrim(participant) <> '' AND
                btrim(command_event_type) <> '' AND
                btrim(reply_event_type) <> '') OR
            (step_kind = 'REMOTE' AND transport = 'RPC' AND
                btrim(participant) <> '' AND
                btrim(rpc_binding) <> '' AND
                command_event_type = '' AND
                reply_event_type = '')
        );
