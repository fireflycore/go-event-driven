-- Preserve the original intake scope while authorizing a distinct business replay scope.
ALTER TABLE sys_event_quarantine
    ADD COLUMN target_consumer_scope TEXT NOT NULL DEFAULT ''
    CHECK (target_consumer_scope = '' OR btrim(target_consumer_scope) <> '');

ALTER TABLE sys_event_quarantine_command
    ADD COLUMN target_consumer_scope TEXT NOT NULL DEFAULT ''
    CHECK (target_consumer_scope = '' OR btrim(target_consumer_scope) <> '');

-- Historical commands authorized the original business scope. Preserve their retry identity.
UPDATE sys_event_quarantine_command c
SET target_consumer_scope = q.consumer_scope
FROM sys_event_quarantine q
WHERE c.quarantine_id = q.id;

UPDATE sys_event_quarantine q
SET target_consumer_scope = c.target_consumer_scope
FROM sys_event_quarantine_command c
WHERE q.last_command_id = c.id;
