ALTER TABLE tasks
    ADD COLUMN ready_at TIMESTAMPTZ;

UPDATE tasks
SET ready_at = created_at;

ALTER TABLE tasks
    ALTER COLUMN ready_at SET DEFAULT CURRENT_TIMESTAMP,
    ALTER COLUMN ready_at SET NOT NULL;

CREATE INDEX idx_tasks_new_ready_at ON tasks (ready_at) WHERE status = 'NEW';
