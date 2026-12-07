CREATE TABLE IF NOT EXISTS vms (
    id TEXT PRIMARY KEY,

    state TEXT NOT NULL,

    generation INTEGER NOT NULL DEFAULT 1,

    host_id TEXT NOT NULL,

    pid INTEGER,

    process_start_time INTEGER,

    idempotency_key TEXT NOT NULL,

    created_at TEXT NOT NULL,

    updated_at TEXT NOT NULL,

    error TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_vms_idempotency
ON vms(host_id, idempotency_key);

CREATE INDEX IF NOT EXISTS idx_vms_state
ON vms(state);
