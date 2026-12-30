CREATE TABLE IF NOT EXISTS artifacts (
  id CHAR(64) PRIMARY KEY,
  size_bytes BIGINT NOT NULL,
  created_at DATETIME(6) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS tasks (
  id CHAR(32) PRIMARY KEY,
  tenant_id VARCHAR(64) NOT NULL,
  task_type VARCHAR(64) NOT NULL,
  payload JSON NOT NULL,
  state VARCHAR(16) NOT NULL,
  attempts INT NOT NULL DEFAULT 0,
  max_attempts INT NOT NULL DEFAULT 3,
  next_run_at DATETIME(6) NOT NULL,
  lease_owner VARCHAR(128) NULL,
  lease_token CHAR(32) NULL,
  lease_until DATETIME(6) NULL,
  result JSON NULL,
  last_error VARCHAR(512) NOT NULL DEFAULT '',
  idempotency_key VARCHAR(128) NOT NULL,
  request_hash CHAR(64) NOT NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  finished_at DATETIME(6) NULL,
  UNIQUE KEY uq_tasks_tenant_idem (tenant_id, idempotency_key),
  KEY idx_tasks_claim (state, next_run_at, id),
  KEY idx_tasks_tenant_state (tenant_id, state),
  KEY idx_tasks_running_lease (state, lease_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS task_events (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  task_id CHAR(32) NOT NULL,
  attempt INT NOT NULL,
  from_state VARCHAR(16) NULL,
  to_state VARCHAR(16) NOT NULL,
  detail JSON NULL,
  created_at DATETIME(6) NOT NULL,
  KEY idx_events_task (task_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
