CREATE TABLE payment_cod_void_intents (
  checkout_group_id BINARY(16) NOT NULL PRIMARY KEY,
  payment_id BINARY(16) NOT NULL,
  idempotency_key VARCHAR(128) NOT NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
  attempt_count INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NULL,
  last_error VARCHAR(1024) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT uq_payment_cod_void_key UNIQUE (idempotency_key),
  CONSTRAINT ck_payment_cod_void_status CHECK (status IN ('PENDING','VOIDED')),
  INDEX ix_payment_cod_void_retry (status,next_attempt_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
