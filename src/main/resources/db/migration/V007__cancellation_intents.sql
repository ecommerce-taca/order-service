ALTER TABLE voucher_recalc_requests
  ADD COLUMN request_snapshot JSON NULL,
  ADD COLUMN response_snapshot JSON NULL;

CREATE TABLE payment_cod_order_void_intents (
  order_id BINARY(16) NOT NULL PRIMARY KEY,
  payment_id BINARY(16) NOT NULL,
  idempotency_key VARCHAR(128) NOT NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
  attempt_count INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NULL,
  last_error VARCHAR(1024) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_cod_order_void_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT uq_cod_order_void_key UNIQUE (idempotency_key),
  CONSTRAINT ck_cod_order_void_status CHECK (status IN ('PENDING','DONE')),
  INDEX ix_cod_order_void_retry (status,next_attempt_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
