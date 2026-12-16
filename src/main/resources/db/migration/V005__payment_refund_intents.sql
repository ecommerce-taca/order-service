CREATE TABLE payment_refund_intents (
  order_id BINARY(16) NOT NULL PRIMARY KEY,
  payment_id BINARY(16) NOT NULL,
  idempotency_key VARCHAR(128) NOT NULL,
  amount BIGINT NOT NULL,
  reason VARCHAR(128) NOT NULL,
  status VARCHAR(24) NOT NULL DEFAULT 'PENDING',
  refund_id BINARY(16) NULL,
  attempt_count INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NULL,
  last_error VARCHAR(1024) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_payment_refund_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT uq_payment_refund_key UNIQUE (idempotency_key),
  CONSTRAINT ck_payment_refund_amount CHECK (amount > 0),
  CONSTRAINT ck_payment_refund_status CHECK (status IN ('PENDING','REQUESTED','SUCCEEDED','FAILED')),
  INDEX ix_payment_refund_retry (status,next_attempt_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
