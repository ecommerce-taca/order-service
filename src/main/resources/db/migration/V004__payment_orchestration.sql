ALTER TABLE orders ADD COLUMN reservation_expires_at DATETIME(6) NULL;

CREATE TABLE payment_create_intents (
  checkout_group_id BINARY(16) NOT NULL PRIMARY KEY,
  idempotency_key VARCHAR(128) NOT NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
  payment_id BINARY(16) NULL,
  payment_url VARCHAR(2048) NULL,
  attempt_count INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NULL,
  last_error VARCHAR(1024) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT uq_payment_intent_key UNIQUE (idempotency_key),
  CONSTRAINT ck_payment_intent_status CHECK (status IN ('PENDING','CREATED','FAILED')),
  INDEX ix_payment_intent_retry (status,next_attempt_at),
  INDEX ix_payment_intent_payment (payment_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

ALTER TABLE inventory_commit_intents ADD INDEX ix_commit_intent_reservation (reservation_id,status);

CREATE TABLE inventory_release_intents (
  order_id BINARY(16) NOT NULL PRIMARY KEY,
  reservation_id BINARY(16) NOT NULL,
  idempotency_key VARCHAR(128) NOT NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
  attempt_count INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NULL,
  last_error VARCHAR(1024) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_release_intent_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT uq_release_intent_key UNIQUE (idempotency_key),
  CONSTRAINT ck_release_intent_status CHECK (status IN ('PENDING','RELEASED')),
  INDEX ix_release_intent_retry (status,next_attempt_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
