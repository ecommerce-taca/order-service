ALTER TABLE orders DROP CHECK ck_orders_status;
ALTER TABLE orders ADD CONSTRAINT ck_orders_status CHECK (status IN ('PENDING_INVENTORY','PENDING_PAYMENT','CONFIRMED','PROCESSING','SHIPPED','DELIVERED','CANCELLED'));

CREATE TABLE inventory_commit_intents (
  order_id BINARY(16) NOT NULL PRIMARY KEY,
  reservation_id BINARY(16) NOT NULL,
  idempotency_key VARCHAR(128) NOT NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
  attempt_count INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NULL,
  reservation_expires_at DATETIME(6) NOT NULL,
  committed_at DATETIME(6) NULL,
  last_error VARCHAR(1024) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_commit_intent_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT uq_commit_intent_reservation UNIQUE (reservation_id),
  CONSTRAINT uq_commit_intent_key UNIQUE (idempotency_key),
  CONSTRAINT ck_commit_intent_status CHECK (status IN ('PENDING','COMMITTED','EXPIRED')),
  CONSTRAINT ck_commit_intent_attempts CHECK (attempt_count >= 0),
  INDEX ix_commit_intent_retry (status, next_attempt_at),
  INDEX ix_commit_intent_deadline (status, reservation_expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE shipment_create_intents (
  order_id BINARY(16) NOT NULL PRIMARY KEY,
  idempotency_key VARCHAR(128) NOT NULL,
  request_hash CHAR(64) NOT NULL,
  status VARCHAR(24) NOT NULL,
  shipment_id BINARY(16) NULL,
  attempt_count INT NOT NULL DEFAULT 0,
  next_reconcile_at DATETIME(6) NULL,
  last_error VARCHAR(1024) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_shipment_intent_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT uq_shipment_intent_key UNIQUE (idempotency_key),
  CONSTRAINT ck_shipment_intent_status CHECK (status IN ('PENDING_RECONCILIATION','COMPLETED','FAILED')),
  CONSTRAINT ck_shipment_intent_attempts CHECK (attempt_count >= 0),
  INDEX ix_shipment_intent_reconcile (status, next_reconcile_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
