ALTER TABLE shipment_create_intents
  ADD COLUMN request_snapshot JSON NULL,
  ADD COLUMN response_snapshot JSON NULL,
  ADD COLUMN carrier VARCHAR(64) NULL,
  ADD COLUMN order_version BIGINT NULL;

CREATE INDEX ix_orders_shop_placed_id ON orders (shop_id, placed_at DESC, id DESC);

CREATE TABLE bulk_accept_items (
  idempotency_key VARCHAR(128) NOT NULL,
  actor_id BINARY(16) NOT NULL,
  order_id BINARY(16) NOT NULL,
  result_snapshot JSON NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (idempotency_key, actor_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
