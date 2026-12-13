CREATE TABLE orders (
  id BINARY(16) NOT NULL PRIMARY KEY,
  order_number VARCHAR(32) NOT NULL,
  checkout_group_id BINARY(16) NOT NULL,
  buyer_user_id BINARY(16) NOT NULL,
  buyer_email VARCHAR(254) NOT NULL,
  shop_id BINARY(16) NOT NULL,
  shop_name_snapshot VARCHAR(255) NOT NULL,
  status VARCHAR(32) NOT NULL,
  subtotal BIGINT NOT NULL,
  shop_discount BIGINT NOT NULL,
  platform_discount BIGINT NOT NULL,
  shipping_fee BIGINT NOT NULL,
  freeship_discount BIGINT NOT NULL,
  discount BIGINT NOT NULL,
  tax BIGINT NOT NULL,
  grand_total BIGINT NOT NULL,
  absorbed_amount BIGINT NOT NULL DEFAULT 0,
  payment_method VARCHAR(16) NOT NULL,
  payment_status VARCHAR(32) NOT NULL,
  payment_id BINARY(16) NULL,
  address_snapshot JSON NOT NULL,
  reservation_id BINARY(16) NULL,
  shipment_id BINARY(16) NULL,
  shipment_status VARCHAR(32) NULL,
  carrier VARCHAR(64) NULL,
  tracking_code VARCHAR(128) NULL,
  cancellation_reason VARCHAR(32) NULL,
  created_at DATETIME(6) NOT NULL,
  placed_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  delivered_at DATETIME(6) NULL,
  version BIGINT NOT NULL DEFAULT 0,
  CONSTRAINT uq_orders_number UNIQUE (order_number),
  CONSTRAINT ck_orders_money CHECK (subtotal >= 0 AND shop_discount >= 0 AND platform_discount >= 0 AND shipping_fee >= 0 AND freeship_discount >= 0 AND discount >= 0 AND tax >= 0 AND grand_total >= 1 AND absorbed_amount >= 0 AND discount = shop_discount + platform_discount AND grand_total = subtotal - discount + shipping_fee - freeship_discount),
  CONSTRAINT ck_orders_version CHECK (version >= 0),
  CONSTRAINT ck_orders_method CHECK (payment_method IN ('VNPAY','COD')),
  CONSTRAINT ck_orders_status CHECK (status IN ('PENDING_PAYMENT','CONFIRMED','PROCESSING','SHIPPED','DELIVERED','CANCELLED')),
  INDEX ix_orders_buyer_created (buyer_user_id, created_at),
  INDEX ix_orders_shop_status_created (shop_id, status, created_at),
  INDEX ix_orders_group (checkout_group_id),
  INDEX ix_orders_status_updated (status, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE order_items (
  id BINARY(16) NOT NULL PRIMARY KEY,
  order_id BINARY(16) NOT NULL,
  product_id BINARY(16) NOT NULL,
  sku_id BINARY(16) NOT NULL,
  shop_id BINARY(16) NOT NULL,
  title_snapshot VARCHAR(255) NOT NULL,
  variant_label_snapshot VARCHAR(255) NULL,
  seller_sku_snapshot VARCHAR(128) NULL,
  unit_price BIGINT NOT NULL,
  quantity INT NOT NULL,
  line_total BIGINT NOT NULL,
  tax_rate_bps INT NOT NULL,
  tax_amount BIGINT NOT NULL,
  discount_allocated BIGINT NOT NULL,
  created_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_items_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT ck_items_money CHECK (unit_price >= 0 AND quantity BETWEEN 1 AND 999 AND line_total = unit_price * quantity AND tax_rate_bps BETWEEN 0 AND 10000 AND tax_amount >= 0 AND discount_allocated >= 0),
  INDEX ix_items_order (order_id),
  INDEX ix_items_sku_created (sku_id, created_at),
  INDEX ix_items_product_created (product_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE order_vouchers (
  id BINARY(16) NOT NULL PRIMARY KEY,
  order_id BINARY(16) NOT NULL,
  voucher_id BINARY(16) NOT NULL,
  scope VARCHAR(16) NOT NULL,
  code_snapshot VARCHAR(32) NOT NULL,
  discount_amount BIGINT NOT NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_vouchers_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT uq_vouchers_order_scope UNIQUE (order_id, scope),
  CONSTRAINT ck_vouchers_amount CHECK (discount_amount >= 0),
  CONSTRAINT ck_vouchers_scope CHECK (scope IN ('PLATFORM','SHOP','FREESHIP')),
  INDEX ix_vouchers_ref_created (voucher_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE invoices (
  id BINARY(16) NOT NULL PRIMARY KEY,
  order_id BINARY(16) NOT NULL,
  invoice_number VARCHAR(64) NULL,
  status VARCHAR(16) NOT NULL,
  total_amount BIGINT NOT NULL,
  tax_breakdown JSON NOT NULL,
  pdf_url VARCHAR(2048) NULL,
  issued_at DATETIME(6) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_invoices_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT uq_invoices_order UNIQUE (order_id),
  CONSTRAINT uq_invoices_number UNIQUE (invoice_number),
  CONSTRAINT ck_invoices_status CHECK (status IN ('PENDING','ISSUED','VOIDED')),
  CONSTRAINT ck_invoices_total CHECK (total_amount >= 1),
  INDEX ix_invoices_status_issued (status, issued_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE order_status_history (
  id BINARY(16) NOT NULL PRIMARY KEY,
  order_id BINARY(16) NOT NULL,
  type VARCHAR(32) NOT NULL,
  from_status VARCHAR(32) NULL,
  to_status VARCHAR(32) NULL,
  source VARCHAR(16) NOT NULL,
  detail JSON NULL,
  occurred_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_history_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT ck_history_type CHECK (type IN ('STATUS_CHANGED','AMOUNT_ADJUSTED','VOUCHER_ADJUSTED','DELIVERY_FAILED')),
  INDEX ix_history_order_occurred (order_id, occurred_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE voucher_recalc_requests (
  order_id BINARY(16) NOT NULL PRIMARY KEY,
  checkout_group_id BINARY(16) NOT NULL,
  idempotency_key VARCHAR(128) NOT NULL,
  status VARCHAR(16) NOT NULL,
  attempt_count INT NOT NULL DEFAULT 0,
  last_error VARCHAR(1024) NULL,
  next_attempt_at DATETIME(6) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  CONSTRAINT fk_recalc_order FOREIGN KEY (order_id) REFERENCES orders(id),
  CONSTRAINT ck_recalc_status CHECK (status IN ('PENDING','DONE')),
  CONSTRAINT ck_recalc_attempts CHECK (attempt_count >= 0),
  INDEX ix_recalc_status_next (status, next_attempt_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE processed_events (
  event_id BINARY(16) NOT NULL PRIMARY KEY,
  source_topic VARCHAR(255) NOT NULL,
  processed_at DATETIME(6) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE outbox_events (
  event_id BINARY(16) NOT NULL PRIMARY KEY,
  aggregate_type VARCHAR(64) NOT NULL,
  aggregate_id BINARY(16) NOT NULL,
  event_type VARCHAR(128) NOT NULL,
  schema_version INT NOT NULL,
  payload JSON NOT NULL,
  occurred_at DATETIME(6) NOT NULL,
  published_at DATETIME(6) NULL,
  attempt_count INT NOT NULL DEFAULT 0,
  last_error VARCHAR(1024) NULL,
  dlq_at DATETIME(6) NULL,
  CONSTRAINT ck_outbox_counts CHECK (schema_version >= 1 AND attempt_count >= 0),
  INDEX ix_outbox_publish (published_at, occurred_at),
  INDEX ix_outbox_aggregate (aggregate_type, aggregate_id, occurred_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE idempotency_keys (
  `key` VARCHAR(128) NOT NULL,
  user_id BINARY(16) NOT NULL,
  operation VARCHAR(32) NOT NULL,
  request_hash CHAR(64) NOT NULL,
  response_snapshot JSON NULL,
  status VARCHAR(16) NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  PRIMARY KEY (`key`, user_id, operation),
  CONSTRAINT ck_idempotency_operation CHECK (operation IN ('CREATE_ORDERS','CANCEL','FULFILL','BULK_ACCEPT')),
  INDEX ix_idempotency_expires (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
