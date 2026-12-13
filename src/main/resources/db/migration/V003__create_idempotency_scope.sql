CREATE UNIQUE INDEX uq_idempotency_operation_key ON idempotency_keys (operation, `key`);
