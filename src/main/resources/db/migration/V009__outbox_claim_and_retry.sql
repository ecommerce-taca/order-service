ALTER TABLE outbox_events
  ADD COLUMN claim_token BINARY(16) NULL,
  ADD COLUMN claim_until DATETIME(6) NULL,
  ADD COLUMN next_attempt_at DATETIME(6) NULL,
  ADD INDEX ix_outbox_due (published_at, dlq_at, next_attempt_at, claim_until, occurred_at);
