CREATE TABLE checkout_creation_fences (
  checkout_group_id BINARY(16) NOT NULL PRIMARY KEY,
  state VARCHAR(16) NOT NULL,
  updated_at DATETIME(6) NOT NULL
);
