ALTER TABLE order_items
  ADD COLUMN weight_gram INT NULL AFTER discount_allocated,
  ADD COLUMN length_mm INT NULL AFTER weight_gram,
  ADD COLUMN width_mm INT NULL AFTER length_mm,
  ADD COLUMN height_mm INT NULL AFTER width_mm,
  ADD CONSTRAINT ck_items_shipping_dimensions CHECK (
    (weight_gram IS NULL OR (weight_gram BETWEEN 0 AND 1000000))
    AND (
      (length_mm IS NULL AND width_mm IS NULL AND height_mm IS NULL)
      OR (length_mm BETWEEN 1 AND 10000 AND width_mm BETWEEN 1 AND 10000 AND height_mm BETWEEN 1 AND 10000)
    )
  );
