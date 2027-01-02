ALTER TABLE orders ADD COLUMN shipment_delivered_at DATETIME(6) NULL;
UPDATE orders SET shipment_delivered_at=delivered_at WHERE shipment_status='DELIVERED' AND delivered_at IS NOT NULL;
CREATE INDEX ix_orders_delivery_confirmation ON orders (status, shipment_status, shipment_delivered_at);
