package com.taca.order.fulfillment;

import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.UuidBinary;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "order.phase3.enabled", havingValue = "true")
public class ShipmentReconciler {
    private static final Logger log = LoggerFactory.getLogger(ShipmentReconciler.class);
    private final JdbcTemplate jdbc;
    private final FulfillmentService fulfillment;
    public ShipmentReconciler(JdbcTemplate jdbc, FulfillmentService fulfillment) {
        this.jdbc = jdbc; this.fulfillment = fulfillment;
    }
    @Scheduled(fixedDelayString = "${order.phase3.poll-ms:5000}")
    public void process() {
        for (UUID id : jdbc.query("SELECT order_id FROM shipment_create_intents WHERE status='PENDING_RECONCILIATION' "
                        + "AND (next_reconcile_at IS NULL OR next_reconcile_at<=NOW(6)) LIMIT 20",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) {
            var rows = jdbc.query("SELECT idempotency_key,request_snapshot FROM shipment_create_intents WHERE order_id=? AND status='PENDING_RECONCILIATION'",
                    (rs, n) -> new Intent(rs.getString(1), rs.getString(2)), UuidBinary.encode(id));
            if (rows.isEmpty() || rows.getFirst().body() == null) continue;
            try {
                var result = fulfillment.reconcile(id, rows.getFirst().key(), rows.getFirst().body());
                if (result.httpStatus() == 202) retry(id, "WAITING_SHIPMENT");
            } catch (OrderRequestException ex) {
                if ("SHIPMENT_CARRIER_UNAVAILABLE_FOR_ORDER".equals(ex.code())) {
                    log.warn("Shipment reconciliation cleared unavailable carrier intent: order_id={}, code={}", id, ex.code());
                    continue;
                }
                if (!FulfillmentService.isRetryableCreateError(ex)) {
                    log.warn("Shipment reconciliation terminated permanently: order_id={}, code={}, status={}",
                            id, ex.code(), ex.status().value());
                    continue;
                }
                retry(id, "SHIPMENT_UNAVAILABLE");
            } catch (RuntimeException ex) { retry(id, "SHIPMENT_UNAVAILABLE"); }
        }
    }
    private void retry(UUID id, String error) {
        int updated = jdbc.update("UPDATE shipment_create_intents SET attempt_count=attempt_count+1,"
                        + "next_reconcile_at=DATE_ADD(NOW(6),INTERVAL LEAST(300,POW(2,LEAST(attempt_count,8))) SECOND),"
                        + "last_error=?,updated_at=NOW(6) WHERE order_id=? AND status='PENDING_RECONCILIATION'",
                error, UuidBinary.encode(id));
        if (updated == 0) {
            log.warn("Shipment reconciliation retry update matched 0 rows (intent state changed or missing): order_id={}, error={}",
                    id, error);
        }
    }
    private record Intent(String key, String body) { }
}
