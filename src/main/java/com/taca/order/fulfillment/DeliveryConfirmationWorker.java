package com.taca.order.fulfillment;

import com.taca.order.persistence.UuidBinary;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "order.phase3.enabled", havingValue = "true")
public class DeliveryConfirmationWorker {
    private static final Logger log = LoggerFactory.getLogger(DeliveryConfirmationWorker.class);
    private final JdbcTemplate jdbc;
    private final DeliveryConfirmationService service;
    private final int autoConfirmDays;

    public DeliveryConfirmationWorker(JdbcTemplate jdbc, DeliveryConfirmationService service,
            @Value("${order.delivery.auto-confirm-days:7}") int autoConfirmDays) {
        if (autoConfirmDays < 1) throw new IllegalArgumentException("auto-confirm-days must be positive");
        this.jdbc = jdbc;
        this.service = service;
        this.autoConfirmDays = autoConfirmDays;
    }

    @Scheduled(fixedDelayString = "${order.delivery.poll-ms:60000}")
    public void process() {
        Instant deadline = Instant.now().minus(Duration.ofDays(autoConfirmDays));
        for (UUID id : jdbc.query("SELECT id FROM orders WHERE status='SHIPPED' AND shipment_status='DELIVERED' "
                        + "AND shipment_delivered_at<=? ORDER BY shipment_delivered_at LIMIT 100",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), Timestamp.from(deadline))) {
            try { service.confirmAfterDeadline(id, deadline); }
            catch (RuntimeException ex) { log.error("Could not auto-confirm delivery for order {}", id, ex); }
        }
    }
}
