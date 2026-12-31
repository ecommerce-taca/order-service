package com.taca.order.integration;

import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.PaymentStatus;
import com.taca.order.domain.UuidV7;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class InventoryEventConsumer {
    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final ObjectMapper json;
    private final OrderCompensation compensation;

    public InventoryEventConsumer(JdbcTemplate jdbc, OrderRepository orders, ObjectMapper json,
                                  OrderCompensation compensation) {
        this.jdbc = jdbc;
        this.orders = orders;
        this.json = json;
        this.compensation = compensation;
    }

    @KafkaListener(topics = "${order.kafka.inventory-events-topic:inventory.events.v1}",
            autoStartup = "${order.phase3.consumer-enabled:false}")
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void receive(ConsumerRecord<String, String> record) {
        String type = header(record, "event_type");
        String eventId = header(record, "event_id");
        if (type != null && !type.startsWith("inventory.reservation.")) return;
        if (type == null || eventId == null) throw new IllegalArgumentException("Inventory event headers missing");
        JsonNode payload = json.readTree(record.value());
        UUID reservationId = UUID.fromString(payload.path("reservation_id").asText());
        int inserted = jdbc.update("INSERT IGNORE INTO processed_events (event_id,source_topic,processed_at) VALUES (?,?,NOW(6))",
                UuidBinary.encode(UUID.fromString(eventId)), record.topic());
        if (inserted == 0) return;
        if ("inventory.reservation.created".equals(type)) return;
        if (!"inventory.reservation.committed".equals(type)
                && !"inventory.reservation.expired".equals(type)
                && !"inventory.reservation.released".equals(type))
            throw new IllegalArgumentException("Unsupported Inventory event: " + type);
        var orderIds = jdbc.query("SELECT order_id FROM inventory_commit_intents WHERE reservation_id=?",
                (rs, row) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(reservationId));
        if (orderIds.isEmpty()) return; // Checkout may reserve before Order exists.
        if (orderIds.size() != 1) throw new IllegalStateException("Reservation maps to multiple orders");
        UUID orderId = orderIds.getFirst();
        var order = orders.findById(orderId).orElseThrow();
        String intentStatus = jdbc.queryForObject("SELECT status FROM inventory_commit_intents WHERE order_id=?",
                String.class, UuidBinary.encode(orderId));
        if ("inventory.reservation.committed".equals(type)) {
            if (!orderId.toString().equals(payload.path("order_id").asText())
                    || !"COMMITTED".equals(payload.path("status").asText()))
                throw new IllegalStateException("Inventory committed event mismatch");
            if (order.status() == OrderStatus.CANCELLED) {
                jdbc.update("UPDATE inventory_commit_intents SET status='COMMITTED',committed_at=NOW(6),updated_at=NOW(6) WHERE order_id=? AND reservation_id=? AND status IN ('PENDING','EXPIRED')",
                        UuidBinary.encode(orderId), UuidBinary.encode(reservationId));
                jdbc.update("INSERT IGNORE INTO inventory_release_intents (order_id,reservation_id,idempotency_key,status,created_at,updated_at) VALUES (?,?,?,'PENDING',NOW(6),NOW(6))",
                        UuidBinary.encode(orderId), UuidBinary.encode(reservationId), "release-" + orderId);
                return;
            }
            if (!"PENDING".equals(intentStatus)) return;
            if (order.status() != OrderStatus.PENDING_INVENTORY && order.status() != OrderStatus.PENDING_PAYMENT) return;
            if (order.status() == OrderStatus.PENDING_PAYMENT && order.paymentStatus() != PaymentStatus.SUCCESS) return;
            Instant now = Instant.now();
            orders.markInventoryCommitted(orderId, reservationId, now);
            transition(orderId, order.version(), order.status(), OrderStatus.CONFIRMED, now, "order.confirmed");
            return;
        }
        if ("inventory.reservation.released".equals(type)) {
            jdbc.update("UPDATE inventory_release_intents SET status='RELEASED',updated_at=NOW(6) WHERE order_id=? AND reservation_id=? AND status='PENDING'",
                    UuidBinary.encode(orderId), UuidBinary.encode(reservationId));
        }
        if ("COMMITTED".equals(intentStatus) && order.status() == OrderStatus.CONFIRMED
                && "inventory.reservation.released".equals(type)) {
            compensation.cancelGroup(order.checkoutGroupId(), "STOCK_FAILURE", null);
            return;
        }
        if (!"PENDING".equals(intentStatus)) return;
        if (!"EXPIRED".equals(payload.path("status").asText())
                && !"RELEASED".equals(payload.path("status").asText()))
            throw new IllegalStateException("Inventory terminal event mismatch");
        Instant now = Instant.now();
        compensation.cancelGroup(order.checkoutGroupId(), "STOCK_FAILURE", null);
    }

    private void transition(UUID id, long version, OrderStatus from, OrderStatus to,
                            Instant now, String eventType) {
        var order = orders.findById(id).orElseThrow();
        String payload = "order.confirmed".equals(eventType)
                ? OrderEventPayloads.confirmed(json, order, now)
                : OrderEventPayloads.cancelled(json, order, "STOCK_FAILURE", now);
        orders.transition(id, version, from, to, now,
                new OrderHistory(UuidV7.generate(), id, OrderHistory.Type.STATUS_CHANGED,
                        from, to, OrderHistory.Source.SYSTEM, null, now),
                new OutboxEvent(UuidV7.generate(), "ORDER", id, eventType, 1,
                        payload, now));
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
