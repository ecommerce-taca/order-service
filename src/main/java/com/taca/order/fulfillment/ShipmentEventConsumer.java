package com.taca.order.fulfillment;

import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.UuidV7;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(name = "order.phase3.consumer-enabled", havingValue = "true")
public class ShipmentEventConsumer {
    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final ObjectMapper json;
    public ShipmentEventConsumer(JdbcTemplate jdbc, OrderRepository orders, ObjectMapper json) {
        this.jdbc = jdbc; this.orders = orders; this.json = json;
    }
    @KafkaListener(topics = "${order.kafka.shipment-events-topic:shipment.events.v1}")
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void receive(ConsumerRecord<String, String> record) {
        JsonNode root = json.readTree(record.value());
        UUID eventId = UUID.fromString(root.path("event_id").asText());
        String type = root.path("event_type").asText();
        JsonNode payload = root.path("payload");
        UUID orderId = UUID.fromString(payload.path("order_id").asText());
        UUID shipmentId = ShipmentIdCodec.parse(payload.path("shipment_id").asText());
        int inserted = jdbc.update("INSERT IGNORE INTO processed_events (event_id,source_topic,processed_at) VALUES (?,?,NOW(6))",
                UuidBinary.encode(eventId), record.topic());
        if (inserted == 0) return;
        // Lock order row before reading state/version/shipment mapping to serialize with concurrent updates.
        var locked = jdbc.query("SELECT shipment_id,shipment_status FROM orders WHERE id=? FOR UPDATE",
                (rs, n) -> new LockedOrder(rs.getBytes(1), rs.getString(2)), UuidBinary.encode(orderId));
        if (locked.isEmpty()) throw new IllegalStateException("Unknown shipment order");
        var order = orders.findById(orderId).orElseThrow(() -> new IllegalStateException("Unknown shipment order"));
        if (order.status() == OrderStatus.CANCELLED) return;
        String eventShop = payload.path("shop_id").asText();
        if (!eventShop.isBlank() && !order.shopId().toString().equals(eventShop))
            throw new IllegalStateException("Shipment shop mismatch");
        byte[] currentShipment = locked.getFirst().shipmentId();
        String currentShipmentStatus = locked.getFirst().shipmentStatus();
        if (currentShipment == null && jdbc.queryForObject(
                "SELECT COUNT(*) FROM shipment_create_intents WHERE order_id=?", Integer.class, UuidBinary.encode(orderId)) == 0)
            throw new IllegalStateException("Shipment without create intent");
        if (currentShipment != null && !shipmentId.equals(UuidBinary.decode(currentShipment)))
            throw new IllegalStateException("Shipment id conflict");
        String state = payload.path("new_status").asText(payload.path("status").asText());
        String carrier = payload.path("carrier").asText();
        String tracking = payload.path("tracking_code").asText();
        boolean isDeliveredEvent = "shipment.delivered".equals(type);
        boolean deliveredBlockedByTerminal = isDeliveredEvent
                && ("CANCELLED".equals(currentShipmentStatus) || "RETURNED".equals(currentShipmentStatus));
        boolean canShip = (isDeliveredEvent && !deliveredBlockedByTerminal)
                || (("shipment.created".equals(type)
                        || ("shipment.status_changed".equals(type)
                                && List.of("CREATED", "PICKED_UP", "IN_TRANSIT").contains(state)))
                        && !tracking.isBlank());
        if (canShip && order.status() == OrderStatus.PROCESSING) {
            Instant now = Instant.now();
            Map<String, Object> shippedPayload = new LinkedHashMap<>();
            shippedPayload.put("order_id", orderId.toString());
            shippedPayload.put("shipment_id", ShipmentIdCodec.format(shipmentId));
            shippedPayload.put("carrier", carrier);
            if (!tracking.isBlank()) shippedPayload.put("tracking_code", tracking);
            shippedPayload.put("shipped_at", now.toString());
            orders.transition(orderId, order.version(), OrderStatus.PROCESSING, OrderStatus.SHIPPED, now,
                    new OrderHistory(UuidV7.generate(), orderId, OrderHistory.Type.STATUS_CHANGED,
                            OrderStatus.PROCESSING, OrderStatus.SHIPPED, OrderHistory.Source.SHIPMENT, null, now),
                    new OutboxEvent(UuidV7.generate(), "ORDER", orderId, "order.shipped", 1,
                            json.writeValueAsString(shippedPayload), now));
            jdbc.update("UPDATE shipment_create_intents SET status='COMPLETED',shipment_id=?,updated_at=NOW(6) "
                    + "WHERE order_id=? AND status='PENDING_RECONCILIATION'", UuidBinary.encode(shipmentId), UuidBinary.encode(orderId));
        }
        var current = orders.findById(orderId).orElseThrow();
        if (isDeliveredEvent && !deliveredBlockedByTerminal && current.status() == OrderStatus.SHIPPED) {
            String deliveredRaw = payload.path("delivered_at").asText();
            Instant at = deliveredRaw.isBlank() ? eventTime(payload, root) : Instant.parse(deliveredRaw);
            jdbc.update("UPDATE orders SET shipment_delivered_at=COALESCE(shipment_delivered_at,?) WHERE id=?",
                    java.sql.Timestamp.from(at), UuidBinary.encode(orderId));
        } else if ("shipment.failed".equals(type) && current.status() != OrderStatus.DELIVERED
                && !List.of("DELIVERED", "CANCELLED", "RETURNED", "RETURNING").contains(
                        currentShipmentStatus == null ? "" : currentShipmentStatus)) {
            Instant at = eventTime(payload, root);
            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("shipment_id", ShipmentIdCodec.format(shipmentId));
            String reason = payload.path("reason").asText();
            if (!reason.isBlank()) detail.put("reason", reason);
            jdbc.update("INSERT INTO order_status_history (id, order_id, type, from_status, to_status, source, detail, occurred_at) "
                            + "VALUES (?,?,?,?,?,?,?,?)",
                    UuidBinary.encode(UuidV7.generate()), UuidBinary.encode(orderId),
                    OrderHistory.Type.DELIVERY_FAILED.name(), current.status().name(), null,
                    OrderHistory.Source.SHIPMENT.name(), json.writeValueAsString(detail), Timestamp.from(at));
        }
        if (isDeliveredEvent) state = "DELIVERED";
        if (shouldUpdateShipmentStatus(currentShipmentStatus, state)) {
            jdbc.update("UPDATE orders SET shipment_id=?,shipment_status=?,"
                            + "carrier=COALESCE(NULLIF(?,''),carrier),tracking_code=COALESCE(NULLIF(?,''),tracking_code) WHERE id=?",
                    UuidBinary.encode(shipmentId), state, carrier, tracking, UuidBinary.encode(orderId));
        } else if (currentShipment == null || !tracking.isBlank() || !carrier.isBlank()) {
            jdbc.update("UPDATE orders SET shipment_id=COALESCE(shipment_id,?),"
                            + "carrier=COALESCE(NULLIF(?,''),carrier),tracking_code=COALESCE(NULLIF(?,''),tracking_code) WHERE id=?",
                    UuidBinary.encode(shipmentId), carrier, tracking, UuidBinary.encode(orderId));
        }
    }

    private static Instant eventTime(JsonNode payload, JsonNode root) {
        String value = payload.path("occurred_at").asText();
        if (value.isBlank()) value = root.path("occurred_at").asText();
        return value.isBlank() ? Instant.now() : Instant.parse(value);
    }

    private static final Map<String, List<String>> ALLOWED_SHIPMENT_TRANSITIONS = Map.of(
            "PENDING_RECONCILIATION", List.of("CREATED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "CANCELLED", "RETURNING", "RETURNED"),
            "CREATED", List.of("PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "CANCELLED", "RETURNING", "RETURNED"),
            "PICKED_UP", List.of("IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "RETURNING", "RETURNED"),
            "IN_TRANSIT", List.of("OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "RETURNING", "RETURNED"),
            "OUT_FOR_DELIVERY", List.of("DELIVERED", "FAILED", "RETURNING", "RETURNED"),
            "FAILED", List.of("IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "RETURNING", "RETURNED"),
            "RETURNING", List.of("RETURNED"),
            "DELIVERED", List.of(),
            "CANCELLED", List.of(),
            "RETURNED", List.of()
    );

    static boolean shouldUpdateShipmentStatus(String currentStatus, String nextStatus) {
        if (nextStatus == null || nextStatus.isBlank()) return false;
        if (!ALLOWED_SHIPMENT_TRANSITIONS.containsKey(nextStatus)) return false;
        if (currentStatus == null || currentStatus.isBlank()) return true;
        if (currentStatus.equals(nextStatus)) return false;
        return ALLOWED_SHIPMENT_TRANSITIONS.getOrDefault(currentStatus, List.of()).contains(nextStatus);
    }

    private record LockedOrder(byte[] shipmentId, String shipmentStatus) { }
}
