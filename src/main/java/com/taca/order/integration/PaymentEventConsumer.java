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
import java.util.Map;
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
public class PaymentEventConsumer {
    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final ObjectMapper json;
    private final OrderCompensation compensation;

    public PaymentEventConsumer(JdbcTemplate jdbc, OrderRepository orders, ObjectMapper json,
                                OrderCompensation compensation) {
        this.jdbc = jdbc;
        this.orders = orders;
        this.json = json;
        this.compensation = compensation;
    }

    @KafkaListener(topics = "${order.kafka.payment-events-topic:payment.events.v1}",
            autoStartup = "${order.phase3.consumer-enabled:false}")
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void receive(ConsumerRecord<String, String> record) {
        String type = header(record, "event_type");
        String id = header(record, "event_id");
        if (type == null || id == null) throw new IllegalArgumentException("Payment event headers missing");
        UUID eventId = UUID.fromString(id);
        JsonNode event = json.readTree(record.value());
        JsonNode idNode = event.path("paymentId");
        UUID paymentId = UUID.fromString(idNode.isObject() ? idNode.path("value").asText() : idNode.asText());
        int inserted = jdbc.update("INSERT IGNORE INTO processed_events (event_id,source_topic,processed_at) VALUES (?,?,NOW(6))",
                UuidBinary.encode(eventId), record.topic());
        if (inserted == 0) return;
        var groupIds = jdbc.query("SELECT checkout_group_id FROM payment_create_intents WHERE payment_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(paymentId));
        UUID group;
        if ("payment.created".equals(type)) {
            group = UUID.fromString(event.path("checkoutGroupId").path("value").asText());
            var expectedOrders = jdbc.query("SELECT id FROM orders WHERE checkout_group_id=?",
                    (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(group));
            var actualOrders = new java.util.HashSet<UUID>();
            event.path("orderIds").forEach(node -> actualOrders.add(UUID.fromString(node.path("value").asText())));
            if (expectedOrders.isEmpty() || !new java.util.HashSet<>(expectedOrders).equals(actualOrders))
                throw new IllegalStateException("Payment created order IDs mismatch");
            Long conflicting = jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE checkout_group_id=? AND payment_id IS NOT NULL AND payment_id<>?",
                    Long.class, UuidBinary.encode(group), UuidBinary.encode(paymentId));
            if (conflicting == null || conflicting != 0) throw new IllegalStateException("Conflicting payment id");
            int updated = jdbc.update("UPDATE orders SET payment_id=?,updated_at=NOW(6) WHERE checkout_group_id=? AND (payment_id IS NULL OR payment_id=?)",
                    UuidBinary.encode(paymentId), UuidBinary.encode(group), UuidBinary.encode(paymentId));
            if (updated == 0) throw new IllegalStateException("Unknown checkout group or conflicting payment id");
            jdbc.update("UPDATE payment_create_intents SET payment_id=?,updated_at=NOW(6) WHERE checkout_group_id=? AND (payment_id IS NULL OR payment_id=?)",
                    UuidBinary.encode(paymentId), UuidBinary.encode(group), UuidBinary.encode(paymentId));
            if ("COD".equals(orders.findById(expectedOrders.getFirst()).orElseThrow().paymentMethod())) {
                var cancelled = expectedOrders.stream().filter(orderId ->
                        orders.findById(orderId).orElseThrow().status() == OrderStatus.CANCELLED).toList();
                if (cancelled.size() == expectedOrders.size()) compensation.scheduleCodVoid(group, paymentId);
                else cancelled.forEach(orderId -> compensation.scheduleCodOrderVoid(orderId, paymentId));
            }
            return;
        }
        if (groupIds.size() != 1) throw new IllegalStateException("Unknown payment id; retry after create reconciliation");
        group = groupIds.getFirst();
        // Lock order invariant: orders (ORDER BY id) -> downstream intent/outbox rows.
        var orderIds = jdbc.query("SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(group));
        boolean cod = !orderIds.isEmpty() && "COD".equals(orders.findById(orderIds.getFirst()).orElseThrow().paymentMethod());
        if ("payment.cod_order_captured".equals(type) || "payment.cod_order_failed".equals(type)) {
            if (!cod) throw new IllegalStateException("COD order result for non-COD payment");
            JsonNode orderNode = event.path("orderId");
            UUID orderId = UUID.fromString(orderNode.isObject() ? orderNode.path("value").asText() : orderNode.asText());
            if (!orderIds.contains(orderId)) throw new IllegalStateException("COD order does not belong to payment");
            var order = orders.findById(orderId).orElseThrow();
            if ("payment.cod_order_captured".equals(type)) {
                JsonNode codAmountNode = event.path("capturedAmount");
                long captured = codAmountNode.isObject() ? codAmountNode.path("amount").asLong(-1) : codAmountNode.asLong(-1);
                boolean carrierDelivered = order.status() == OrderStatus.SHIPPED && Integer.valueOf(1).equals(
                        jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE id=? AND shipment_status='DELIVERED' "
                                        + "AND shipment_delivered_at IS NOT NULL",
                                Integer.class, UuidBinary.encode(orderId)));
                if (!(order.status() == OrderStatus.DELIVERED || carrierDelivered)
                        || captured != order.amounts().grandTotal())
                    throw new IllegalStateException("COD capture status or amount mismatch");
                if (order.paymentStatus() == PaymentStatus.SUCCESS || order.paymentStatus() == PaymentStatus.REFUNDED)
                    return;
                int updated = jdbc.update("UPDATE orders SET payment_status='SUCCESS',updated_at=NOW(6) "
                                + "WHERE id=? AND payment_id=? AND payment_status NOT IN ('SUCCESS','REFUNDED')",
                        UuidBinary.encode(orderId), UuidBinary.encode(paymentId));
                if (updated == 1) emitPaid(orderId, paymentId, captured, event);
            } else {
                if (event.path("failureCode").asText().isBlank()) throw new IllegalStateException("COD failure code missing");
                if (order.paymentStatus() == PaymentStatus.SUCCESS) return;
                jdbc.update("UPDATE orders SET payment_status='FAILED',updated_at=NOW(6) WHERE id=? AND payment_id=?",
                        UuidBinary.encode(orderId), UuidBinary.encode(paymentId));
            }
        } else if (cod && ("payment.succeeded".equals(type) || "payment.failed".equals(type))) {
            // Aggregate COD result has no order_id. Per-order events above own the projection.
            return;
        } else if ("payment.succeeded".equals(type)) {
            JsonNode amountNode = event.path("capturedAmount");
            long captured = amountNode.isObject() ? amountNode.path("amount").asLong(-1) : amountNode.asLong(-1);
            Long expected = jdbc.queryForObject("SELECT SUM(grand_total) FROM orders WHERE checkout_group_id=?",
                    Long.class, UuidBinary.encode(group));
            if (expected == null || captured != expected) throw new IllegalStateException("Payment amount mismatch");
            if (orderIds.stream().anyMatch(orderId -> orders.findById(orderId).orElseThrow().paymentStatus() == PaymentStatus.REFUNDED))
                return;
            boolean cancelled = orderIds.stream().anyMatch(orderId -> orders.findById(orderId).orElseThrow().status() == OrderStatus.CANCELLED);
            for (UUID orderId : orderIds) {
                var order = orders.findById(orderId).orElseThrow();
                int updated = jdbc.update("UPDATE orders SET payment_status='SUCCESS',updated_at=NOW(6) "
                                + "WHERE id=? AND payment_id=? AND payment_status NOT IN ('SUCCESS','REFUNDED')",
                        UuidBinary.encode(orderId), UuidBinary.encode(paymentId));
                if (!cancelled && order.status() != OrderStatus.CANCELLED && updated == 1)
                    emitPaid(orderId, paymentId, order.amounts().grandTotal(), event);
                if (!cancelled && order.status() == OrderStatus.PENDING_PAYMENT) {
                    jdbc.update("INSERT IGNORE INTO inventory_commit_intents (order_id,reservation_id,idempotency_key,status,reservation_expires_at,created_at,updated_at) SELECT id,reservation_id,CONCAT('commit-',LOWER(HEX(id))),'PENDING',reservation_expires_at,NOW(6),NOW(6) FROM orders WHERE id=? AND reservation_id IS NOT NULL AND reservation_expires_at IS NOT NULL",
                            UuidBinary.encode(orderId));
                }
            }
            if (cancelled) compensation.cancelGroup(group, "LATE_PAYMENT_AFTER_CANCEL", paymentId);
        } else if ("payment.failed".equals(type) || "payment.expired".equals(type)) {
            PaymentStatus status = "payment.failed".equals(type) ? PaymentStatus.FAILED : PaymentStatus.EXPIRED;
            for (UUID orderId : orderIds) {
                var order = orders.findById(orderId).orElseThrow();
                if (order.paymentStatus() == PaymentStatus.SUCCESS || order.paymentStatus() == PaymentStatus.REFUNDED) continue;
                jdbc.update("UPDATE orders SET payment_status=?,updated_at=NOW(6) WHERE id=? AND payment_id=?",
                        status.name(), UuidBinary.encode(orderId), UuidBinary.encode(paymentId));
            }
            if (orderIds.stream().anyMatch(orderId -> orders.findById(orderId).orElseThrow().status() == OrderStatus.PENDING_PAYMENT))
                compensation.cancelGroup(group, status.name(), null);
        } else if ("payment.refunded".equals(type)) {
            String newStatus = event.path("newStatus").asText();
            if ("REFUNDED".equals(newStatus)) {
                for (UUID orderId : orderIds)
                    jdbc.update("UPDATE orders SET payment_status='REFUNDED',updated_at=NOW(6) WHERE id=? AND payment_id=?",
                            UuidBinary.encode(orderId), UuidBinary.encode(paymentId));
                if (orderIds.stream().anyMatch(orderId -> orders.findById(orderId).orElseThrow().status() == OrderStatus.PENDING_PAYMENT))
                    compensation.cancelGroup(group, "PAYMENT_REFUNDED", null);
            } else if (!"PARTIALLY_REFUNDED".equals(newStatus)) {
                throw new IllegalStateException("Unknown refund status");
            }
        } else {
            throw new IllegalArgumentException("Unsupported Payment event type: " + type);
        }
    }

    private void emitPaid(UUID orderId, UUID paymentId, long amount, JsonNode paymentEvent) {
        appendOrderPaid(orders, json, orderId, paymentId, amount,
                Instant.parse(paymentEvent.path("occurredAt").asText()));
    }

    static void appendOrderPaid(OrderRepository orders, ObjectMapper json, UUID orderId, UUID paymentId,
                                long amount, Instant occurredAt) {
        var order = orders.findById(orderId).orElseThrow();
        Map<String, Object> buyer = new java.util.LinkedHashMap<>();
        buyer.put("user_id", order.buyerUserId().toString());
        buyer.put("email", order.buyerEmail());
        orders.appendOutbox(new OutboxEvent(UuidV7.generate(), "ORDER", orderId, "order.paid", 1,
                json.writeValueAsString(Map.of("order_id", orderId.toString(),
                        "order_code", order.orderNumber(), "amount", amount, "buyer", buyer,
                        "payment_id", paymentId.toString(), "paid_at", occurredAt.toString())), occurredAt));
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
