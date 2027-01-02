package com.taca.order.integration;

import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.UuidV7;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Component
public class OrderCompensation {
    private static final Logger log = LoggerFactory.getLogger(OrderCompensation.class);
    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final ObjectMapper json;

    public OrderCompensation(JdbcTemplate jdbc, OrderRepository orders, ObjectMapper json) {
        this.jdbc = jdbc;
        this.orders = orders;
        this.json = json;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void cancelGroup(UUID groupId, String reason, UUID capturedPaymentId) {
        cancelGroup(groupId, reason, capturedPaymentId, null);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void cancelGroup(UUID groupId, String reason, UUID capturedPaymentId, UUID preferredRecalcOrderId) {
        // Lock order invariant: orders (ORDER BY id) -> voucher_recalc_requests (ORDER BY order_id).
        List<UUID> ids = jdbc.query("SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(groupId));
        if (ids.isEmpty()) throw new IllegalStateException("Unknown checkout group");
        Instant now = Instant.now();
        for (UUID id : ids) {
            var order = orders.findById(id).orElseThrow();
            if (order.status() == OrderStatus.SHIPPED || order.status() == OrderStatus.DELIVERED)
                throw new IllegalStateException("Cannot compensate fulfilled checkout group");
            if (order.status() != OrderStatus.CANCELLED) {
                orders.transition(id, order.version(), order.status(), OrderStatus.CANCELLED, now,
                        new OrderHistory(UuidV7.generate(), id, OrderHistory.Type.STATUS_CHANGED,
                                order.status(), OrderStatus.CANCELLED, OrderHistory.Source.SYSTEM,
                                json.writeValueAsString(Map.of("reason", reason)), now),
                        new OutboxEvent(UuidV7.generate(), "ORDER", id, "order.cancelled", 1,
                                OrderEventPayloads.cancelled(json, order, reason, now), now));
            }
            jdbc.update("UPDATE inventory_commit_intents SET status='EXPIRED',updated_at=NOW(6) WHERE order_id=? AND status='PENDING'",
                    UuidBinary.encode(id));
            jdbc.update("INSERT IGNORE INTO inventory_release_intents (order_id,reservation_id,idempotency_key,status,created_at,updated_at) "
                            + "SELECT id,reservation_id,CONCAT('release-',LOWER(HEX(id))),'PENDING',NOW(6),NOW(6) "
                            + "FROM orders WHERE id=? AND reservation_id IS NOT NULL",
                    UuidBinary.encode(id));
        }
        if (capturedPaymentId == null) {
            var paidIds = jdbc.query("SELECT DISTINCT payment_id FROM orders WHERE checkout_group_id=? "
                            + "AND payment_status='SUCCESS' AND payment_id IS NOT NULL",
                    (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(groupId));
            if (!paidIds.isEmpty()) capturedPaymentId = paidIds.getFirst();
        }
        if (capturedPaymentId != null) scheduleRefund(groupId, ids.getFirst(), capturedPaymentId, reason);
        var first = orders.findById(ids.getFirst()).orElseThrow();
        if ("COD".equals(first.paymentMethod())) {
            var created = jdbc.query("SELECT payment_id FROM orders WHERE checkout_group_id=? AND payment_id IS NOT NULL LIMIT 1",
                    (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(groupId));
            if (!created.isEmpty()) scheduleCodVoid(groupId, created.getFirst());
        }
        scheduleVoucherRecalc(groupId, preferredRecalcOrderId, now);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void scheduleVoucherRecalc(UUID groupId, UUID preferredOrderId, Instant now) {
        var groupOrders = jdbc.query(
                "SELECT id,status,payment_status FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE",
                (rs, row) -> new GroupOrder(UuidBinary.decode(rs.getBytes(1)), rs.getString(2), rs.getString(3)),
                UuidBinary.encode(groupId));
        var cancelledIds = groupOrders.stream()
                .filter(o -> "CANCELLED".equals(o.status()))
                .map(o -> o.id().toString())
                .toList();
        if (cancelledIds.isEmpty()) return;
        // Lock order invariant: orders (ORDER BY id) -> voucher_recalc_requests (ORDER BY order_id).
        var existingRows = jdbc.query(
                "SELECT order_id,status,request_snapshot FROM voucher_recalc_requests WHERE checkout_group_id=? ORDER BY order_id FOR UPDATE",
                (rs, row) -> new ExistingRecalc(UuidBinary.decode(rs.getBytes(1)), rs.getString(2), rs.getString(3)),
                UuidBinary.encode(groupId));
        // v1 invariant: cancelled_order_ids uniquely defines the cancellation set to recalculate.
        // Either a PENDING row will process it or a DONE row has already processed it.
        if (existingRows.stream().anyMatch(row -> covers(row.snapshot(), cancelledIds))) return;
        var usedOrderIds = existingRows.stream().map(ExistingRecalc::orderId).collect(java.util.stream.Collectors.toSet());
        UUID ownerOrderId = null;
        if (preferredOrderId != null
                && cancelledIds.contains(preferredOrderId.toString())
                && !usedOrderIds.contains(preferredOrderId)) {
            ownerOrderId = preferredOrderId;
        } else {
            ownerOrderId = groupOrders.stream()
                    .map(GroupOrder::id)
                    .filter(id -> !usedOrderIds.contains(id))
                    .findFirst()
                    .orElse(null);
        }
        if (ownerOrderId == null) {
            var diagnostics = existingRows.stream()
                    .map(row -> row.orderId() + "(status=" + row.status()
                            + ",snapshot=" + snapshotState(row.snapshot(), cancelledIds) + ")")
                    .toList();
            log.error("Cannot schedule voucher recalc: no available owner order. checkout_group_id={}, "
                    + "cancelled_order_ids={}, existing_requests={}", groupId, cancelledIds, diagnostics);
            throw new IllegalStateException(
                    "No available owner order for voucher recalculation in checkout group " + groupId);
        }
        var remaining = groupOrders.stream()
                .filter(o -> !"CANCELLED".equals(o.status()))
                .map(o -> Map.of("order_id", o.id().toString(),
                        "payment_captured", "SUCCESS".equals(o.paymentStatus())))
                .toList();
        String recalcBody = json.writeValueAsString(Map.of("cancelled_order_ids", cancelledIds,
                "remaining_orders", remaining));
        jdbc.update("INSERT INTO voucher_recalc_requests (order_id,checkout_group_id,idempotency_key,status,request_snapshot,created_at,updated_at) "
                        + "VALUES (?,?,?,'PENDING',?,?,?)",
                UuidBinary.encode(ownerOrderId), UuidBinary.encode(groupId), "cancel-" + ownerOrderId,
                recalcBody, java.sql.Timestamp.from(now), java.sql.Timestamp.from(now));
    }

    private boolean covers(String body, List<String> cancelledIds) {
        if (body == null || body.isBlank()) return false;
        try {
            var set = new java.util.HashSet<String>();
            json.readTree(body).path("cancelled_order_ids").forEach(node -> set.add(node.asText()));
            return set.containsAll(cancelledIds);
        } catch (RuntimeException ex) { return false; }
    }

    private String snapshotState(String body, List<String> cancelledIds) {
        if (body == null) return "NULL";
        if (body.isBlank()) return "BLANK";
        try {
            var set = new java.util.HashSet<String>();
            json.readTree(body).path("cancelled_order_ids").forEach(node -> set.add(node.asText()));
            return set.containsAll(cancelledIds) ? "COVERS" : "INCOMPLETE";
        } catch (RuntimeException ex) { return "INVALID_JSON"; }
    }

    private record GroupOrder(UUID id, String status, String paymentStatus) { }
    private record ExistingRecalc(UUID orderId, String status, String snapshot) { }

    @Transactional
    public void scheduleCodVoid(UUID groupId, UUID paymentId) {
        jdbc.update("INSERT INTO payment_cod_void_intents (checkout_group_id,payment_id,idempotency_key,status,created_at,updated_at) "
                        + "VALUES (?,?,?,'PENDING',NOW(6),NOW(6)) ON DUPLICATE KEY UPDATE checkout_group_id=checkout_group_id",
                UuidBinary.encode(groupId), UuidBinary.encode(paymentId), "cod-void-" + groupId);
        Long conflict = jdbc.queryForObject("SELECT COUNT(*) FROM payment_cod_void_intents WHERE checkout_group_id=? AND payment_id<>?",
                Long.class, UuidBinary.encode(groupId), UuidBinary.encode(paymentId));
        if (conflict == null || conflict != 0) throw new IllegalStateException("Conflicting COD void intent");
    }

    @Transactional
    public void scheduleCodOrderVoid(UUID orderId, UUID paymentId) {
        jdbc.update("INSERT INTO payment_cod_order_void_intents (order_id,payment_id,idempotency_key,status,created_at,updated_at) "
                        + "VALUES (?,?,?,'PENDING',NOW(6),NOW(6)) ON DUPLICATE KEY UPDATE order_id=order_id",
                UuidBinary.encode(orderId), UuidBinary.encode(paymentId), "cod-order-void-" + orderId);
    }

    public static boolean isGroupRefundKey(String key, UUID paymentId, UUID groupId) {
        return ("refund-" + paymentId).equals(key) || ("refund-group-" + groupId).equals(key);
    }

    @Transactional
    public void scheduleRefund(UUID groupId, UUID ownerOrderId, UUID paymentId, String reason) {
        // Lock order invariant: orders (ORDER BY id) -> payment_refund_intents.
        jdbc.query("SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE",
                (rs, row) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(groupId));
        Long amount = jdbc.queryForObject("SELECT SUM(grand_total) FROM orders WHERE checkout_group_id=?",
                Long.class, UuidBinary.encode(groupId));
        if (amount == null || amount <= 0) throw new IllegalStateException("Refund amount missing");
        Long foreignPayment = jdbc.queryForObject(
                "SELECT COUNT(*) FROM payment_refund_intents r JOIN orders o ON o.id=r.order_id "
                        + "WHERE o.checkout_group_id=? AND r.payment_id<>?",
                Long.class, UuidBinary.encode(groupId), UuidBinary.encode(paymentId));
        if (foreignPayment == null || foreignPayment != 0)
            throw new IllegalStateException("Conflicting refund intent payment_id for checkout group " + groupId);
        Long alreadyRequested = jdbc.queryForObject("SELECT COALESCE(SUM(amount),0) FROM payment_refund_intents "
                + "WHERE payment_id=?", Long.class, UuidBinary.encode(paymentId));
        if (alreadyRequested != null) amount -= alreadyRequested;
        if (amount == 0) return;
        if (amount < 0) throw new IllegalStateException("Refund intents exceed captured amount");
        var available = jdbc.query("SELECT o.id FROM orders o LEFT JOIN payment_refund_intents r ON r.order_id=o.id "
                        + "WHERE o.checkout_group_id=? AND r.order_id IS NULL ORDER BY o.id LIMIT 1",
                (rs, row) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(groupId));
        if (available.isEmpty()) throw new IllegalStateException("No owner for remaining refund");
        ownerOrderId = available.getFirst();
        jdbc.update("INSERT INTO payment_refund_intents "
                        + "(order_id,payment_id,idempotency_key,amount,reason,status,created_at,updated_at) "
                        + "VALUES (?,?,?,?,?,'PENDING',NOW(6),NOW(6)) ON DUPLICATE KEY UPDATE order_id=order_id",
                UuidBinary.encode(ownerOrderId), UuidBinary.encode(paymentId),
                alreadyRequested == null || alreadyRequested == 0 ? "refund-" + paymentId : "refund-group-" + groupId,
                amount, reason);
        Long conflict = jdbc.queryForObject("SELECT COUNT(*) FROM payment_refund_intents WHERE order_id=? "
                        + "AND (payment_id<>? OR amount<>?)", Long.class,
                UuidBinary.encode(ownerOrderId), UuidBinary.encode(paymentId), amount);
        if (conflict == null || conflict != 0) throw new IllegalStateException("Conflicting refund intent");
    }
}
