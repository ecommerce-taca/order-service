package com.taca.order.integration;

import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.UuidV7;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(name = "order.phase3.enabled", havingValue = "true")
public class Phase3Worker {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final OrderRepository orders;
    private final OrderIntegrationClient client;
    private final ObjectMapper json;
    private final OrderCompensation compensation;

    public Phase3Worker(JdbcTemplate jdbc, TransactionTemplate tx, OrderRepository orders,
                        OrderIntegrationClient client, ObjectMapper json, OrderCompensation compensation) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.orders = orders;
        this.client = client;
        this.json = json;
        this.compensation = compensation;
    }

    @Scheduled(fixedDelayString = "${order.phase3.poll-ms:5000}")
    public void process() {
        for (UUID group : jdbc.query("SELECT checkout_group_id FROM payment_create_intents WHERE status='PENDING' AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) LIMIT 20",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) createPayment(group);
        for (UUID order : jdbc.query("SELECT order_id FROM inventory_commit_intents WHERE status='PENDING' AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) LIMIT 20",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) commitInventory(order);
        for (UUID order : jdbc.query("SELECT order_id FROM inventory_release_intents WHERE status='PENDING' AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) LIMIT 20",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) releaseInventory(order);
        for (UUID order : jdbc.query("SELECT order_id FROM payment_refund_intents WHERE status IN ('PENDING','REQUESTED') AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) LIMIT 20",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) processRefund(order);
        for (UUID group : jdbc.query("SELECT checkout_group_id FROM payment_cod_void_intents WHERE status='PENDING' AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) LIMIT 20",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) voidCod(group);
        for (UUID order : jdbc.query("SELECT order_id FROM payment_cod_order_void_intents WHERE status='PENDING' AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) LIMIT 20",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) voidCodOrder(order);
        timeoutExpiredPayments();
    }

    private void createPayment(UUID group) {
        var rows = jdbc.query("SELECT id,shop_id,buyer_user_id,payment_method,status,grand_total,shipping_fee,freeship_discount FROM orders WHERE checkout_group_id=? ORDER BY id",
                (rs, n) -> new PaymentOrder(UuidBinary.decode(rs.getBytes("id")),
                        UuidBinary.decode(rs.getBytes("shop_id")), UuidBinary.decode(rs.getBytes("buyer_user_id")),
                        rs.getString("payment_method"), rs.getString("status"), rs.getLong("grand_total"),
                        rs.getLong("shipping_fee") - rs.getLong("freeship_discount")),
                UuidBinary.encode(group));
        if (rows.isEmpty()) return;
        if (rows.stream().anyMatch(row -> "CANCELLED".equals(row.status()))
                && "VNPAY".equals(rows.getFirst().method())) {
            jdbc.update("UPDATE payment_create_intents SET status='FAILED',last_error='ORDER_CANCELLED',updated_at=NOW(6) WHERE checkout_group_id=? AND status='PENDING'",
                    UuidBinary.encode(group));
            return;
        }
        if (rows.stream().anyMatch(row -> "PENDING_INVENTORY".equals(row.status())
                && jdbc.queryForObject("SELECT COUNT(*) FROM inventory_commit_intents WHERE order_id=? AND status='EXPIRED'",
                        Integer.class, UuidBinary.encode(row.id())) > 0)) {
            jdbc.update("UPDATE payment_create_intents SET status='FAILED',last_error='RESERVATION_EXPIRED',updated_at=NOW(6) WHERE checkout_group_id=? AND status='PENDING'",
                    UuidBinary.encode(group));
            return;
        }
        String key = "payment-" + group;
        List<Map<String, Object>> items = new ArrayList<>();
        long total = 0;
        try {
            for (PaymentOrder row : rows) {
                if (row.shippingFee() < 0 || row.shippingFee() >= row.amount())
                    throw new IllegalStateException("Order amount violates Payment shipping fee contract");
                items.add(Map.of("order_id", row.id().toString(), "shop_id", row.shopId().toString(),
                        "amount", row.amount(), "shipping_fee", row.shippingFee()));
                total = Math.addExact(total, row.amount());
            }
            JsonNode data = client.createPayment(key, json.writeValueAsString(Map.of(
                    "checkout_group_id", group.toString(), "buyer_user_id", rows.getFirst().buyerId().toString(),
                    "method", rows.getFirst().method(), "amount", total, "currency", "VND", "orders", items)));
            if (!group.toString().equals(data.path("checkout_group_id").asText())
                    || total != data.path("amount").asLong(-1)
                    || !rows.getFirst().method().equals(data.path("method").asText()))
                throw new IllegalStateException("Payment create result mismatch");
            UUID paymentId = UUID.fromString(data.path("payment_id").asText());
            String url = data.path("payment_url").isMissingNode() ? null : data.path("payment_url").asText();
            if ("VNPAY".equals(rows.getFirst().method()) && (url == null || url.isBlank()))
                throw new IllegalStateException("VNPAY payment URL missing");
            tx.executeWithoutResult(s -> {
                Long mismatched = jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE checkout_group_id=? AND payment_id IS NOT NULL AND payment_id<>?",
                        Long.class, UuidBinary.encode(group), UuidBinary.encode(paymentId));
                if (mismatched == null || mismatched != 0)
                    throw new IllegalStateException("Payment id conflicts with payment.created event");
                jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=?,payment_url=?,updated_at=NOW(6) WHERE checkout_group_id=? AND status='PENDING'",
                        UuidBinary.encode(paymentId), url, UuidBinary.encode(group));
                jdbc.update("UPDATE orders SET payment_id=?,updated_at=NOW(6) WHERE checkout_group_id=? AND payment_id IS NULL",
                        UuidBinary.encode(paymentId), UuidBinary.encode(group));
                if ("COD".equals(rows.getFirst().method())) {
                    var cancelled = rows.stream().filter(row -> orders.findById(row.id()).orElseThrow().status() == OrderStatus.CANCELLED).toList();
                    if (cancelled.size() == rows.size()) compensation.scheduleCodVoid(group, paymentId);
                    else cancelled.forEach(row -> compensation.scheduleCodOrderVoid(row.id(), paymentId));
                }
            });
        } catch (RuntimeException ex) {
            retry("payment_create_intents", "checkout_group_id", group);
        }
    }

    private void commitInventory(UUID orderId) {
        var intent = jdbc.query("SELECT reservation_id,idempotency_key,reservation_expires_at FROM inventory_commit_intents WHERE order_id=? AND status='PENDING'",
                (rs, n) -> new CommitIntent(UuidBinary.decode(rs.getBytes(1)), rs.getString(2),
                        rs.getTimestamp(3).toInstant()), UuidBinary.encode(orderId)).stream().findFirst();
        if (intent.isEmpty()) return;
        CommitIntent item = intent.get();
        Instant now = Instant.now();
        if (!item.expiresAt().isAfter(now)) {
            try {
                JsonNode actual = client.getReservation(item.reservationId());
                if (!item.reservationId().toString().equals(actual.path("reservation_id").asText()))
                    throw new IllegalStateException("Inventory reservation id mismatch");
                String actualOrder = actual.path("order_id").asText();
                if (!actualOrder.isBlank() && !orderId.toString().equals(actualOrder))
                    throw new IllegalStateException("Inventory order id mismatch");
                String status = actual.path("status").asText();
                if ("COMMITTED".equals(status)) {
                    confirmCommitted(orderId, item.reservationId());
                } else if ("EXPIRED".equals(status) || "RELEASED".equals(status)) {
                    compensation.cancelGroup(orders.findById(orderId).orElseThrow().checkoutGroupId(),
                            "STOCK_FAILURE", null);
                } else {
                    retry("inventory_commit_intents", "order_id", orderId);
                }
            } catch (RuntimeException ex) {
                retry("inventory_commit_intents", "order_id", orderId);
            }
            return;
        }
        try {
            JsonNode data = client.commit(item.reservationId(), orderId, item.key());
            if (!"COMMITTED".equals(data.path("status").asText())
                    || !item.reservationId().toString().equals(data.path("reservation_id").asText())
                    || !orderId.toString().equals(data.path("order_id").asText()))
                throw new IllegalStateException("Inventory commit result mismatch");
            confirmCommitted(orderId, item.reservationId());
        } catch (RuntimeException ex) {
            retry("inventory_commit_intents", "order_id", orderId);
        }
    }

    private void confirmCommitted(UUID orderId, UUID reservationId) {
        tx.executeWithoutResult(s -> {
            var order = orders.findById(orderId).orElseThrow();
            if (order.status() == OrderStatus.CANCELLED) {
                jdbc.update("UPDATE inventory_commit_intents SET status='COMMITTED',committed_at=NOW(6),updated_at=NOW(6) WHERE order_id=? AND reservation_id=? AND status IN ('PENDING','EXPIRED')",
                        UuidBinary.encode(orderId), UuidBinary.encode(reservationId));
                jdbc.update("INSERT IGNORE INTO inventory_release_intents (order_id,reservation_id,idempotency_key,status,created_at,updated_at) VALUES (?,?,?,'PENDING',NOW(6),NOW(6))",
                        UuidBinary.encode(orderId), UuidBinary.encode(reservationId), "release-" + orderId);
                return;
            }
            if (order.status() != OrderStatus.PENDING_INVENTORY && order.status() != OrderStatus.PENDING_PAYMENT) return;
            Instant committedAt = Instant.now();
            orders.markInventoryCommitted(orderId, reservationId, committedAt);
            transition(orderId, order.version(), order.status(), OrderStatus.CONFIRMED, committedAt,
                    "order.confirmed");
        });
    }

    private void transition(UUID id, long version, OrderStatus from, OrderStatus to, Instant now, String eventName) {
        var order = orders.findById(id).orElseThrow();
        String payload = "order.confirmed".equals(eventName)
                ? OrderEventPayloads.confirmed(json, order, now)
                : OrderEventPayloads.cancelled(json, order, "STOCK_FAILURE", now);
        orders.transition(id, version, from, to, now,
                new OrderHistory(UuidV7.generate(), id, OrderHistory.Type.STATUS_CHANGED, from, to,
                        OrderHistory.Source.SYSTEM, null, now),
                new OutboxEvent(UuidV7.generate(), "ORDER", id, eventName, 1,
                        payload, now));
    }

    private void releaseInventory(UUID orderId) {
        var intent = jdbc.query("SELECT reservation_id,idempotency_key FROM inventory_release_intents WHERE order_id=? AND status='PENDING'",
                (rs, n) -> Map.entry(UuidBinary.decode(rs.getBytes(1)), rs.getString(2)),
                UuidBinary.encode(orderId)).stream().findFirst();
        if (intent.isEmpty()) return;
        String reason = jdbc.query(
                "SELECT cancellation_reason FROM orders WHERE id=?",
                (rs, n) -> rs.getString(1), UuidBinary.encode(orderId)).stream()
                .filter(r -> r != null && !r.isBlank())
                .findFirst()
                .orElse("ORDER_CANCELLED");
        try {
            JsonNode result = client.release(intent.get().getKey(), intent.get().getValue(), reason);
            if (!"RELEASED".equals(result.path("status").asText())) throw new IllegalStateException("Inventory release result mismatch");
            jdbc.update("UPDATE inventory_release_intents SET status='RELEASED',updated_at=NOW(6) WHERE order_id=? AND status='PENDING'",
                    UuidBinary.encode(orderId));
        } catch (RuntimeException ex) {
            try {
                JsonNode actual = client.getReservation(intent.get().getKey());
                String status = actual.path("status").asText();
                if ("RELEASED".equals(status) || "EXPIRED".equals(status)) {
                    jdbc.update("UPDATE inventory_release_intents SET status='RELEASED',last_error=?,updated_at=NOW(6) WHERE order_id=? AND status='PENDING'",
                            "EXPIRED".equals(status) ? "ALREADY_EXPIRED" : null, UuidBinary.encode(orderId));
                    return;
                }
            } catch (RuntimeException ignored) { }
            retry("inventory_release_intents", "order_id", orderId);
        }
    }

    private void processRefund(UUID orderId) {
        var row = jdbc.query("SELECT payment_id,idempotency_key,amount,reason,status,refund_id FROM payment_refund_intents WHERE order_id=?",
                (rs, n) -> new RefundIntent(UuidBinary.decode(rs.getBytes(1)), rs.getString(2), rs.getLong(3),
                        rs.getString(4), rs.getString(5), rs.getBytes(6) == null ? null : UuidBinary.decode(rs.getBytes(6))),
                UuidBinary.encode(orderId)).stream().findFirst();
        if (row.isEmpty()) return;
        RefundIntent intent = row.get();
        try {
            if (intent.refundId() == null) {
                JsonNode result = client.refund(intent.paymentId(), orderId, intent.amount(), intent.reason(), intent.key());
                if (!intent.paymentId().toString().equals(result.path("payment_id").asText())
                        || intent.amount() != result.path("amount").asLong(-1))
                    throw new IllegalStateException("Refund response mismatch");
                UUID refundId = UUID.fromString(result.path("refund_id").asText());
                jdbc.update("UPDATE payment_refund_intents SET refund_id=?,status='REQUESTED',updated_at=NOW(6) WHERE order_id=? AND refund_id IS NULL",
                        UuidBinary.encode(refundId), UuidBinary.encode(orderId));
            } else {
                JsonNode result = client.refundStatus(intent.refundId());
                String status = result.path("status").asText();
                if ("SUCCESS".equals(status)) {
                    UUID groupId = orders.findById(orderId).orElseThrow().checkoutGroupId();
                    tx.executeWithoutResult(s -> {
                        jdbc.update("UPDATE payment_refund_intents SET status='SUCCEEDED',updated_at=NOW(6) WHERE order_id=? AND status='REQUESTED'",
                                UuidBinary.encode(orderId));
                        Long paid = jdbc.queryForObject("SELECT SUM(grand_total) FROM orders WHERE checkout_group_id=?",
                                Long.class, UuidBinary.encode(groupId));
                        Long refunded = jdbc.queryForObject("SELECT COALESCE(SUM(amount),0) FROM payment_refund_intents "
                                        + "WHERE payment_id=? AND status='SUCCEEDED'", Long.class, UuidBinary.encode(intent.paymentId()));
                        if (paid != null && paid.equals(refunded)) {
                            jdbc.update("UPDATE orders SET payment_status='REFUNDED',updated_at=NOW(6) "
                                            + "WHERE checkout_group_id=? AND payment_id=? AND payment_status='SUCCESS'",
                                    UuidBinary.encode(groupId), UuidBinary.encode(intent.paymentId()));
                        } else if (intent.amount() == orders.findById(orderId).orElseThrow().amounts().grandTotal()) {
                            jdbc.update("UPDATE orders SET payment_status='REFUNDED',updated_at=NOW(6) "
                                            + "WHERE id=? AND payment_id=? AND payment_status='SUCCESS'",
                                    UuidBinary.encode(orderId), UuidBinary.encode(intent.paymentId()));
                        }
                    });
                } else if ("FAILED".equals(status)) {
                    jdbc.update("UPDATE payment_refund_intents SET status='FAILED',last_error='REFUND_FAILED',updated_at=NOW(6) WHERE order_id=? AND status='REQUESTED'",
                            UuidBinary.encode(orderId));
                } else retry("payment_refund_intents", "order_id", orderId);
            }
        } catch (OrderIntegrationClient.DependencyHttpException ex) {
            if (intent.refundId() == null && ex.isPermanentClientError()) {
                jdbc.update("UPDATE payment_refund_intents SET status='FAILED',last_error=?,next_attempt_at=NULL,updated_at=NOW(6) "
                                + "WHERE order_id=? AND status='PENDING' AND refund_id IS NULL",
                        "REFUND_REJECTED_HTTP_" + ex.statusCode(), UuidBinary.encode(orderId));
            } else {
                retry("payment_refund_intents", "order_id", orderId);
            }
        } catch (RuntimeException ex) {
            retry("payment_refund_intents", "order_id", orderId);
        }
    }

    private void voidCod(UUID groupId) {
        var row = jdbc.query("SELECT payment_id,idempotency_key FROM payment_cod_void_intents WHERE checkout_group_id=? AND status='PENDING'",
                (rs, n) -> Map.entry(UuidBinary.decode(rs.getBytes(1)), rs.getString(2)),
                UuidBinary.encode(groupId)).stream().findFirst();
        if (row.isEmpty()) return;
        try {
            JsonNode result = client.voidCod(row.get().getKey(), row.get().getValue());
            if (!row.get().getKey().toString().equals(result.path("payment_id").asText())
                    || !"FAILED".equals(result.path("status").asText()))
                throw new IllegalStateException("COD void result mismatch");
            jdbc.update("UPDATE payment_cod_void_intents SET status='VOIDED',updated_at=NOW(6) WHERE checkout_group_id=? AND status='PENDING'",
                    UuidBinary.encode(groupId));
        } catch (RuntimeException ex) {
            retry("payment_cod_void_intents", "checkout_group_id", groupId);
        }
    }

    private void timeoutExpiredPayments() {
        for (UUID orderId : jdbc.query("SELECT id FROM orders WHERE status='PENDING_PAYMENT' AND payment_status='PENDING' AND reservation_expires_at<=NOW(6) LIMIT 50",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)))) {
            var order = orders.findById(orderId).orElseThrow();
            if (order.status() != OrderStatus.PENDING_PAYMENT
                    || order.paymentStatus() != com.taca.order.domain.PaymentStatus.PENDING) continue;
            try {
                var paymentIds = jdbc.query("SELECT payment_id FROM orders WHERE id=? AND payment_id IS NOT NULL",
                        (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(orderId));
                if (!paymentIds.isEmpty()) {
                    UUID paymentId = paymentIds.getFirst();
                    JsonNode payment = client.paymentStatus(paymentId);
                    String status = payment.path("status").asText();
                    if ("SUCCESS".equals(status)) {
                        reconcileSucceededPaymentGroup(order.checkoutGroupId(), paymentId, payment);
                        continue;
                    }
                    if (!"FAILED".equals(status) && !"EXPIRED".equals(status)) continue;
                } else {
                    String intent = jdbc.queryForObject("SELECT status FROM payment_create_intents WHERE checkout_group_id=?",
                            String.class, UuidBinary.encode(order.checkoutGroupId()));
                    if (!"FAILED".equals(intent)) continue;
                }
                compensation.cancelGroup(order.checkoutGroupId(), "PAYMENT_TIMEOUT", null);
            } catch (RuntimeException ex) {
                // Payment remains pending until a later successful reconciliation pass.
            }
        }
    }

    private void reconcileSucceededPaymentGroup(UUID groupId, UUID paymentId, JsonNode payment) {
        String responsePaymentId = payment.path("payment_id").asText();
        String responseGroupId = payment.path("checkout_group_id").asText();
        if (!paymentId.toString().equals(responsePaymentId)
                || !groupId.toString().equals(responseGroupId)
                || !payment.hasNonNull("captured_amount")
                || !payment.path("captured_amount").canConvertToLong()) {
            throw new IllegalStateException("Authoritative payment status incomplete or mismatched");
        }
        long captured = payment.path("captured_amount").asLong(-1);
        Instant paidAt = payment.hasNonNull("paid_at") && !payment.path("paid_at").asText().isBlank()
                ? Instant.parse(payment.path("paid_at").asText())
                : Instant.now();
        tx.executeWithoutResult(s -> {
            // Lock order invariant: orders (ORDER BY id) -> downstream intent/outbox rows.
            var groupOrderIds = jdbc.query("SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE",
                    (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(groupId));
            if (groupOrderIds.isEmpty()) throw new IllegalStateException("Unknown checkout group");
            Long expected = jdbc.queryForObject("SELECT SUM(grand_total) FROM orders WHERE checkout_group_id=?",
                    Long.class, UuidBinary.encode(groupId));
            if (expected == null || captured != expected) {
                throw new IllegalStateException("Payment captured amount mismatch");
            }
            if (payment.path("orders").isArray() && !payment.path("orders").isEmpty()) {
                var actualOrders = new java.util.HashSet<UUID>();
                payment.path("orders").forEach(node -> {
                    if (!node.hasNonNull("order_id"))
                        throw new IllegalStateException("Payment order_id missing");
                    actualOrders.add(UUID.fromString(node.path("order_id").asText()));
                });
                if (!new java.util.HashSet<>(groupOrderIds).equals(actualOrders)) {
                    throw new IllegalStateException("Payment order IDs mismatch");
                }
            }
            Long mismatched = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM orders WHERE checkout_group_id=? AND (payment_id IS NULL OR payment_id<>?)",
                    Long.class, UuidBinary.encode(groupId), UuidBinary.encode(paymentId));
            if (mismatched == null || mismatched != 0) {
                throw new IllegalStateException("Conflicting or missing payment id in checkout group");
            }
            var groupOrders = groupOrderIds.stream().map(id -> orders.findById(id).orElseThrow()).toList();
            if (groupOrders.stream().anyMatch(o -> o.paymentStatus() == com.taca.order.domain.PaymentStatus.REFUNDED)) {
                return;
            }
            boolean anyCancelled = groupOrders.stream().anyMatch(o -> o.status() == OrderStatus.CANCELLED);
            for (var groupOrder : groupOrders) {
                int updated = jdbc.update("UPDATE orders SET payment_status='SUCCESS',updated_at=NOW(6) "
                                + "WHERE id=? AND payment_id=? AND payment_status NOT IN ('SUCCESS','REFUNDED')",
                        UuidBinary.encode(groupOrder.id()), UuidBinary.encode(paymentId));
                if (!anyCancelled && groupOrder.status() != OrderStatus.CANCELLED && updated == 1) {
                    PaymentEventConsumer.appendOrderPaid(orders, json, groupOrder.id(), paymentId,
                            groupOrder.amounts().grandTotal(), paidAt);
                }
                if (!anyCancelled && groupOrder.status() == OrderStatus.PENDING_PAYMENT) {
                    jdbc.update("INSERT IGNORE INTO inventory_commit_intents (order_id,reservation_id,idempotency_key,status,reservation_expires_at,created_at,updated_at) "
                                    + "SELECT id,reservation_id,CONCAT('commit-',LOWER(HEX(id))),'PENDING',reservation_expires_at,NOW(6),NOW(6) "
                                    + "FROM orders WHERE id=? AND reservation_id IS NOT NULL AND reservation_expires_at IS NOT NULL",
                            UuidBinary.encode(groupOrder.id()));
                }
            }
            if (anyCancelled) {
                compensation.cancelGroup(groupId, "LATE_PAYMENT_AFTER_CANCEL", paymentId);
            }
        });
    }

    private void retry(String table, String idColumn, UUID id) {
        jdbc.update("UPDATE " + table + " SET attempt_count=attempt_count+1,next_attempt_at=DATE_ADD(NOW(6),INTERVAL LEAST(300,POW(2,LEAST(attempt_count,8))) SECOND),last_error='DEPENDENCY_UNAVAILABLE',updated_at=NOW(6) WHERE " + idColumn + "=? AND status "
                        + ("payment_refund_intents".equals(table) ? "IN ('PENDING','REQUESTED')" : "='PENDING'"),
                UuidBinary.encode(id));
    }

    private record PaymentOrder(UUID id, UUID shopId, UUID buyerId, String method,
                                String status, long amount, long shippingFee) { }
    private record CommitIntent(UUID reservationId, String key, Instant expiresAt) { }
    private record RefundIntent(UUID paymentId, String key, long amount, String reason, String status, UUID refundId) { }

    private void voidCodOrder(UUID orderId) {
        var intents = jdbc.query("SELECT payment_id,idempotency_key FROM payment_cod_order_void_intents WHERE order_id=? AND status='PENDING'",
                (rs, n) -> Map.entry(UuidBinary.decode(rs.getBytes(1)), rs.getString(2)), UuidBinary.encode(orderId));
        if (intents.isEmpty()) return;
        var intent = intents.getFirst();
        try {
            JsonNode result = client.voidCodOrder(intent.getKey(), orderId, intent.getValue());
            if (!"FAILED".equals(result.path("status").asText()) ||
                    !orderId.toString().equals(result.path("order_id").asText()))
                throw new IllegalStateException("COD order void result mismatch");
            jdbc.update("UPDATE payment_cod_order_void_intents SET status='DONE',updated_at=NOW(6) WHERE order_id=? AND status='PENDING'",
                    UuidBinary.encode(orderId));
        } catch (RuntimeException ex) { retry("payment_cod_order_void_intents", "order_id", orderId); }
    }
}
