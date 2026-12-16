package com.taca.order.cancel;

import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.UuidV7;
import com.taca.order.integration.OrderEventPayloads;
import com.taca.order.integration.OrderCompensation;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Service
public class OrderCancellationService {
    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final ObjectMapper json;
    private final OrderCompensation compensation;

    public OrderCancellationService(JdbcTemplate jdbc, OrderRepository orders, ObjectMapper json,
                                    OrderCompensation compensation) {
        this.jdbc = jdbc; this.orders = orders; this.json = json; this.compensation = compensation;
    }

    public UUID shopForOrder(UUID orderId) {
        return orders.findById(orderId).map(order -> order.shopId())
                .orElseThrow(() -> error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn"));
    }

    @Transactional
    public String cancel(UUID orderId, UUID actorId, UUID shopId, boolean seller, String key, String reason, long version) {
        if (key == null || key.isBlank() || key.length() > 128)
            throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "Idempotency-Key không hợp lệ");
        if (version < 0) throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "version không hợp lệ");
        if (reason == null || reason.isBlank() || reason.length() > 500)
            throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "reason không hợp lệ");
        String source = seller ? "SELLER_REQUEST" : "BUYER_REQUEST";
        String hash = sha256(orderId + "|" + source + "|" + reason + "|" + version);
        Instant now = Instant.now();
        jdbc.update("INSERT IGNORE INTO idempotency_keys (`key`,user_id,operation,request_hash,response_snapshot,status,expires_at) "
                        + "VALUES (?,?,'CANCEL',?,NULL,'PROCESSING',?)", key, UuidBinary.encode(actorId), hash,
                Timestamp.from(now.plusSeconds(86400)));
        var records = jdbc.query("SELECT user_id,request_hash,response_snapshot FROM idempotency_keys WHERE operation='CANCEL' AND `key`=? FOR UPDATE",
                (rs, row) -> new Idempotency(rs.getBytes(1), rs.getString(2), rs.getString(3)), key);
        if (records.size() != 1) throw new IllegalStateException("Cancel idempotency lock missing");
        var record = records.getFirst();
        if (!Arrays.equals(record.actor(), UuidBinary.encode(actorId)) || !hash.equals(record.hash()))
            throw error("ORDER_IDEMPOTENCY_CONFLICT", HttpStatus.CONFLICT, "Idempotency-Key đã dùng cho yêu cầu khác");
        if (record.response() != null) return record.response();

        var order = orders.findById(orderId).orElseThrow(() -> error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn"));
        if (seller ? !order.shopId().equals(shopId) : !order.buyerUserId().equals(actorId))
            throw error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn");
        if (order.version() != version) throw error("ORDER_VERSION_CONFLICT", HttpStatus.CONFLICT, "Version đã thay đổi");
        if (order.status() == OrderStatus.CANCELLED || order.status() == OrderStatus.SHIPPED || order.status() == OrderStatus.DELIVERED
                || (seller && order.status() != OrderStatus.CONFIRMED && order.status() != OrderStatus.PROCESSING))
            throw error("ORDER_CANCEL_NOT_ALLOWED", HttpStatus.CONFLICT, "Trạng thái đơn không cho phép hủy");

        try {
            orders.transition(orderId, version, order.status(), OrderStatus.CANCELLED, now,
                    new OrderHistory(UuidV7.generate(), orderId, OrderHistory.Type.STATUS_CHANGED, order.status(),
                            OrderStatus.CANCELLED, seller ? OrderHistory.Source.SELLER : OrderHistory.Source.ORDER,
                            json.writeValueAsString(Map.of("reason", source, "detail", reason)), now),
                    new OutboxEvent(UuidV7.generate(), "ORDER", orderId, "order.cancelled", 1,
                            OrderEventPayloads.cancelled(json, order, source, now), now));
        } catch (IllegalStateException ex) {
            throw error("ORDER_VERSION_CONFLICT", HttpStatus.CONFLICT, "Version đã thay đổi");
        }
        jdbc.update("UPDATE orders SET cancellation_reason=? WHERE id=?", source, UuidBinary.encode(orderId));
        if ("VNPAY".equals(order.paymentMethod()) && order.status() == OrderStatus.PENDING_PAYMENT)
            compensation.cancelGroup(order.checkoutGroupId(), source, null);
        jdbc.update("UPDATE inventory_commit_intents SET status='EXPIRED',updated_at=? WHERE order_id=? AND status='PENDING'",
                Timestamp.from(now), UuidBinary.encode(orderId));
        jdbc.update("INSERT IGNORE INTO inventory_release_intents (order_id,reservation_id,idempotency_key,status,created_at,updated_at) "
                        + "SELECT id,reservation_id,?,'PENDING',?,? FROM orders WHERE id=? AND reservation_id IS NOT NULL",
                "release-" + orderId, Timestamp.from(now), Timestamp.from(now), UuidBinary.encode(orderId));
        var paymentRows = jdbc.query("SELECT payment_id FROM orders WHERE id=?", (rs, row) -> {
            byte[] bytes = rs.getBytes(1); return bytes == null ? null : UuidBinary.decode(bytes);
        }, UuidBinary.encode(orderId));
        UUID payment = paymentRows.isEmpty() ? null : paymentRows.getFirst();
        if (order.paymentStatus() == com.taca.order.domain.PaymentStatus.SUCCESS) {
            if (payment == null) throw new IllegalStateException("Captured payment ID missing");
            jdbc.update("INSERT INTO payment_refund_intents (order_id,payment_id,idempotency_key,amount,reason,status,created_at,updated_at) "
                            + "VALUES (?,?,?,?,?,'PENDING',?,?)",
                    UuidBinary.encode(orderId), UuidBinary.encode(payment), "refund-cancel-" + orderId,
                    order.amounts().grandTotal(), source, Timestamp.from(now), Timestamp.from(now));
        }
        if ("COD".equals(order.paymentMethod()) && payment != null) {
            jdbc.update("INSERT INTO payment_cod_order_void_intents (order_id,payment_id,idempotency_key,status,created_at,updated_at) "
                            + "VALUES (?,?,?,'PENDING',?,?)", UuidBinary.encode(orderId), UuidBinary.encode(payment),
                    "cod-order-void-" + orderId, Timestamp.from(now), Timestamp.from(now));
        }
        var remaining = jdbc.query("SELECT id,payment_status FROM orders WHERE checkout_group_id=? AND status<>'CANCELLED' ORDER BY id",
                (rs, row) -> Map.of("order_id", UuidBinary.decode(rs.getBytes(1)).toString(),
                        "payment_captured", "SUCCESS".equals(rs.getString(2))), UuidBinary.encode(order.checkoutGroupId()));
        var cancelledIds = jdbc.query("SELECT id FROM orders WHERE checkout_group_id=? AND status='CANCELLED' ORDER BY id",
                (rs, row) -> UuidBinary.decode(rs.getBytes(1)).toString(), UuidBinary.encode(order.checkoutGroupId()));
        String recalcBody = json.writeValueAsString(Map.of("cancelled_order_ids", cancelledIds,
                "remaining_orders", remaining));
        jdbc.update("INSERT INTO voucher_recalc_requests (order_id,checkout_group_id,idempotency_key,status,request_snapshot,created_at,updated_at) "
                        + "VALUES (?,?,?,'PENDING',?,?,?)", UuidBinary.encode(orderId), UuidBinary.encode(order.checkoutGroupId()),
                "cancel-" + orderId, recalcBody, Timestamp.from(now), Timestamp.from(now));
        String requestId = org.slf4j.MDC.get("request_id");
        String response = json.writeValueAsString(Map.of("data", Map.of("order_id", orderId.toString(),
                "status", "CANCELLED", "reason", source, "version", version + 1),
                "meta", Map.of("request_id", requestId == null ? UUID.randomUUID().toString() : requestId)));
        jdbc.update("UPDATE idempotency_keys SET response_snapshot=?,status='COMPLETED' WHERE operation='CANCEL' AND `key`=?",
                response, key);
        return jdbc.queryForObject("SELECT response_snapshot FROM idempotency_keys WHERE operation='CANCEL' AND `key`=?",
                String.class, key);
    }

    private static String sha256(String input) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8))); }
        catch (java.security.NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }
    }
    private static OrderRequestException error(String code, HttpStatus status, String message) {
        return new OrderRequestException(code, status, message);
    }
    private record Idempotency(byte[] actor, String hash, String response) { }
}
