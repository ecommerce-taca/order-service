package com.taca.order.cancel;

import com.taca.order.persistence.UuidBinary;
import java.util.UUID;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(name = "order.phase3.enabled", havingValue = "true")
public class VoucherRecalcWorker {
    private final JdbcTemplate jdbc;
    private final CheckoutRecalcClient checkout;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    public VoucherRecalcWorker(JdbcTemplate jdbc, CheckoutRecalcClient checkout, TransactionTemplate tx, ObjectMapper json) {
        this.jdbc = jdbc;
        this.checkout = checkout;
        TransactionTemplate readCommitted = new TransactionTemplate(
                Objects.requireNonNull(tx.getTransactionManager(), "TransactionManager required"));
        readCommitted.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.tx = readCommitted;
        this.json = json;
    }
    @Scheduled(fixedDelayString = "${order.phase3.poll-ms:5000}")
    public void process() {
        var ids = jdbc.query("SELECT order_id FROM voucher_recalc_requests WHERE status='PENDING' "
                        + "AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) LIMIT 20",
                (rs, row) -> UuidBinary.decode(rs.getBytes(1)));
        for (UUID id : ids) {
            var rows = jdbc.query("SELECT checkout_group_id,idempotency_key,request_snapshot FROM voucher_recalc_requests "
                            + "WHERE order_id=? AND status='PENDING'", (rs, row) -> new Intent(
                    UuidBinary.decode(rs.getBytes(1)), rs.getString(2), rs.getString(3)), UuidBinary.encode(id));
            if (rows.isEmpty()) continue;
            var intent = rows.getFirst();
            try {
                JsonNode result = checkout.recalculate(intent.groupId(), intent.key(), intent.body());
                if (!intent.groupId().toString().equals(result.path("checkout_group_id").asText())
                        || !result.path("orders").isArray()) throw new IllegalStateException("Checkout recalc result mismatch");
                applyInTransaction(id, intent.groupId(), result);
            } catch (RuntimeException ex) {
                jdbc.update("UPDATE voucher_recalc_requests SET attempt_count=attempt_count+1,"
                                + "next_attempt_at=DATE_ADD(NOW(6),INTERVAL LEAST(300,POW(2,LEAST(attempt_count,8))) SECOND),"
                                + "last_error='DEPENDENCY_UNAVAILABLE',updated_at=NOW(6) WHERE order_id=? AND status='PENDING'",
                        UuidBinary.encode(id));
            }
        }
    }
    void applyInTransaction(UUID requestOrderId, UUID groupId, JsonNode result) {
        tx.executeWithoutResult(s -> apply(requestOrderId, groupId, result));
    }

    void apply(UUID requestOrderId, UUID groupId, JsonNode result) {
        // Lock order invariant: orders (ORDER BY id) -> voucher_recalc_requests (ORDER BY order_id).
        // Must match OrderCompensation.scheduleVoucherRecalc() and cancelGroup() to prevent AB-BA deadlocks.
        var groupOrders = jdbc.query(
                "SELECT id,status,grand_total,subtotal,shop_discount,platform_discount,shipping_fee,freeship_discount,discount,tax "
                        + "FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE",
                (rs, row) -> new GroupOrder(UuidBinary.decode(rs.getBytes(1)), rs.getString(2), rs.getLong(3),
                        rs.getLong(4), rs.getLong(5), rs.getLong(6), rs.getLong(7), rs.getLong(8),
                        rs.getLong(9), rs.getLong(10)),
                UuidBinary.encode(groupId));
        var requests = jdbc.query(
                "SELECT order_id,status,request_snapshot FROM voucher_recalc_requests "
                        + "WHERE checkout_group_id=? ORDER BY order_id FOR UPDATE",
                (rs, row) -> new Request(UuidBinary.decode(rs.getBytes(1)), rs.getString(2), rs.getString(3)),
                UuidBinary.encode(groupId));
        // Revalidate target request strictly from the locked current read.
        var currentRequest = requests.stream().filter(r -> r.id().equals(requestOrderId)).findFirst().orElse(null);
        if (currentRequest == null || !"PENDING".equals(currentRequest.status())) return;
        // Derive cancelled and remaining orders from the same locked current read.
        Set<String> cancelled = new HashSet<>();
        var remaining = new java.util.ArrayList<GroupOrder>();
        for (GroupOrder order : groupOrders) {
            if ("CANCELLED".equals(order.status())) cancelled.add(order.id().toString());
            else remaining.add(order);
        }
        // Only supersede when another durable request (PENDING or DONE) covers every currently cancelled order.
        boolean currentCovers = covers(currentRequest.body(), cancelled);
        boolean newerCovers = requests.stream().filter(r -> !r.id().equals(requestOrderId))
                .anyMatch(r -> covers(r.body(), cancelled));
        if (!currentCovers && newerCovers) {
            jdbc.update("UPDATE voucher_recalc_requests SET status='DONE',response_snapshot=?,updated_at=NOW(6) "
                            + "WHERE order_id=? AND status='PENDING'",
                    "{\"superseded\":true}", UuidBinary.encode(requestOrderId));
            return;
        }
        if (!currentCovers) {
            throw new IllegalStateException("Recalc request does not cover all cancelled orders in group " + groupId);
        }
        if (result.path("orders").size() != remaining.size()) throw new IllegalStateException("Recalc order count mismatch");
        for (JsonNode node : result.path("orders")) {
            UUID id = UUID.fromString(node.path("order_id").asText());
            GroupOrder current = remaining.stream().filter(item -> item.id().equals(id)).findFirst()
                    .orElseThrow(() -> new IllegalStateException("Recalc order outside group"));
            JsonNode a = node.path("amounts");
            if (a.path("grand_total").asLong(-1) != current.total() ||
                    a.path("subtotal").asLong(-1) != current.subtotal() ||
                    a.path("shop_discount").asLong(-1) != current.shopDiscount() ||
                    a.path("platform_discount").asLong(-1) != current.platformDiscount() ||
                    a.path("shipping_fee").asLong(-1) != current.shippingFee() ||
                    a.path("freeship_discount").asLong(-1) != current.freeshipDiscount() ||
                    a.path("discount").asLong(-1) != current.discount() ||
                    a.path("tax").asLong(-1) != current.tax())
                throw new IllegalStateException("Recalc changed captured order amount");
            long absorbed = node.path("absorbed_amount").asLong(-1);
            if (absorbed < 0) throw new IllegalStateException("Invalid absorbed amount");
            jdbc.update("UPDATE orders SET absorbed_amount=?,updated_at=NOW(6) WHERE id=?", absorbed, UuidBinary.encode(id));
            jdbc.update("INSERT INTO order_status_history (id,order_id,type,source,detail,occurred_at) "
                            + "VALUES (?,?,'VOUCHER_ADJUSTED','SYSTEM',?,NOW(6))",
                    UuidBinary.encode(com.taca.order.domain.UuidV7.generate()), UuidBinary.encode(id),
                    "{\"source\":\"CHECKOUT_RECALCULATE\",\"absorbed_amount\":" + absorbed + "}");
        }
        jdbc.update("UPDATE voucher_recalc_requests SET status='DONE',response_snapshot=?,updated_at=NOW(6) "
                        + "WHERE order_id=? AND status='PENDING'", result.toString(), UuidBinary.encode(requestOrderId));
    }
    private boolean covers(String body, Set<String> cancelled) {
        if (body == null || body.isBlank()) return false;
        try {
            Set<String> ids = new HashSet<>();
            json.readTree(body).path("cancelled_order_ids").forEach(id -> ids.add(id.asText()));
            return ids.containsAll(cancelled);
        } catch (RuntimeException ex) { return false; }
    }
    private record Request(UUID id, String status, String body) { }
    private record GroupOrder(UUID id, String status, long total, long subtotal, long shopDiscount,
                              long platformDiscount, long shippingFee, long freeshipDiscount,
                              long discount, long tax) { }
    private record Intent(UUID groupId, String key, String body) { }
}
