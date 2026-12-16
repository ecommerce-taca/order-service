package com.taca.order.fulfillment;

import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Service
public class BulkAcceptService {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final FulfillmentService fulfillment;
    private final OrderRepository orders;
    private final ObjectMapper json;
    public BulkAcceptService(JdbcTemplate jdbc, TransactionTemplate tx, FulfillmentService fulfillment,
            OrderRepository orders, ObjectMapper json) {
        this.jdbc = jdbc; this.tx = tx; this.fulfillment = fulfillment; this.orders = orders; this.json = json;
    }
    public String accept(UUID actor, List<UUID> shops, String key, List<UUID> ids) {
        if (key == null || key.isBlank() || key.length() > 128 || ids == null || ids.isEmpty()
                || ids.size() > 100 || ids.stream().distinct().count() != ids.size())
            throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "Bulk request không hợp lệ");
        String hash = hash(ids.toString());
        String existing = tx.execute(s -> {
            jdbc.update("INSERT IGNORE INTO idempotency_keys (`key`,user_id,operation,request_hash,response_snapshot,status,expires_at) "
                            + "VALUES (?,?,'BULK_ACCEPT',?,NULL,'PROCESSING',?)",
                    key, UuidBinary.encode(actor), hash, Timestamp.from(Instant.now().plusSeconds(86400)));
            var rows = jdbc.query("SELECT user_id,request_hash,response_snapshot FROM idempotency_keys "
                    + "WHERE operation='BULK_ACCEPT' AND `key`=? FOR UPDATE",
                    (rs, n) -> new Batch(rs.getBytes(1), rs.getString(2), rs.getString(3)), key);
            if (rows.size() != 1) throw new IllegalStateException("Bulk idempotency lock missing");
            Batch row = rows.getFirst();
            if (!Arrays.equals(row.actor(), UuidBinary.encode(actor)) || !hash.equals(row.hash()))
                throw error("ORDER_IDEMPOTENCY_CONFLICT", HttpStatus.CONFLICT, "Bulk key/body conflict");
            return row.response();
        });
        if (existing != null) return existing;
        UUID batchShop = ids.stream().map(orders::findById).flatMap(java.util.Optional::stream)
                .map(order -> order.shopId()).filter(shops::contains).findFirst().orElse(null);
        for (UUID id : ids) {
            if (hasItem(key, actor, id)) continue;
            try {
                tx.executeWithoutResult(s -> {
                    var order = orders.findById(id).orElseThrow(() -> error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Order missing"));
                    if (batchShop != null && !batchShop.equals(order.shopId()))
                        throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "Bulk chỉ nhận đơn cùng shop");
                    Map<String, Object> result = fulfillment.accept(id, shops, order.version());
                    saveItem(key, actor, id, Map.of("ok", true, "data", result));
                });
            } catch (OrderRequestException ex) {
                String code = ex.code();
                tx.executeWithoutResult(s -> saveItem(key, actor, id, Map.of("ok", false, "data", Map.of(
                        "order_id", id.toString(), "error_code", code, "message", "Không thể ACCEPT đơn"))));
            } catch (IllegalStateException ex) {
                if (!"Order version or status changed".equals(ex.getMessage())) throw ex;
                tx.executeWithoutResult(s -> saveItem(key, actor, id, Map.of("ok", false, "data", Map.of(
                        "order_id", id.toString(), "error_code", "ORDER_VERSION_CONFLICT",
                        "message", "Đơn đã thay đổi phiên bản"))));
            }
        }
        return tx.execute(s -> {
            var rows = jdbc.query("SELECT order_id,result_snapshot FROM bulk_accept_items WHERE idempotency_key=? AND actor_id=?",
                    (rs, n) -> Map.entry(UuidBinary.decode(rs.getBytes(1)), json.readTree(rs.getString(2))), key, UuidBinary.encode(actor));
            if (rows.size() != ids.size()) throw new IllegalStateException("Incomplete bulk result");
            Map<UUID, JsonNode> byId = new java.util.HashMap<>();
            rows.forEach(row -> byId.put(row.getKey(), row.getValue()));
            List<JsonNode> success = new ArrayList<>(), failure = new ArrayList<>();
            for (UUID id : ids) {
                JsonNode row = byId.get(id);
                (row.path("ok").asBoolean() ? success : failure).add(row.path("data"));
            }
            String requestId = MDC.get("request_id");
            String response = json.writeValueAsString(Map.of("data", Map.of("succeeded", success, "failed", failure),
                    "meta", Map.of("request_id", requestId == null ? UUID.randomUUID().toString() : requestId,
                            "requested", ids.size(), "succeeded_count", success.size(), "failed_count", failure.size())));
            jdbc.update("UPDATE idempotency_keys SET response_snapshot=?,status='COMPLETED' WHERE operation='BULK_ACCEPT' AND `key`=? AND user_id=?",
                    response, key, UuidBinary.encode(actor));
            return jdbc.queryForObject("SELECT response_snapshot FROM idempotency_keys WHERE operation='BULK_ACCEPT' AND `key`=? AND user_id=?",
                    String.class, key, UuidBinary.encode(actor));
        });
    }
    private boolean hasItem(String key, UUID actor, UUID id) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM bulk_accept_items WHERE idempotency_key=? AND actor_id=? AND order_id=?",
                Integer.class, key, UuidBinary.encode(actor), UuidBinary.encode(id)); return count != null && count > 0;
    }
    private void saveItem(String key, UUID actor, UUID id, Object result) {
        jdbc.update("INSERT IGNORE INTO bulk_accept_items (idempotency_key,actor_id,order_id,result_snapshot,created_at) VALUES (?,?,?,?,NOW(6))",
                key, UuidBinary.encode(actor), UuidBinary.encode(id), json.writeValueAsString(result));
    }
    private static String hash(String value) {
        try { return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8))); }
        catch (java.security.NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }
    }
    private static OrderRequestException error(String code, HttpStatus status, String text) {
        return new OrderRequestException(code, status, text);
    }
    private record Batch(byte[] actor, String hash, String response) { }
}
