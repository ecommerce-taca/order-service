package com.taca.order.internal;

import com.taca.order.domain.*;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Service
public class InternalOrderService {
    private static final String OPERATION = "CREATE_ORDERS";
    private static final DateTimeFormatter NUMBER_DATE = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final ObjectMapper json;

    public InternalOrderService(JdbcTemplate jdbc, OrderRepository orders, ObjectMapper json) {
        this.jdbc = jdbc;
        this.orders = orders;
        this.json = json;
    }

    @Transactional
    public String create(String key, String rawBody) {
        JsonNode root;
        try { root = json.readTree(rawBody); }
        catch (RuntimeException ex) { throw invalid("JSON không hợp lệ"); }
        if (root == null || !root.isObject()) throw invalid("Body phải là object");
        UUID groupId = uuid7(root, "checkout_group_id");
        if (!groupId.toString().equals(key)) throw invalid("Idempotency-Key phải bằng checkout_group_id");
        String fence = lockCreationFence(groupId);
        if ("ABORTED".equals(fence)) throw new OrderRequestException("ORDER_CHECKOUT_ABORTED",
                HttpStatus.CONFLICT, "Checkout group đã đóng tạo đơn");
        UUID buyerId = uuid(root.path("buyer"), "user_id");
        String hash = sha256(canonical(root));
        Instant now = Instant.now();
        jdbc.update("INSERT IGNORE INTO idempotency_keys (`key`,user_id,operation,request_hash,response_snapshot,status,expires_at) VALUES (?,?,?, ?,NULL,'PROCESSING',?)",
                key, UuidBinary.encode(buyerId), OPERATION, hash, Timestamp.from(now.plusSeconds(86400)));
        List<Map<String, Object>> existing = jdbc.query(
                "SELECT user_id,request_hash,response_snapshot,status FROM idempotency_keys WHERE operation=? AND `key`=? FOR UPDATE",
                (rs, n) -> Map.of("hash", rs.getString("request_hash"),
                        "user", rs.getBytes("user_id"),
                        "response", rs.getString("response_snapshot") == null ? "" : rs.getString("response_snapshot"),
                        "status", rs.getString("status")), OPERATION, key);
        if (existing.size() != 1) throw new IllegalStateException("Idempotency lock unavailable");
        var record = existing.getFirst();
        if (!hash.equals(record.get("hash")) || !Arrays.equals(UuidBinary.encode(buyerId), (byte[]) record.get("user"))) throw new OrderRequestException(
                "ORDER_IDEMPOTENCY_CONFLICT", HttpStatus.CONFLICT, "Key đã được dùng với nội dung khác");
        if ("COMPLETED".equals(record.get("status"))) return (String) record.get("response");

        String method = required(root, "payment_method");
        if (!method.equals("COD") && !method.equals("VNPAY")) throw invalid("payment_method không hỗ trợ");
        String buyerEmail = required(root.path("buyer"), "email");
        JsonNode address = root.path("address_snapshot");
        if (!address.isObject()) throw invalid("address_snapshot không hợp lệ");
        for (String field : List.of("recipient_name", "phone", "line1", "ward", "province")) required(address, field);
        // Current Auth User addresses use province/ward; legacy district is nullable.
        if (address.hasNonNull("district") && !address.path("district").isTextual())
            throw invalid("district phải là string hoặc null");
        Instant expires = instant(root, "reservation_expires_at");
        if (!expires.isAfter(now)) throw invalid("Reservation đã hết hạn");
        JsonNode children = root.path("orders");
        if (!children.isArray() || children.isEmpty()) throw invalid("orders không được rỗng");
        List<Map<String, Object>> summary = new ArrayList<>();
        java.util.Set<UUID> seenOrderIds = new java.util.HashSet<>();
        for (JsonNode child : children) {
            if (!child.isObject()) throw invalid("order không hợp lệ");
            UUID orderId = uuid7(child, "order_id");
            if (!seenOrderIds.add(orderId)) throw invalid("Trùng order_id trong checkout_group_id: " + orderId);
            UUID reservationId = uuid(child, "reservation_id");
            JsonNode shop = child.path("shop");
            UUID shopId = uuid(shop, "shop_id");
            String shopName = required(shop, "shop_name");
            JsonNode money = child.path("amounts");
            OrderAmounts amounts;
            try {
                amounts = new OrderAmounts(number(money, "subtotal"), number(money, "shop_discount"),
                        number(money, "platform_discount"), number(money, "shipping_fee"),
                        number(money, "freeship_discount"), number(money, "discount"),
                        number(money, "tax"), number(money, "grand_total"), 0);
            } catch (IllegalArgumentException ex) { throw invalid(ex.getMessage()); }
            OrderStatus status = OrderStateMachine.initialStatus(method);
            PaymentStatus payment = method.equals("COD") ? PaymentStatus.PENDING_COD : PaymentStatus.PENDING;
            String orderNumber = "TC-" + NUMBER_DATE.format(now) + "-" + orderId.toString().replace("-", "").substring(16);
            OrderSnapshot snapshot = new OrderSnapshot(orderId, orderNumber, groupId, buyerId, buyerEmail,
                    shopId, shopName, status, amounts, method, payment, json.writeValueAsString(address), 0, now);
            JsonNode itemNodes = child.path("items");
            if (!itemNodes.isArray() || itemNodes.isEmpty()) throw invalid("items không được rỗng");
            List<OrderItem> items = new ArrayList<>();
            for (JsonNode item : itemNodes) {
                try {
                    items.add(new OrderItem(uuid7(item, "order_item_id"), orderId, uuid(item, "product_id"),
                            uuid(item, "sku_id"), shopId, required(item, "title_snapshot"),
                            optional(item, "variant_label_snapshot"), optional(item, "seller_sku_snapshot"),
                            number(item, "unit_price"), Math.toIntExact(number(item, "quantity")), number(item, "line_total"),
                            Math.toIntExact(number(item, "tax_rate_bps")), number(item, "tax_amount"),
                            number(item, "discount_allocated"),
                            optionalInt(item, "weight_gram", 0, 1_000_000),
                            optionalInt(item, "length_mm", 1, 10_000),
                            optionalInt(item, "width_mm", 1, 10_000),
                            optionalInt(item, "height_mm", 1, 10_000)));
                } catch (IllegalArgumentException ex) { throw invalid(ex.getMessage()); }
            }
            JsonNode voucherNodes = child.path("applied_vouchers");
            if (!voucherNodes.isArray()) throw invalid("applied_vouchers phải là array");
            List<OrderVoucher> vouchers = new ArrayList<>();
            for (JsonNode voucher : voucherNodes) {
                vouchers.add(new OrderVoucher(UuidV7.generate(), orderId, uuid(voucher, "voucher_id"),
                        OrderVoucher.Scope.valueOf(required(voucher, "scope")), required(voucher, "code"),
                        number(voucher, "discount_amount")));
            }
            var invoice = new Invoice(UuidV7.generate(), orderId, null, Invoice.Status.PENDING,
                    amounts.grandTotal(), json.writeValueAsString(Map.of("tax_total", amounts.tax(),
                            "items", items.stream().map(item -> Map.of("sku_id", item.skuId().toString(),
                                    "tax_rate_bps", item.taxRateBps(), "tax_amount", item.taxAmount())).toList())), null, null);
            OrderAggregate graph;
            try { graph = new OrderAggregate(snapshot, items, vouchers, invoice); }
            catch (IllegalArgumentException ex) { throw invalid(ex.getMessage()); }
            var history = new OrderHistory(UuidV7.generate(), orderId, OrderHistory.Type.STATUS_CHANGED,
                    null, status, OrderHistory.Source.ORDER, null, now);
            var event = new OutboxEvent(UuidV7.generate(), "ORDER", orderId, "order.created", 1,
                    json.writeValueAsString(Map.of("order_id", orderId.toString(), "checkout_group_id", groupId.toString(),
                            "status", status.name())), now);
            var intent = method.equals("COD")
                    ? new InventoryCommitIntent(orderId, reservationId, "commit-" + orderId, expires) : null;
            orders.saveGraph(graph, history, event, intent);
            // Reservation is a cross-service reference; Order owns no FK to Inventory.
            jdbc.update("UPDATE orders SET reservation_id=?,reservation_expires_at=? WHERE id=?",
                    UuidBinary.encode(reservationId), Timestamp.from(expires), UuidBinary.encode(orderId));
            summary.add(Map.of("order_id", orderId.toString(), "order_number", orderNumber,
                    "shop_id", shopId.toString(), "status", status.name(),
                    "reservation_id", reservationId.toString(), "payment_status", payment.name()));
        }
        jdbc.update("INSERT INTO payment_create_intents (checkout_group_id,idempotency_key,status,created_at,updated_at) VALUES (?,?,'PENDING',?,?)",
                UuidBinary.encode(groupId), "payment-" + groupId, Timestamp.from(now), Timestamp.from(now));
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("checkout_group_id", groupId.toString());
        data.put("orders", summary);
        data.put("payment_next_action", Map.of("type", method.equals("COD") ? "NONE" : "RETRY_LATER"));
        data.put("reservation_expires_at", expires.toString());
        String response = json.writeValueAsString(Map.of("data", data, "meta", Map.of("request_id", requestId())));
        jdbc.update("UPDATE idempotency_keys SET response_snapshot=?,status='COMPLETED' WHERE operation=? AND `key`=?",
                response, OPERATION, key);
        jdbc.update("UPDATE checkout_creation_fences SET state='CREATED',updated_at=NOW(6) WHERE checkout_group_id=?",
                UuidBinary.encode(groupId));
        return jdbc.queryForObject("SELECT response_snapshot FROM idempotency_keys WHERE operation=? AND `key`=?",
                String.class, OPERATION, key);
    }

    private String lockCreationFence(UUID groupId) {
        byte[] id = UuidBinary.encode(groupId);
        jdbc.update("INSERT INTO checkout_creation_fences (checkout_group_id,state,updated_at) VALUES (?,'OPEN',NOW(6)) "
                + "ON DUPLICATE KEY UPDATE checkout_group_id=checkout_group_id", id);
        return jdbc.queryForObject("SELECT state FROM checkout_creation_fences WHERE checkout_group_id=? FOR UPDATE",
                String.class, id);
    }

    @Transactional
    public Map<String, Object> abortCreation(UUID groupId) {
        UuidV7.require(groupId, "checkout_group_id");
        String state = lockCreationFence(groupId);
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE checkout_group_id=?",
                Long.class, UuidBinary.encode(groupId));
        String result = "CREATED".equals(state) || (count != null && count > 0) ? "CREATED" : "ABORTED";
        jdbc.update("UPDATE checkout_creation_fences SET state=?,updated_at=NOW(6) WHERE checkout_group_id=?",
                result, UuidBinary.encode(groupId));
        return Map.of("data", Map.of("checkout_group_id", groupId.toString(), "status", result),
                "meta", Map.of("request_id", requestId()));
    }

    public Map<String, Object> findGroup(UUID groupId) {
        UuidV7.require(groupId, "checkout_group_id");
        var found = jdbc.query(
                "SELECT id,order_number,status,payment_status,subtotal,shipping_fee,freeship_discount,discount,grand_total "
                        + "FROM orders WHERE checkout_group_id=? ORDER BY created_at,id",
                (rs, n) -> {
                    Map<String, Object> item = new LinkedHashMap<>();
                    long shippingFee = rs.getLong("shipping_fee");
                    long freeshipDiscount = rs.getLong("freeship_discount");
                    item.put("order_id", UuidBinary.decode(rs.getBytes("id")).toString());
                    item.put("order_number", rs.getString("order_number"));
                    item.put("status", rs.getString("status"));
                    item.put("payment_status", rs.getString("payment_status"));
                    item.put("subtotal", rs.getLong("subtotal"));
                    item.put("shipping_fee", shippingFee);
                    item.put("freeship_discount", freeshipDiscount);
                    item.put("net_shipping_fee", shippingFee - freeshipDiscount);
                    item.put("discount", rs.getLong("discount"));
                    item.put("grand_total", rs.getLong("grand_total"));
                    return item;
                }, UuidBinary.encode(groupId));
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("checkout_group_id", groupId.toString());
        data.put("orders", found);
        if (!found.isEmpty()) {
            jdbc.query("SELECT payment_id,payment_url FROM payment_create_intents WHERE checkout_group_id=? AND status='CREATED'",
                    rs -> {
                        if (rs.getBytes("payment_id") != null && rs.getString("payment_url") != null)
                            data.put("payment_next_action", Map.of("type", "VNPAY_QR",
                                    "payment_id", UuidBinary.decode(rs.getBytes("payment_id")).toString(),
                                    "payment_url", rs.getString("payment_url")));
                    }, UuidBinary.encode(groupId));
            if (data.containsKey("payment_next_action")) {
                Long total = jdbc.queryForObject("SELECT SUM(grand_total) FROM orders WHERE checkout_group_id=?",
                        Long.class, UuidBinary.encode(groupId));
                if (total != null && total > 0) {
                    @SuppressWarnings("unchecked")
                    var action = (Map<String, Object>) data.get("payment_next_action");
                    var updated = new LinkedHashMap<>(action);
                    updated.put("amount", total);
                    data.put("payment_next_action", updated);
                }
            }
        }
        return Map.of("data", data, "meta", Map.of("request_id", requestId()));
    }

    private static String requestId() {
        String value = MDC.get("request_id");
        return value == null ? UuidV7.generate().toString() : value;
    }

    private String canonical(JsonNode node) {
        if (node.isObject()) {
            List<String> names = new ArrayList<>();
            node.properties().forEach(entry -> names.add(entry.getKey()));
            names.sort(Comparator.naturalOrder());
            List<String> parts = new ArrayList<>();
            for (String name : names) parts.add(json.writeValueAsString(name) + ":" + canonical(node.get(name)));
            return "{" + String.join(",", parts) + "}";
        }
        if (node.isArray()) {
            List<String> parts = new ArrayList<>();
            node.forEach(child -> parts.add(canonical(child)));
            return "[" + String.join(",", parts) + "]";
        }
        return node.toString();
    }

    private static String sha256(String value) {
        try {
            byte[] bytes = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }
    }

    private static UUID uuid7(JsonNode node, String field) {
        try { return UuidV7.require(uuid(node, field), field); }
        catch (IllegalArgumentException ex) { throw invalid(field + " phải là UUIDv7"); }
    }
    private static UUID uuid(JsonNode node, String field) {
        try { return UUID.fromString(required(node, field)); }
        catch (IllegalArgumentException ex) { throw invalid(field + " phải là UUID hợp lệ"); }
    }
    private static String required(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isTextual() || value.asText().isBlank()) throw invalid("Thiếu hoặc sai " + field);
        return value.asText();
    }
    private static String optional(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isTextual() ? value.asText() : null;
    }
    private static long number(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw invalid("Sai số nguyên " + field);
        return value.longValue();
    }
    private static Integer optionalInt(JsonNode node, String field, int min, int max) {
        JsonNode value = node.path(field);
        if (value.isMissingNode() || value.isNull()) return null;
        if (!value.isIntegralNumber() || !value.canConvertToInt()) throw invalid("Sai số nguyên " + field);
        int parsed = value.intValue();
        if (parsed < min || parsed > max) throw invalid("Giá trị " + field + " nằm ngoài phạm vi hợp lệ");
        return parsed;
    }
    private static Instant instant(JsonNode node, String field) {
        try { return Instant.parse(required(node, field)); }
        catch (RuntimeException ex) { throw invalid("Sai thời gian " + field); }
    }
    private static OrderRequestException invalid(String message) {
        return new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, message);
    }
}
