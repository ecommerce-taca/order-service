package com.taca.order.fulfillment;

import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderSnapshot;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.UuidV7;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Service
public class FulfillmentService {
    private static final Logger log = LoggerFactory.getLogger(FulfillmentService.class);
    private final OrderRepository orders;
    private final JdbcTemplate jdbc;
    private final ShippingClient shipping;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    public FulfillmentService(OrderRepository orders, JdbcTemplate jdbc,
            ShippingClient shipping, TransactionTemplate tx, ObjectMapper json) {
        this.orders = orders; this.jdbc = jdbc;
        this.shipping = shipping; this.tx = tx; this.json = json;
    }

    @Transactional
    public Map<String, Object> accept(UUID id, List<UUID> shops, long version) {
        OrderSnapshot order = owned(id, shops);
        if (order.version() != version) throw error("ORDER_VERSION_CONFLICT", HttpStatus.CONFLICT, "Version đã thay đổi");
        if (order.status() != OrderStatus.CONFIRMED) throw error("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Đơn chưa thể ACCEPT");
        Instant now = Instant.now();
        orders.transition(id, version, OrderStatus.CONFIRMED, OrderStatus.PROCESSING, now,
                new OrderHistory(UuidV7.generate(), id, OrderHistory.Type.STATUS_CHANGED, OrderStatus.CONFIRMED,
                        OrderStatus.PROCESSING, OrderHistory.Source.SELLER, null, now),
                new OutboxEvent(UuidV7.generate(), "ORDER", id, "order.processing", 1,
                        json.writeValueAsString(Map.of("order_id", id.toString(), "shop_id", order.shopId().toString(),
                                "processed_at", now.toString())), now));
        return Map.of("order_id", id.toString(), "status", "PROCESSING", "version", version + 1);
    }

    public JsonNode carriers(UUID id, List<UUID> shops) {
        OrderSnapshot order = owned(id, shops);
        if (order.status() != OrderStatus.CONFIRMED && order.status() != OrderStatus.PROCESSING)
            throw error("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Trạng thái đơn không hợp lệ");
        if (hasShipment(id)) throw error("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Đơn đã có shipment");
        JsonNode pickup = shipping.pickup(order.shopId());
        JsonNode quote = shipping.quote(json.writeValueAsString(Map.of("order_id", id.toString(),
                "shop_id", order.shopId().toString(), "from_address_snapshot", shipping.fromAddress(pickup),
                "to_address_snapshot", shipping.toAddress(json.readTree(order.addressSnapshot())), "items", shipmentItems(id))));
        if (!id.toString().equals(quote.path("order_id").asText()))
            throw error("ORDER_DEPENDENCY_UNAVAILABLE", HttpStatus.SERVICE_UNAVAILABLE, "Shipment quote mismatch");
        return quote;
    }

    public ShipResult ship(UUID id, List<UUID> shops, long version, String carrier, String key) {
        if (carrier == null || carrier.isBlank() || key == null || key.isBlank() || key.length() > 128)
            throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "Carrier hoặc Idempotency-Key không hợp lệ");
        OrderSnapshot order = owned(id, shops);
        var existing = jdbc.query("SELECT idempotency_key,carrier,order_version,request_snapshot,status,last_error FROM shipment_create_intents WHERE order_id=?",
                (rs, n) -> new Intent(rs.getString(1), rs.getString(2), rs.getLong(3), rs.getString(4), rs.getString(5), rs.getString(6)),
                UuidBinary.encode(id));
        if (!existing.isEmpty()) {
            Intent intent = existing.getFirst();
            if (!key.equals(intent.key()) || !carrier.equals(intent.carrier()) || version != intent.version())
                throw error("ORDER_IDEMPOTENCY_CONFLICT", HttpStatus.CONFLICT, "Shipment request đã khác");
            if (order.status() == OrderStatus.SHIPPED || order.status() == OrderStatus.DELIVERED)
                return completed(id, intent.version());
            if ("FAILED".equals(intent.status())) {
                String code = extractErrorCode(intent.lastError());
                throw error(code, HttpStatus.BAD_REQUEST,
                        intent.lastError() == null || intent.lastError().isBlank()
                                ? "Shipment creation failed permanently"
                                : intent.lastError());
            }
            if (order.status() != OrderStatus.PROCESSING) throw error("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Order status changed");
            try { return reconcile(id, key, intent.body()); }
            catch (OrderRequestException ex) {
                if (!"ORDER_DEPENDENCY_UNAVAILABLE".equals(ex.code())) throw ex;
                return pending(id);
            }
        }
        if (order.status() != OrderStatus.PROCESSING) throw error("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Đơn chưa thể SHIP");
        if (order.version() != version) throw error("ORDER_VERSION_CONFLICT", HttpStatus.CONFLICT, "Version đã thay đổi");
        JsonNode pickup = shipping.pickup(order.shopId());
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("order_id", id.toString()); body.put("order_code", order.orderNumber());
        body.put("checkout_group_id", order.checkoutGroupId().toString());
        body.put("shop_id", order.shopId().toString()); body.put("buyer_user_id", order.buyerUserId().toString());
        body.put("buyer_email", order.buyerEmail()); body.put("carrier", carrier);
        body.put("from_address_snapshot", shipping.fromAddress(pickup));
        body.put("to_address_snapshot", shipping.toAddress(json.readTree(order.addressSnapshot())));
        body.put("items", shipmentItems(id));
        body.put("cod_amount", "COD".equals(order.paymentMethod()) ? order.amounts().grandTotal() : 0);
        body.put("shipping_fee", order.amounts().shippingFee() - order.amounts().freeshipDiscount());
        body.put("currency", "VND"); body.put("payment_method", order.paymentMethod());
        String snapshot = json.writeValueAsString(body);
        String hash = sha256(snapshot);
        tx.executeWithoutResult(s -> {
            jdbc.update("INSERT INTO shipment_create_intents (order_id,idempotency_key,request_hash,status,carrier,order_version,request_snapshot,created_at,updated_at) "
                            + "VALUES (?,?,?,'PENDING_RECONCILIATION',?,?,?,NOW(6),NOW(6)) "
                            + "ON DUPLICATE KEY UPDATE order_id=order_id",
                    UuidBinary.encode(id), key, hash, carrier, version, snapshot);
            var intent = jdbc.query("SELECT idempotency_key,request_hash FROM shipment_create_intents WHERE order_id=? FOR UPDATE",
                    (rs, n) -> Map.entry(rs.getString(1), rs.getString(2)), UuidBinary.encode(id)).getFirst();
            if (!key.equals(intent.getKey()) || !hash.equals(intent.getValue()))
                throw error("ORDER_IDEMPOTENCY_CONFLICT", HttpStatus.CONFLICT, "Shipment request đã khác");
        });
        try {
            return reconcile(id, key, snapshot);
        } catch (OrderRequestException ex) {
            if (!"ORDER_DEPENDENCY_UNAVAILABLE".equals(ex.code())) throw ex;
            return pending(id);
        }
    }

    public ShipResult reconcile(UUID id, String key, String body) {
        ShippingClient.Result result;
        try { result = shipping.create(key, body); }
        catch (OrderRequestException ex) { discardUnavailableCarrier(id, key, ex); throw ex; }
        if (result.status() == 202 || "PENDING_RECONCILIATION".equals(result.data().path("status").asText()))
            return pending(id);
        JsonNode data = result.data();
        if (!"CREATED".equals(data.path("status").asText()))
            throw error("ORDER_DEPENDENCY_UNAVAILABLE", HttpStatus.SERVICE_UNAVAILABLE, "Shipment chưa xác nhận CREATED");
        UUID shipmentId = ShipmentIdCodec.parse(data.path("shipment_id").asText());
        String tracking = data.path("tracking_code").asText();
        String carrier = data.path("carrier").asText();
        if (tracking.isBlank() || !id.toString().equals(data.path("order_id").asText()))
            throw error("ORDER_DEPENDENCY_UNAVAILABLE", HttpStatus.SERVICE_UNAVAILABLE, "Shipment result thiếu tracking");
        boolean cancelledDuringReconcile = Boolean.TRUE.equals(tx.execute(s -> {
            jdbc.query("SELECT id FROM orders WHERE id=? FOR UPDATE",
                    (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(id));
            OrderSnapshot current = orders.findById(id).orElseThrow();
            if (current.status() == OrderStatus.SHIPPED || current.status() == OrderStatus.DELIVERED) {
                UUID actual = jdbc.queryForObject("SELECT shipment_id FROM orders WHERE id=?",
                        (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(id));
                if (!shipmentId.equals(actual)) throw error("ORDER_IDEMPOTENCY_CONFLICT", HttpStatus.CONFLICT, "Shipment khác đơn đã lưu");
                return false;
            }
            if (current.status() == OrderStatus.CANCELLED) {
                jdbc.update("UPDATE shipment_create_intents SET status='FAILED',shipment_id=?,response_snapshot=?,"
                                + "last_error='ORDER_CANCELLED',next_reconcile_at=NULL,updated_at=NOW(6) "
                                + "WHERE order_id=? AND (status='PENDING_RECONCILIATION' "
                                + "OR (status='FAILED' AND last_error='ORDER_CANCELLED'))",
                        UuidBinary.encode(shipmentId), data.toString(), UuidBinary.encode(id));
                return true;
            }
            if (current.status() != OrderStatus.PROCESSING) throw error("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Order status changed");
            Instant now = Instant.now();
            orders.transition(id, current.version(), OrderStatus.PROCESSING, OrderStatus.SHIPPED, now,
                    new OrderHistory(UuidV7.generate(), id, OrderHistory.Type.STATUS_CHANGED, OrderStatus.PROCESSING,
                            OrderStatus.SHIPPED, OrderHistory.Source.SHIPMENT, null, now),
                    new OutboxEvent(UuidV7.generate(), "ORDER", id, "order.shipped", 1,
                            json.writeValueAsString(Map.of("order_id", id.toString(), "shipment_id", ShipmentIdCodec.format(shipmentId),
                                    "carrier", carrier, "tracking_code", tracking, "shipped_at", now.toString())), now));
            jdbc.update("UPDATE orders SET shipment_id=?,shipment_status=?,carrier=?,tracking_code=? WHERE id=?",
                    UuidBinary.encode(shipmentId), data.path("status").asText(), carrier, tracking, UuidBinary.encode(id));
            jdbc.update("UPDATE shipment_create_intents SET status='COMPLETED',shipment_id=?,response_snapshot=?,updated_at=NOW(6) WHERE order_id=?",
                    UuidBinary.encode(shipmentId), data.toString(), UuidBinary.encode(id));
            return false;
        }));
        if (cancelledDuringReconcile) {
            throw error("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Order was cancelled before shipment completed");
        }
        Long originalVersion = jdbc.queryForObject("SELECT order_version FROM shipment_create_intents WHERE order_id=?",
                Long.class, UuidBinary.encode(id));
        return new ShipResult(200, Map.of("order_id", id.toString(), "status", "SHIPPED",
                "version", originalVersion + 1, "shipment", Map.of(
                        "shipment_id", ShipmentIdCodec.format(shipmentId), "carrier", carrier, "tracking_code", tracking)));
    }
    private ShipResult pending(UUID id) {
        return new ShipResult(202, Map.of("order_id", id.toString(), "status", "PENDING_RECONCILIATION",
                "version", orders.findById(id).orElseThrow().version()));
    }
    private void discardUnavailableCarrier(UUID id, String key, OrderRequestException ex) {
        if ("SHIPMENT_CARRIER_UNAVAILABLE_FOR_ORDER".equals(ex.code())) {
            jdbc.update("DELETE FROM shipment_create_intents WHERE order_id=? AND idempotency_key=? AND status='PENDING_RECONCILIATION'",
                    UuidBinary.encode(id), key);
            return;
        }
        if (isRetryableCreateError(ex)) {
            return;
        }
        String reason = ex.getMessage() == null || ex.getMessage().isBlank()
                ? ex.code()
                : ex.code() + ": " + ex.getMessage();
        if (reason.length() > 1024) reason = reason.substring(0, 1024);
        int updated = jdbc.update(
                "UPDATE shipment_create_intents SET status='FAILED',last_error=?,next_reconcile_at=NULL,updated_at=NOW(6) "
                        + "WHERE order_id=? AND idempotency_key=? AND status='PENDING_RECONCILIATION'",
                reason, UuidBinary.encode(id), key);
        if (updated == 0) {
            log.warn("Shipment intent terminal failure transition matched 0 rows: order_id={}, key={}, code={}",
                    id, key, ex.code());
        }
    }
    static boolean isRetryableCreateError(OrderRequestException ex) {
        if ("ORDER_DEPENDENCY_UNAVAILABLE".equals(ex.code()) || "SHIPMENT_CARRIER_TIMEOUT".equals(ex.code())) {
            return true;
        }
        HttpStatus status = ex.status();
        return status.is5xxServerError()
                || status == HttpStatus.REQUEST_TIMEOUT
                || status == HttpStatus.TOO_EARLY
                || status == HttpStatus.TOO_MANY_REQUESTS;
    }
    private static String extractErrorCode(String lastError) {
        if (lastError == null || lastError.isBlank()) return "SHIPMENT_CREATE_FAILED";
        int colon = lastError.indexOf(':');
        String candidate = (colon > 0 ? lastError.substring(0, colon) : lastError).trim();
        return candidate.matches("[A-Z0-9_]{3,64}") ? candidate : "SHIPMENT_CREATE_FAILED";
    }
    private ShipResult completed(UUID id, long originalVersion) {
        var row = jdbc.queryForMap("SELECT shipment_id,carrier,tracking_code FROM orders WHERE id=?", UuidBinary.encode(id));
        return new ShipResult(200, Map.of("order_id", id.toString(), "status", "SHIPPED",
                "version", originalVersion + 1, "shipment", Map.of(
                        "shipment_id", ShipmentIdCodec.format(UuidBinary.decode((byte[]) row.get("shipment_id"))),
                        "carrier", row.get("carrier"), "tracking_code", row.get("tracking_code"))));
    }
    private boolean hasShipment(UUID id) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE id=? AND shipment_id IS NOT NULL",
                Integer.class, UuidBinary.encode(id)); return count != null && count > 0;
    }
    private List<Map<String, Object>> shipmentItems(UUID id) {
        return jdbc.query("SELECT sku_id,product_id,title_snapshot,quantity,weight_gram,length_mm,width_mm,height_mm FROM order_items WHERE order_id=? ORDER BY id",
                (rs, n) -> {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("sku_id", UuidBinary.decode(rs.getBytes(1)).toString());
                    item.put("product_id", UuidBinary.decode(rs.getBytes(2)).toString());
                    item.put("title", rs.getString(3));
                    item.put("quantity", rs.getInt(4));
                    Integer weightGram = rs.getObject(5, Integer.class);
                    Integer lengthMm = rs.getObject(6, Integer.class);
                    Integer widthMm = rs.getObject(7, Integer.class);
                    Integer heightMm = rs.getObject(8, Integer.class);
                    if (weightGram != null) item.put("weight_gram", weightGram);
                    if (lengthMm != null) item.put("length_mm", lengthMm);
                    if (widthMm != null) item.put("width_mm", widthMm);
                    if (heightMm != null) item.put("height_mm", heightMm);
                    return item;
                }, UuidBinary.encode(id));
    }
    private OrderSnapshot owned(UUID id, List<UUID> shops) {
        OrderSnapshot order = orders.findById(id).orElseThrow(() -> error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn"));
        if (!shops.contains(order.shopId())) throw error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn");
        return order;
    }
    private static String sha256(String value) {
        try { return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8))); }
        catch (java.security.NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }
    }
    private static OrderRequestException error(String code, HttpStatus status, String message) {
        return new OrderRequestException(code, status, message);
    }
    public record ShipResult(int httpStatus, Map<String, Object> data) { }
    private record Intent(String key, String carrier, long version, String body, String status, String lastError) { }
}
