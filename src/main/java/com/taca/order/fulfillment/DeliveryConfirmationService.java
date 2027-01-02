package com.taca.order.fulfillment;

import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.UuidV7;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Service
public class DeliveryConfirmationService {
    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final ObjectMapper json;

    public DeliveryConfirmationService(JdbcTemplate jdbc, OrderRepository orders, ObjectMapper json) {
        this.jdbc = jdbc;
        this.orders = orders;
        this.json = json;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Map<String, Object> confirmByBuyer(UUID orderId, UUID buyerId) {
        DeliveryState state = lock(orderId);
        if (state == null || !buyerId.equals(state.buyerId()))
            throw error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn hàng");
        if (state.status() == OrderStatus.DELIVERED) return response(orderId, state.completedAt());
        requireCarrierDelivery(state);
        Instant now = Instant.now();
        complete(orderId, OrderHistory.Source.BUYER, now);
        return response(orderId, now);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean confirmAfterDeadline(UUID orderId, Instant deadline) {
        DeliveryState state = lock(orderId);
        if (state == null || state.status() != OrderStatus.SHIPPED
                || !"DELIVERED".equals(state.shipmentStatus()) || state.shipmentDeliveredAt() == null
                || state.shipmentDeliveredAt().isAfter(deadline)) return false;
        complete(orderId, OrderHistory.Source.SYSTEM, Instant.now());
        return true;
    }

    private DeliveryState lock(UUID orderId) {
        return jdbc.query("SELECT buyer_user_id,status,shipment_status,shipment_delivered_at,delivered_at "
                        + "FROM orders WHERE id=? FOR UPDATE",
                (rs, n) -> new DeliveryState(UuidBinary.decode(rs.getBytes(1)),
                        OrderStatus.valueOf(rs.getString(2)), rs.getString(3),
                        time(rs.getTimestamp(4)), time(rs.getTimestamp(5))),
                UuidBinary.encode(orderId)).stream().findFirst().orElse(null);
    }

    private static Instant time(Timestamp timestamp) {
        return timestamp == null ? null : timestamp.toInstant();
    }

    private static void requireCarrierDelivery(DeliveryState state) {
        if (state.status() != OrderStatus.SHIPPED || !"DELIVERED".equals(state.shipmentStatus())
                || state.shipmentDeliveredAt() == null)
            throw error("ORDER_DELIVERY_NOT_READY", HttpStatus.CONFLICT, "Hãng vận chuyển chưa xác nhận giao hàng");
    }

    private void complete(UUID orderId, OrderHistory.Source source, Instant now) {
        var order = orders.findById(orderId).orElseThrow();
        List<Map<String, Object>> items = jdbc.query("SELECT product_id,sku_id FROM order_items WHERE order_id=?",
                (rs, n) -> Map.of("product_id", UuidBinary.decode(rs.getBytes(1)).toString(),
                        "sku_id", UuidBinary.decode(rs.getBytes(2)).toString()), UuidBinary.encode(orderId));
        orders.transition(orderId, order.version(), OrderStatus.SHIPPED, OrderStatus.DELIVERED, now,
                new OrderHistory(UuidV7.generate(), orderId, OrderHistory.Type.STATUS_CHANGED,
                        OrderStatus.SHIPPED, OrderStatus.DELIVERED, source, null, now),
                new OutboxEvent(UuidV7.generate(), "ORDER", orderId, "order.delivered", 1,
                        json.writeValueAsString(Map.of("order_id", orderId.toString(), "order_code", order.orderNumber(),
                                "buyer", Map.of("user_id", order.buyerUserId().toString(), "email", order.buyerEmail()),
                                "items", items, "delivered_at", now.toString())), now));
        jdbc.update("UPDATE orders SET delivered_at=? WHERE id=?", Timestamp.from(now), UuidBinary.encode(orderId));
    }

    private static Map<String, Object> response(UUID orderId, Instant completedAt) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("order_id", orderId.toString());
        data.put("status", "DELIVERED");
        data.put("delivered_at", completedAt);
        return Map.of("data", data);
    }

    private static OrderRequestException error(String code, HttpStatus status, String message) {
        return new OrderRequestException(code, status, message);
    }

    private record DeliveryState(UUID buyerId, OrderStatus status, String shipmentStatus,
                                 Instant shipmentDeliveredAt, Instant completedAt) { }
}
