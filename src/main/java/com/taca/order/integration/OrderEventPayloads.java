package com.taca.order.integration;

import com.taca.order.domain.OrderSnapshot;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import tools.jackson.databind.ObjectMapper;

public final class OrderEventPayloads {
    private OrderEventPayloads() { }

    static String confirmed(ObjectMapper json, OrderSnapshot order, Instant at) {
        Map<String, Object> payload = base(order);
        String name = json.readTree(order.addressSnapshot()).path("recipient_name").asText();
        payload.put("display_name", name.isBlank() ? "Quý khách" : name);
        payload.put("shop_id", order.shopId().toString());
        payload.put("payment_method", order.paymentMethod());
        payload.put("confirmed_at", at.toString());
        return json.writeValueAsString(payload);
    }

    public static String cancelled(ObjectMapper json, OrderSnapshot order, String reason, Instant at) {
        return cancelled(json, order, reason, at, null);
    }

    public static String cancelled(ObjectMapper json, OrderSnapshot order, String reason, Instant at, UUID shipmentId) {
        Map<String, Object> payload = base(order);
        payload.put("shop_id", order.shopId().toString());
        if (shipmentId != null) {
            payload.put("shipment_id", shipmentId.toString());
        }
        payload.put("reason", reason);
        payload.put("cancelled_at", at.toString());
        return json.writeValueAsString(payload);
    }

    private static Map<String, Object> base(OrderSnapshot order) {
        Map<String, Object> buyer = new LinkedHashMap<>();
        buyer.put("user_id", order.buyerUserId().toString());
        buyer.put("email", order.buyerEmail());
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("order_id", order.id().toString());
        payload.put("checkout_group_id", order.checkoutGroupId().toString());
        payload.put("order_code", order.orderNumber());
        payload.put("buyer", buyer);
        return payload;
    }
}
