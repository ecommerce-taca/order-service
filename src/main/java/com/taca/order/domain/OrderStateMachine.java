package com.taca.order.domain;

import java.util.Map;
import java.util.Set;

public final class OrderStateMachine {
    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED = Map.of(
            OrderStatus.PENDING_INVENTORY, Set.of(OrderStatus.CONFIRMED, OrderStatus.CANCELLED),
            OrderStatus.PENDING_PAYMENT, Set.of(OrderStatus.CONFIRMED, OrderStatus.CANCELLED),
            OrderStatus.CONFIRMED, Set.of(OrderStatus.PROCESSING, OrderStatus.CANCELLED),
            OrderStatus.PROCESSING, Set.of(OrderStatus.SHIPPED, OrderStatus.CANCELLED),
            OrderStatus.SHIPPED, Set.of(OrderStatus.DELIVERED));

    private OrderStateMachine() { }

    public static void requireTransition(OrderStatus from, OrderStatus to) {
        if (!ALLOWED.getOrDefault(from, Set.of()).contains(to)) {
            throw new IllegalArgumentException("Invalid order transition: " + from + " -> " + to);
        }
    }

    public static OrderStatus initialStatus(String paymentMethod) {
        return switch (paymentMethod) {
            case "VNPAY" -> OrderStatus.PENDING_PAYMENT;
            case "COD" -> OrderStatus.PENDING_INVENTORY;
            default -> throw new IllegalArgumentException("Unsupported payment method");
        };
    }
}
