package com.taca.order.domain;

import java.time.Instant;
import java.util.UUID;

public record OrderHistory(UUID id, UUID orderId, Type type, OrderStatus fromStatus,
                           OrderStatus toStatus, Source source, String detail, Instant occurredAt) {
    public enum Type { STATUS_CHANGED, AMOUNT_ADJUSTED, VOUCHER_ADJUSTED, DELIVERY_FAILED }
    public enum Source { ORDER, PAYMENT, SELLER, SHIPMENT, BUYER, SYSTEM }

    public OrderHistory {
        if (id == null || orderId == null || type == null || source == null || occurredAt == null)
            throw new IllegalArgumentException("Incomplete order history");
        if (type == Type.STATUS_CHANGED && toStatus == null)
            throw new IllegalArgumentException("Status history requires destination");
    }
}
