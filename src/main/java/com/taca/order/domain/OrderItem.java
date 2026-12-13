package com.taca.order.domain;

import java.util.UUID;

public record OrderItem(UUID id, UUID orderId, UUID productId, UUID skuId, UUID shopId,
                        String titleSnapshot, String variantLabelSnapshot, String sellerSkuSnapshot,
                        long unitPrice, int quantity, long lineTotal, int taxRateBps,
                        long taxAmount, long discountAllocated) {
    public OrderItem {
        if (id == null || orderId == null || productId == null || skuId == null || shopId == null
                || titleSnapshot == null || titleSnapshot.isBlank()) throw new IllegalArgumentException("Missing item snapshot");
        if (unitPrice < 0 || quantity < 1 || quantity > 999 || taxRateBps < 0 || taxRateBps > 10000
                || taxAmount < 0 || discountAllocated < 0) throw new IllegalArgumentException("Invalid item amounts");
        try {
            if (lineTotal != Math.multiplyExact(unitPrice, quantity)) throw new IllegalArgumentException("Invalid line total");
        } catch (ArithmeticException overflow) { throw new IllegalArgumentException("Item amount overflow", overflow); }
    }
}
