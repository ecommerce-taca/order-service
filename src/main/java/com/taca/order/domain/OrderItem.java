package com.taca.order.domain;

import java.util.UUID;

public record OrderItem(UUID id, UUID orderId, UUID productId, UUID skuId, UUID shopId,
                        String titleSnapshot, String variantLabelSnapshot, String sellerSkuSnapshot,
                        long unitPrice, int quantity, long lineTotal, int taxRateBps,
                        long taxAmount, long discountAllocated,
                        Integer weightGram, Integer lengthMm, Integer widthMm, Integer heightMm) {
    public OrderItem(UUID id, UUID orderId, UUID productId, UUID skuId, UUID shopId,
                     String titleSnapshot, String variantLabelSnapshot, String sellerSkuSnapshot,
                     long unitPrice, int quantity, long lineTotal, int taxRateBps,
                     long taxAmount, long discountAllocated) {
        this(id, orderId, productId, skuId, shopId, titleSnapshot, variantLabelSnapshot, sellerSkuSnapshot,
                unitPrice, quantity, lineTotal, taxRateBps, taxAmount, discountAllocated, null, null, null, null);
    }

    public OrderItem {
        if (id == null || orderId == null || productId == null || skuId == null || shopId == null
                || titleSnapshot == null || titleSnapshot.isBlank()) throw new IllegalArgumentException("Missing item snapshot");
        if (unitPrice < 0 || quantity < 1 || quantity > 999 || taxRateBps < 0 || taxRateBps > 10000
                || taxAmount < 0 || discountAllocated < 0) throw new IllegalArgumentException("Invalid item amounts");
        if (weightGram != null && (weightGram < 0 || weightGram > 1_000_000))
            throw new IllegalArgumentException("Invalid item weight_gram");
        int dimCount = (lengthMm != null ? 1 : 0) + (widthMm != null ? 1 : 0) + (heightMm != null ? 1 : 0);
        if (dimCount != 0 && dimCount != 3)
            throw new IllegalArgumentException("Package dimensions must include all 3 sides or none");
        if (dimCount == 3 && (lengthMm < 1 || lengthMm > 10_000 || widthMm < 1 || widthMm > 10_000
                || heightMm < 1 || heightMm > 10_000))
            throw new IllegalArgumentException("Invalid item package dimensions");
        try {
            if (lineTotal != Math.multiplyExact(unitPrice, quantity)) throw new IllegalArgumentException("Invalid line total");
        } catch (ArithmeticException overflow) { throw new IllegalArgumentException("Item amount overflow", overflow); }
    }
}
