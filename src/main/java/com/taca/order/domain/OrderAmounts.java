package com.taca.order.domain;

public record OrderAmounts(long subtotal, long shopDiscount, long platformDiscount,
                           long shippingFee, long freeshipDiscount, long discount,
                           long tax, long grandTotal, long absorbedAmount) {
    public OrderAmounts {
        if (subtotal < 0 || shopDiscount < 0 || platformDiscount < 0 || shippingFee < 0
                || freeshipDiscount < 0 || freeshipDiscount > shippingFee
                || discount < 0 || tax < 0 || absorbedAmount < 0) {
            throw new IllegalArgumentException("Amounts must be nonnegative VND integers");
        }
        try {
            if (discount != Math.addExact(shopDiscount, platformDiscount)
                    || grandTotal != Math.subtractExact(
                        Math.addExact(Math.subtractExact(subtotal, discount), shippingFee), freeshipDiscount)
                    || grandTotal <= shippingFee - freeshipDiscount) {
                throw new IllegalArgumentException("Invalid order amount totals");
            }
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Order amount overflow", overflow);
        }
    }
}
