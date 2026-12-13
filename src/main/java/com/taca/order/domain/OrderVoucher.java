package com.taca.order.domain;

import java.util.UUID;

public record OrderVoucher(UUID id, UUID orderId, UUID voucherId, Scope scope,
                           String codeSnapshot, long discountAmount) {
    public enum Scope { PLATFORM, SHOP, FREESHIP }

    public OrderVoucher {
        if (id == null || orderId == null || voucherId == null || scope == null
                || codeSnapshot == null || codeSnapshot.isBlank() || discountAmount < 0)
            throw new IllegalArgumentException("Invalid voucher snapshot");
    }
}
