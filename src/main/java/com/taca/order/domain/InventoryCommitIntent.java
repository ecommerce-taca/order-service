package com.taca.order.domain;

import java.time.Instant;
import java.util.UUID;

public record InventoryCommitIntent(UUID orderId, UUID reservationId, String idempotencyKey,
                                    Instant reservationExpiresAt) {
    public InventoryCommitIntent {
        if (orderId == null || reservationId == null || reservationExpiresAt == null
                || idempotencyKey == null || !idempotencyKey.equals("commit-" + orderId))
            throw new IllegalArgumentException("Invalid COD commit intent");
        UuidV7.require(orderId, "order_id");
    }
}
