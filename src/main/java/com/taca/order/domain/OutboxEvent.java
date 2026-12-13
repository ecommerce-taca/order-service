package com.taca.order.domain;

import java.time.Instant;
import java.util.UUID;

public record OutboxEvent(UUID eventId, String aggregateType, UUID aggregateId,
                          String eventType, int schemaVersion, String payload, Instant occurredAt) {
    public OutboxEvent {
        if (eventId == null || aggregateType == null || aggregateType.isBlank() || aggregateId == null
                || eventType == null || eventType.isBlank() || schemaVersion < 1 || payload == null
                || occurredAt == null) throw new IllegalArgumentException("Incomplete outbox event");
    }
}
