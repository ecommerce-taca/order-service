package com.taca.order.domain;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.UUID;

public final class UuidV7 {
    private static final SecureRandom RANDOM = new SecureRandom();
    private UuidV7() { }

    public static UUID generate() {
        long millis = Instant.now().toEpochMilli();
        return new UUID((millis << 16) | 0x7000L | (RANDOM.nextInt(4096)),
                (RANDOM.nextLong() & 0x3fff_ffff_ffff_ffffL) | 0x8000_0000_0000_0000L);
    }

    public static UUID require(UUID id, String field) {
        if (id == null || id.version() != 7 || id.variant() != 2)
            throw new IllegalArgumentException(field + " must be UUIDv7");
        return id;
    }
}
