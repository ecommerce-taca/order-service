package com.taca.order.persistence;

import java.nio.ByteBuffer;
import java.util.UUID;

public final class UuidBinary {
    private UuidBinary() { }

    public static byte[] encode(UUID id) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        return buffer.array();
    }

    public static UUID decode(byte[] bytes) {
        if (bytes == null || bytes.length != 16) throw new IllegalArgumentException("Expected 16 UUID bytes");
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong());
    }
}
