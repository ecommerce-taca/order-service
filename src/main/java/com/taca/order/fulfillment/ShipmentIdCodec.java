package com.taca.order.fulfillment;

import java.util.UUID;

/** Shipment's public ID is shp-<UUID>; Order persists only its 16 UUID bytes. */
public final class ShipmentIdCodec {
    private ShipmentIdCodec() { }

    public static UUID parse(String value) {
        if (value == null) throw new IllegalArgumentException("shipment_id is required");
        return UUID.fromString(value.startsWith("shp-") ? value.substring(4) : value);
    }

    public static String format(UUID value) { return "shp-" + value; }
}
