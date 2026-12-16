package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class ShipmentIdCodecTest {
    @Test void acceptsShipmentPublicIdAndFormatsPersistedUuid() {
        UUID id = UUID.randomUUID();
        assertEquals(id, ShipmentIdCodec.parse("shp-" + id));
        assertEquals("shp-" + id, ShipmentIdCodec.format(id));
        assertEquals(id, ShipmentIdCodec.parse(id.toString()));
        assertThrows(IllegalArgumentException.class, () -> ShipmentIdCodec.parse("shp-invalid"));
    }
}
