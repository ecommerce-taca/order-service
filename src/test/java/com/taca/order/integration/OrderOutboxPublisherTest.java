package com.taca.order.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class OrderOutboxPublisherTest {
    @Test void wrapsOrderPayloadInConsumerEnvelope() {
        var json = new ObjectMapper();
        UUID event = UUID.randomUUID(), order = UUID.randomUUID();
        String value = OrderOutboxPublisher.encodeEnvelope(json, event, "ORDER", order,
                "order.cancelled", 1, "{\"order_id\":\"" + order + "\",\"reason\":\"STOCK_FAILURE\"}",
                Instant.parse("2026-12-14T00:00:00Z"));
        var node = json.readTree(value);
        assertEquals(event.toString(), node.path("event_id").asText());
        assertEquals("order.cancelled", node.path("event_type").asText());
        assertEquals(order.toString(), node.path("payload").path("order_id").asText());
        assertEquals("STOCK_FAILURE", node.path("payload").path("reason").asText());
    }
}
