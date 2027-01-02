package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.*;

import com.taca.order.domain.Invoice;
import com.taca.order.domain.OrderAggregate;
import com.taca.order.domain.OrderAmounts;
import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OrderItem;
import com.taca.order.domain.OrderSnapshot;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OrderVoucher;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.PaymentStatus;
import com.taca.order.domain.UuidV7;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@SpringBootTest(properties = {"server.port=0", "spring.config.import=", "order.security.internal-token=test-token"})
class ShipmentBatch31BSafetyTest {
    @Container static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired OrderRepository orders;
    @Autowired ObjectMapper json;

    @Test void shipmentStateTransitionGuardBlocksBackwardAndTerminalRegressions() {
        assertTrue(ShipmentEventConsumer.shouldUpdateShipmentStatus(null, "CREATED"));
        assertTrue(ShipmentEventConsumer.shouldUpdateShipmentStatus("CREATED", "PICKED_UP"));
        assertTrue(ShipmentEventConsumer.shouldUpdateShipmentStatus("PICKED_UP", "IN_TRANSIT"));
        assertTrue(ShipmentEventConsumer.shouldUpdateShipmentStatus("IN_TRANSIT", "OUT_FOR_DELIVERY"));
        assertTrue(ShipmentEventConsumer.shouldUpdateShipmentStatus("OUT_FOR_DELIVERY", "DELIVERED"));
        assertTrue(ShipmentEventConsumer.shouldUpdateShipmentStatus("FAILED", "IN_TRANSIT"));
        assertTrue(ShipmentEventConsumer.shouldUpdateShipmentStatus("RETURNING", "RETURNED"));

        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("CANCELLED", "IN_TRANSIT"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("CANCELLED", "FAILED"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("RETURNED", "FAILED"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("RETURNED", "IN_TRANSIT"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("OUT_FOR_DELIVERY", "PICKED_UP"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("RETURNING", "IN_TRANSIT"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("DELIVERED", "IN_TRANSIT"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("DELIVERED", "DELIVERED"));
        assertFalse(ShipmentEventConsumer.shouldUpdateShipmentStatus("IN_TRANSIT", "MYSTERY_STATUS"));
    }

    @Test void deliveredEventWithoutTrackingCodeTransitionsOrderAndSetsDeliveredTimestamp() {
        OrderSnapshot order = saveProcessingOrderWithIntent();
        UUID orderId = order.id();
        UUID shipmentId = UuidV7.generate();
        Instant deliveredAt = Instant.parse("2026-12-22T09:00:00Z");
        ShipmentEventConsumer consumer = new ShipmentEventConsumer(jdbc, orders, json);

        ConsumerRecord<String, String> delivered = eventRecord(order, shipmentId, "shipment.delivered",
                "DELIVERED", "MOCK", "", deliveredAt);
        consumer.receive(delivered);
        consumer.receive(delivered); // duplicate same event_id

        assertEquals(OrderStatus.SHIPPED, orders.findById(orderId).orElseThrow().status());
        assertEquals("DELIVERED", jdbc.queryForObject("SELECT shipment_status FROM orders WHERE id=?",
                String.class, UuidBinary.encode(orderId)));
        assertNull(jdbc.queryForObject("SELECT tracking_code FROM orders WHERE id=?",
                String.class, UuidBinary.encode(orderId)));
        assertEquals(deliveredAt, jdbc.queryForObject("SELECT shipment_delivered_at FROM orders WHERE id=?",
                Timestamp.class, UuidBinary.encode(orderId)).toInstant());
        assertEquals("COMPLETED", jdbc.queryForObject("SELECT status FROM shipment_create_intents WHERE order_id=?",
                String.class, UuidBinary.encode(orderId)));
        assertEquals(1, jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND event_type='order.shipped'",
                Integer.class, UuidBinary.encode(orderId)));

        // Late backward events after DELIVERED must never regress state.
        consumer.receive(eventRecord(order, shipmentId, "shipment.status_changed", "IN_TRANSIT", "MOCK", "", deliveredAt));
        consumer.receive(eventRecord(order, shipmentId, "shipment.failed", "FAILED", "MOCK", "", deliveredAt));
        assertEquals("DELIVERED", jdbc.queryForObject("SELECT shipment_status FROM orders WHERE id=?",
                String.class, UuidBinary.encode(orderId)));
    }

    @Test void backwardEventsAfterCancelledOrReturnedDoNotChangeShipmentStatus() {
        OrderSnapshot cancelled = saveProcessingOrderWithIntent();
        UUID shipmentId = UuidV7.generate();
        jdbc.update("UPDATE orders SET status='SHIPPED',shipment_id=?,shipment_status='CANCELLED' WHERE id=?",
                UuidBinary.encode(shipmentId), UuidBinary.encode(cancelled.id()));
        ShipmentEventConsumer consumer = new ShipmentEventConsumer(jdbc, orders, json);
        consumer.receive(eventRecord(cancelled, shipmentId, "shipment.status_changed", "IN_TRANSIT", "MOCK", "TRK-1",
                Instant.parse("2026-12-22T10:00:00Z")));
        consumer.receive(eventRecord(cancelled, shipmentId, "shipment.delivered", "DELIVERED", "MOCK", "TRK-1",
                Instant.parse("2026-12-22T11:00:00Z")));
        assertEquals("CANCELLED", jdbc.queryForObject("SELECT shipment_status FROM orders WHERE id=?",
                String.class, UuidBinary.encode(cancelled.id())));
        assertNull(jdbc.queryForObject("SELECT shipment_delivered_at FROM orders WHERE id=?",
                Timestamp.class, UuidBinary.encode(cancelled.id())));
    }

    private OrderSnapshot saveProcessingOrderWithIntent() {
        UUID orderId = UuidV7.generate(), shopId = UuidV7.generate();
        Instant now = Instant.parse("2026-12-19T00:00:00Z");
        var snapshot = new OrderSnapshot(orderId, "TC-" + orderId.toString().substring(0, 18), UuidV7.generate(),
                UuidV7.generate(), "buyer@example.test", shopId, "Shop Test", OrderStatus.PENDING_PAYMENT,
                new OrderAmounts(1000, 100, 0, 20, 10, 100, 50, 910, 0),
                "VNPAY", PaymentStatus.SUCCESS, "{\"recipient_name\":\"Buyer\",\"phone\":\"0123456789\"}", 0, now);
        var item = new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                "Product", null, null, 1000, 1, 1000, 500, 50, 100);
        var v1 = new OrderVoucher(UuidV7.generate(), orderId, UuidV7.generate(), OrderVoucher.Scope.SHOP, "SAVE", 100);
        var v2 = new OrderVoucher(UuidV7.generate(), orderId, UuidV7.generate(), OrderVoucher.Scope.FREESHIP, "FREE", 10);
        var graph = new OrderAggregate(snapshot, List.of(item), List.of(v1, v2),
                new Invoice(UuidV7.generate(), orderId, null, Invoice.Status.PENDING, 910, "{}", null, null));
        orders.saveGraph(graph,
                new OrderHistory(UuidV7.generate(), orderId, OrderHistory.Type.STATUS_CHANGED, null,
                        OrderStatus.PENDING_PAYMENT, OrderHistory.Source.ORDER, null, now),
                new OutboxEvent(UuidV7.generate(), "ORDER", orderId, "order.created", 1, "{}", now), null);
        jdbc.update("UPDATE orders SET status='PROCESSING' WHERE id=?", UuidBinary.encode(orderId));
        jdbc.update("INSERT INTO shipment_create_intents (order_id,idempotency_key,request_hash,status,carrier,order_version,request_snapshot,created_at,updated_at) "
                        + "VALUES (?,?,?,'PENDING_RECONCILIATION','MOCK',0,'{}',NOW(6),NOW(6))",
                UuidBinary.encode(orderId), "ship-" + orderId, "0".repeat(64));
        return orders.findById(orderId).orElseThrow();
    }

    private ConsumerRecord<String, String> eventRecord(OrderSnapshot order, UUID shipmentId, String eventType,
                                                       String status, String carrier, String tracking, Instant at) {
        String shp = ShipmentIdCodec.format(shipmentId);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("shipment_id", shp);
        payload.put("order_id", order.id().toString());
        payload.put("shop_id", order.shopId().toString());
        payload.put("carrier", carrier);
        payload.put("tracking_code", tracking);
        payload.put("status", status);
        payload.put("new_status", status);
        payload.put("occurred_at", at.toString());
        if ("shipment.delivered".equals(eventType)) payload.put("delivered_at", at.toString());
        String body = json.writeValueAsString(Map.of(
                "event_id", UUID.randomUUID().toString(),
                "schema_version", 1,
                "event_type", eventType,
                "occurred_at", at.toString(),
                "aggregate_type", "SHIPMENT",
                "aggregate_id", shp,
                "payload", payload));
        return new ConsumerRecord<>("shipment.events.v1", 0, 0, order.id().toString(), body);
    }
}
