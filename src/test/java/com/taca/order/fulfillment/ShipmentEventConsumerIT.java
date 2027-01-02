package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = {
        "spring.config.import=",
        "order.security.internal-token=test-token",
        "order.phase3.enabled=false",
        "order.phase3.consumer-enabled=true",
        "order.kafka.shipment-events-topic=shipment.events.consumer-it.v1"
})
class ShipmentEventConsumerIT {
    private static final String TOPIC = "shipment.events.consumer-it.v1";

    @Container static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");
    @Container static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

    @DynamicPropertySource
    static void dependencies(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> "shipment-consumer-it-group");
    }

    @Autowired OrderRepository orders;
    @Autowired JdbcTemplate jdbc;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ObjectMapper json;
    @Autowired TransactionTemplate tx;
    @Autowired ShipmentEventConsumer consumer;
    @Autowired DeliveryConfirmationService confirmations;

    @Test
    void deliveredDuplicatesAndLateEventsThroughKafkaAreIdempotentAndNeverRegress() throws Exception {
        OrderSnapshot order = saveOrder(OrderStatus.PROCESSING, true);
        UUID orderId = order.id();
        UUID shipmentId = UuidV7.generate();
        String shp = ShipmentIdCodec.format(shipmentId);
        Instant firstDeliveredAt = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);

        assertEquals("ORDER_NOT_FOUND", assertThrows(OrderRequestException.class,
                () -> confirmations.confirmByBuyer(orderId, UUID.randomUUID())).code());
        assertEquals("ORDER_DELIVERY_NOT_READY", assertThrows(OrderRequestException.class,
                () -> confirmations.confirmByBuyer(orderId, order.buyerUserId())).code());

        // Out-of-order: shipment.delivered arrives BEFORE shipment.created while Order is still PROCESSING.
        UUID firstEventId = UUID.randomUUID();
        String deliveredEvent = eventJson(firstEventId, "shipment.delivered", order, shp,
                "DELIVERED", "MOCK", "TRACK-DEL-1", firstDeliveredAt, null);
        publish(orderId, deliveredEvent);

        await(() -> isProcessed(firstEventId));
        assertEquals(OrderStatus.SHIPPED, orders.findById(orderId).orElseThrow().status());
        assertEquals(1, countOutbox(orderId, "order.shipped"));
        assertEquals(0, countOutbox(orderId, "order.delivered"));
        assertEquals("DELIVERED", shipmentStatus(orderId));
        assertEquals("COMPLETED", intentStatus(orderId));
        assertEquals(firstDeliveredAt, shipmentDeliveredAt(orderId));
        assertNull(deliveredAt(orderId));

        // Duplicate delivery with SAME event_id.
        publish(orderId, deliveredEvent);
        // Duplicate delivery with DIFFERENT event_id and later timestamp.
        UUID dupDifferentId = UUID.randomUUID();
        publish(orderId, eventJson(dupDifferentId, "shipment.delivered", order, shp,
                "DELIVERED", "MOCK", "TRACK-DEL-1", Instant.parse("2026-12-21T12:00:00Z"), null));
        // Late shipment.created, shipment.status_changed(IN_TRANSIT), and shipment.failed after DELIVERED.
        UUID lateCreated = UUID.randomUUID();
        UUID lateInTransit = UUID.randomUUID();
        UUID lateFailed = UUID.randomUUID();
        publish(orderId, eventJson(lateCreated, "shipment.created", order, shp,
                "CREATED", "MOCK", "TRACK-DEL-1", Instant.parse("2026-12-19T08:00:00Z"), null));
        publish(orderId, eventJson(lateInTransit, "shipment.status_changed", order, shp,
                "IN_TRANSIT", "MOCK", "TRACK-DEL-1", Instant.parse("2026-12-19T12:00:00Z"), null));
        publish(orderId, eventJson(lateFailed, "shipment.failed", order, shp,
                "FAILED", "MOCK", "TRACK-DEL-1", Instant.parse("2026-12-22T09:00:00Z"), "Late failure"));

        await(() -> isProcessed(dupDifferentId) && isProcessed(lateCreated)
                && isProcessed(lateInTransit) && isProcessed(lateFailed));

        assertEquals(OrderStatus.SHIPPED, orders.findById(orderId).orElseThrow().status());
        assertEquals("DELIVERED", shipmentStatus(orderId));
        assertEquals(firstDeliveredAt, shipmentDeliveredAt(orderId));
        assertEquals(1, countOutbox(orderId, "order.shipped"));
        assertEquals(0, countOutbox(orderId, "order.delivered"));
        assertEquals(0, orders.findHistory(orderId).stream()
                .filter(h -> h.type() == OrderHistory.Type.DELIVERY_FAILED).count());
        assertFalse(confirmations.confirmAfterDeadline(orderId, firstDeliveredAt.minusSeconds(1)));
        confirmations.confirmByBuyer(orderId, order.buyerUserId());
        confirmations.confirmByBuyer(orderId, order.buyerUserId());
        assertEquals(OrderStatus.DELIVERED, orders.findById(orderId).orElseThrow().status());
        assertEquals(1, countOutbox(orderId, "order.delivered"));
        assertEquals(1, orders.findHistory(orderId).stream()
                .filter(h -> h.type() == OrderHistory.Type.STATUS_CHANGED && h.toStatus() == OrderStatus.DELIVERED).count());
        assertEquals(OrderHistory.Source.BUYER, orders.findHistory(orderId).getLast().source());
    }

    @Test
    void shipmentFailedRecordsDeliveryFailedWithoutChangingOrderStatusAndRedeliveryProgresses() throws Exception {
        OrderSnapshot order = saveOrder(OrderStatus.SHIPPED, true);
        UUID orderId = order.id();
        UUID shipmentId = UuidV7.generate();
        String shp = ShipmentIdCodec.format(shipmentId);
        jdbc.update("UPDATE orders SET shipment_id=?,shipment_status='IN_TRANSIT',carrier='MOCK',tracking_code='TRACK-FAIL-1' WHERE id=?",
                UuidBinary.encode(shipmentId), UuidBinary.encode(orderId));

        UUID failedEventId = UUID.randomUUID();
        Instant failedAt = Instant.parse("2026-12-20T09:30:00Z");
        String failedJson = eventJson(failedEventId, "shipment.failed", order, shp,
                "FAILED", "MOCK", "TRACK-FAIL-1", failedAt, "Buyer unreachable");
        publish(orderId, failedJson);
        publish(orderId, failedJson); // duplicate same event_id

        await(() -> isProcessed(failedEventId));
        assertEquals(OrderStatus.SHIPPED, orders.findById(orderId).orElseThrow().status());
        assertEquals("FAILED", shipmentStatus(orderId));
        assertNull(deliveredAt(orderId));
        assertEquals(0, countOutbox(orderId, "order.cancelled"));
        assertEquals(0, countOutbox(orderId, "order.delivered"));

        var failures = orders.findHistory(orderId).stream()
                .filter(h -> h.type() == OrderHistory.Type.DELIVERY_FAILED).toList();
        assertEquals(1, failures.size());
        assertEquals(OrderStatus.SHIPPED, failures.getFirst().fromStatus());
        assertNull(failures.getFirst().toStatus());
        assertEquals(OrderHistory.Source.SHIPMENT, failures.getFirst().source());
        assertEquals(failedAt, failures.getFirst().occurredAt());
        var detail = json.readTree(failures.getFirst().detail());
        assertEquals(shp, detail.path("shipment_id").asText());
        assertEquals("Buyer unreachable", detail.path("reason").asText());

        // Carrier redelivery FAILED -> IN_TRANSIT is allowed; late CREATED/PICKED_UP must not regress IN_TRANSIT.
        UUID redeliveryId = UUID.randomUUID();
        UUID lateCreatedId = UUID.randomUUID();
        UUID latePickedUpId = UUID.randomUUID();
        publish(orderId, eventJson(redeliveryId, "shipment.status_changed", order, shp,
                "IN_TRANSIT", "MOCK", "TRACK-FAIL-1", Instant.parse("2026-12-21T08:00:00Z"), null));
        publish(orderId, eventJson(lateCreatedId, "shipment.created", order, shp,
                "CREATED", "MOCK", "TRACK-FAIL-1", Instant.parse("2026-12-19T07:00:00Z"), null));
        publish(orderId, eventJson(latePickedUpId, "shipment.status_changed", order, shp,
                "PICKED_UP", "MOCK", "TRACK-FAIL-1", Instant.parse("2026-12-19T08:00:00Z"), null));

        await(() -> isProcessed(redeliveryId) && isProcessed(lateCreatedId) && isProcessed(latePickedUpId));
        assertEquals(OrderStatus.SHIPPED, orders.findById(orderId).orElseThrow().status());
        assertEquals("IN_TRANSIT", shipmentStatus(orderId));
    }

    @Test
    void cancelledOrderIgnoresShipmentDeliveredEventThroughKafka() throws Exception {
        OrderSnapshot order = saveOrder(OrderStatus.CANCELLED, true);
        UUID eventId = UUID.randomUUID();
        publish(order.id(), eventJson(eventId, "shipment.delivered", order,
                ShipmentIdCodec.format(UuidV7.generate()), "DELIVERED", "MOCK", "TRACK-CANCEL",
                Instant.parse("2026-12-20T10:00:00Z"), null));

        await(() -> isProcessed(eventId));
        assertEquals(OrderStatus.CANCELLED, orders.findById(order.id()).orElseThrow().status());
        assertNull(shipmentStatus(order.id()));
        assertNull(deliveredAt(order.id()));
        assertEquals(0, countOutbox(order.id(), "order.delivered"));
        assertEquals(0, countOutbox(order.id(), "order.shipped"));
    }

    @Test
    void rejectsShopMismatchShipmentConflictAndMissingCreateIntentWithoutRecordingProcessedEvent() {
        OrderSnapshot withIntent = saveOrder(OrderStatus.PROCESSING, true);
        UUID wrongShopEventId = UUID.randomUUID();
        String wrongShop = eventJson(wrongShopEventId, "shipment.created", withIntent,
                ShipmentIdCodec.format(UuidV7.generate()), "CREATED", "MOCK", "TRK-1",
                Instant.parse("2026-12-20T10:00:00Z"), null)
                .replace(withIntent.shopId().toString(), UuidV7.generate().toString());
        assertThrows(IllegalStateException.class, () -> consumer.receive(record(withIntent.id(), wrongShop)));
        assertFalse(isProcessed(wrongShopEventId));

        UUID expectedShipment = UuidV7.generate();
        jdbc.update("UPDATE orders SET status='SHIPPED',shipment_id=? WHERE id=?",
                UuidBinary.encode(expectedShipment), UuidBinary.encode(withIntent.id()));
        UUID conflictEventId = UUID.randomUUID();
        String conflict = eventJson(conflictEventId, "shipment.delivered", withIntent,
                ShipmentIdCodec.format(UuidV7.generate()), "DELIVERED", "MOCK", "TRK-1",
                Instant.parse("2026-12-20T10:00:00Z"), null);
        assertThrows(IllegalStateException.class, () -> consumer.receive(record(withIntent.id(), conflict)));
        assertFalse(isProcessed(conflictEventId));
        assertEquals(OrderStatus.SHIPPED, orders.findById(withIntent.id()).orElseThrow().status());

        OrderSnapshot withoutIntent = saveOrder(OrderStatus.PROCESSING, false);
        UUID missingIntentEventId = UUID.randomUUID();
        String missingIntent = eventJson(missingIntentEventId, "shipment.created", withoutIntent,
                ShipmentIdCodec.format(UuidV7.generate()), "CREATED", "MOCK", "TRK-2",
                Instant.parse("2026-12-20T10:00:00Z"), null);
        assertThrows(IllegalStateException.class, () -> consumer.receive(record(withoutIntent.id(), missingIntent)));
        assertFalse(isProcessed(missingIntentEventId));
        assertEquals(OrderStatus.PROCESSING, orders.findById(withoutIntent.id()).orElseThrow().status());
    }

    @Test
    void concurrentReconcileAndDeliveredEventSerializeCleanlyWithoutRetryFailure() throws Exception {
        OrderSnapshot order = saveOrder(OrderStatus.PROCESSING, true);
        UUID orderId = order.id();
        UUID shipmentId = UuidV7.generate();
        String shp = ShipmentIdCodec.format(shipmentId);
        String key = "ship-race-" + orderId;
        jdbc.update("UPDATE shipment_create_intents SET idempotency_key=? WHERE order_id=?",
                key, UuidBinary.encode(orderId));

        ShippingClient shipping = mock(ShippingClient.class);
        when(shipping.create(anyString(), anyString())).thenReturn(new ShippingClient.Result(201,
                json.readTree("{\"shipment_id\":\"" + shp + "\",\"order_id\":\"" + orderId
                        + "\",\"carrier\":\"MOCK\",\"tracking_code\":\"TRACK-RACE\",\"status\":\"CREATED\"}"), ""));
        FulfillmentService fulfillment = new FulfillmentService(orders, jdbc, shipping, tx, json);

        UUID eventId = UUID.randomUUID();
        Instant at = Instant.parse("2026-12-20T15:00:00Z");
        String deliveredJson = eventJson(eventId, "shipment.delivered", order, shp,
                "DELIVERED", "MOCK", "TRACK-RACE", at, null);

        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var shipFuture = executor.submit(() -> {
                start.await();
                return fulfillment.reconcile(orderId, key, "{}");
            });
            var consumeFuture = executor.submit(() -> {
                start.await();
                consumer.receive(record(orderId, deliveredJson));
                return null;
            });
            start.countDown();
            assertEquals(200, shipFuture.get(15, TimeUnit.SECONDS).httpStatus());
            consumeFuture.get(15, TimeUnit.SECONDS);
        }

        assertTrue(isProcessed(eventId));
        assertEquals(OrderStatus.SHIPPED, orders.findById(orderId).orElseThrow().status());
        assertEquals("DELIVERED", shipmentStatus(orderId));
        assertEquals(at, shipmentDeliveredAt(orderId));
        assertEquals("COMPLETED", intentStatus(orderId));
        assertEquals(1, countOutbox(orderId, "order.shipped"));
        assertEquals(0, countOutbox(orderId, "order.delivered"));
        assertFalse(confirmations.confirmAfterDeadline(orderId, at.minusSeconds(1)));
        assertTrue(confirmations.confirmAfterDeadline(orderId, at));
        assertFalse(confirmations.confirmAfterDeadline(orderId, at.plusSeconds(7 * 86400)));
        assertEquals(OrderStatus.DELIVERED, orders.findById(orderId).orElseThrow().status());
        assertEquals(1, countOutbox(orderId, "order.delivered"));
        assertEquals(OrderHistory.Source.SYSTEM, orders.findHistory(orderId).getLast().source());
    }

    private OrderSnapshot saveOrder(OrderStatus targetStatus, boolean createIntent) {
        UUID orderId = UuidV7.generate();
        UUID shopId = UuidV7.generate();
        Instant createdAt = Instant.parse("2026-12-19T00:00:00Z");
        var snapshot = new OrderSnapshot(orderId, "TC-" + orderId.toString().substring(0, 18), UuidV7.generate(),
                UuidV7.generate(), "buyer@example.test", shopId, "Shop Test", OrderStatus.PENDING_PAYMENT,
                new OrderAmounts(1000, 100, 0, 20, 10, 100, 50, 910, 0),
                "VNPAY", PaymentStatus.SUCCESS, "{\"recipient_name\":\"Buyer\",\"phone\":\"0123456789\"}", 0, createdAt);
        var item = new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                "Product", null, null, 1000, 1, 1000, 500, 50, 100);
        var voucher = new OrderVoucher(UuidV7.generate(), orderId, UuidV7.generate(),
                OrderVoucher.Scope.SHOP, "SAVE", 100);
        var free = new OrderVoucher(UuidV7.generate(), orderId, UuidV7.generate(),
                OrderVoucher.Scope.FREESHIP, "FREE", 10);
        var graph = new OrderAggregate(snapshot, List.of(item), List.of(voucher, free),
                new Invoice(UuidV7.generate(), orderId, null, Invoice.Status.PENDING, 910, "{}", null, null));
        orders.saveGraph(graph,
                new OrderHistory(UuidV7.generate(), orderId, OrderHistory.Type.STATUS_CHANGED, null,
                        OrderStatus.PENDING_PAYMENT, OrderHistory.Source.ORDER, null, createdAt),
                new OutboxEvent(UuidV7.generate(), "ORDER", orderId, "order.created", 1, "{}", createdAt),
                null);
        jdbc.update("UPDATE orders SET status=? WHERE id=?", targetStatus.name(), UuidBinary.encode(orderId));
        if (createIntent) {
            jdbc.update("INSERT INTO shipment_create_intents (order_id,idempotency_key,request_hash,status,carrier,order_version,request_snapshot,created_at,updated_at) "
                            + "VALUES (?,?,?,'PENDING_RECONCILIATION','MOCK',0,'{}',NOW(6),NOW(6))",
                    UuidBinary.encode(orderId), "ship-" + orderId, "0".repeat(64));
        }
        return orders.findById(orderId).orElseThrow();
    }

    private String eventJson(UUID eventId, String eventType, OrderSnapshot order, String shipmentId,
                             String status, String carrier, String tracking, Instant at, String reason) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("shipment_id", shipmentId);
        payload.put("order_id", order.id().toString());
        payload.put("shop_id", order.shopId().toString());
        payload.put("carrier", carrier);
        payload.put("tracking_code", tracking);
        payload.put("status", status);
        payload.put("new_status", status);
        payload.put("occurred_at", at.toString());
        if ("shipment.delivered".equals(eventType)) payload.put("delivered_at", at.toString());
        if (reason != null) payload.put("reason", reason);
        return json.writeValueAsString(Map.of(
                "event_id", eventId.toString(),
                "schema_version", 1,
                "event_type", eventType,
                "occurred_at", at.toString(),
                "aggregate_type", "SHIPMENT",
                "aggregate_id", shipmentId,
                "payload", payload));
    }

    private void publish(UUID key, String body) throws Exception {
        kafka.send(new ProducerRecord<>(TOPIC, key.toString(), body)).get(10, TimeUnit.SECONDS);
    }

    private static ConsumerRecord<String, String> record(UUID key, String body) {
        return new ConsumerRecord<>(TOPIC, 0, 0, key.toString(), body);
    }

    private boolean isProcessed(UUID eventId) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM processed_events WHERE event_id=?",
                Integer.class, UuidBinary.encode(eventId));
        return count != null && count == 1;
    }

    private int countOutbox(UUID orderId, String eventType) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND event_type=?",
                Integer.class, UuidBinary.encode(orderId), eventType);
        return count == null ? 0 : count;
    }

    private String shipmentStatus(UUID orderId) {
        return jdbc.queryForObject("SELECT shipment_status FROM orders WHERE id=?",
                String.class, UuidBinary.encode(orderId));
    }

    private String intentStatus(UUID orderId) {
        return jdbc.queryForObject("SELECT status FROM shipment_create_intents WHERE order_id=?",
                String.class, UuidBinary.encode(orderId));
    }

    private Instant deliveredAt(UUID orderId) {
        Timestamp ts = jdbc.queryForObject("SELECT delivered_at FROM orders WHERE id=?",
                Timestamp.class, UuidBinary.encode(orderId));
        return ts == null ? null : ts.toInstant();
    }

    private Instant shipmentDeliveredAt(UUID orderId) {
        Timestamp ts = jdbc.queryForObject("SELECT shipment_delivered_at FROM orders WHERE id=?",
                Timestamp.class, UuidBinary.encode(orderId));
        return ts == null ? null : ts.toInstant();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(100);
        }
        fail("Condition was not met within 20 seconds");
    }
}
