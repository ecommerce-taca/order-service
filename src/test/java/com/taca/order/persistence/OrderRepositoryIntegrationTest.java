package com.taca.order.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.taca.order.domain.*;
import com.taca.order.internal.InternalOrderController;
import com.taca.order.internal.InternalOrderService;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.integration.PaymentEventConsumer;
import com.taca.order.integration.InventoryEventConsumer;
import com.taca.order.integration.OrderIntegrationClient;
import com.taca.order.integration.OrderCompensation;
import com.taca.order.integration.Phase3Worker;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DataAccessException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.ObjectMapper;
import java.util.Map;

@Testcontainers
@AutoConfigureMockMvc
@SpringBootTest(properties = {"server.port=0", "spring.config.import=", "order.security.internal-token=test-token"})
class OrderRepositoryIntegrationTest {
    @Container static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");
    private static final String DEFAULT_MINIO_IMAGE = "public.ecr.aws/y9w4h2u9/minio:RELEASE.2025-09-07T16-13-09Z";

    private static String minioImage() {
        String configured = System.getenv("MINIO_IMAGE");
        return configured == null || configured.isBlank() ? DEFAULT_MINIO_IMAGE : configured.trim();
    }

    @Container static final org.testcontainers.containers.GenericContainer<?> MINIO =
            new org.testcontainers.containers.GenericContainer<>(minioImage())
                    .withExposedPorts(9000).withEnv("MINIO_ROOT_USER", "order_minio")
                    .withEnv("MINIO_ROOT_PASSWORD", "order_minio_local_dev")
                    .withCommand("server", "/data")
                    .waitingFor(org.testcontainers.containers.wait.strategy.Wait.forHttp("/minio/health/ready").forPort(9000));

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    @Autowired OrderRepository repository;
    @Autowired JdbcTemplate jdbc;
    @Autowired InternalOrderService internalService;
    @Autowired InternalOrderController internalController;
    @Autowired ObjectMapper json;
    @Autowired MockMvc mockMvc;
    @Autowired PaymentEventConsumer paymentEvents;
    @Autowired InventoryEventConsumer inventoryEvents;
    @Autowired TransactionTemplate transactionTemplate;
    @Autowired OrderCompensation compensation;
    @Autowired com.taca.order.cancel.OrderCancellationService cancellationService;
    @Autowired com.taca.order.fulfillment.BulkAcceptService bulkAcceptService;
    @Autowired com.taca.order.fulfillment.DeliveryConfirmationService deliveryConfirmations;

    @Test void buyerConfirmationRequiresCarrierDeliveryAndIsIdempotent() throws Exception {
        var graph = graph(); UUID id = graph.order().id();
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        jdbc.update("UPDATE orders SET status='SHIPPED' WHERE id=?", UuidBinary.encode(id));
        String path = "/orders/" + id + "/confirm-delivery";
        mockMvc.perform(post(path)).andExpect(status().isUnauthorized());
        mockMvc.perform(post(path).header("X-User-ID", UUID.randomUUID()))
                .andExpect(status().isNotFound());
        mockMvc.perform(post(path).header("X-User-ID", graph.order().buyerUserId()))
                .andExpect(status().isConflict());
        jdbc.update("UPDATE orders SET shipment_status='DELIVERED',shipment_delivered_at=NOW(6) WHERE id=?",
                UuidBinary.encode(id));
        mockMvc.perform(post(path).header("X-User-ID", graph.order().buyerUserId()))
                .andExpect(status().isOk());
        mockMvc.perform(post(path).header("X-User-ID", graph.order().buyerUserId()))
                .andExpect(status().isOk());
        assertEquals(OrderStatus.DELIVERED, repository.findById(id).orElseThrow().status());
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND event_type='order.delivered'",
                Integer.class, UuidBinary.encode(id)));
    }

    @Test void codCaptureAcceptsCarrierDeliveryBeforeBuyerConfirmation() {
        UUID group = UuidV7.generate(), orderId = UuidV7.generate(), paymentId = UUID.randomUUID();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(orderId, "COD")), "COD"));
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(paymentId), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=?,status='SHIPPED' WHERE id=?",
                UuidBinary.encode(paymentId), UuidBinary.encode(orderId));
        long total = repository.findById(orderId).orElseThrow().amounts().grandTotal();
        var record = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 0, paymentId.toString(), json.writeValueAsString(Map.of(
                "paymentId", Map.of("value", paymentId.toString()),
                "orderId", Map.of("value", orderId.toString()),
                "capturedAmount", Map.of("amount", total, "currency", "VND"),
                "occurredAt", "2026-12-20T10:00:00Z")));
        record.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        record.headers().add("event_type", "payment.cod_order_captured".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThrows(IllegalStateException.class, () -> paymentEvents.receive(record));
        jdbc.update("UPDATE orders SET shipment_status='DELIVERED',shipment_delivered_at=NOW(6) WHERE id=?",
                UuidBinary.encode(orderId));
        paymentEvents.receive(record);
        assertEquals(OrderStatus.SHIPPED, repository.findById(orderId).orElseThrow().status());
        assertEquals(PaymentStatus.SUCCESS, repository.findById(orderId).orElseThrow().paymentStatus());
    }

    @Test void concurrentOutboxPublishersClaimAnEventOnce() throws Exception {
        var graph = graph(); UUID id = graph.order().id();
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        var sends = new java.util.concurrent.atomic.AtomicInteger();
        var producer = org.mockito.Mockito.mock(org.springframework.kafka.core.KafkaTemplate.class);
        org.mockito.Mockito.when(producer.send(org.mockito.ArgumentMatchers.any(org.apache.kafka.clients.producer.ProducerRecord.class)))
                .thenAnswer(invocation -> {
                    org.apache.kafka.clients.producer.ProducerRecord<?, ?> record = invocation.getArgument(0);
                    if (id.toString().equals(record.key())) sends.incrementAndGet();
                    return java.util.concurrent.CompletableFuture.completedFuture(null);
                });
        var first = new com.taca.order.integration.OrderOutboxPublisher(jdbc, producer, json, "order.events.v1", "invoice.events.v1");
        var second = new com.taca.order.integration.OrderOutboxPublisher(jdbc, producer, json, "order.events.v1", "invoice.events.v1");
        try (var executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var start = new java.util.concurrent.CountDownLatch(1);
            var a = executor.submit(() -> { start.await(); first.publish(); return null; });
            var b = executor.submit(() -> { start.await(); second.publish(); return null; });
            start.countDown(); a.get(); b.get();
        }
        assertEquals(1, sends.get());
    }

    @Test void outboxFailureGoesToDlqAndOperatorCanReplay() {
        var graph = graph(); UUID id = graph.order().id();
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        var producer = org.mockito.Mockito.mock(org.springframework.kafka.core.KafkaTemplate.class);
        org.mockito.Mockito.when(producer.send(org.mockito.ArgumentMatchers.any(org.apache.kafka.clients.producer.ProducerRecord.class)))
                .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException("kafka down")));
        var publisher = new com.taca.order.integration.OrderOutboxPublisher(jdbc, producer, json,
                "order.events.v1", "invoice.events.v1");
        for (int i = 0; i < 10; i++) {
            publisher.publish();
            jdbc.update("UPDATE outbox_events SET next_attempt_at=NULL WHERE aggregate_id=?", UuidBinary.encode(id));
        }
        assertEquals(10, jdbc.queryForObject("SELECT attempt_count FROM outbox_events WHERE aggregate_id=?",
                Integer.class, UuidBinary.encode(id)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND dlq_at IS NOT NULL",
                Integer.class, UuidBinary.encode(id)));
        UUID eventId = jdbc.queryForObject("SELECT event_id FROM outbox_events WHERE aggregate_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(id));
        var ops = new com.taca.order.integration.OutboxOperationsController(jdbc, "test-token");
        assertThrows(OrderRequestException.class, () -> ops.replay(eventId, "wrong"));
        assertEquals("RETRY_PENDING", ops.replay(eventId, "test-token").get("status"));
        assertEquals(0, jdbc.queryForObject("SELECT attempt_count FROM outbox_events WHERE event_id=?",
                Integer.class, UuidBinary.encode(eventId)));
    }

    @Test void invoiceIssuesOnceAfterPaymentAndDownloadRequiresOwner() throws Exception {
        var graph = graph(); UUID id = graph.order().id();
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        var invoices = new com.taca.order.invoice.InvoiceService(jdbc, transactionTemplate, json,
                "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000),
                "order_minio", "order_minio_local_dev", "order-invoices-test", "http://localhost:8080");
        invoices.issue(id);
        assertEquals("PENDING", jdbc.queryForObject("SELECT status FROM invoices WHERE order_id=?", String.class, UuidBinary.encode(id)));
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE id=?", UuidBinary.encode(id));
        invoices.issue(id); invoices.issue(id);
        assertEquals("ISSUED", jdbc.queryForObject("SELECT status FROM invoices WHERE order_id=?", String.class, UuidBinary.encode(id)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE event_type='invoice.issued' AND aggregate_id="
                + "(SELECT id FROM invoices WHERE order_id=?)", Integer.class, UuidBinary.encode(id)));
        assertTrue(new String(invoices.download(id, graph.order().buyerUserId()), java.nio.charset.StandardCharsets.US_ASCII).startsWith("%PDF-"));
        assertThrows(OrderRequestException.class, () -> invoices.download(id, UUID.randomUUID()));
        var controller = new com.taca.order.invoice.InvoiceDownloadController(invoices);
        assertEquals(org.springframework.http.MediaType.APPLICATION_PDF,
                controller.download(id, graph.order().buyerUserId().toString()).getHeaders().getContentType());
        assertThrows(OrderRequestException.class, () -> controller.download(id, UUID.randomUUID().toString()));
    }

    @Test void acceptBulkReplaysAndKeepsPerOrderResults() {
        var first = graph(); var second = graph();
        repository.saveGraph(first, history(first, UuidV7.generate()), event(first, UuidV7.generate(), "{}"), null);
        repository.saveGraph(second, history(second, UuidV7.generate()), event(second, UuidV7.generate(), "{}"), null);
        jdbc.update("UPDATE orders SET status='CONFIRMED' WHERE id=?", UuidBinary.encode(first.order().id()));
        UUID actor = UUID.randomUUID(), missing = UUID.randomUUID();
        List<UUID> ids = List.of(first.order().id(), second.order().id(), missing);
        String result = bulkAcceptService.accept(actor, List.of(first.order().shopId()), "bulk-" + first.order().id(), ids);
        assertEquals("PROCESSING", repository.findById(first.order().id()).orElseThrow().status().name());
        assertEquals("PENDING_PAYMENT", repository.findById(second.order().id()).orElseThrow().status().name());
        assertEquals(1, json.readTree(result).path("meta").path("succeeded_count").asInt());
        assertEquals(2, json.readTree(result).path("meta").path("failed_count").asInt());
        assertEquals(result, bulkAcceptService.accept(actor, List.of(first.order().shopId()), "bulk-" + first.order().id(), ids));
        assertThrows(OrderRequestException.class, () -> bulkAcceptService.accept(actor,
                List.of(first.order().shopId()), "bulk-" + first.order().id(), List.of(first.order().id())));
    }

    @Test void ship202KeepsProcessingThenReplayConfirmsAndDeliveryUsesEvent() {
        var graph = graph(); UUID id = graph.order().id(), shipment = UUID.randomUUID();
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        jdbc.update("UPDATE orders SET status='CONFIRMED' WHERE id=?", UuidBinary.encode(id));
        var shipping = org.mockito.Mockito.mock(com.taca.order.fulfillment.ShippingClient.class);
        org.mockito.Mockito.when(shipping.pickup(graph.order().shopId())).thenReturn(json.readTree("{}"));
        org.mockito.Mockito.when(shipping.fromAddress(org.mockito.ArgumentMatchers.any())).thenReturn(Map.of("contact_name", "Shop"));
        org.mockito.Mockito.when(shipping.toAddress(org.mockito.ArgumentMatchers.any())).thenReturn(Map.of("contact_name", "Buyer"));
        org.mockito.Mockito.when(shipping.create(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(new com.taca.order.fulfillment.ShippingClient.Result(202,
                        json.readTree("{\"status\":\"PENDING_RECONCILIATION\"}"), ""))
                .thenReturn(new com.taca.order.fulfillment.ShippingClient.Result(201,
                        json.readTree("{\"shipment_id\":\"shp-" + shipment + "\",\"order_id\":\"" + id
                                + "\",\"carrier\":\"MOCK\",\"tracking_code\":\"TRACK123\",\"status\":\"CREATED\"}"), ""));
        var fulfillment = new com.taca.order.fulfillment.FulfillmentService(repository, jdbc, shipping, transactionTemplate, json);
        fulfillment.accept(id, List.of(graph.order().shopId()), 0);
        assertEquals(202, fulfillment.ship(id, List.of(graph.order().shopId()), 1, "MOCK", "ship-" + id).httpStatus());
        assertEquals(OrderStatus.PROCESSING, repository.findById(id).orElseThrow().status());
        var confirmed = fulfillment.ship(id, List.of(graph.order().shopId()), 1, "MOCK", "ship-" + id);
        assertEquals(200, confirmed.httpStatus());
        assertEquals("shp-" + shipment, ((Map<?, ?>) confirmed.data().get("shipment")).get("shipment_id"));
        assertEquals(OrderStatus.SHIPPED, repository.findById(id).orElseThrow().status());
        org.mockito.Mockito.verify(shipping, org.mockito.Mockito.times(2)).create(
                org.mockito.ArgumentMatchers.eq("ship-" + id), org.mockito.ArgumentMatchers.anyString());
        var event = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>("shipment.events.v1", 0, 0,
                id.toString(), json.writeValueAsString(Map.of("event_id", UUID.randomUUID().toString(),
                        "event_type", "shipment.delivered", "payload", Map.of("order_id", id.toString(),
                                "shipment_id", "shp-" + shipment, "carrier", "MOCK", "tracking_code", "TRACK123",
                                "status", "DELIVERED", "delivered_at", "2026-12-15T00:00:00Z"))));
        var shipmentEvents = new com.taca.order.fulfillment.ShipmentEventConsumer(jdbc, repository, json);
        transactionTemplate.executeWithoutResult(s -> shipmentEvents.receive(event));
        transactionTemplate.executeWithoutResult(s -> shipmentEvents.receive(event));
        assertEquals(OrderStatus.SHIPPED, repository.findById(id).orElseThrow().status());
        deliveryConfirmations.confirmByBuyer(id, graph.order().buyerUserId());
        assertEquals(OrderStatus.DELIVERED, repository.findById(id).orElseThrow().status());
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND event_type='order.delivered'",
                Integer.class, UuidBinary.encode(id)));
    }

    @Test void failedCommitRetriesSameKeyAndConfirmsAfterDependencyRecovers() {
        UUID group = UuidV7.generate(), order = UuidV7.generate();
        internalController.create("test-token", group.toString(), request(group, List.of(child(order, "COD")), "COD"));
        jdbc.update("UPDATE payment_create_intents SET status='FAILED' WHERE checkout_group_id=?", UuidBinary.encode(group));
        UUID reservation = jdbc.query("SELECT reservation_id FROM inventory_commit_intents WHERE order_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(order)).getFirst();
        OrderIntegrationClient client = org.mockito.Mockito.mock(OrderIntegrationClient.class);
        var worker = new Phase3Worker(jdbc, transactionTemplate, repository, client, json, compensation);
        org.mockito.Mockito.when(client.commit(reservation, order, "commit-" + order))
                .thenThrow(new IllegalStateException("response lost"))
                .thenReturn(json.readTree(json.writeValueAsString(Map.of("status", "COMMITTED",
                        "reservation_id", reservation.toString(), "order_id", order.toString()))));

        worker.process();
        assertEquals(OrderStatus.PENDING_INVENTORY, repository.findById(order).orElseThrow().status());
        assertEquals(1, jdbc.queryForObject("SELECT attempt_count FROM inventory_commit_intents WHERE order_id=?",
                Integer.class, UuidBinary.encode(order)));
        jdbc.update("UPDATE inventory_commit_intents SET next_attempt_at=DATE_SUB(NOW(6),INTERVAL 1 SECOND) WHERE order_id=?",
                UuidBinary.encode(order));
        worker.process();
        assertEquals(OrderStatus.CONFIRMED, repository.findById(order).orElseThrow().status());
        org.mockito.Mockito.verify(client, org.mockito.Mockito.times(2))
                .commit(reservation, order, "commit-" + order);
    }

    @Test void inventoryExpiryCancelsWholeCodGroupAndSchedulesRelease() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(first, "COD"), child(second, "COD")), "COD"));
        UUID payment = UUID.randomUUID();
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        UUID reservation = jdbc.query("SELECT reservation_id FROM inventory_commit_intents WHERE order_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(first)).getFirst();
        var record = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "inventory.events.v1", 0, 0, reservation.toString(),
                json.writeValueAsString(Map.of("reservation_id", reservation.toString(), "status", "EXPIRED")));
        record.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        record.headers().add("event_type", "inventory.reservation.expired".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        inventoryEvents.receive(record);
        inventoryEvents.receive(record);
        assertEquals(OrderStatus.CANCELLED, repository.findById(first).orElseThrow().status());
        assertEquals(OrderStatus.CANCELLED, repository.findById(second).orElseThrow().status());
        assertEquals(1, count("inventory_release_intents", "order_id", first));
        assertEquals(1, count("inventory_release_intents", "order_id", second));
        assertEquals(0, count("payment_refund_intents", "order_id", first));
        assertEquals(1, count("payment_cod_void_intents", "checkout_group_id", group));
        OrderIntegrationClient client = org.mockito.Mockito.mock(OrderIntegrationClient.class);
        org.mockito.Mockito.when(client.voidCod(payment, "cod-void-" + group))
                .thenReturn(json.readTree(json.writeValueAsString(Map.of("payment_id", payment.toString(),
                        "status", "FAILED"))));
        new Phase3Worker(jdbc, transactionTemplate, repository, client, json, compensation).process();
        assertEquals("VOIDED", jdbc.queryForObject("SELECT status FROM payment_cod_void_intents WHERE checkout_group_id=?",
                String.class, UuidBinary.encode(group)));
    }

    @Test void paymentCreatedAfterCodCancellationStillSchedulesVoid() {
        UUID group = UuidV7.generate(), order = UuidV7.generate(), payment = UUID.randomUUID();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(order, "COD")), "COD"));
        UUID reservation = jdbc.query("SELECT reservation_id FROM inventory_commit_intents WHERE order_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(order)).getFirst();
        var expired = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "inventory.events.v1", 0, 0, reservation.toString(),
                json.writeValueAsString(Map.of("reservation_id", reservation.toString(), "status", "EXPIRED")));
        expired.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        expired.headers().add("event_type", "inventory.reservation.expired".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        inventoryEvents.receive(expired);
        assertEquals(0, count("payment_cod_void_intents", "checkout_group_id", group));

        var created = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 0, payment.toString(), json.writeValueAsString(Map.of(
                "paymentId", Map.of("value", payment.toString()),
                "checkoutGroupId", Map.of("value", group.toString()),
                "orderIds", List.of(Map.of("value", order.toString())))));
        created.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        created.headers().add("event_type", "payment.created".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paymentEvents.receive(created);
        assertEquals(1, count("payment_cod_void_intents", "checkout_group_id", group));
        assertEquals(payment, jdbc.query("SELECT payment_id FROM payment_cod_void_intents WHERE checkout_group_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(group)).getFirst());
    }

    @Test void capturedVnpayGroupWithExpiredStockCreatesOneFullRefundIntent() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(first, "VNPAY"), child(second, "VNPAY")), "VNPAY"));
        UUID payment = UUID.randomUUID();
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        var paid = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 0, payment.toString(), json.writeValueAsString(Map.of(
                "paymentId", Map.of("value", payment.toString()),
                "capturedAmount", Map.of("amount", 1820, "currency", "VND"),
                "occurredAt", "2026-12-14T00:00:00Z")));
        paid.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paid.headers().add("event_type", "payment.succeeded".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paymentEvents.receive(paid);
        UUID reservation = jdbc.query("SELECT reservation_id FROM inventory_commit_intents WHERE order_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(first)).getFirst();
        var expired = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "inventory.events.v1", 0, 0, reservation.toString(),
                json.writeValueAsString(Map.of("reservation_id", reservation.toString(), "status", "EXPIRED")));
        expired.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        expired.headers().add("event_type", "inventory.reservation.expired".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        inventoryEvents.receive(expired);
        assertEquals(OrderStatus.CANCELLED, repository.findById(first).orElseThrow().status());
        assertEquals(OrderStatus.CANCELLED, repository.findById(second).orElseThrow().status());
        assertEquals(1820L, jdbc.queryForObject("SELECT amount FROM payment_refund_intents WHERE payment_id=?",
                Long.class, UuidBinary.encode(payment)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM payment_refund_intents WHERE payment_id=?",
                Integer.class, UuidBinary.encode(payment)));
    }

    @Test void lateCapturedPaymentAfterExpirySchedulesRefundWithoutReopeningOrder() {
        UUID group = UuidV7.generate(), order = UuidV7.generate(), payment = UUID.randomUUID();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(order, "VNPAY")), "VNPAY"));
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=? WHERE id=?", UuidBinary.encode(payment), UuidBinary.encode(order));
        var expired = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 0, payment.toString(),
                json.writeValueAsString(Map.of("paymentId", Map.of("value", payment.toString()))));
        expired.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        expired.headers().add("event_type", "payment.expired".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paymentEvents.receive(expired);
        assertEquals(OrderStatus.CANCELLED, repository.findById(order).orElseThrow().status());
        var paid = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 1, payment.toString(), json.writeValueAsString(Map.of(
                "paymentId", Map.of("value", payment.toString()),
                "capturedAmount", Map.of("amount", 910, "currency", "VND"),
                "occurredAt", "2026-12-14T00:00:00Z")));
        paid.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paid.headers().add("event_type", "payment.succeeded".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paymentEvents.receive(paid);
        assertEquals(OrderStatus.CANCELLED, repository.findById(order).orElseThrow().status());
        assertEquals(PaymentStatus.SUCCESS, repository.findById(order).orElseThrow().paymentStatus());
        assertEquals(910L, jdbc.queryForObject("SELECT amount FROM payment_refund_intents WHERE payment_id=?",
                Long.class, UuidBinary.encode(payment)));
    }

    @Test void outOfOrderRefundThenCaptureDoesNotRestorePendingPayment() {
        UUID group = UuidV7.generate(), order = UuidV7.generate(), payment = UUID.randomUUID();
        internalController.create("test-token", group.toString(), request(group,
                List.of(child(order, "VNPAY")), "VNPAY"));
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=? WHERE id=?", UuidBinary.encode(payment), UuidBinary.encode(order));
        var refunded = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 0, payment.toString(), json.writeValueAsString(Map.of(
                "paymentId", Map.of("value", payment.toString()), "newStatus", "REFUNDED")));
        refunded.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        refunded.headers().add("event_type", "payment.refunded".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paymentEvents.receive(refunded);
        var paid = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 1, payment.toString(), json.writeValueAsString(Map.of(
                "paymentId", Map.of("value", payment.toString()),
                "capturedAmount", Map.of("amount", 910, "currency", "VND"),
                "occurredAt", "2026-12-14T00:00:00Z")));
        paid.headers().add("event_id", UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paid.headers().add("event_type", "payment.succeeded".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paymentEvents.receive(paid);
        assertEquals(OrderStatus.CANCELLED, repository.findById(order).orElseThrow().status());
        assertEquals(PaymentStatus.REFUNDED, repository.findById(order).orElseThrow().paymentStatus());
        assertEquals(0, count("payment_refund_intents", "order_id", order));
    }

    @Test void inventoryCommitEventConfirmsCodOnce() {
        UUID group = UuidV7.generate(), order = UuidV7.generate(), event = UUID.randomUUID();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(order, "COD")), "COD"));
        UUID reservation = jdbc.query("SELECT reservation_id FROM inventory_commit_intents WHERE order_id=?",
                (rs, row) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(order)).getFirst();
        String value = json.writeValueAsString(Map.of("reservation_id", reservation.toString(),
                "order_id", order.toString(), "status", "COMMITTED"));
        var record = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "inventory.events.v1", 0, 0, reservation.toString(), value);
        record.headers().add("event_id", event.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        record.headers().add("event_type", "inventory.reservation.committed".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        inventoryEvents.receive(record);
        inventoryEvents.receive(record);

        assertEquals(OrderStatus.CONFIRMED, repository.findById(order).orElseThrow().status());
        assertEquals(1, count("processed_events", "event_id", event));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND event_type='order.confirmed'",
                Integer.class, UuidBinary.encode(order)));
        var confirmed = json.readTree(jdbc.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id=? AND event_type='order.confirmed'",
                String.class, UuidBinary.encode(order)));
        assertEquals(TEST_BUYER.toString(), confirmed.path("buyer").path("user_id").asText());
        assertEquals("Buyer", confirmed.path("display_name").asText());
        assertTrue(confirmed.path("order_code").asText().startsWith("TC-"));
    }

    @Test void paymentSuccessCreatesCommitIntentsAndPaidEventsOnce() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(first, "VNPAY"), child(second, "VNPAY")), "VNPAY"));
        UUID payment = UUID.randomUUID(), event = UUID.randomUUID();
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        String value = json.writeValueAsString(Map.of("paymentId", Map.of("value", payment.toString()),
                "capturedAmount", Map.of("amount", 1820, "currency", "VND"),
                "occurredAt", "2026-12-14T00:00:00Z"));
        var record = new org.apache.kafka.clients.consumer.ConsumerRecord<String, String>(
                "payment.events.v1", 0, 0, payment.toString(), value);
        record.headers().add("event_id", event.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        record.headers().add("event_type", "payment.succeeded".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        paymentEvents.receive(record);
        paymentEvents.receive(record);

        assertEquals(PaymentStatus.SUCCESS, repository.findById(first).orElseThrow().paymentStatus());
        assertEquals(OrderStatus.PENDING_PAYMENT, repository.findById(first).orElseThrow().status());
        assertEquals(1, count("inventory_commit_intents", "order_id", first));
        assertEquals(1, count("inventory_commit_intents", "order_id", second));
        assertEquals(1, count("processed_events", "event_id", event));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND event_type='order.paid'",
                Integer.class, UuidBinary.encode(first)));
    }

    @Test void httpCreateAndRecoverySupportTwoShopOrders() throws Exception {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        String body = request(group, List.of(child(first, "COD"), child(second, "COD")), "COD");
        mockMvc.perform(post("/internal/orders").contentType("application/json")
                .header("Idempotency-Key", group.toString()).content(body))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(post("/internal/orders").contentType("application/json")
                .header("X-Internal-Service-Token", "test-token").content(body))
                .andExpect(status().isBadRequest());
        mockMvc.perform(post("/internal/orders").contentType("application/json")
                .header("X-Internal-Service-Token", "test-token")
                .header("Idempotency-Key", group.toString()).content(body))
                .andExpect(status().isCreated());
        mockMvc.perform(get("/internal/orders").param("checkout_group_id", group.toString())
                .header("X-Internal-Service-Token", "test-token"))
                .andExpect(status().isOk());
        mockMvc.perform(post("/internal/orders").contentType("application/json")
                .header("X-Internal-Service-Token", "test-token")
                .header("Idempotency-Key", group.toString()).content(body.replace("Product", "Changed")))
                .andExpect(status().isConflict());
        assertEquals(2, count("orders", "checkout_group_id", group));
        assertEquals(1, count("inventory_commit_intents", "order_id", first));
        assertEquals(1, count("inventory_commit_intents", "order_id", second));
        assertEquals(1, count("payment_create_intents", "checkout_group_id", group));
        assertNotNull(jdbc.queryForObject("SELECT reservation_expires_at FROM orders WHERE id=?",
                java.sql.Timestamp.class, UuidBinary.encode(first)));
    }

    @Test void internalCreateReplaysExactResponseAndRejectsChangedBody() {
        UUID group = UuidV7.generate(), order = UuidV7.generate();
        String body = request(group, List.of(child(order, "VNPAY")), "VNPAY");
        String first = internalService.create(group.toString(), body);
        String replay = internalService.create(group.toString(), body);
        assertEquals(first, replay);
        assertEquals(1, count("orders", "checkout_group_id", group));
        assertEquals(1, count("outbox_events", "aggregate_id", order));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM idempotency_keys WHERE `key`=?", Integer.class, group.toString()));
        assertThrows(OrderRequestException.class, () -> internalService.create(group.toString(),
                body.replace("Product", "Changed product")));
        assertTrue(first.contains("RETRY_LATER"));
        assertEquals(1, internalService.findGroup(group).get("data") instanceof Map<?, ?> data
                ? ((List<?>) data.get("orders")).size() : -1);
    }

    @Test void internalCreateRollsBackAllChildrenAndKeyWhenSecondOrderInvalid() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        Map<String, Object> invalid = new java.util.LinkedHashMap<>(child(second, "COD"));
        invalid.put("amounts", Map.of("subtotal", 1000, "shop_discount", 100, "platform_discount", 0,
                "shipping_fee", 20, "freeship_discount", 10, "discount", 100, "tax", 50, "grand_total", 999));
        String body = request(group, List.of(child(first, "COD"), invalid), "COD");
        assertThrows(RuntimeException.class, () -> internalService.create(group.toString(), body));
        assertEquals(0, count("orders", "checkout_group_id", group));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM idempotency_keys WHERE `key`=?", Integer.class, group.toString()));
    }

    @Test void internalCreateCodPersistsPendingIntentAndTokenIsRequired() {
        UUID group = UuidV7.generate(), order = UuidV7.generate();
        String body = request(group, List.of(child(order, "COD")), "COD");
        assertThrows(OrderRequestException.class, () -> internalController.create("wrong", group.toString(), body));
        assertEquals(0, count("orders", "checkout_group_id", group));
        String response = internalController.create("test-token", group.toString(), body).getBody();
        assertTrue(response.contains("PENDING_INVENTORY"));
        assertEquals(OrderStatus.PENDING_INVENTORY, repository.findById(order).orElseThrow().status());
        assertEquals(1, count("inventory_commit_intents", "order_id", order));
        assertEquals(1, count("outbox_events", "aggregate_id", order));
        assertTrue(internalService.findGroup(UuidV7.generate()).get("data") instanceof Map<?, ?> data
                && ((List<?>) data.get("orders")).isEmpty());
    }

    @Test void checkoutAbortFencesLateCreatesAndPreservesCreatedOrders() {
        UUID aborted = UuidV7.generate();
        String late = request(aborted, List.of(child(UuidV7.generate(), "COD")), "COD");
        assertEquals("ABORTED", ((Map<?, ?>) internalService.abortCreation(aborted).get("data")).get("status"));
        assertThrows(OrderRequestException.class, () -> internalService.create(aborted.toString(), late));
        assertEquals(0, count("orders", "checkout_group_id", aborted));
        UUID created = UuidV7.generate();
        internalService.create(created.toString(), request(created, List.of(child(UuidV7.generate(), "COD")), "COD"));
        assertEquals("CREATED", ((Map<?, ?>) internalService.abortCreation(created).get("data")).get("status"));
        assertEquals(1, count("orders", "checkout_group_id", created));
    }

    @Test void checkoutAcceptsTwoLevelBuyerAddress() {
        UUID group = UuidV7.generate();
        String body = request(group, List.of(child(UuidV7.generate(), "COD")), "COD")
                .replace("\"district\":\"District\"", "\"district\":null");
        assertTrue(body.contains("\"district\":null"));
        internalService.create(group.toString(), body);
        assertEquals(1, count("orders", "checkout_group_id", group));
    }

    private static final UUID TEST_BUYER = UuidV7.generate();

    private String request(UUID group, List<Map<String, Object>> children, String method) {
        return json.writeValueAsString(Map.of("checkout_group_id", group.toString(),
                "buyer", Map.of("user_id", TEST_BUYER.toString(), "email", "buyer@example.test"),
                "payment_method", method, "reservation_expires_at", Instant.now().plusSeconds(900).toString(),
                "address_snapshot", Map.of("recipient_name", "Buyer", "phone", "0123456789", "line1", "Street",
                        "ward", "Ward", "district", "District", "province", "Province"), "orders", children));
    }

    private Map<String, Object> child(UUID order, String method) {
        UUID shop = UuidV7.generate();
        return Map.of("order_id", order.toString(), "reservation_id", UuidV7.generate().toString(),
                "shop", Map.of("shop_id", shop.toString(), "shop_name", "Shop"),
                "items", List.of(Map.of("order_item_id", UuidV7.generate().toString(), "product_id", UuidV7.generate().toString(),
                        "sku_id", UuidV7.generate().toString(), "title_snapshot", "Product", "unit_price", 1000,
                        "quantity", 1, "line_total", 1000, "tax_rate_bps", 500,
                        "tax_amount", 50, "discount_allocated", 100)),
                "amounts", Map.of("subtotal", 1000, "shop_discount", 100, "platform_discount", 0,
                        "shipping_fee", 20, "freeship_discount", 10, "discount", 100, "tax", 50, "grand_total", 910),
                "applied_vouchers", List.of(Map.of("voucher_id", UuidV7.generate().toString(), "scope", "SHOP",
                                "code", "SAVE", "discount_amount", 100),
                        Map.of("voucher_id", UuidV7.generate().toString(), "scope", "FREESHIP",
                                "code", "FREE", "discount_amount", 10)));
    }

    @Test void storesCompleteGraphAndHistoryAndOutbox() {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null);
        assertTrue(repository.findById(graph.order().id()).isPresent());
        assertEquals(1, count("order_items", "order_id", graph.order().id()));
        assertEquals(2, count("order_vouchers", "order_id", graph.order().id()));
        assertEquals(1, count("invoices", "order_id", graph.order().id()));
        assertEquals(1, repository.findHistory(graph.order().id()).size());
        assertEquals(1, count("outbox_events", "aggregate_id", graph.order().id()));
    }

    @Test void rollsBackEveryTableWhenOutboxInsertFails() {
        var graph = graph();
        assertThrows(DataIntegrityViolationException.class, () -> repository.saveGraph(graph,
                history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "invalid-json"), null));
        assertTrue(repository.findById(graph.order().id()).isEmpty());
        for (String table : List.of("order_items", "order_vouchers", "invoices", "order_status_history", "outbox_events"))
            assertEquals(0, count(table, table.equals("outbox_events") ? "aggregate_id" : "order_id", graph.order().id()));
    }

    @Test void enforcesUniqueForeignKeyAndMoneyChecks() {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null);
        assertThrows(DataAccessException.class, () -> jdbc.update(
                "UPDATE orders SET grand_total = -1 WHERE id = ?", UuidBinary.encode(graph.order().id())));
        assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(
                "INSERT INTO order_items (id,order_id,product_id,sku_id,shop_id,title_snapshot,unit_price,quantity,line_total,tax_rate_bps,tax_amount,discount_allocated,created_at) VALUES (?,?,?,?,?,?,1,1,1,0,0,0,NOW(6))",
                UuidBinary.encode(UUID.randomUUID()), UuidBinary.encode(UUID.randomUUID()),
                UuidBinary.encode(UUID.randomUUID()), UuidBinary.encode(UUID.randomUUID()),
                UuidBinary.encode(graph.order().shopId()), "orphan"));
        assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(
                "INSERT INTO order_vouchers (id,order_id,voucher_id,scope,code_snapshot,discount_amount,created_at,updated_at) VALUES (?,?,?,'SHOP','DUP',0,NOW(6),NOW(6))",
                UuidBinary.encode(UUID.randomUUID()), UuidBinary.encode(graph.order().id()), UuidBinary.encode(UUID.randomUUID())));
        assertThrows(DataIntegrityViolationException.class, () -> repository.saveGraph(graph,
                history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null));
    }

    @Test void versionConflictDoesNotAppendHistoryOrOutbox() {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null);
        Instant now = Instant.parse("2026-01-01T00:01:00Z");
        var history = new OrderHistory(UUID.randomUUID(), graph.order().id(), OrderHistory.Type.STATUS_CHANGED,
                OrderStatus.PENDING_PAYMENT, OrderStatus.CANCELLED, OrderHistory.Source.PAYMENT, null, now);
        var event = new OutboxEvent(UUID.randomUUID(), "ORDER", graph.order().id(), "order.cancelled", 1, "{}", now);
        repository.transition(graph.order().id(), 0, OrderStatus.PENDING_PAYMENT, OrderStatus.CANCELLED, now, history, event);
        assertThrows(IllegalStateException.class, () -> repository.transition(graph.order().id(), 0,
                OrderStatus.PENDING_PAYMENT, OrderStatus.CANCELLED, now,
                new OrderHistory(UUID.randomUUID(), graph.order().id(), OrderHistory.Type.STATUS_CHANGED,
                        OrderStatus.PENDING_PAYMENT, OrderStatus.CANCELLED, OrderHistory.Source.PAYMENT, null, now),
                new OutboxEvent(UUID.randomUUID(), "ORDER", graph.order().id(), "order.cancelled", 1, "{}", now)));
        assertEquals(2, repository.findHistory(graph.order().id()).size());
        assertEquals(2, count("outbox_events", "aggregate_id", graph.order().id()));
    }

    @Test void codCannotConfirmBeforeInventoryCommit() {
        var baseline = graph();
        var base = baseline.order();
        var cod = new OrderSnapshot(base.id(), base.orderNumber(), base.checkoutGroupId(), base.buyerUserId(),
                base.buyerEmail(), base.shopId(), base.shopNameSnapshot(), OrderStatus.PENDING_INVENTORY,
                base.amounts(), "COD", PaymentStatus.PENDING_COD, base.addressSnapshot(), 0, base.createdAt());
        var graph = new OrderAggregate(cod, baseline.items(), baseline.vouchers(), baseline.invoice());
        UUID reservationId = UuidV7.generate();
        var intent = new InventoryCommitIntent(cod.id(), reservationId, "commit-" + cod.id(),
                cod.createdAt().plusSeconds(900));
        assertThrows(IllegalArgumentException.class, () -> repository.saveGraph(graph,
                history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null));
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), intent);
        Instant confirmedAt = cod.createdAt().plusSeconds(30);
        var history = new OrderHistory(UuidV7.generate(), cod.id(), OrderHistory.Type.STATUS_CHANGED,
                OrderStatus.PENDING_INVENTORY, OrderStatus.CONFIRMED, OrderHistory.Source.SYSTEM, null, confirmedAt);
        var event = new OutboxEvent(UuidV7.generate(), "ORDER", cod.id(), "order.confirmed", 1, "{}", confirmedAt);
        assertThrows(IllegalStateException.class, () -> repository.transition(cod.id(), 0,
                OrderStatus.PENDING_INVENTORY, OrderStatus.CONFIRMED, confirmedAt, history, event));
        assertEquals(OrderStatus.PENDING_INVENTORY, repository.findById(cod.id()).orElseThrow().status());
        repository.markInventoryCommitted(cod.id(), reservationId, confirmedAt);
        repository.transition(cod.id(), 0, OrderStatus.PENDING_INVENTORY, OrderStatus.CONFIRMED,
                confirmedAt, history, event);
        assertEquals(OrderStatus.CONFIRMED, repository.findById(cod.id()).orElseThrow().status());
        assertEquals(2, repository.findHistory(cod.id()).size());
    }

    @Test void buyerAndSellerReadsEnforceOwnershipMaskingPaginationAndInvoiceState() throws Exception {
        var base = graph();
        var old = base.order();
        var snapshot = new OrderSnapshot(old.id(), old.orderNumber(), old.checkoutGroupId(), old.buyerUserId(),
                old.buyerEmail(), old.shopId(), old.shopNameSnapshot(), old.status(), old.amounts(),
                old.paymentMethod(), old.paymentStatus(),
                "{\"recipient_name\":\"Nguyen Van A\",\"phone\":\"0912345678\",\"line1\":\"12 Main\"}", 0, old.createdAt());
        var graph = new OrderAggregate(snapshot, base.items(), base.vouchers(), base.invoice());
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        String path = "/orders/" + snapshot.id();
        String buyer = snapshot.buyerUserId().toString();
        String seller = "/seller/orders/" + snapshot.id();
        var buyerDetail = mockMvc.perform(get(path).header("X-User-ID", buyer)).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertTrue(buyerDetail.contains("09****678"));
        assertFalse(buyerDetail.contains("0912345678"));
        assertTrue(buyerDetail.contains("Product"));
        mockMvc.perform(get(path).header("X-User-ID", UUID.randomUUID())).andExpect(status().isNotFound());
        String timeline = mockMvc.perform(get(path + "/status").header("X-User-ID", buyer)).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertTrue(timeline.contains("PENDING_PAYMENT"));
        assertFalse(timeline.contains("payment_status"));
        String pending = mockMvc.perform(get(path + "/invoice").header("X-User-ID", buyer)).andExpect(status().isConflict())
                .andReturn().getResponse().getContentAsString();
        assertTrue(pending.contains("ORDER_INVOICE_NOT_READY"));
        String buyerList = mockMvc.perform(get("/orders").header("X-User-ID", buyer).param("page", "1")
                .param("size", "1")).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertTrue(buyerList.contains("\"total\":1"));
        mockMvc.perform(get("/orders").header("X-User-ID", buyer).param("page", "0")).andExpect(status().isBadRequest());
        mockMvc.perform(get("/orders").header("X-User-ID", buyer).param("size", "101")).andExpect(status().isBadRequest());
        mockMvc.perform(get("/orders").header("X-User-ID", buyer).param("status", "UNKNOWN")).andExpect(status().isBadRequest());
        String sellerDetail = mockMvc.perform(get(seller).header("X-User-ID", UUID.randomUUID())
                .header("X-User-Roles", "SELLER").header("X-User-Shop-Scope", snapshot.shopId()))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertTrue(sellerDetail.contains("Nguyen V. A."));
        assertFalse(sellerDetail.contains("Nguyen Van A"));
        assertFalse(sellerDetail.contains("0912345678"));
        String sellerList = mockMvc.perform(get("/seller/orders").header("X-User-ID", UUID.randomUUID())
                .header("X-User-Roles", "SELLER").header("X-User-Shop-Scope", snapshot.shopId()))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertTrue(sellerList.contains("Nguyen V. A."));
        mockMvc.perform(get(seller).header("X-User-ID", UUID.randomUUID()).header("X-User-Roles", "SELLER")
                .header("X-User-Shop-Scope", UUID.randomUUID())).andExpect(status().isNotFound());
        mockMvc.perform(get("/seller/orders").header("X-User-ID", UUID.randomUUID())
                .header("X-User-Roles", "SELLER").header("X-User-Shop-Scope", snapshot.shopId())
                .param("shop_id", UUID.randomUUID().toString())).andExpect(status().isForbidden());
        jdbc.update("UPDATE invoices SET status='ISSUED',invoice_number='INV-1',pdf_url='https://example.test/invoice.pdf',issued_at=NOW(6) WHERE order_id=?",
                UuidBinary.encode(snapshot.id()));
        mockMvc.perform(get(path + "/invoice").header("X-User-ID", buyer)).andExpect(status().isOk());
        mockMvc.perform(get(seller + "/invoice").header("X-User-ID", UUID.randomUUID())
                .header("X-User-Roles", "SELLER").header("X-User-Shop-Scope", snapshot.shopId()))
                .andExpect(status().isOk());
    }

    @Test void buyerCancellationIsAtomicAndReplayDoesNotDuplicateEffects() throws Exception {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        UUID id = graph.order().id();
        String path = "/orders/" + id + "/cancel";
        String body = "{\"reason\":\"Changed mind\",\"version\":0}";
        String key = "cancel-test-" + id;
        var first = cancellationService.cancel(id, graph.order().buyerUserId(), null, false, key, "Changed mind", 0);
        var replay = mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch(path)
                .header("X-User-ID", graph.order().buyerUserId()).header("Idempotency-Key", key)
                .contentType("application/json").content(body)).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertEquals(first, replay);
        assertEquals(OrderStatus.CANCELLED, repository.findById(id).orElseThrow().status());
        assertEquals(1, count("voucher_recalc_requests", "order_id", id));
        assertEquals(2, repository.findHistory(id).size());
        assertEquals(2, count("outbox_events", "aggregate_id", id));
        var checkout = org.mockito.Mockito.mock(com.taca.order.cancel.CheckoutRecalcClient.class);
        org.mockito.Mockito.when(checkout.recalculate(org.mockito.ArgumentMatchers.eq(graph.order().checkoutGroupId()),
                org.mockito.ArgumentMatchers.eq("cancel-" + id), org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(json.readTree("{\"checkout_group_id\":\"" + graph.order().checkoutGroupId() + "\",\"orders\":[]}"));
        new com.taca.order.cancel.VoucherRecalcWorker(jdbc, checkout, transactionTemplate, json).process();
        assertEquals("DONE", jdbc.queryForObject("SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                String.class, UuidBinary.encode(id)));
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch(path)
                .header("X-User-ID", graph.order().buyerUserId()).header("Idempotency-Key", key)
                .contentType("application/json").content("{\"reason\":\"Different\",\"version\":0}"))
                .andExpect(status().isConflict());
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch(path)
                .header("X-User-ID", UUID.randomUUID()).header("Idempotency-Key", "other-" + id)
                .contentType("application/json").content(body)).andExpect(status().isNotFound());
    }

    @Test void sellerCancellationRequiresScopeAndConfirmedOrProcessing() throws Exception {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null);
        UUID id = graph.order().id();
        String path = "/seller/orders/" + id + "/cancel";
        String body = "{\"reason\":\"OUT_OF_STOCK\",\"version\":0}";
        var request = org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(path)
                .header("X-User-ID", UUID.randomUUID()).header("X-User-Roles", "SELLER")
                .header("X-User-Shop-Scope", graph.order().shopId()).header("Idempotency-Key", "seller-" + id)
                .contentType("application/json").content(body);
        mockMvc.perform(request).andExpect(status().isConflict());
        jdbc.update("UPDATE orders SET status='CONFIRMED' WHERE id=?", UuidBinary.encode(id));
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(path)
                .header("X-User-ID", UUID.randomUUID()).header("X-User-Roles", "SELLER")
                .header("X-User-Shop-Scope", UUID.randomUUID()).header("Idempotency-Key", "wrong-shop-" + id)
                .contentType("application/json").content(body)).andExpect(status().isNotFound());
        mockMvc.perform(request).andExpect(status().isOk());
        assertEquals(OrderStatus.CANCELLED, repository.findById(id).orElseThrow().status());
    }

    @Test void buyerCancellingPendingVnpayChildCancelsWholePaymentGroup() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(first, "VNPAY"), child(second, "VNPAY")), "VNPAY"));
        cancellationService.cancel(first, TEST_BUYER, null, false, "cancel-pending-" + first, "Changed mind", 0);
        assertEquals(OrderStatus.CANCELLED, repository.findById(first).orElseThrow().status());
        assertEquals(OrderStatus.CANCELLED, repository.findById(second).orElseThrow().status());
        String snapshot = jdbc.queryForObject("SELECT request_snapshot FROM voucher_recalc_requests WHERE order_id=?",
                String.class, UuidBinary.encode(first));
        assertTrue(snapshot.contains(first.toString()));
        assertTrue(snapshot.contains(second.toString()));
        assertEquals(1, count("voucher_recalc_requests", "order_id", first));
        assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", group));
    }

    @Test void buyerCancellingSinglePendingVnpayOrderCreatesSingleRecalcRequest() {
        UUID group = UuidV7.generate(), orderId = UuidV7.generate();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(orderId, "VNPAY")), "VNPAY"));
        cancellationService.cancel(orderId, TEST_BUYER, null, false, "cancel-single-" + orderId, "Changed mind", 0);
        assertEquals(OrderStatus.CANCELLED, repository.findById(orderId).orElseThrow().status());
        assertEquals(1, count("voucher_recalc_requests", "order_id", orderId));
        assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", group));
    }

    @Test void paymentFailedAndExpiredCancelGroupCreateOneRecalcRequestIdempotently() {
        for (String reason : List.of("FAILED", "EXPIRED")) {
            UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
            internalController.create("test-token", group.toString(),
                    request(group, List.of(child(first, "VNPAY"), child(second, "VNPAY")), "VNPAY"));
            compensation.cancelGroup(group, reason, null);
            compensation.cancelGroup(group, reason, null);
            assertEquals(OrderStatus.CANCELLED, repository.findById(first).orElseThrow().status());
            assertEquals(OrderStatus.CANCELLED, repository.findById(second).orElseThrow().status());
            assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", group));
            String snapshot = jdbc.queryForObject(
                    "SELECT request_snapshot FROM voucher_recalc_requests WHERE checkout_group_id=?",
                    String.class, UuidBinary.encode(group));
            assertTrue(snapshot.contains(first.toString()));
            assertTrue(snapshot.contains(second.toString()));
        }
    }

    @Test void partialCancelThenGroupCompensationCreatesSecondCoveringRequestWithoutPkConflict() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(first, "VNPAY"), child(second, "VNPAY")), "VNPAY"));
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        cancellationService.cancel(first, TEST_BUYER, null, false, "partial-then-comp-" + first, "Changed mind", 0);
        assertEquals(1, count("voucher_recalc_requests", "order_id", first));
        compensation.cancelGroup(group, "STOCK_FAILURE", payment);
        compensation.cancelGroup(group, "STOCK_FAILURE", payment);
        assertEquals(OrderStatus.CANCELLED, repository.findById(second).orElseThrow().status());
        assertEquals(2, count("voucher_recalc_requests", "checkout_group_id", group));
        String secondSnapshot = jdbc.queryForObject(
                "SELECT request_snapshot FROM voucher_recalc_requests WHERE order_id=?",
                String.class, UuidBinary.encode(second));
        assertTrue(secondSnapshot.contains(first.toString()));
        assertTrue(secondSnapshot.contains(second.toString()));
    }

    @Test void partialRefundCompletionOnlyMarksCancelledOrderRefunded() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        UUID payment = UUID.randomUUID(), refund = UUID.randomUUID();
        internalController.create("test-token", group.toString(),
                request(group, List.of(child(first, "VNPAY"), child(second, "VNPAY")), "VNPAY"));
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        cancellationService.cancel(first, TEST_BUYER, null, false, "partial-" + first, "Changed mind", 0);
        assertEquals(910L, jdbc.queryForObject("SELECT amount FROM payment_refund_intents WHERE order_id=?",
                Long.class, UuidBinary.encode(first)));
        jdbc.update("UPDATE payment_refund_intents SET status='REQUESTED',refund_id=? WHERE order_id=?",
                UuidBinary.encode(refund), UuidBinary.encode(first));
        var client = org.mockito.Mockito.mock(OrderIntegrationClient.class);
        org.mockito.Mockito.when(client.refundStatus(refund)).thenReturn(json.readTree("{\"status\":\"SUCCESS\"}"));
        new Phase3Worker(jdbc, transactionTemplate, repository, client, json, compensation).process();
        assertEquals(PaymentStatus.REFUNDED, repository.findById(first).orElseThrow().paymentStatus());
        assertEquals(PaymentStatus.SUCCESS, repository.findById(second).orElseThrow().paymentStatus());
    }

    private int count(String table, String column, UUID id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE " + column + " = ?",
                Integer.class, UuidBinary.encode(id));
    }

    private static OrderAggregate graph() {
        UUID id = UuidV7.generate(), shop = UUID.randomUUID();
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        var snapshot = new OrderSnapshot(id, "ORD-" + UUID.randomUUID().toString().substring(0, 24), UuidV7.generate(),
                UUID.randomUUID(), "buyer@example.test", shop, "Shop", OrderStatus.PENDING_PAYMENT,
                new OrderAmounts(1000, 100, 0, 20, 10, 100, 50, 910, 0),
                "VNPAY", PaymentStatus.PENDING, "{}", 0, now);
        var item = new OrderItem(UuidV7.generate(), id, UUID.randomUUID(), UUID.randomUUID(), shop,
                "Product", null, null, 1000, 1, 1000, 500, 50, 100);
        var voucher = new OrderVoucher(UUID.randomUUID(), id, UUID.randomUUID(),
                OrderVoucher.Scope.SHOP, "SAVE", 100);
        var free = new OrderVoucher(UUID.randomUUID(), id, UUID.randomUUID(),
                OrderVoucher.Scope.FREESHIP, "SHIP", 10);
        return new OrderAggregate(snapshot, List.of(item), List.of(voucher, free),
                new Invoice(UUID.randomUUID(), id, null, Invoice.Status.PENDING, 910, "{}", null, null));
    }

    private static OrderHistory history(OrderAggregate graph, UUID id) {
        return new OrderHistory(id, graph.order().id(), OrderHistory.Type.STATUS_CHANGED, null,
                graph.order().status(), OrderHistory.Source.ORDER, null, graph.order().createdAt());
    }

    private static OutboxEvent event(OrderAggregate graph, UUID id, String payload) {
        return new OutboxEvent(id, "ORDER", graph.order().id(), "order.created", 1,
                payload, graph.order().createdAt());
    }
}
