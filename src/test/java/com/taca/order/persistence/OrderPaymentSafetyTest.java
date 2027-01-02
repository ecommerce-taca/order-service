package com.taca.order.persistence;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.taca.order.cancel.OrderCancellationService;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.PaymentStatus;
import com.taca.order.domain.UuidV7;
import com.taca.order.integration.OrderCompensation;
import com.taca.order.integration.OrderIntegrationClient;
import com.taca.order.integration.PaymentEventConsumer;
import com.taca.order.integration.Phase3Worker;
import com.taca.order.internal.InternalOrderController;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@SpringBootTest(properties = {"server.port=0", "spring.config.import=", "order.security.internal-token=test-token"})
class OrderPaymentSafetyTest {
    @Container static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");
    private static final UUID TEST_BUYER = UuidV7.generate();

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired OrderRepository repository;
    @Autowired InternalOrderController internalController;
    @Autowired PaymentEventConsumer paymentEvents;
    @Autowired TransactionTemplate tx;
    @Autowired OrderCompensation compensation;
    @Autowired OrderCancellationService cancellationService;
    @Autowired ObjectMapper json;

    // ===== B3-05: Duplicate order.paid with distinct event_id =====

    @Test void paymentSucceededDifferentEventIdsEmitSingleOrderPaidPerOrder() {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        UUID payment = UUID.randomUUID(), eventA = UUID.randomUUID(), eventB = UUID.randomUUID();
        createGroup(group, List.of(first, second), "VNPAY", payment);

        paymentEvents.receive(vnpaySucceeded(payment, eventA, 1820));
        paymentEvents.receive(vnpaySucceeded(payment, eventA, 1820));
        paymentEvents.receive(vnpaySucceeded(payment, eventB, 1820));

        assertEquals(PaymentStatus.SUCCESS, repository.findById(first).orElseThrow().paymentStatus());
        assertEquals(PaymentStatus.SUCCESS, repository.findById(second).orElseThrow().paymentStatus());
        assertEquals(1, countOrderPaid(first));
        assertEquals(1, countOrderPaid(second));
        assertEquals(1, count("inventory_commit_intents", "order_id", first));
        assertEquals(1, count("inventory_commit_intents", "order_id", second));
    }

    @Test void codOrderCapturedDifferentEventIdsEmitSingleOrderPaid() {
        UUID group = UuidV7.generate(), orderId = UuidV7.generate();
        UUID payment = UUID.randomUUID(), eventA = UUID.randomUUID(), eventB = UUID.randomUUID();
        createGroup(group, List.of(orderId), "COD", payment);
        jdbc.update("UPDATE orders SET status='SHIPPED',shipment_status='DELIVERED',shipment_delivered_at=NOW(6) WHERE id=?",
                UuidBinary.encode(orderId));

        paymentEvents.receive(codCaptured(payment, orderId, eventA, 910));
        paymentEvents.receive(codCaptured(payment, orderId, eventA, 910));
        paymentEvents.receive(codCaptured(payment, orderId, eventB, 910));

        assertEquals(PaymentStatus.SUCCESS, repository.findById(orderId).orElseThrow().paymentStatus());
        assertEquals(1, countOrderPaid(orderId));
    }

    @Test void concurrentDuplicatePaymentSucceededEmitSingleOrderPaid() throws Exception {
        UUID group = UuidV7.generate(), first = UuidV7.generate(), second = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(first, second), "VNPAY", payment);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var t1 = pool.submit(() -> {
                start.await();
                paymentEvents.receive(vnpaySucceeded(payment, UUID.randomUUID(), 1820));
                return null;
            });
            var t2 = pool.submit(() -> {
                start.await();
                paymentEvents.receive(vnpaySucceeded(payment, UUID.randomUUID(), 1820));
                return null;
            });
            start.countDown();
            t1.get(15, TimeUnit.SECONDS);
            t2.get(15, TimeUnit.SECONDS);
        }
        assertEquals(1, countOrderPaid(first));
        assertEquals(1, countOrderPaid(second));
    }

    @Test void cancelledOrderDoesNotEmitOrderPaidOnDuplicateSuccess() {
        UUID group = UuidV7.generate(), orderId = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(orderId), "VNPAY", payment);
        jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id=?", UuidBinary.encode(orderId));

        paymentEvents.receive(vnpaySucceeded(payment, UUID.randomUUID(), 910));
        paymentEvents.receive(vnpaySucceeded(payment, UUID.randomUUID(), 910));

        assertEquals(OrderStatus.CANCELLED, repository.findById(orderId).orElseThrow().status());
        assertEquals(PaymentStatus.SUCCESS, repository.findById(orderId).orElseThrow().paymentStatus());
        assertEquals(0, countOrderPaid(orderId));
        assertEquals(1, count("payment_refund_intents", "payment_id", payment));
    }

    // ===== B3-06: Phase3Worker.timeoutExpiredPayments group sync =====

    @Test void timeoutExpiredPaymentsUpdatesAllThreeSubOrdersAtomicallyAndReplaysSafely() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate(), o2 = UuidV7.generate(), o3 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1, o2, o3), "VNPAY", payment);
        expireReservations(group);

        var client = mock(OrderIntegrationClient.class);
        when(client.paymentStatus(payment)).thenReturn(paymentStatusJson(payment, group, "SUCCESS", 2730,
                List.of(o1, o2, o3)));
        var worker = new Phase3Worker(jdbc, tx, repository, client, json, compensation);

        worker.process();
        worker.process();

        for (UUID id : List.of(o1, o2, o3)) {
            assertEquals(PaymentStatus.SUCCESS, repository.findById(id).orElseThrow().paymentStatus());
            assertEquals(1, count("inventory_commit_intents", "order_id", id));
            assertEquals(1, countOrderPaid(id));
        }
    }

    @Test void timeoutExpiredPaymentsSkipsOrderPaidForAlreadySucceededSibling() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate(), o2 = UuidV7.generate(), o3 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1, o2, o3), "VNPAY", payment);
        expireReservations(group);
        jdbc.update("UPDATE orders SET payment_status='SUCCESS' WHERE id=?", UuidBinary.encode(o1));

        var client = mock(OrderIntegrationClient.class);
        when(client.paymentStatus(payment)).thenReturn(paymentStatusJson(payment, group, "SUCCESS", 2730,
                List.of(o1, o2, o3)));
        new Phase3Worker(jdbc, tx, repository, client, json, compensation).process();

        for (UUID id : List.of(o1, o2, o3)) {
            assertEquals(PaymentStatus.SUCCESS, repository.findById(id).orElseThrow().paymentStatus());
            assertEquals(1, count("inventory_commit_intents", "order_id", id));
        }
        assertEquals(0, countOrderPaid(o1));
        assertEquals(1, countOrderPaid(o2));
        assertEquals(1, countOrderPaid(o3));
    }

    @Test void timeoutExpiredPaymentsFailsSafeOnIncompleteOrMismatchedPaymentStatusAndCancelsOnFailed() {
        UUID groupA = UuidV7.generate(), a1 = UuidV7.generate(), a2 = UuidV7.generate();
        UUID payA = UUID.randomUUID();
        createGroup(groupA, List.of(a1, a2), "VNPAY", payA);
        expireReservations(groupA);
        var clientA = mock(OrderIntegrationClient.class);
        when(clientA.paymentStatus(payA)).thenReturn(json.readTree("{\"status\":\"SUCCESS\"}"));
        new Phase3Worker(jdbc, tx, repository, clientA, json, compensation).process();
        assertEquals(PaymentStatus.PENDING, repository.findById(a1).orElseThrow().paymentStatus());
        assertEquals(PaymentStatus.PENDING, repository.findById(a2).orElseThrow().paymentStatus());
        assertEquals(0, countOrderPaid(a1));

        when(clientA.paymentStatus(payA)).thenReturn(paymentStatusJson(payA, groupA, "SUCCESS", 9999,
                List.of(a1, a2)));
        new Phase3Worker(jdbc, tx, repository, clientA, json, compensation).process();
        assertEquals(PaymentStatus.PENDING, repository.findById(a1).orElseThrow().paymentStatus());
        assertEquals(PaymentStatus.PENDING, repository.findById(a2).orElseThrow().paymentStatus());

        UUID groupB = UuidV7.generate(), b1 = UuidV7.generate(), b2 = UuidV7.generate();
        UUID payB = UUID.randomUUID();
        createGroup(groupB, List.of(b1, b2), "VNPAY", payB);
        expireReservations(groupB);
        var clientB = mock(OrderIntegrationClient.class);
        when(clientB.paymentStatus(payB)).thenReturn(json.readTree("{\"status\":\"EXPIRED\"}"));
        new Phase3Worker(jdbc, tx, repository, clientB, json, compensation).process();
        assertEquals(OrderStatus.CANCELLED, repository.findById(b1).orElseThrow().status());
        assertEquals(OrderStatus.CANCELLED, repository.findById(b2).orElseThrow().status());
        assertNotEquals(PaymentStatus.SUCCESS, repository.findById(b1).orElseThrow().paymentStatus());
    }

    @Test void timeoutExpiredPaymentsWithCancelledOrderDoesNotEmitOrderPaidAndSchedulesRefund() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate(), o2 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1, o2), "VNPAY", payment);
        expireReservations(group);
        jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id=?", UuidBinary.encode(o1));

        var client = mock(OrderIntegrationClient.class);
        when(client.paymentStatus(payment)).thenReturn(paymentStatusJson(payment, group, "SUCCESS", 1820,
                List.of(o1, o2)));
        new Phase3Worker(jdbc, tx, repository, client, json, compensation).process();

        assertEquals(OrderStatus.CANCELLED, repository.findById(o1).orElseThrow().status());
        assertEquals(OrderStatus.CANCELLED, repository.findById(o2).orElseThrow().status());
        assertEquals(PaymentStatus.SUCCESS, repository.findById(o1).orElseThrow().paymentStatus());
        assertEquals(PaymentStatus.SUCCESS, repository.findById(o2).orElseThrow().paymentStatus());
        assertEquals(0, countOrderPaid(o1));
        assertEquals(0, countOrderPaid(o2));
        assertEquals(1820L, jdbc.queryForObject("SELECT amount FROM payment_refund_intents WHERE payment_id=?",
                Long.class, UuidBinary.encode(payment)));
    }

    @Test void timeoutExpiredPaymentsRollsBackGroupWhenSiblingHasConflictingPaymentId() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate(), o2 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1, o2), "VNPAY", payment);
        expireReservations(group);
        jdbc.update("UPDATE orders SET payment_id=? WHERE id=?", UuidBinary.encode(UUID.randomUUID()), UuidBinary.encode(o2));

        var client = mock(OrderIntegrationClient.class);
        when(client.paymentStatus(payment)).thenReturn(paymentStatusJson(payment, group, "SUCCESS", 1820,
                List.of(o1, o2)));
        new Phase3Worker(jdbc, tx, repository, client, json, compensation).process();

        assertEquals(PaymentStatus.PENDING, repository.findById(o1).orElseThrow().paymentStatus());
        assertEquals(PaymentStatus.PENDING, repository.findById(o2).orElseThrow().paymentStatus());
        assertEquals(0, countOrderPaid(o1));
        assertEquals(0, count("inventory_commit_intents", "order_id", o1));
    }

    // ===== B3-07: payment_refund_intents collision =====

    @Test void cancelCreatesRefundIntentWhenNoneExists() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1), "VNPAY", payment);
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE id=?", UuidBinary.encode(o1));

        cancellationService.cancel(o1, TEST_BUYER, null, false, "cancel-" + o1, "Changed mind", 0);

        assertEquals(910L, jdbc.queryForObject("SELECT amount FROM payment_refund_intents WHERE order_id=?",
                Long.class, UuidBinary.encode(o1)));
        assertEquals("refund-cancel-" + o1, jdbc.queryForObject(
                "SELECT idempotency_key FROM payment_refund_intents WHERE order_id=?",
                String.class, UuidBinary.encode(o1)));
    }

    @Test void compensationFirstThenCancelDoesNotThrowOrOverRefund() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate(), o2 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1, o2), "VNPAY", payment);
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE checkout_group_id=?",
                UuidBinary.encode(group));

        compensation.scheduleRefund(group, o1, payment, "LATE_PAYMENT");
        cancellationService.cancel(o1, TEST_BUYER, null, false, "cancel-" + o1, "Buyer cancel 1", 0);
        cancellationService.cancel(o2, TEST_BUYER, null, false, "cancel-" + o2, "Buyer cancel 2", 0);

        assertEquals(1, count("payment_refund_intents", "payment_id", payment));
        assertEquals(1820L, jdbc.queryForObject(
                "SELECT COALESCE(SUM(amount),0) FROM payment_refund_intents WHERE payment_id=?",
                Long.class, UuidBinary.encode(payment)));
    }

    @Test void cancelFirstThenCompensationSchedulesRemainderAndCancelSecondReusesIt() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate(), o2 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1, o2), "VNPAY", payment);
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE checkout_group_id=?",
                UuidBinary.encode(group));

        cancellationService.cancel(o1, TEST_BUYER, null, false, "cancel-" + o1, "Buyer cancel 1", 0);
        compensation.scheduleRefund(group, o1, payment, "STOCK_FAILURE");
        cancellationService.cancel(o2, TEST_BUYER, null, false, "cancel-" + o2, "Buyer cancel 2", 0);

        assertEquals(2, count("payment_refund_intents", "payment_id", payment));
        assertEquals(1820L, jdbc.queryForObject(
                "SELECT COALESCE(SUM(amount),0) FROM payment_refund_intents WHERE payment_id=?",
                Long.class, UuidBinary.encode(payment)));
    }

    @Test void cancelFailsClosedAndRollsBackOnConflictingRefundIntent() {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1), "VNPAY", payment);
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE id=?", UuidBinary.encode(o1));
        jdbc.update("INSERT INTO payment_refund_intents (order_id,payment_id,idempotency_key,amount,reason,status,created_at,updated_at) "
                        + "VALUES (?,?,?,?,?,'PENDING',NOW(6),NOW(6))",
                UuidBinary.encode(o1), UuidBinary.encode(payment), "refund-cancel-" + o1, 500L, "WRONG_AMOUNT");

        assertThrows(IllegalStateException.class, () ->
                cancellationService.cancel(o1, TEST_BUYER, null, false, "cancel-" + o1, "Buyer cancel", 0));

        assertEquals(OrderStatus.CONFIRMED, repository.findById(o1).orElseThrow().status());
        assertEquals(500L, jdbc.queryForObject("SELECT amount FROM payment_refund_intents WHERE order_id=?",
                Long.class, UuidBinary.encode(o1)));
    }

    @Test void concurrentCancelAndCompensationKeepRefundTotalConsistent() throws Exception {
        UUID group = UuidV7.generate(), o1 = UuidV7.generate(), o2 = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        createGroup(group, List.of(o1, o2), "VNPAY", payment);
        jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE checkout_group_id=?",
                UuidBinary.encode(group));
        var start = new CountDownLatch(1);
        var errors = new AtomicInteger();
        try (var pool = Executors.newFixedThreadPool(2)) {
            var t1 = pool.submit(() -> {
                start.await();
                try {
                    cancellationService.cancel(o1, TEST_BUYER, null, false, "race-cancel-" + o1, "Race", 0);
                } catch (RuntimeException ex) { errors.incrementAndGet(); }
                return null;
            });
            var t2 = pool.submit(() -> {
                start.await();
                try {
                    compensation.scheduleRefund(group, o1, payment, "STOCK_FAILURE");
                } catch (RuntimeException ex) { errors.incrementAndGet(); }
                return null;
            });
            start.countDown();
            t1.get(15, TimeUnit.SECONDS);
            t2.get(15, TimeUnit.SECONDS);
        }
        assertEquals(0, errors.get());
        assertEquals(1820L, jdbc.queryForObject(
                "SELECT COALESCE(SUM(amount),0) FROM payment_refund_intents WHERE payment_id=?",
                Long.class, UuidBinary.encode(payment)));
    }

    // ===== Helpers =====

    private void createGroup(UUID group, List<UUID> orderIds, String method, UUID payment) {
        var children = orderIds.stream().map(id -> child(id)).toList();
        internalController.create("test-token", group.toString(), request(group, children, method));
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
    }

    private void expireReservations(UUID group) {
        jdbc.update("UPDATE orders SET reservation_expires_at=DATE_SUB(NOW(6),INTERVAL 1 MINUTE) WHERE checkout_group_id=?",
                UuidBinary.encode(group));
    }

    private ConsumerRecord<String, String> vnpaySucceeded(UUID payment, UUID eventId, long amount) {
        var record = new ConsumerRecord<>("payment.events.v1", 0, 0, payment.toString(),
                json.writeValueAsString(Map.of(
                        "paymentId", Map.of("value", payment.toString()),
                        "capturedAmount", Map.of("amount", amount, "currency", "VND"),
                        "occurredAt", "2026-12-14T00:00:00Z")));
        record.headers().add("event_id", eventId.toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("event_type", "payment.succeeded".getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private ConsumerRecord<String, String> codCaptured(UUID payment, UUID orderId, UUID eventId, long amount) {
        var record = new ConsumerRecord<>("payment.events.v1", 0, 0, payment.toString(),
                json.writeValueAsString(Map.of(
                        "paymentId", Map.of("value", payment.toString()),
                        "orderId", Map.of("value", orderId.toString()),
                        "capturedAmount", Map.of("amount", amount, "currency", "VND"),
                        "occurredAt", "2026-12-20T10:00:00Z")));
        record.headers().add("event_id", eventId.toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("event_type", "payment.cod_order_captured".getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private tools.jackson.databind.JsonNode paymentStatusJson(UUID payment, UUID group, String status,
                                                              long captured, List<UUID> orderIds) {
        var orders = orderIds.stream().map(id -> Map.of("order_id", id.toString())).toList();
        return json.readTree(json.writeValueAsString(Map.of(
                "payment_id", payment.toString(),
                "checkout_group_id", group.toString(),
                "status", status,
                "captured_amount", captured,
                "paid_at", "2026-12-20T10:00:00Z",
                "orders", orders)));
    }

    private int countOrderPaid(UUID orderId) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=? AND event_type='order.paid'",
                Integer.class, UuidBinary.encode(orderId));
    }

    private int count(String table, String column, UUID id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE " + column + "=?",
                Integer.class, UuidBinary.encode(id));
    }

    private String request(UUID group, List<Map<String, Object>> children, String method) {
        return json.writeValueAsString(Map.of(
                "checkout_group_id", group.toString(),
                "buyer", Map.of("user_id", TEST_BUYER.toString(), "email", "buyer@example.test"),
                "payment_method", method,
                "reservation_expires_at", Instant.now().plusSeconds(900).toString(),
                "address_snapshot", Map.of("recipient_name", "Buyer", "phone", "0123456789", "line1", "Street",
                        "ward", "Ward", "district", "District", "province", "Province"),
                "orders", children));
    }

    private Map<String, Object> child(UUID order) {
        UUID shop = UuidV7.generate();
        return Map.of(
                "order_id", order.toString(),
                "reservation_id", UuidV7.generate().toString(),
                "shop", Map.of("shop_id", shop.toString(), "shop_name", "Shop"),
                "items", List.of(Map.of("order_item_id", UuidV7.generate().toString(),
                        "product_id", UuidV7.generate().toString(), "sku_id", UuidV7.generate().toString(),
                        "title_snapshot", "Product", "unit_price", 1000, "quantity", 1, "line_total", 1000,
                        "tax_rate_bps", 500, "tax_amount", 50, "discount_allocated", 100)),
                "amounts", Map.of("subtotal", 1000, "shop_discount", 100, "platform_discount", 0,
                        "shipping_fee", 20, "freeship_discount", 10, "discount", 100, "tax", 50, "grand_total", 910),
                "applied_vouchers", List.of(
                        Map.of("voucher_id", UuidV7.generate().toString(), "scope", "SHOP",
                                "code", "SAVE", "discount_amount", 100),
                        Map.of("voucher_id", UuidV7.generate().toString(), "scope", "FREESHIP",
                                "code", "FREE", "discount_amount", 10)));
    }
}
