package com.taca.order.integration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.taca.order.domain.*;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

class Batch33ContractSafetyTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    @SuppressWarnings("unchecked")
    void releaseInventoryUsesActualCancellationReasonInsteadOfHardcodedPaymentFailed() throws Exception {
        UUID orderId = UuidV7.generate();
        UUID reservationId = UuidV7.generate();
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        OrderRepository orders = mock(OrderRepository.class);
        OrderIntegrationClient client = mock(OrderIntegrationClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);
        OrderCompensation comp = mock(OrderCompensation.class);

        when(jdbc.query(contains("FROM inventory_release_intents WHERE order_id=?"), any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> rm = inv.getArgument(1);
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getBytes(1)).thenReturn(UuidBinary.encode(reservationId));
                    when(rs.getString(2)).thenReturn("release-" + orderId);
                    return List.of(rm.mapRow(rs, 0));
                });
        when(jdbc.query(eq("SELECT cancellation_reason FROM orders WHERE id=?"), any(RowMapper.class), any(byte[].class)))
                .thenReturn(List.of("PAYMENT_TIMEOUT"));
        when(client.release(reservationId, "release-" + orderId, "PAYMENT_TIMEOUT"))
                .thenReturn(json.readTree("{\"status\":\"RELEASED\"}"));

        Phase3Worker worker = new Phase3Worker(jdbc, tx, orders, client, json, comp);
        Method release = Phase3Worker.class.getDeclaredMethod("releaseInventory", UUID.class);
        release.setAccessible(true);
        release.invoke(worker, orderId);

        verify(client).release(reservationId, "release-" + orderId, "PAYMENT_TIMEOUT");
        verify(client, never()).release(any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void paymentEventConsumerParsesCodObjectAndUsesLatePaymentReason() {
        UUID eventId = UuidV7.generate();
        UUID paymentId = UuidV7.generate();
        UUID groupId = UuidV7.generate();
        UUID orderId = UuidV7.generate();
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        OrderRepository orders = mock(OrderRepository.class);
        OrderCompensation comp = mock(OrderCompensation.class);

        when(jdbc.update(contains("INSERT IGNORE INTO processed_events"), any(byte[].class), anyString())).thenReturn(1);
        when(jdbc.query(contains("SELECT checkout_group_id FROM payment_create_intents"), any(RowMapper.class), any(byte[].class)))
                .thenReturn(List.of(groupId));
        when(jdbc.query(contains("SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE"), any(RowMapper.class), any(byte[].class)))
                .thenReturn(List.of(orderId));

        // 1. Late VNPAY payment.succeeded on CANCELLED group uses LATE_PAYMENT_AFTER_CANCEL (not STOCK_FAILURE)
        when(orders.findById(orderId)).thenReturn(Optional.of(new OrderSnapshot(
                orderId, "TC-LATE", groupId, UuidV7.generate(), "b@example.com", UuidV7.generate(), "Shop",
                OrderStatus.CANCELLED,
                new OrderAmounts(100_000, 0, 0, 20_000, 0, 0, 0, 120_000, 0),
                "VNPAY", PaymentStatus.PENDING, "{}", 2L, Instant.parse("2027-01-02T00:00:00Z"))));
        when(jdbc.queryForObject(contains("SELECT SUM(grand_total) FROM orders"), eq(Long.class), any(byte[].class)))
                .thenReturn(120_000L);

        PaymentEventConsumer consumer = new PaymentEventConsumer(jdbc, orders, json, comp);
        String latePaid = "{\"eventId\":\"" + eventId + "\",\"paymentId\":{\"value\":\"" + paymentId
                + "\"},\"capturedAmount\":{\"amount\":120000,\"currency\":\"VND\"},\"occurredAt\":\"2027-01-02T01:00:00Z\"}";
        consumer.receive(record("payment.succeeded", eventId, latePaid));
        verify(comp).cancelGroup(groupId, "LATE_PAYMENT_AFTER_CANCEL", paymentId);
        verify(comp, never()).cancelGroup(eq(groupId), eq("STOCK_FAILURE"), any());

        // 2. COD capturedAmount object JSON matching payment-wallet-service CodOrderCapturedEvent
        UUID codEventId = UuidV7.generate();
        when(orders.findById(orderId)).thenReturn(Optional.of(new OrderSnapshot(
                orderId, "TC-COD", groupId, UuidV7.generate(), "b@example.com", UuidV7.generate(), "Shop",
                OrderStatus.DELIVERED,
                new OrderAmounts(100_000, 0, 0, 20_000, 0, 0, 0, 120_000, 0),
                "COD", PaymentStatus.PENDING_COD, "{}", 3L, Instant.parse("2027-01-02T00:00:00Z"))));
        when(jdbc.update(contains("UPDATE orders SET payment_status='SUCCESS'"), any(byte[].class), any(byte[].class)))
                .thenReturn(1);
        String codCaptured = "{\"eventId\":\"" + codEventId + "\",\"paymentId\":{\"value\":\"" + paymentId
                + "\"},\"orderId\":{\"value\":\"" + orderId
                + "\"},\"capturedAmount\":{\"amount\":120000,\"currency\":\"VND\"},\"occurredAt\":\"2027-01-02T02:00:00Z\"}";
        consumer.receive(record("payment.cod_order_captured", codEventId, codCaptured));
        verify(jdbc, atLeastOnce()).update(contains("UPDATE orders SET payment_status='SUCCESS'"),
                eq(UuidBinary.encode(orderId)), eq(UuidBinary.encode(paymentId)));
    }

    private static ConsumerRecord<String, String> record(String eventType, UUID eventId, String value) {
        var rec = new ConsumerRecord<>("payment.events.v1", 0, 0L, eventId.toString(), value);
        rec.headers().add("event_type", eventType.getBytes(StandardCharsets.UTF_8));
        rec.headers().add("event_id", eventId.toString().getBytes(StandardCharsets.UTF_8));
        return rec;
    }
}
