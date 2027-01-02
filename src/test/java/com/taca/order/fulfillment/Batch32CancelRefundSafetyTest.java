package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.taca.order.domain.*;
import com.taca.order.integration.OrderEventPayloads;
import com.taca.order.integration.OrderIntegrationClient;
import com.taca.order.integration.Phase3Worker;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.lang.reflect.Method;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

class Batch32CancelRefundSafetyTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void cancelledPayloadIncludesShopIdAndOptionalShipmentId() {
        UUID orderId = UuidV7.generate();
        UUID shopId = UuidV7.generate();
        UUID shipmentId = UuidV7.generate();
        OrderSnapshot snapshot = new OrderSnapshot(
                orderId, "TC-32", UuidV7.generate(), UuidV7.generate(), "b@example.com", shopId, "Shop",
                OrderStatus.CANCELLED,
                new OrderAmounts(100_000, 0, 0, 20_000, 0, 0, 0, 120_000, 0),
                "VNPAY", PaymentStatus.SUCCESS, "{}", 2L, Instant.parse("2027-01-02T00:00:00Z"));

        JsonNode withoutShipment = json.readTree(
                OrderEventPayloads.cancelled(json, snapshot, "BUYER_REQUEST", Instant.parse("2027-01-02T01:00:00Z")));
        assertEquals(shopId.toString(), withoutShipment.path("shop_id").asText());
        assertTrue(withoutShipment.path("shipment_id").isMissingNode());

        JsonNode withShipment = json.readTree(
                OrderEventPayloads.cancelled(json, snapshot, "BUYER_REQUEST", Instant.parse("2027-01-02T01:00:00Z"), shipmentId));
        assertEquals(shopId.toString(), withShipment.path("shop_id").asText());
        assertEquals(shipmentId.toString(), withShipment.path("shipment_id").asText());
    }

    @Test
    @SuppressWarnings("unchecked")
    void reconcileOnCancelledOrderCommitsTerminalIntentWithShipmentSnapshotAndStopsLoop() {
        UUID orderId = UuidV7.generate();
        UUID shipmentId = UuidV7.generate();
        OrderRepository orders = mock(OrderRepository.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ShippingClient shipping = mock(ShippingClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);

        when(tx.execute(any(TransactionCallback.class))).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(mock(TransactionStatus.class));
        });
        JsonNode created = json.readTree("{\"status\":\"CREATED\",\"shipment_id\":\"" + shipmentId
                + "\",\"order_id\":\"" + orderId + "\",\"tracking_code\":\"TRK-32\",\"carrier\":\"MOCK\"}");
        when(shipping.create(eq("key-32"), anyString())).thenReturn(new ShippingClient.Result(200, created, created.toString()));
        when(orders.findById(orderId)).thenReturn(Optional.of(new OrderSnapshot(
                orderId, "TC-C", UuidV7.generate(), UuidV7.generate(), "b@example.com", UuidV7.generate(), "Shop",
                OrderStatus.CANCELLED,
                new OrderAmounts(100_000, 0, 0, 20_000, 0, 0, 0, 120_000, 0),
                "VNPAY", PaymentStatus.SUCCESS, "{}", 3L, Instant.parse("2027-01-02T00:00:00Z"))));

        FulfillmentService service = new FulfillmentService(orders, jdbc, shipping, tx, json);
        OrderRequestException ex = assertThrows(OrderRequestException.class,
                () -> service.reconcile(orderId, "key-32", "{}"));
        assertEquals("ORDER_STATE_INVALID", ex.code());
        verify(jdbc).update(
                contains("SET status='FAILED',shipment_id=?,response_snapshot=?,last_error='ORDER_CANCELLED',next_reconcile_at=NULL"),
                eq(UuidBinary.encode(shipmentId)),
                eq(created.toString()),
                eq(UuidBinary.encode(orderId)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void processRefundSendsOrderIdAndStopsRetryingOnPermanent4xxOnlyWhenRefundIdNull() throws Exception {
        UUID orderId = UuidV7.generate();
        UUID paymentId = UuidV7.generate();
        UUID refundId = UuidV7.generate();
        OrderRepository orders = mock(OrderRepository.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        OrderIntegrationClient client = mock(OrderIntegrationClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);

        Phase3Worker worker = new Phase3Worker(jdbc, tx, orders, client, json, mock(com.taca.order.integration.OrderCompensation.class));
        Method processRefund = Phase3Worker.class.getDeclaredMethod("processRefund", UUID.class);
        processRefund.setAccessible(true);

        // 1. Permanent 409 on POST (refund_id IS NULL) -> passes order_id and marks FAILED
        when(jdbc.query(contains("FROM payment_refund_intents WHERE order_id=?"), any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> rm = inv.getArgument(1);
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getBytes(1)).thenReturn(UuidBinary.encode(paymentId));
                    when(rs.getString(2)).thenReturn("refund-cancel-" + orderId);
                    when(rs.getLong(3)).thenReturn(120_000L);
                    when(rs.getString(4)).thenReturn("BUYER_REQUEST");
                    when(rs.getString(5)).thenReturn("PENDING");
                    when(rs.getBytes(6)).thenReturn(null);
                    return List.of(rm.mapRow(rs, 0));
                });
        when(client.refund(paymentId, orderId, 120_000L, "BUYER_REQUEST", "refund-cancel-" + orderId))
                .thenThrow(new OrderIntegrationClient.DependencyHttpException(409, "Conflict"));

        processRefund.invoke(worker, orderId);
        verify(client).refund(paymentId, orderId, 120_000L, "BUYER_REQUEST", "refund-cancel-" + orderId);
        verify(jdbc).update(
                contains("SET status='FAILED',last_error=?,next_attempt_at=NULL"),
                eq("REFUND_REJECTED_HTTP_409"),
                eq(UuidBinary.encode(orderId)));

        // 2. Existing refund_id hitting 400 on GET -> MUST retry polling, NEVER mark FAILED or re-POST
        when(jdbc.query(contains("FROM payment_refund_intents WHERE order_id=?"), any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> rm = inv.getArgument(1);
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getBytes(1)).thenReturn(UuidBinary.encode(paymentId));
                    when(rs.getString(2)).thenReturn("refund-cancel-" + orderId);
                    when(rs.getLong(3)).thenReturn(120_000L);
                    when(rs.getString(4)).thenReturn("BUYER_REQUEST");
                    when(rs.getString(5)).thenReturn("REQUESTED");
                    when(rs.getBytes(6)).thenReturn(UuidBinary.encode(refundId));
                    return List.of(rm.mapRow(rs, 0));
                });
        when(client.refundStatus(refundId))
                .thenThrow(new OrderIntegrationClient.DependencyHttpException(400, "Bad lookup"));

        processRefund.invoke(worker, orderId);
        verify(jdbc).update(contains("UPDATE payment_refund_intents SET attempt_count=attempt_count+1"),
                eq(UuidBinary.encode(orderId)));
        verify(client, times(1)).refund(any(), any(), anyLong(), anyString(), anyString());

        assertTrue(new OrderIntegrationClient.DependencyHttpException(422, "x").isPermanentClientError());
        assertFalse(new OrderIntegrationClient.DependencyHttpException(429, "x").isPermanentClientError());
        assertFalse(new OrderIntegrationClient.DependencyHttpException(503, "x").isPermanentClientError());
    }
}
