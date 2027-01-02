package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.taca.order.domain.*;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

class ShipmentReconciliationFailureTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    @SuppressWarnings("unchecked")
    void parcelDataMissingMarksIntentFailedWithLastErrorAndStopsRetrying() {
        UUID orderId = UuidV7.generate();
        String key = "ship-key-1";
        OrderRepository orders = mock(OrderRepository.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ShippingClient shipping = mock(ShippingClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);

        when(shipping.create(eq(key), anyString())).thenThrow(new OrderRequestException(
                "SHIPMENT_PARCEL_DATA_MISSING", HttpStatus.BAD_REQUEST,
                "Shipment từ chối yêu cầu: SHIPMENT_PARCEL_DATA_MISSING"));
        when(jdbc.update(contains("SET status='FAILED'"), anyString(), eq(UuidBinary.encode(orderId)), eq(key)))
                .thenReturn(1);

        FulfillmentService fulfillment = new FulfillmentService(orders, jdbc, shipping, tx, json);
        ShipmentReconciler reconciler = new ShipmentReconciler(jdbc, fulfillment);

        when(jdbc.query(contains("SELECT order_id FROM shipment_create_intents"), any(RowMapper.class)))
                .thenReturn(List.of(orderId));
        when(jdbc.query(contains("SELECT idempotency_key,request_snapshot FROM shipment_create_intents"),
                any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> rm = inv.getArgument(1);
                    java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
                    when(rs.getString(1)).thenReturn(key);
                    when(rs.getString(2)).thenReturn("{\"order_id\":\"" + orderId + "\"}");
                    return List.of(rm.mapRow(rs, 0));
                });

        reconciler.process();

        // Intent transitioned to FAILED (NOT deleted) with exact WHERE guard
        verify(jdbc).update(
                contains("SET status='FAILED',last_error=?,next_reconcile_at=NULL"),
                contains("SHIPMENT_PARCEL_DATA_MISSING"),
                eq(UuidBinary.encode(orderId)),
                eq(key));
        verify(jdbc, never()).update(contains("DELETE FROM shipment_create_intents"), any(Object[].class));
        // Reconciler MUST NOT schedule retry() on terminal SHIPMENT_PARCEL_DATA_MISSING
        verify(jdbc, never()).update(contains("attempt_count=attempt_count+1"), any(Object[].class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void transientUnavailableStillRetriesAndZeroRowUpdateDoesNotCrash() {
        UUID orderId = UuidV7.generate();
        String key = "ship-key-5xx";
        OrderRepository orders = mock(OrderRepository.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ShippingClient shipping = mock(ShippingClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);

        when(shipping.create(eq(key), anyString())).thenThrow(new OrderRequestException(
                "ORDER_DEPENDENCY_UNAVAILABLE", HttpStatus.SERVICE_UNAVAILABLE, "Shipment timeout"));
        // Simulate concurrent transition (0 rows matched on retry update)
        when(jdbc.update(contains("attempt_count=attempt_count+1"), anyString(), any(byte[].class))).thenReturn(0);

        FulfillmentService fulfillment = new FulfillmentService(orders, jdbc, shipping, tx, json);
        ShipmentReconciler reconciler = new ShipmentReconciler(jdbc, fulfillment);

        when(jdbc.query(contains("SELECT order_id FROM shipment_create_intents"), any(RowMapper.class)))
                .thenReturn(List.of(orderId));
        when(jdbc.query(contains("SELECT idempotency_key,request_snapshot FROM shipment_create_intents"),
                any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> rm = inv.getArgument(1);
                    java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
                    when(rs.getString(1)).thenReturn(key);
                    when(rs.getString(2)).thenReturn("{}");
                    return List.of(rm.mapRow(rs, 0));
                });

        assertDoesNotThrow(reconciler::process);
        verify(jdbc, never()).update(contains("SET status='FAILED'"), any(Object[].class));
        verify(jdbc).update(contains("attempt_count=attempt_count+1"), eq("SHIPMENT_UNAVAILABLE"),
                eq(UuidBinary.encode(orderId)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void shipReplayOnFailedIntentReturnsTerminalErrorWithoutCallingCarrierAgain() {
        UUID orderId = UuidV7.generate();
        UUID shopId = UuidV7.generate();
        OrderRepository orders = mock(OrderRepository.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ShippingClient shipping = mock(ShippingClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);

        OrderSnapshot snapshot = new OrderSnapshot(
                orderId, "TC-FAIL", UuidV7.generate(), UuidV7.generate(), "b@example.com", shopId, "Shop",
                OrderStatus.PROCESSING,
                new OrderAmounts(100_000, 0, 0, 20_000, 0, 0, 0, 120_000, 0),
                "VNPAY", PaymentStatus.SUCCESS, "{}", 2L, Instant.parse("2027-01-02T00:00:00Z"));
        when(orders.findById(orderId)).thenReturn(Optional.of(snapshot));
        when(jdbc.query(contains("SELECT idempotency_key,carrier,order_version,request_snapshot,status,last_error"),
                any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> rm = inv.getArgument(1);
                    java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
                    when(rs.getString(1)).thenReturn("key-1");
                    when(rs.getString(2)).thenReturn("MOCK");
                    when(rs.getLong(3)).thenReturn(2L);
                    when(rs.getString(4)).thenReturn("{}");
                    when(rs.getString(5)).thenReturn("FAILED");
                    when(rs.getString(6)).thenReturn("SHIPMENT_PARCEL_DATA_MISSING: Missing parcel weight");
                    return List.of(rm.mapRow(rs, 0));
                });

        FulfillmentService fulfillment = new FulfillmentService(orders, jdbc, shipping, tx, json);
        OrderRequestException ex = assertThrows(OrderRequestException.class,
                () -> fulfillment.ship(orderId, List.of(shopId), 2L, "MOCK", "key-1"));
        assertEquals("SHIPMENT_PARCEL_DATA_MISSING", ex.code());
        verifyNoInteractions(shipping);
    }

    @Test
    @SuppressWarnings("unchecked")
    void terminalValidationAuthAndConflictErrorsMarkFailedWithoutInfiniteRetry() {
        UUID orderId = UuidV7.generate();
        String key = "ship-term-" + orderId;
        String[][] cases = {
                { "SHIPMENT_INVALID_INPUT", "400" },
                { "SHIPMENT_FORBIDDEN", "403" },
                { "SHIPMENT_IDEMPOTENCY_CONFLICT", "409" },
        };
        for (String[] c : cases) {
            OrderRepository orders = mock(OrderRepository.class);
            JdbcTemplate jdbc = mock(JdbcTemplate.class);
            ShippingClient shipping = mock(ShippingClient.class);
            TransactionTemplate tx = mock(TransactionTemplate.class);
            when(jdbc.query(contains("SELECT order_id FROM shipment_create_intents"), any(RowMapper.class)))
                    .thenReturn(List.of(orderId));
            when(jdbc.query(contains("SELECT idempotency_key,request_snapshot FROM shipment_create_intents"),
                    any(RowMapper.class), any(byte[].class)))
                    .thenAnswer(inv -> {
                        RowMapper<?> rm = inv.getArgument(1);
                        java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
                        when(rs.getString(1)).thenReturn(key);
                        when(rs.getString(2)).thenReturn("{}");
                        return List.of(rm.mapRow(rs, 0));
                    });
            when(shipping.create(eq(key), anyString())).thenThrow(new OrderRequestException(
                    c[0], HttpStatus.valueOf(Integer.parseInt(c[1])), "Rejected"));
            when(jdbc.update(contains("SET status='FAILED'"), anyString(), eq(UuidBinary.encode(orderId)), eq(key)))
                    .thenReturn(1);

            FulfillmentService fulfillment = new FulfillmentService(orders, jdbc, shipping, tx, json);
            new ShipmentReconciler(jdbc, fulfillment).process();

            verify(jdbc).update(contains("SET status='FAILED'"),
                    contains(c[0]), eq(UuidBinary.encode(orderId)), eq(key));
            verify(jdbc, never()).update(contains("attempt_count=attempt_count+1"), anyString(), any(byte[].class));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void rateLimitAndTimeoutErrorsRemainRetryableAndCarrierUnavailableDeletesIntent() {
        UUID orderId = UuidV7.generate();
        String key = "ship-retry-" + orderId;
        for (HttpStatus status : List.of(HttpStatus.TOO_MANY_REQUESTS, HttpStatus.REQUEST_TIMEOUT)) {
            OrderRepository orders = mock(OrderRepository.class);
            JdbcTemplate jdbc = mock(JdbcTemplate.class);
            ShippingClient shipping = mock(ShippingClient.class);
            TransactionTemplate tx = mock(TransactionTemplate.class);
            when(jdbc.query(contains("SELECT order_id FROM shipment_create_intents"), any(RowMapper.class)))
                    .thenReturn(List.of(orderId));
            when(jdbc.query(contains("SELECT idempotency_key,request_snapshot FROM shipment_create_intents"),
                    any(RowMapper.class), any(byte[].class)))
                    .thenAnswer(inv -> {
                        RowMapper<?> rm = inv.getArgument(1);
                        java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
                        when(rs.getString(1)).thenReturn(key);
                        when(rs.getString(2)).thenReturn("{}");
                        return List.of(rm.mapRow(rs, 0));
                    });
            when(shipping.create(eq(key), anyString())).thenThrow(new OrderRequestException("RATE_LIMIT", status, "Wait"));
            when(jdbc.update(contains("attempt_count=attempt_count+1"), anyString(), any(byte[].class))).thenReturn(1);

            FulfillmentService fulfillment = new FulfillmentService(orders, jdbc, shipping, tx, json);
            new ShipmentReconciler(jdbc, fulfillment).process();

            verify(jdbc, never()).update(contains("SET status='FAILED'"), any(Object[].class));
            verify(jdbc).update(contains("attempt_count=attempt_count+1"), eq("SHIPMENT_UNAVAILABLE"),
                    eq(UuidBinary.encode(orderId)));
        }

        OrderRepository orders = mock(OrderRepository.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ShippingClient shipping = mock(ShippingClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);
        when(jdbc.query(contains("SELECT order_id FROM shipment_create_intents"), any(RowMapper.class)))
                .thenReturn(List.of(orderId));
        when(jdbc.query(contains("SELECT idempotency_key,request_snapshot FROM shipment_create_intents"),
                any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> rm = inv.getArgument(1);
                    java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
                    when(rs.getString(1)).thenReturn(key);
                    when(rs.getString(2)).thenReturn("{}");
                    return List.of(rm.mapRow(rs, 0));
                });
        when(shipping.create(eq(key), anyString())).thenThrow(new OrderRequestException(
                "SHIPMENT_CARRIER_UNAVAILABLE_FOR_ORDER", HttpStatus.BAD_REQUEST, "Carrier off"));
        when(jdbc.update(contains("DELETE FROM shipment_create_intents"), eq(UuidBinary.encode(orderId)), eq(key)))
                .thenReturn(1);

        FulfillmentService fulfillment = new FulfillmentService(orders, jdbc, shipping, tx, json);
        new ShipmentReconciler(jdbc, fulfillment).process();

        verify(jdbc).update(contains("DELETE FROM shipment_create_intents"), eq(UuidBinary.encode(orderId)), eq(key));
        verify(jdbc, never()).update(contains("SET status='FAILED'"), any(Object[].class));
        verify(jdbc, never()).update(contains("attempt_count=attempt_count+1"), anyString(), any(byte[].class));
    }
}
