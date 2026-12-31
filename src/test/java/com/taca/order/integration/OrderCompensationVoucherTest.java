package com.taca.order.integration;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.taca.order.domain.OrderAmounts;
import com.taca.order.domain.OrderSnapshot;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.PaymentStatus;
import com.taca.order.domain.UuidV7;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import tools.jackson.databind.ObjectMapper;

class OrderCompensationVoucherTest {

    @SuppressWarnings("unchecked")
    @Test
    void cancelGroupSchedulesSingleVoucherRecalcAndSkipsWhenAlreadyCovered() throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        OrderRepository orders = mock(OrderRepository.class);
        ObjectMapper json = new ObjectMapper();
        OrderCompensation compensation = new OrderCompensation(jdbc, orders, json);

        UUID groupId = UuidV7.generate();
        UUID orderId = UuidV7.generate();
        UUID buyerId = UuidV7.generate();
        UUID shopId = UuidV7.generate();
        OrderSnapshot snapshot = new OrderSnapshot(
                orderId, "TC-20261231-0001", groupId, buyerId, "b@example.test", shopId, "Shop",
                OrderStatus.PENDING_PAYMENT,
                new OrderAmounts(100_000, 0, 10_000, 20_000, 0, 10_000, 0, 110_000, 0),
                "VNPAY", PaymentStatus.FAILED, "{}", 0, Instant.now());

        when(jdbc.query(eq("SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE"), any(RowMapper.class),
                eq(UuidBinary.encode(groupId)))).thenReturn(List.of(orderId));
        when(orders.findById(orderId)).thenReturn(Optional.of(snapshot));
        when(jdbc.query(eq("SELECT id,status,payment_status FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE"),
                any(RowMapper.class), eq(UuidBinary.encode(groupId)))).thenAnswer(inv -> {
            RowMapper<Object> mapper = inv.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.getBytes(1)).thenReturn(UuidBinary.encode(orderId));
            when(rs.getString(2)).thenReturn("CANCELLED");
            when(rs.getString(3)).thenReturn("FAILED");
            return List.of(mapper.mapRow(rs, 0));
        });
        when(jdbc.query(eq("SELECT order_id,status,request_snapshot FROM voucher_recalc_requests WHERE checkout_group_id=? ORDER BY order_id FOR UPDATE"),
                any(RowMapper.class), eq(UuidBinary.encode(groupId)))).thenReturn(List.of());

        compensation.cancelGroup(groupId, "EXPIRED", null);

        verify(jdbc).update(startsWith("INSERT INTO voucher_recalc_requests"),
                eq(UuidBinary.encode(orderId)), eq(UuidBinary.encode(groupId)),
                eq("cancel-" + orderId), contains(orderId.toString()), any(), any());

        // Second call when existing row already covers cancelledIds must not insert again
        when(jdbc.query(eq("SELECT order_id,status,request_snapshot FROM voucher_recalc_requests WHERE checkout_group_id=? ORDER BY order_id FOR UPDATE"),
                any(RowMapper.class), eq(UuidBinary.encode(groupId)))).thenAnswer(inv -> {
            RowMapper<Object> mapper = inv.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.getBytes(1)).thenReturn(UuidBinary.encode(orderId));
            when(rs.getString(2)).thenReturn("PENDING");
            when(rs.getString(3)).thenReturn("{\"cancelled_order_ids\":[\"" + orderId + "\"],\"remaining_orders\":[]}");
            return List.of(mapper.mapRow(rs, 0));
        });

        compensation.cancelGroup(groupId, "EXPIRED", null);

        verify(jdbc, times(1)).update(startsWith("INSERT INTO voucher_recalc_requests"),
                any(), any(), any(), any(), any(), any());
    }

    @SuppressWarnings("unchecked")
    @Test
    void scheduleVoucherRecalcFailsFastWhenNoOwnerOrderAvailable() throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        OrderRepository orders = mock(OrderRepository.class);
        ObjectMapper json = new ObjectMapper();
        OrderCompensation compensation = new OrderCompensation(jdbc, orders, json);

        UUID groupId = UuidV7.generate();
        UUID orderId = UuidV7.generate();

        when(jdbc.query(eq("SELECT id,status,payment_status FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE"),
                any(RowMapper.class), eq(UuidBinary.encode(groupId)))).thenAnswer(inv -> {
            RowMapper<Object> mapper = inv.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.getBytes(1)).thenReturn(UuidBinary.encode(orderId));
            when(rs.getString(2)).thenReturn("CANCELLED");
            when(rs.getString(3)).thenReturn("FAILED");
            return List.of(mapper.mapRow(rs, 0));
        });
        when(jdbc.query(eq("SELECT order_id,status,request_snapshot FROM voucher_recalc_requests WHERE checkout_group_id=? ORDER BY order_id FOR UPDATE"),
                any(RowMapper.class), eq(UuidBinary.encode(groupId)))).thenAnswer(inv -> {
            RowMapper<Object> mapper = inv.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.getBytes(1)).thenReturn(UuidBinary.encode(orderId));
            when(rs.getString(2)).thenReturn("DONE");
            when(rs.getString(3)).thenReturn("{corrupt-json");
            return List.of(mapper.mapRow(rs, 0));
        });

        assertThrows(IllegalStateException.class,
                () -> compensation.scheduleVoucherRecalc(groupId, orderId, Instant.now()));
        verify(jdbc, never()).update(startsWith("INSERT INTO voucher_recalc_requests"),
                any(), any(), any(), any(), any(), any());
    }
}
