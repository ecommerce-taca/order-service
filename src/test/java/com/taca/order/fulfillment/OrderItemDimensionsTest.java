package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.taca.order.domain.*;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

class OrderItemDimensionsTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    @SuppressWarnings("unchecked")
    void fulfillmentCarriersForwardsImmutableOrderItemShippingSnapshotAndOmitsNulls() throws Exception {
        UUID orderId = UuidV7.generate();
        UUID shopId = UuidV7.generate();
        UUID buyerId = UuidV7.generate();
        UUID groupId = UuidV7.generate();
        UUID skuWithDims = UuidV7.generate();
        UUID prodWithDims = UuidV7.generate();
        UUID skuLegacy = UuidV7.generate();
        UUID prodLegacy = UuidV7.generate();

        OrderRepository orders = mock(OrderRepository.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ShippingClient shipping = mock(ShippingClient.class);
        TransactionTemplate tx = mock(TransactionTemplate.class);

        OrderSnapshot snapshot = new OrderSnapshot(
                orderId, "TC-20270102-TEST", groupId, buyerId, "buyer@example.com", shopId, "Shop A",
                OrderStatus.CONFIRMED,
                new OrderAmounts(100_000, 0, 0, 25_000, 0, 0, 0, 125_000, 0),
                "VNPAY", PaymentStatus.SUCCESS,
                "{\"recipient_name\":\"A\",\"phone\":\"0900\",\"line1\":\"L1\",\"ward\":\"W1\",\"province\":\"P1\"}",
                1, Instant.parse("2027-01-02T00:00:00Z"));
        when(orders.findById(orderId)).thenReturn(Optional.of(snapshot));
        when(jdbc.queryForObject(contains("shipment_id IS NOT NULL"), eq(Integer.class), any(byte[].class)))
                .thenReturn(0);
        when(jdbc.query(contains("FROM order_items"), any(RowMapper.class), any(byte[].class)))
                .thenAnswer(inv -> {
                    RowMapper<Object> mapper = inv.getArgument(1);
                    ResultSet rs1 = mock(ResultSet.class);
                    when(rs1.getBytes(1)).thenReturn(UuidBinary.encode(skuWithDims));
                    when(rs1.getBytes(2)).thenReturn(UuidBinary.encode(prodWithDims));
                    when(rs1.getString(3)).thenReturn("Box Item");
                    when(rs1.getInt(4)).thenReturn(2);
                    when(rs1.getObject(5, Integer.class)).thenReturn(450);
                    when(rs1.getObject(6, Integer.class)).thenReturn(220);
                    when(rs1.getObject(7, Integer.class)).thenReturn(160);
                    when(rs1.getObject(8, Integer.class)).thenReturn(90);

                    ResultSet rs2 = mock(ResultSet.class);
                    when(rs2.getBytes(1)).thenReturn(UuidBinary.encode(skuLegacy));
                    when(rs2.getBytes(2)).thenReturn(UuidBinary.encode(prodLegacy));
                    when(rs2.getString(3)).thenReturn("Legacy Item");
                    when(rs2.getInt(4)).thenReturn(1);
                    when(rs2.getObject(5, Integer.class)).thenReturn(null);
                    when(rs2.getObject(6, Integer.class)).thenReturn(null);
                    when(rs2.getObject(7, Integer.class)).thenReturn(null);
                    when(rs2.getObject(8, Integer.class)).thenReturn(null);
                    return List.of(mapper.mapRow(rs1, 0), mapper.mapRow(rs2, 1));
                });

        when(shipping.pickup(shopId)).thenReturn(json.readTree("{\"shop_id\":\"" + shopId + "\"}"));
        when(shipping.fromAddress(any())).thenReturn(java.util.Map.of("line1", "From"));
        when(shipping.toAddress(any())).thenReturn(java.util.Map.of("line1", "To"));
        when(shipping.quote(anyString())).thenReturn(json.readTree("{\"order_id\":\"" + orderId + "\",\"carriers\":[]}"));

        FulfillmentService service = new FulfillmentService(orders, jdbc, shipping, tx, json);
        service.carriers(orderId, List.of(shopId));

        ArgumentCaptor<String> payloadCaptor = ArgumentCaptor.forClass(String.class);
        verify(shipping).quote(payloadCaptor.capture());
        var sent = json.readTree(payloadCaptor.getValue());
        var items = sent.path("items");
        assertEquals(2, items.size());

        assertEquals(450, items.get(0).path("weight_gram").intValue());
        assertEquals(220, items.get(0).path("length_mm").intValue());
        assertEquals(160, items.get(0).path("width_mm").intValue());
        assertEquals(90, items.get(0).path("height_mm").intValue());

        assertTrue(items.get(1).path("weight_gram").isMissingNode());
        assertTrue(items.get(1).path("length_mm").isMissingNode());
        assertTrue(items.get(1).path("width_mm").isMissingNode());
        assertTrue(items.get(1).path("height_mm").isMissingNode());
    }
}
