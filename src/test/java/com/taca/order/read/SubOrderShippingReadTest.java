package com.taca.order.read;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class SubOrderShippingReadTest {

    @Test
    @SuppressWarnings("unchecked")
    void buyerListAndDetailExposeIndependentPerSubOrderShippingFeesAndTotals() {
        OrderReadRepository repo = mock(OrderReadRepository.class);
        OrderReadService service = new OrderReadService(repo, new ObjectMapper());
        UUID buyerId = UUID.randomUUID();
        String groupId = "019b2c3d-4e5f-7000-8000-000000000099";

        // Matches prompt example:
        // Order A: 500,000 + 25,000 = 525,000
        // Order B: 300,000 + 20,000 = 320,000
        // Order C: 200,000 + 30,000 = 230,000
        // Total goods: 1,000,000 | Total shipping: 75,000 | Grand total: 1,075,000
        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();
        UUID idC = UUID.randomUUID();
        Map<String, Object> rowA = orderRow(idA, "TC-A", groupId, buyerId, 500_000L, 0L, 0L, 25_000L, 0L, 525_000L, "shp-a");
        Map<String, Object> rowB = orderRow(idB, "TC-B", groupId, buyerId, 300_000L, 0L, 0L, 20_000L, 0L, 320_000L, "shp-b");
        Map<String, Object> rowC = orderRow(idC, "TC-C", groupId, buyerId, 200_000L, 0L, 0L, 30_000L, 0L, 230_000L, "shp-c");

        when(repo.count("buyer_user_id", List.of(buyerId), null)).thenReturn(3L);
        when(repo.list("buyer_user_id", List.of(buyerId), null, 1, 20)).thenReturn(List.of(rowA, rowB, rowC));
        when(repo.find(idB, "buyer_user_id", List.of(buyerId))).thenReturn(rowB);
        when(repo.items(idB)).thenReturn(List.of());
        when(repo.vouchers(idB)).thenReturn(List.of());

        Map<String, Object> listRes = service.list("buyer_user_id", List.of(buyerId), null, 1, 20, false);
        List<Map<String, Object>> orders = (List<Map<String, Object>>) listRes.get("data");
        assertEquals(3, orders.size());

        long sumSubtotal = orders.stream().mapToLong(o -> (Long) o.get("subtotal")).sum();
        long sumShipping = orders.stream().mapToLong(o -> (Long) o.get("shipping_fee")).sum();
        long sumGrandTotal = orders.stream().mapToLong(o -> (Long) o.get("grand_total")).sum();
        assertEquals(1_000_000L, sumSubtotal);
        assertEquals(75_000L, sumShipping);
        assertEquals(1_075_000L, sumGrandTotal);
        assertEquals(groupId, orders.get(0).get("checkout_group_id"));
        assertEquals(25_000L, orders.get(0).get("net_shipping_fee"));
        assertEquals(20_000L, orders.get(1).get("net_shipping_fee"));
        assertEquals(30_000L, orders.get(2).get("net_shipping_fee"));

        Map<String, Object> detailB = (Map<String, Object>) service.detail(idB, "buyer_user_id", List.of(buyerId), false).get("data");
        Map<String, Object> amountsB = (Map<String, Object>) detailB.get("amounts");
        Map<String, Object> shipmentB = (Map<String, Object>) detailB.get("shipment");
        assertEquals(20_000L, amountsB.get("shipping_fee"));
        assertEquals(20_000L, amountsB.get("net_shipping_fee"));
        assertEquals(320_000L, amountsB.get("grand_total"));
        assertEquals("shp-b", shipmentB.get("shipment_id"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void voucherAndFreeshipAndZeroShippingOrderStayConsistent() {
        OrderReadRepository repo = mock(OrderReadRepository.class);
        OrderReadService service = new OrderReadService(repo, new ObjectMapper());
        UUID buyerId = UUID.randomUUID();
        UUID idWithFreeship = UUID.randomUUID();
        UUID idFreeShipOrder = UUID.randomUUID();
        String groupId = "019b2c3d-4e5f-7000-8000-000000000100";

        // Order 1: subtotal 400k, shop discount 50k, shipping 30k, freeship 15k => net shipping 15k, total 365k
        Map<String, Object> row1 = orderRow(idWithFreeship, "TC-1", groupId, buyerId,
                400_000L, 50_000L, 0L, 30_000L, 15_000L, 365_000L, "shp-1");
        // Order 2: subtotal 200k, no discount, shipping 0 (free shipping order) => total 200k
        Map<String, Object> row2 = orderRow(idFreeShipOrder, "TC-2", groupId, buyerId,
                200_000L, 0L, 0L, 0L, 0L, 200_000L, "shp-2");

        when(repo.find(idWithFreeship, "buyer_user_id", List.of(buyerId))).thenReturn(row1);
        when(repo.find(idFreeShipOrder, "buyer_user_id", List.of(buyerId))).thenReturn(row2);
        when(repo.items(idWithFreeship)).thenReturn(List.of());
        when(repo.items(idFreeShipOrder)).thenReturn(List.of());
        when(repo.vouchers(idWithFreeship)).thenReturn(List.of());
        when(repo.vouchers(idFreeShipOrder)).thenReturn(List.of());

        Map<String, Object> detail1 = (Map<String, Object>) service.detail(idWithFreeship, "buyer_user_id", List.of(buyerId), false).get("data");
        Map<String, Object> amounts1 = (Map<String, Object>) detail1.get("amounts");
        assertEquals(30_000L, amounts1.get("shipping_fee"));
        assertEquals(15_000L, amounts1.get("freeship_discount"));
        assertEquals(15_000L, amounts1.get("net_shipping_fee"));
        assertEquals(365_000L, amounts1.get("grand_total"));

        Map<String, Object> detail2 = (Map<String, Object>) service.detail(idFreeShipOrder, "buyer_user_id", List.of(buyerId), false).get("data");
        Map<String, Object> amounts2 = (Map<String, Object>) detail2.get("amounts");
        assertEquals(0L, amounts2.get("shipping_fee"));
        assertEquals(0L, amounts2.get("net_shipping_fee"));
        assertEquals(200_000L, amounts2.get("grand_total"));
    }

    private Map<String, Object> orderRow(UUID id, String orderNumber, String groupId, UUID buyerId,
            long subtotal, long shopDiscount, long platformDiscount, long shippingFee,
            long freeshipDiscount, long grandTotal, String shipmentId) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id.toString());
        row.put("order_number", orderNumber);
        row.put("checkout_group_id", groupId);
        row.put("buyer_user_id", buyerId.toString());
        row.put("shop_id", UUID.randomUUID().toString());
        row.put("shop_name_snapshot", "Shop " + orderNumber);
        row.put("status", "SHIPPED");
        row.put("payment_method", "VNPAY");
        row.put("payment_status", "SUCCESS");
        row.put("payment_id", UUID.randomUUID().toString());
        row.put("shipment_id", shipmentId);
        row.put("shipment_status", "CREATED");
        row.put("carrier", "MOCK");
        row.put("tracking_code", "TRK-" + orderNumber);
        row.put("address_snapshot", "{\"recipient_name\":\"Nguyen Van A\",\"phone\":\"0901234567\",\"line1\":\"123 Le Loi\",\"ward\":\"Ben Nghe\",\"province\":\"TP.HCM\"}");
        row.put("subtotal", subtotal);
        row.put("shop_discount", shopDiscount);
        row.put("platform_discount", platformDiscount);
        row.put("shipping_fee", shippingFee);
        row.put("freeship_discount", freeshipDiscount);
        row.put("discount", shopDiscount + platformDiscount);
        row.put("tax", 0L);
        row.put("grand_total", grandTotal);
        row.put("absorbed_amount", 0L);
        row.put("version", 1L);
        row.put("created_at", Instant.now());
        row.put("placed_at", Instant.now());
        return row;
    }
}
