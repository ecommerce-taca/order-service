package com.taca.order.read;

import com.taca.order.internal.OrderRequestException;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AdminOrderReadControllerTest {

    @Test
    void requireAdminRead_allowsSuperAdminFinanceAndSupport() {
        String uid = UUID.randomUUID().toString();
        AdminOrderReadController.requireAdminRead(uid, "SUPER_ADMIN");
        AdminOrderReadController.requireAdminRead(uid, "FINANCE_OPS");
        AdminOrderReadController.requireAdminRead(uid, "BUYER,SUPPORT_VIEWER");
    }

    @Test
    void requireAdminRead_rejectsBuyerOrMissingUser() {
        String uid = UUID.randomUUID().toString();
        assertThrows(OrderRequestException.class, () -> AdminOrderReadController.requireAdminRead(null, "SUPER_ADMIN"));
        assertThrows(OrderRequestException.class, () -> AdminOrderReadController.requireAdminRead(uid, "BUYER,SELLER"));
    }

    @Test
    void adminList_returnsSummaryWithPaymentAndShipment() {
        OrderReadRepository repo = mock(OrderReadRepository.class);
        OrderReadService service = new OrderReadService(repo, new ObjectMapper());
        AdminOrderReadController controller = new AdminOrderReadController(service);

        UUID orderId = UUID.randomUUID();
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", orderId.toString());
        row.put("order_number", "ORD-001");
        row.put("status", "CONFIRMED");
        row.put("payment_method", "VNPAY");
        row.put("payment_status", "PAID");
        row.put("shipment_status", "SHIPPING");
        row.put("carrier", "GHN");
        row.put("tracking_code", "TRK-123");
        row.put("shop_id", UUID.randomUUID().toString());
        row.put("shop_name_snapshot", "Taca Store");
        row.put("buyer_user_id", UUID.randomUUID().toString());
        row.put("address_snapshot", "{\"recipient_name\":\"Nguyen Van A\",\"phone\":\"0901234567\"}");
        row.put("grand_total", 150000L);
        row.put("placed_at", Instant.now());

        when(repo.countAll("CONFIRMED", "ORD")).thenReturn(1L);
        when(repo.listAll("CONFIRMED", "ORD", 1, 20)).thenReturn(List.of(row));

        Map<String, Object> res = controller.list(UUID.randomUUID().toString(), "SUPER_ADMIN", "CONFIRMED", "ORD", 1, 20);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> data = (List<Map<String, Object>>) res.get("data");
        assertEquals(1, data.size());
        assertEquals("ORD-001", data.get(0).get("order_number"));
        assertEquals("TRK-123", ((Map<?, ?>) data.get(0).get("shipment")).get("tracking_code"));
    }
}
