package com.taca.order.read;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.taca.order.domain.OrderStatus;
import com.taca.order.internal.OrderRequestException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional(readOnly = true)
public class OrderReadService {
    private final OrderReadRepository repository;
    private final ObjectMapper json;

    public OrderReadService(OrderReadRepository repository, ObjectMapper json) {
        this.repository = repository; this.json = json;
    }

    public Map<String, Object> list(String ownerColumn, List<UUID> owners, String status, int page, int size, boolean seller) {
        if (page < 1 || size < 1 || size > 100 || page > Integer.MAX_VALUE / size)
            throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "page/size không hợp lệ");
        String filter = status(status);
        long total = repository.count(ownerColumn, owners, filter);
        List<Map<String, Object>> data = repository.list(ownerColumn, owners, filter, page, size).stream()
                .map(row -> summary(row, seller)).toList();
        return Map.of("data", data, "meta", Map.of("request_id", requestId(), "page", page, "size", size,
                "total", total, "total_pages", (total + size - 1) / size));
    }

    public Map<String, Object> detail(UUID id, String ownerColumn, List<UUID> owners, boolean seller) {
        Map<String, Object> row = owned(id, ownerColumn, owners);
        return buildDetailResponse(id, row, seller);
    }

    public Map<String, Object> adminList(String status, String q, int page, int size) {
        if (page < 1 || size < 1 || size > 100 || page > Integer.MAX_VALUE / size)
            throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "page/size không hợp lệ");
        String filter = status(status);
        String query = (q == null || q.isBlank()) ? null : q.strip();
        long total = repository.countAll(filter, query);
        List<Map<String, Object>> data = repository.listAll(filter, query, page, size).stream()
                .map(row -> {
                    Map<String, Object> m = summary(row, true);
                    m.put("shop_id", row.get("shop_id"));
                    m.put("shop_name", row.get("shop_name_snapshot"));
                    m.put("buyer_user_id", row.get("buyer_user_id"));
                    Map<String, Object> shipment = new LinkedHashMap<>();
                    shipment.put("status", row.get("shipment_status") == null ? "NOT_CREATED" : row.get("shipment_status"));
                    shipment.put("carrier", row.get("carrier"));
                    shipment.put("tracking_code", row.get("tracking_code"));
                    m.put("shipment", shipment);
                    return m;
                }).toList();
        return Map.of("data", data, "meta", Map.of("request_id", requestId(), "page", page, "size", size,
                "total", total, "total_pages", total == 0 ? 1 : (total + size - 1) / size));
    }

    public Map<String, Object> adminDetail(UUID id) {
        Map<String, Object> row = repository.findById(id);
        if (row == null) throw error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn hàng");
        Map<String, Object> res = buildDetailResponse(id, row, true);
        @SuppressWarnings("unchecked")
        Map<String, Object> data = (Map<String, Object>) res.get("data");
        @SuppressWarnings("unchecked")
        Map<String, Object> amounts = (Map<String, Object>) data.get("amounts");
        amounts.put("absorbed_amount", row.get("absorbed_amount"));
        data.put("buyer_user_id", row.get("buyer_user_id"));
        data.put("timeline", repository.timeline(id));
        return res;
    }

    private Map<String, Object> buildDetailResponse(UUID id, Map<String, Object> row, boolean seller) {
        Map<String, Object> data = new LinkedHashMap<>(summary(row, seller));
        data.put("checkout_group_id", row.get("checkout_group_id")); data.put("version", row.get("version"));
        data.put("shop", Map.of("shop_id", row.get("shop_id"), "shop_name", row.get("shop_name_snapshot")));
        data.put("items", repository.items(id)); data.put("applied_vouchers", repository.vouchers(id));
        data.put("address_snapshot", address(row, seller));
        Map<String, Object> payment = new LinkedHashMap<>();
        payment.put("method", row.get("payment_method")); payment.put("status", row.get("payment_status"));
        payment.put("payment_id", row.get("payment_id")); data.put("payment", payment);
        Map<String, Object> shipment = new LinkedHashMap<>();
        shipment.put("shipment_id", row.get("shipment_id"));
        shipment.put("status", row.get("shipment_status") == null ? "NOT_CREATED" : row.get("shipment_status"));
        shipment.put("carrier", row.get("carrier")); shipment.put("tracking_code", row.get("tracking_code"));
        shipment.put("delivered_at", row.get("shipment_delivered_at"));
        if (seller) {
            Map<String, Object> createError = repository.shipmentCreateFailure(id);
            if (createError != null) shipment.put("create_error", createError);
        }
        data.put("shipment", shipment);
        data.put("delivered_at", row.get("delivered_at"));
        Map<String, Object> amounts = new LinkedHashMap<>();
        for (String key : List.of("subtotal", "shop_discount", "platform_discount", "shipping_fee", "freeship_discount",
                "discount", "tax", "grand_total")) amounts.put(key, row.get(key));
        if (row.get("shipping_fee") instanceof Number gross && row.get("freeship_discount") instanceof Number free)
            amounts.put("net_shipping_fee", gross.longValue() - free.longValue());
        amounts.put("currency", "VND"); data.put("amounts", amounts);
        data.put("created_at", row.get("created_at"));
        return Map.of("data", data, "meta", Map.of("request_id", requestId()));
    }

    public Map<String, Object> timeline(UUID id, UUID buyer) {
        Map<String, Object> row = owned(id, "buyer_user_id", List.of(buyer));
        return Map.of("data", Map.of("order_id", id, "status", row.get("status"), "timeline", repository.timeline(id)),
                "meta", Map.of("request_id", requestId()));
    }

    public Map<String, Object> invoice(UUID id, String ownerColumn, List<UUID> owners) {
        owned(id, ownerColumn, owners);
        Map<String, Object> invoice = repository.invoice(id);
        if (invoice == null || !"ISSUED".equals(invoice.get("status")))
            throw error("ORDER_INVOICE_NOT_READY", HttpStatus.CONFLICT, "Hóa đơn chưa phát hành");
        return Map.of("data", invoice, "meta", Map.of("request_id", requestId()));
    }

    private Map<String, Object> owned(UUID id, String column, List<UUID> owners) {
        Map<String, Object> row = repository.find(id, column, owners);
        if (row == null) throw error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn hàng");
        return row;
    }

    private Map<String, Object> summary(Map<String, Object> row, boolean seller) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("order_id", row.get("id")); m.put("order_number", row.get("order_number"));
        if (row.get("checkout_group_id") != null) m.put("checkout_group_id", row.get("checkout_group_id"));
        m.put("status", row.get("status")); m.put("payment", Map.of("method", row.get("payment_method"), "status", row.get("payment_status")));
        if (seller) m.put("buyer_name_masked", address(row, true).get("recipient_name_masked"));
        if (row.get("subtotal") != null) m.put("subtotal", row.get("subtotal"));
        if (row.get("shipping_fee") != null) m.put("shipping_fee", row.get("shipping_fee"));
        if (row.get("freeship_discount") != null) m.put("freeship_discount", row.get("freeship_discount"));
        if (row.get("shipping_fee") instanceof Number gross && row.get("freeship_discount") instanceof Number free)
            m.put("net_shipping_fee", gross.longValue() - free.longValue());
        if (row.get("discount") != null) m.put("discount", row.get("discount"));
        m.put("grand_total", row.get("grand_total")); m.put("currency", "VND"); m.put("placed_at", row.get("placed_at"));
        return m;
    }

    private Map<String, Object> address(Map<String, Object> row, boolean seller) {
        try {
            JsonNode node = json.readTree((String) row.get("address_snapshot"));
            Map<String, Object> m = new LinkedHashMap<>();
            String name = node.path("recipient_name").asText("");
            if (seller) m.put("recipient_name_masked", maskName(name)); else m.put("recipient_name", name);
            m.put("phone_masked", maskPhone(node.path("phone").asText("")));
            for (String key : List.of("line1", "ward", "district", "province"))
                if (node.hasNonNull(key)) m.put(key, node.get(key).asText());
            return m;
        } catch (Exception ex) { throw new IllegalStateException("Invalid stored address snapshot", ex); }
    }

    private static String maskPhone(String phone) {
        if (phone.length() < 7) return "***";
        return phone.substring(0, 2) + "****" + phone.substring(phone.length() - 3);
    }
    private static String maskName(String name) {
        String[] words = name.trim().split("\\s+");
        if (name.isBlank()) return "***";
        if (words.length == 1) return words[0].charAt(0) + "***";
        StringBuilder result = new StringBuilder(words[0]);
        for (int i = 1; i < words.length; i++) result.append(" ").append(words[i].charAt(0)).append(".");
        return result.toString();
    }
    private static String status(String value) {
        if (value == null || value.isBlank()) return null;
        try { return OrderStatus.valueOf(value).name(); }
        catch (IllegalArgumentException ex) { throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "status không hợp lệ"); }
    }
    private static String requestId() { String value = MDC.get("request_id"); return value == null ? "unknown" : value; }
    private static OrderRequestException error(String code, HttpStatus status, String message) {
        return new OrderRequestException(code, status, message);
    }
}
