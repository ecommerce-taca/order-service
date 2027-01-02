package com.taca.order.read;

import com.taca.order.persistence.UuidBinary;
import com.taca.order.fulfillment.ShipmentIdCodec;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class OrderReadRepository {
    private final JdbcTemplate jdbc;

    public OrderReadRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public List<Map<String, Object>> list(String ownerColumn, List<UUID> owners, String status, int page, int size) {
        List<Object> args = new java.util.ArrayList<>(owners.stream().map(UuidBinary::encode).toList());
        if (status != null) args.add(status);
        args.add(size); args.add((page - 1) * size);
        return jdbc.query("SELECT * FROM orders WHERE " + where(ownerColumn, owners.size(), status)
                + " ORDER BY placed_at DESC,id DESC LIMIT ? OFFSET ?", (rs, row) -> row(rs), args.toArray());
    }

    public long count(String ownerColumn, List<UUID> owners, String status) {
        List<Object> args = new java.util.ArrayList<>(owners.stream().map(UuidBinary::encode).toList());
        if (status != null) args.add(status);
        Long total = jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE " + where(ownerColumn, owners.size(), status),
                Long.class, args.toArray());
        return total == null ? 0 : total;
    }

    public Map<String, Object> find(UUID id, String ownerColumn, List<UUID> owners) {
        List<Object> args = new java.util.ArrayList<>(); args.add(UuidBinary.encode(id));
        owners.forEach(owner -> args.add(UuidBinary.encode(owner)));
        return jdbc.query("SELECT * FROM orders WHERE id=? AND " + where(ownerColumn, owners.size(), null),
                (rs, row) -> row(rs), args.toArray()).stream().findFirst().orElse(null);
    }

    public List<Map<String, Object>> listAll(String status, String q, int page, int size) {
        List<Object> args = new java.util.ArrayList<>();
        String clause = adminWhere(status, q, args);
        args.add(size);
        args.add((page - 1) * size);
        return jdbc.query("SELECT * FROM orders" + clause
                + " ORDER BY placed_at DESC,id DESC LIMIT ? OFFSET ?", (rs, row) -> row(rs), args.toArray());
    }

    public long countAll(String status, String q) {
        List<Object> args = new java.util.ArrayList<>();
        String clause = adminWhere(status, q, args);
        Long total = jdbc.queryForObject("SELECT COUNT(*) FROM orders" + clause, Long.class, args.toArray());
        return total == null ? 0 : total;
    }

    public Map<String, Object> findById(UUID id) {
        return jdbc.query("SELECT * FROM orders WHERE id=?", (rs, row) -> row(rs), UuidBinary.encode(id))
                .stream().findFirst().orElse(null);
    }

    private static String adminWhere(String status, String q, List<Object> args) {
        List<String> conditions = new java.util.ArrayList<>();
        if (status != null) {
            conditions.add("status=?");
            args.add(status);
        }
        if (q != null && !q.isBlank()) {
            String like = "%" + q.strip().toLowerCase() + "%";
            conditions.add("(LOWER(order_number) LIKE ? OR LOWER(shop_name_snapshot) LIKE ? OR LOWER(COALESCE(tracking_code,'')) LIKE ?)");
            args.add(like);
            args.add(like);
            args.add(like);
        }
        return conditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", conditions);
    }

    private static String where(String ownerColumn, int count, String status) {
        if (!ownerColumn.equals("buyer_user_id") && !ownerColumn.equals("shop_id")) throw new IllegalArgumentException("Invalid owner column");
        if (count < 1) throw new IllegalArgumentException("Empty scope");
        return ownerColumn + " IN (" + String.join(",", java.util.Collections.nCopies(count, "?")) + ")"
                + (status == null ? "" : " AND status=?");
    }

    public List<Map<String, Object>> items(UUID id) {
        return jdbc.query("SELECT * FROM order_items WHERE order_id=? ORDER BY created_at,id", (rs, row) -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("order_item_id", uuid(rs, "id")); m.put("product_id", uuid(rs, "product_id"));
            m.put("sku_id", uuid(rs, "sku_id")); m.put("title_snapshot", rs.getString("title_snapshot"));
            m.put("variant_label_snapshot", rs.getString("variant_label_snapshot"));
            m.put("unit_price_snapshot", rs.getLong("unit_price")); m.put("quantity", rs.getInt("quantity"));
            m.put("line_total", rs.getLong("line_total")); return m;
        }, UuidBinary.encode(id));
    }

    public List<Map<String, Object>> vouchers(UUID id) {
        return jdbc.query("SELECT voucher_id,scope,code_snapshot,discount_amount FROM order_vouchers WHERE order_id=? ORDER BY scope",
                (rs, row) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("voucher_id", uuid(rs, "voucher_id"));
                    String scope = rs.getString(2);
                    m.put("scope", scope);
                    m.put("code", rs.getString(3));
                    m.put("discount_amount", rs.getLong(4));
                    m.put("funding_source", "SHOP".equals(scope) ? "SHOP" : "PLATFORM");
                    return m;
                }, UuidBinary.encode(id));
    }

    public List<Map<String, Object>> timeline(UUID id) {
        return jdbc.query("SELECT to_status,occurred_at,source FROM order_status_history WHERE order_id=? AND type='STATUS_CHANGED' ORDER BY occurred_at,id",
                (rs, row) -> Map.of("status", rs.getString(1), "occurred_at", time(rs, "occurred_at"), "source", rs.getString(3)), UuidBinary.encode(id));
    }

    public Map<String, Object> invoice(UUID id) {
        return jdbc.query("SELECT * FROM invoices WHERE order_id=?", (rs, row) -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("invoice_id", uuid(rs, "id")); m.put("order_id", uuid(rs, "order_id"));
            m.put("status", rs.getString("status")); m.put("invoice_number", rs.getString("invoice_number"));
            m.put("total_amount", rs.getLong("total_amount")); m.put("tax_breakdown", rs.getString("tax_breakdown"));
            m.put("pdf_url", rs.getString("pdf_url"));
            var issued = rs.getTimestamp("issued_at"); m.put("issued_at", issued == null ? null : issued.toInstant());
            return m;
        }, UuidBinary.encode(id)).stream().findFirst().orElse(null);
    }

    public Map<String, Object> shipmentCreateFailure(UUID id) {
        return jdbc.query("SELECT status,last_error,attempt_count,updated_at FROM shipment_create_intents WHERE order_id=? AND status='FAILED'",
                (rs, row) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("status", rs.getString("status"));
                    m.put("last_error", rs.getString("last_error"));
                    m.put("attempt_count", rs.getInt("attempt_count"));
                    m.put("updated_at", time(rs, "updated_at"));
                    return m;
                }, UuidBinary.encode(id)).stream().findFirst().orElse(null);
    }

    private static Map<String, Object> row(ResultSet rs) throws SQLException {
        Map<String, Object> m = new LinkedHashMap<>();
        for (String key : List.of("id", "checkout_group_id", "buyer_user_id", "shop_id", "payment_id"))
            m.put(key, uuid(rs, key));
        byte[] shipment = rs.getBytes("shipment_id");
        m.put("shipment_id", shipment == null ? null : ShipmentIdCodec.format(UuidBinary.decode(shipment)));
        for (String key : List.of("order_number", "shop_name_snapshot", "status", "payment_method", "payment_status",
                "address_snapshot", "shipment_status", "carrier", "tracking_code")) m.put(key, rs.getString(key));
        for (String key : List.of("subtotal", "shop_discount", "platform_discount", "shipping_fee", "freeship_discount",
                "discount", "tax", "grand_total", "absorbed_amount", "version")) m.put(key, rs.getLong(key));
        m.put("created_at", time(rs, "created_at")); m.put("placed_at", time(rs, "placed_at"));
        var shipmentDelivered = rs.getTimestamp("shipment_delivered_at");
        m.put("shipment_delivered_at", shipmentDelivered == null ? null : shipmentDelivered.toInstant());
        var delivered = rs.getTimestamp("delivered_at");
        m.put("delivered_at", delivered == null ? null : delivered.toInstant());
        return m;
    }

    private static String uuid(ResultSet rs, String key) throws SQLException {
        byte[] bytes = rs.getBytes(key); return bytes == null ? null : UuidBinary.decode(bytes).toString();
    }
    private static Instant time(ResultSet rs, String key) throws SQLException { return rs.getTimestamp(key).toInstant(); }
}
