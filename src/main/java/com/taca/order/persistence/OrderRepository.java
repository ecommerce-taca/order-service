package com.taca.order.persistence;

import com.taca.order.domain.OrderAmounts;
import com.taca.order.domain.OrderAggregate;
import com.taca.order.domain.InventoryCommitIntent;
import com.taca.order.domain.OrderHistory;
import com.taca.order.domain.OutboxEvent;
import com.taca.order.domain.OrderSnapshot;
import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.OrderStateMachine;
import com.taca.order.domain.PaymentStatus;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import java.sql.Timestamp;
import java.util.List;

@Repository
public class OrderRepository {
    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public Optional<OrderSnapshot> findById(UUID id) {
        return jdbc.query("SELECT * FROM orders WHERE id = ?", this::map, UuidBinary.encode(id))
                .stream().findFirst();
    }

    @Transactional
    public void saveGraph(OrderAggregate graph, OrderHistory history, OutboxEvent event,
                          InventoryCommitIntent commitIntent) {
        OrderSnapshot order = graph.order();
        if (order.status() == OrderStatus.PENDING_INVENTORY
                && (commitIntent == null || !order.id().equals(commitIntent.orderId())))
            throw new IllegalArgumentException("COD requires durable commit intent");
        if (order.status() != OrderStatus.PENDING_INVENTORY && commitIntent != null)
            throw new IllegalArgumentException("Only COD uses commit intent");
        requireEvents(order.id(), history, event);
        if (history.type() != OrderHistory.Type.STATUS_CHANGED || history.fromStatus() != null
                || history.toStatus() != order.status())
            throw new IllegalArgumentException("Create history must describe initial state");
        if (!"order.created".equals(event.eventType()) || order.version() != 0)
            throw new IllegalArgumentException("New order requires order.created and version 0");
        OrderAmounts a = order.amounts();
        jdbc.update("INSERT INTO orders (id, order_number, checkout_group_id, buyer_user_id, buyer_email, shop_id, shop_name_snapshot, status, subtotal, shop_discount, platform_discount, shipping_fee, freeship_discount, discount, tax, grand_total, absorbed_amount, payment_method, payment_status, address_snapshot, created_at, placed_at, updated_at, version) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                UuidBinary.encode(order.id()), order.orderNumber(), UuidBinary.encode(order.checkoutGroupId()),
                UuidBinary.encode(order.buyerUserId()), order.buyerEmail(), UuidBinary.encode(order.shopId()),
                order.shopNameSnapshot(), order.status().name(), a.subtotal(), a.shopDiscount(),
                a.platformDiscount(), a.shippingFee(), a.freeshipDiscount(), a.discount(), a.tax(),
                a.grandTotal(), a.absorbedAmount(), order.paymentMethod(), order.paymentStatus().name(),
                order.addressSnapshot(), Timestamp.from(order.createdAt()), Timestamp.from(order.createdAt()),
                Timestamp.from(order.createdAt()), order.version());
        for (var item : graph.items()) {
            jdbc.update("INSERT INTO order_items (id, order_id, product_id, sku_id, shop_id, title_snapshot, variant_label_snapshot, seller_sku_snapshot, unit_price, quantity, line_total, tax_rate_bps, tax_amount, discount_allocated, weight_gram, length_mm, width_mm, height_mm, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    UuidBinary.encode(item.id()), UuidBinary.encode(item.orderId()), UuidBinary.encode(item.productId()),
                    UuidBinary.encode(item.skuId()), UuidBinary.encode(item.shopId()), item.titleSnapshot(),
                    item.variantLabelSnapshot(), item.sellerSkuSnapshot(), item.unitPrice(), item.quantity(),
                    item.lineTotal(), item.taxRateBps(), item.taxAmount(), item.discountAllocated(),
                    item.weightGram(), item.lengthMm(), item.widthMm(), item.heightMm(),
                    Timestamp.from(order.createdAt()));
        }
        for (var voucher : graph.vouchers()) {
            jdbc.update("INSERT INTO order_vouchers (id, order_id, voucher_id, scope, code_snapshot, discount_amount, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)",
                    UuidBinary.encode(voucher.id()), UuidBinary.encode(voucher.orderId()), UuidBinary.encode(voucher.voucherId()),
                    voucher.scope().name(), voucher.codeSnapshot(), voucher.discountAmount(),
                    Timestamp.from(order.createdAt()), Timestamp.from(order.createdAt()));
        }
        var invoice = graph.invoice();
        jdbc.update("INSERT INTO invoices (id, order_id, invoice_number, status, total_amount, tax_breakdown, pdf_url, issued_at, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                UuidBinary.encode(invoice.id()), UuidBinary.encode(invoice.orderId()), invoice.invoiceNumber(),
                invoice.status().name(), invoice.totalAmount(), invoice.taxBreakdown(), invoice.pdfUrl(),
                invoice.issuedAt() == null ? null : Timestamp.from(invoice.issuedAt()),
                Timestamp.from(order.createdAt()), Timestamp.from(order.createdAt()));
        if (commitIntent != null) {
            jdbc.update("INSERT INTO inventory_commit_intents (order_id,reservation_id,idempotency_key,status,reservation_expires_at,created_at,updated_at) VALUES (?,?,?,'PENDING',?,?,?)",
                    UuidBinary.encode(commitIntent.orderId()), UuidBinary.encode(commitIntent.reservationId()),
                    commitIntent.idempotencyKey(), Timestamp.from(commitIntent.reservationExpiresAt()),
                    Timestamp.from(order.createdAt()), Timestamp.from(order.createdAt()));
        }
        insertHistory(history);
        insertOutbox(event);
    }

    @Transactional
    public void transition(UUID id, long expectedVersion, OrderStatus from, OrderStatus to,
                           Instant now, OrderHistory history, OutboxEvent event) {
        OrderStateMachine.requireTransition(from, to);
        requireEvents(id, history, event);
        if (history.type() != OrderHistory.Type.STATUS_CHANGED || history.fromStatus() != from
                || history.toStatus() != to || !history.occurredAt().equals(now))
            throw new IllegalArgumentException("History does not describe transition");
        String guard = to == OrderStatus.CONFIRMED
                ? " AND EXISTS (SELECT 1 FROM inventory_commit_intents i WHERE i.order_id = orders.id AND i.status = 'COMMITTED')"
                : "";
        if (from == OrderStatus.PENDING_PAYMENT && to == OrderStatus.CONFIRMED)
            guard += " AND payment_status='SUCCESS'";
        int updated = jdbc.update("UPDATE orders SET status = ?, version = version + 1, updated_at = ? "
                        + "WHERE id = ? AND version = ? AND status = ?" + guard,
                to.name(), Timestamp.from(now), UuidBinary.encode(id), expectedVersion, from.name());
        if (updated != 1) throw new IllegalStateException("Order version or status changed");
        insertHistory(history);
        insertOutbox(event);
    }

    @Transactional
    public void markInventoryCommitted(UUID orderId, UUID reservationId, Instant committedAt) {
        int updated = jdbc.update("UPDATE inventory_commit_intents SET status='COMMITTED', committed_at=?, updated_at=? WHERE order_id=? AND reservation_id=? AND status='PENDING'",
                Timestamp.from(committedAt), Timestamp.from(committedAt), UuidBinary.encode(orderId),
                UuidBinary.encode(reservationId));
        if (updated != 1) throw new IllegalStateException("Commit intent missing, expired or already resolved");
    }

    @Transactional
    public void markInventoryExpired(UUID orderId, UUID reservationId, Instant now) {
        int updated = jdbc.update("UPDATE inventory_commit_intents SET status='EXPIRED', updated_at=? WHERE order_id=? AND reservation_id=? AND status='PENDING' AND reservation_expires_at<=?",
                Timestamp.from(now), UuidBinary.encode(orderId), UuidBinary.encode(reservationId), Timestamp.from(now));
        if (updated != 1) throw new IllegalStateException("Commit intent not due for expiry");
    }

    @Transactional
    public void markInventoryUnavailable(UUID orderId, UUID reservationId, Instant now) {
        int updated = jdbc.update("UPDATE inventory_commit_intents SET status='EXPIRED', updated_at=? WHERE order_id=? AND reservation_id=? AND status='PENDING'",
                Timestamp.from(now), UuidBinary.encode(orderId), UuidBinary.encode(reservationId));
        if (updated != 1) throw new IllegalStateException("Commit intent not pending");
    }

    public List<OrderHistory> findHistory(UUID orderId) {
        return jdbc.query("SELECT * FROM order_status_history WHERE order_id = ? ORDER BY occurred_at, id",
                (rs, row) -> new OrderHistory(UuidBinary.decode(rs.getBytes("id")),
                        UuidBinary.decode(rs.getBytes("order_id")), OrderHistory.Type.valueOf(rs.getString("type")),
                        statusOrNull(rs.getString("from_status")), statusOrNull(rs.getString("to_status")),
                        OrderHistory.Source.valueOf(rs.getString("source")), rs.getString("detail"),
                        rs.getTimestamp("occurred_at").toInstant()), UuidBinary.encode(orderId));
    }

    private static OrderStatus statusOrNull(String value) {
        return value == null ? null : OrderStatus.valueOf(value);
    }

    private static void requireEvents(UUID orderId, OrderHistory history, OutboxEvent event) {
        if (history == null || event == null || !orderId.equals(history.orderId())
                || !orderId.equals(event.aggregateId()))
            throw new IllegalArgumentException("History/outbox must belong to order");
    }

    private void insertHistory(OrderHistory history) {
        jdbc.update("INSERT INTO order_status_history (id, order_id, type, from_status, to_status, source, detail, occurred_at) VALUES (?,?,?,?,?,?,?,?)",
                UuidBinary.encode(history.id()), UuidBinary.encode(history.orderId()), history.type().name(),
                history.fromStatus() == null ? null : history.fromStatus().name(),
                history.toStatus() == null ? null : history.toStatus().name(), history.source().name(),
                history.detail(), Timestamp.from(history.occurredAt()));
    }

    private void insertOutbox(OutboxEvent event) {
        jdbc.update("INSERT INTO outbox_events (event_id, aggregate_type, aggregate_id, event_type, schema_version, payload, occurred_at, attempt_count) VALUES (?,?,?,?,?,?,?,0)",
                UuidBinary.encode(event.eventId()), event.aggregateType(), UuidBinary.encode(event.aggregateId()),
                event.eventType(), event.schemaVersion(), event.payload(), Timestamp.from(event.occurredAt()));
    }

    @Transactional
    public void appendOutbox(OutboxEvent event) {
        insertOutbox(event);
    }

    private OrderSnapshot map(ResultSet rs, int row) throws SQLException {
        return new OrderSnapshot(UuidBinary.decode(rs.getBytes("id")), rs.getString("order_number"),
                UuidBinary.decode(rs.getBytes("checkout_group_id")), UuidBinary.decode(rs.getBytes("buyer_user_id")),
                rs.getString("buyer_email"), UuidBinary.decode(rs.getBytes("shop_id")),
                rs.getString("shop_name_snapshot"), OrderStatus.valueOf(rs.getString("status")),
                new OrderAmounts(rs.getLong("subtotal"), rs.getLong("shop_discount"),
                        rs.getLong("platform_discount"), rs.getLong("shipping_fee"),
                        rs.getLong("freeship_discount"), rs.getLong("discount"),
                        rs.getLong("tax"), rs.getLong("grand_total"), rs.getLong("absorbed_amount")),
                rs.getString("payment_method"), PaymentStatus.valueOf(rs.getString("payment_status")),
                rs.getString("address_snapshot"), rs.getLong("version"),
                rs.getTimestamp("created_at").toInstant());
    }
}
