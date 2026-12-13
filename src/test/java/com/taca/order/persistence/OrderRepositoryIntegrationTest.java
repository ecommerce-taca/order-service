package com.taca.order.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.taca.order.domain.*;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DataAccessException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

@Testcontainers
@SpringBootTest(properties = {"server.port=0", "spring.config.import="})
class OrderRepositoryIntegrationTest {
    @Container static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    @Autowired OrderRepository repository;
    @Autowired JdbcTemplate jdbc;

    @Test void storesCompleteGraphAndHistoryAndOutbox() {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null);
        assertTrue(repository.findById(graph.order().id()).isPresent());
        assertEquals(1, count("order_items", "order_id", graph.order().id()));
        assertEquals(2, count("order_vouchers", "order_id", graph.order().id()));
        assertEquals(1, count("invoices", "order_id", graph.order().id()));
        assertEquals(1, repository.findHistory(graph.order().id()).size());
        assertEquals(1, count("outbox_events", "aggregate_id", graph.order().id()));
    }

    @Test void rollsBackEveryTableWhenOutboxInsertFails() {
        var graph = graph();
        assertThrows(DataIntegrityViolationException.class, () -> repository.saveGraph(graph,
                history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "invalid-json"), null));
        assertTrue(repository.findById(graph.order().id()).isEmpty());
        for (String table : List.of("order_items", "order_vouchers", "invoices", "order_status_history", "outbox_events"))
            assertEquals(0, count(table, table.equals("outbox_events") ? "aggregate_id" : "order_id", graph.order().id()));
    }

    @Test void enforcesUniqueForeignKeyAndMoneyChecks() {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null);
        assertThrows(DataAccessException.class, () -> jdbc.update(
                "UPDATE orders SET grand_total = -1 WHERE id = ?", UuidBinary.encode(graph.order().id())));
        assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(
                "INSERT INTO order_items (id,order_id,product_id,sku_id,shop_id,title_snapshot,unit_price,quantity,line_total,tax_rate_bps,tax_amount,discount_allocated,created_at) VALUES (?,?,?,?,?,?,1,1,1,0,0,0,NOW(6))",
                UuidBinary.encode(UUID.randomUUID()), UuidBinary.encode(UUID.randomUUID()),
                UuidBinary.encode(UUID.randomUUID()), UuidBinary.encode(UUID.randomUUID()),
                UuidBinary.encode(graph.order().shopId()), "orphan"));
        assertThrows(DataIntegrityViolationException.class, () -> jdbc.update(
                "INSERT INTO order_vouchers (id,order_id,voucher_id,scope,code_snapshot,discount_amount,created_at,updated_at) VALUES (?,?,?,'SHOP','DUP',0,NOW(6),NOW(6))",
                UuidBinary.encode(UUID.randomUUID()), UuidBinary.encode(graph.order().id()), UuidBinary.encode(UUID.randomUUID())));
        assertThrows(DataIntegrityViolationException.class, () -> repository.saveGraph(graph,
                history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null));
    }

    @Test void versionConflictDoesNotAppendHistoryOrOutbox() {
        var graph = graph();
        repository.saveGraph(graph, history(graph, UUID.randomUUID()), event(graph, UUID.randomUUID(), "{}"), null);
        Instant now = Instant.parse("2026-01-01T00:01:00Z");
        var history = new OrderHistory(UUID.randomUUID(), graph.order().id(), OrderHistory.Type.STATUS_CHANGED,
                OrderStatus.PENDING_PAYMENT, OrderStatus.CONFIRMED, OrderHistory.Source.PAYMENT, null, now);
        var event = new OutboxEvent(UUID.randomUUID(), "ORDER", graph.order().id(), "order.processing", 1, "{}", now);
        repository.transition(graph.order().id(), 0, OrderStatus.PENDING_PAYMENT, OrderStatus.CONFIRMED, now, history, event);
        assertThrows(IllegalStateException.class, () -> repository.transition(graph.order().id(), 0,
                OrderStatus.PENDING_PAYMENT, OrderStatus.CONFIRMED, now,
                new OrderHistory(UUID.randomUUID(), graph.order().id(), OrderHistory.Type.STATUS_CHANGED,
                        OrderStatus.PENDING_PAYMENT, OrderStatus.CONFIRMED, OrderHistory.Source.PAYMENT, null, now),
                new OutboxEvent(UUID.randomUUID(), "ORDER", graph.order().id(), "order.processing", 1, "{}", now)));
        assertEquals(2, repository.findHistory(graph.order().id()).size());
        assertEquals(2, count("outbox_events", "aggregate_id", graph.order().id()));
    }

    @Test void codCannotConfirmBeforeInventoryCommit() {
        var baseline = graph();
        var base = baseline.order();
        var cod = new OrderSnapshot(base.id(), base.orderNumber(), base.checkoutGroupId(), base.buyerUserId(),
                base.buyerEmail(), base.shopId(), base.shopNameSnapshot(), OrderStatus.PENDING_INVENTORY,
                base.amounts(), "COD", PaymentStatus.PENDING_COD, base.addressSnapshot(), 0, base.createdAt());
        var graph = new OrderAggregate(cod, baseline.items(), baseline.vouchers(), baseline.invoice());
        UUID reservationId = UuidV7.generate();
        var intent = new InventoryCommitIntent(cod.id(), reservationId, "commit-" + cod.id(),
                cod.createdAt().plusSeconds(900));
        assertThrows(IllegalArgumentException.class, () -> repository.saveGraph(graph,
                history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), null));
        repository.saveGraph(graph, history(graph, UuidV7.generate()), event(graph, UuidV7.generate(), "{}"), intent);
        Instant confirmedAt = cod.createdAt().plusSeconds(30);
        var history = new OrderHistory(UuidV7.generate(), cod.id(), OrderHistory.Type.STATUS_CHANGED,
                OrderStatus.PENDING_INVENTORY, OrderStatus.CONFIRMED, OrderHistory.Source.SYSTEM, null, confirmedAt);
        var event = new OutboxEvent(UuidV7.generate(), "ORDER", cod.id(), "order.confirmed", 1, "{}", confirmedAt);
        assertThrows(IllegalStateException.class, () -> repository.transition(cod.id(), 0,
                OrderStatus.PENDING_INVENTORY, OrderStatus.CONFIRMED, confirmedAt, history, event));
        assertEquals(OrderStatus.PENDING_INVENTORY, repository.findById(cod.id()).orElseThrow().status());
        repository.markInventoryCommitted(cod.id(), reservationId, confirmedAt);
        repository.transition(cod.id(), 0, OrderStatus.PENDING_INVENTORY, OrderStatus.CONFIRMED,
                confirmedAt, history, event);
        assertEquals(OrderStatus.CONFIRMED, repository.findById(cod.id()).orElseThrow().status());
        assertEquals(2, repository.findHistory(cod.id()).size());
    }

    private int count(String table, String column, UUID id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE " + column + " = ?",
                Integer.class, UuidBinary.encode(id));
    }

    private static OrderAggregate graph() {
        UUID id = UuidV7.generate(), shop = UUID.randomUUID();
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        var snapshot = new OrderSnapshot(id, "ORD-" + UUID.randomUUID().toString().substring(0, 24), UuidV7.generate(),
                UUID.randomUUID(), "buyer@example.test", shop, "Shop", OrderStatus.PENDING_PAYMENT,
                new OrderAmounts(1000, 100, 0, 20, 10, 100, 50, 910, 0),
                "VNPAY", PaymentStatus.PENDING, "{}", 0, now);
        var item = new OrderItem(UuidV7.generate(), id, UUID.randomUUID(), UUID.randomUUID(), shop,
                "Product", null, null, 1000, 1, 1000, 500, 50, 100);
        var voucher = new OrderVoucher(UUID.randomUUID(), id, UUID.randomUUID(),
                OrderVoucher.Scope.SHOP, "SAVE", 100);
        var free = new OrderVoucher(UUID.randomUUID(), id, UUID.randomUUID(),
                OrderVoucher.Scope.FREESHIP, "SHIP", 10);
        return new OrderAggregate(snapshot, List.of(item), List.of(voucher, free),
                new Invoice(UUID.randomUUID(), id, null, Invoice.Status.PENDING, 910, "{}", null, null));
    }

    private static OrderHistory history(OrderAggregate graph, UUID id) {
        return new OrderHistory(id, graph.order().id(), OrderHistory.Type.STATUS_CHANGED, null,
                graph.order().status(), OrderHistory.Source.ORDER, null, graph.order().createdAt());
    }

    private static OutboxEvent event(OrderAggregate graph, UUID id, String payload) {
        return new OutboxEvent(id, "ORDER", graph.order().id(), "order.created", 1,
                payload, graph.order().createdAt());
    }
}
