package com.taca.order.domain;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class OrderAggregateTest {
    private final UUID orderId = UuidV7.generate();
    private final UUID shopId = UuidV7.generate();
    private final Instant now = Instant.parse("2026-01-01T00:00:00Z");

    @Test void validSnapshotAndWrongShopOrOrder() {
        assertDoesNotThrow(() -> graph(item(orderId, shopId, 1000), vouchers(), invoice(910)));
        assertThrows(IllegalArgumentException.class,
                () -> graph(item(UuidV7.generate(), shopId, 1000), vouchers(), invoice(910)));
        assertThrows(IllegalArgumentException.class,
                () -> graph(item(orderId, UuidV7.generate(), 1000), vouchers(), invoice(910)));
    }

    @Test void wrongLineSubtotalOrInvoiceRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                        "P", null, null, 1000, 1, 900, 500, 50, 100));
        assertThrows(IllegalArgumentException.class,
                () -> graph(item(orderId, shopId, 999), vouchers(), invoice(910)));
        assertThrows(IllegalArgumentException.class,
                () -> graph(item(orderId, shopId, 1000), vouchers(), invoice(911)));
    }

    @Test void missingOrWrongVoucherScopeRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> graph(item(orderId, shopId, 1000), List.of(voucher(OrderVoucher.Scope.SHOP, 100)), invoice(910)));
        assertThrows(IllegalArgumentException.class,
                () -> graph(item(orderId, shopId, 1000), List.of(voucher(OrderVoucher.Scope.PLATFORM, 100),
                        voucher(OrderVoucher.Scope.FREESHIP, 10)), invoice(910)));
    }

    @Test void checkoutIdsMustBeUuidV7() {
        var order = snapshot(UUID.randomUUID(), UuidV7.generate());
        assertThrows(IllegalArgumentException.class,
                () -> new OrderAggregate(order, List.of(item(order.id(), shopId, 1000)), vouchers(), invoice(910)));
        var badGroup = snapshot(orderId, UUID.randomUUID());
        assertThrows(IllegalArgumentException.class,
                () -> new OrderAggregate(badGroup, List.of(item(orderId, shopId, 1000)), vouchers(), invoice(910)));
    }

    @Test void itemShippingDimensionsValidateBoundsAndCompleteness() {
        var valid = new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                "Box", null, null, 1000, 1, 1000, 500, 50, 100, 450, 200, 150, 80);
        assertEquals(450, valid.weightGram());
        assertEquals(200, valid.lengthMm());

        var zeroWeight = new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                "Digital", null, null, 1000, 1, 1000, 500, 50, 100, 0, null, null, null);
        assertEquals(0, zeroWeight.weightGram());
        assertNull(zeroWeight.lengthMm());

        assertThrows(IllegalArgumentException.class,
                () -> new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                        "Neg", null, null, 1000, 1, 1000, 500, 50, 100, -1, null, null, null));
        assertThrows(IllegalArgumentException.class,
                () -> new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                        "Partial", null, null, 1000, 1, 1000, 500, 50, 100, 500, 200, null, 100));
        assertThrows(IllegalArgumentException.class,
                () -> new OrderItem(UuidV7.generate(), orderId, UuidV7.generate(), UuidV7.generate(), shopId,
                        "ZeroDim", null, null, 1000, 1, 1000, 500, 50, 100, 500, 0, 100, 100));
    }

    private OrderAggregate graph(OrderItem item, List<OrderVoucher> vouchers, Invoice invoice) {
        return new OrderAggregate(snapshot(orderId, UuidV7.generate()), List.of(item), vouchers, invoice);
    }

    private OrderSnapshot snapshot(UUID id, UUID groupId) {
        return new OrderSnapshot(id, "ORD-1", groupId, UuidV7.generate(), "a@example.test", shopId,
                "Shop", OrderStatus.PENDING_PAYMENT,
                new OrderAmounts(1000, 100, 0, 20, 10, 100, 50, 910, 0),
                "VNPAY", PaymentStatus.PENDING, "{}", 0, now);
    }

    private OrderItem item(UUID owner, UUID shop, long price) {
        return new OrderItem(UuidV7.generate(), owner, UuidV7.generate(), UuidV7.generate(), shop,
                "Product", null, null, price, 1, price, 500, 50, 100);
    }

    private List<OrderVoucher> vouchers() {
        return List.of(voucher(OrderVoucher.Scope.SHOP, 100), voucher(OrderVoucher.Scope.FREESHIP, 10));
    }

    private OrderVoucher voucher(OrderVoucher.Scope scope, long amount) {
        return new OrderVoucher(UuidV7.generate(), orderId, UuidV7.generate(), scope, "CODE", amount);
    }

    private Invoice invoice(long amount) {
        return new Invoice(UuidV7.generate(), orderId, null, Invoice.Status.PENDING, amount, "{}", null, null);
    }
}
