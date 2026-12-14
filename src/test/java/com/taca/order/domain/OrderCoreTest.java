package com.taca.order.domain;

import static org.junit.jupiter.api.Assertions.*;

import com.taca.order.persistence.UuidBinary;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class OrderCoreTest {
    @Test void moneyIncludesShippingAndExcludesTaxFromGrandTotal() {
        var amounts = new OrderAmounts(100_000, 10_000, 5_000, 20_000, 3_000,
                15_000, 8_000, 102_000, 0);
        assertEquals(102_000, amounts.grandTotal());
        assertThrows(IllegalArgumentException.class, () -> new OrderAmounts(100_000, 10_000,
                5_000, 20_000, 3_000, 15_000, 8_000, 110_000, 0));
        assertThrows(IllegalArgumentException.class, () -> new OrderAmounts(Long.MAX_VALUE, 1,
                1, 1, 0, 2, 0, Long.MAX_VALUE, 0));
        assertThrows(IllegalArgumentException.class, () -> new OrderAmounts(100, 0, 0, 10, 11,
                0, 0, 99, 0));
        assertThrows(IllegalArgumentException.class, () -> new OrderAmounts(100, 100, 0, 10, 0,
                100, 0, 10, 0));
    }

    @Test void codSkipsPendingPaymentAndTerminalStatesCannotReopen() {
        assertEquals(OrderStatus.PENDING_INVENTORY, OrderStateMachine.initialStatus("COD"));
        assertEquals(OrderStatus.PENDING_PAYMENT, OrderStateMachine.initialStatus("VNPAY"));
        assertDoesNotThrow(() -> OrderStateMachine.requireTransition(OrderStatus.CONFIRMED, OrderStatus.PROCESSING));
        assertThrows(IllegalArgumentException.class, () -> OrderStateMachine.requireTransition(OrderStatus.SHIPPED, OrderStatus.CANCELLED));
        assertThrows(IllegalArgumentException.class, () -> OrderStateMachine.requireTransition(OrderStatus.DELIVERED, OrderStatus.CONFIRMED));
        assertThrows(IllegalArgumentException.class, () -> OrderStateMachine.requireTransition(OrderStatus.PENDING_INVENTORY, OrderStatus.PROCESSING));
    }

    @Test void uuidBinaryRoundTrip() {
        UUID id = UUID.fromString("019b2c3d-4e5f-7000-8000-000000000001");
        assertEquals(id, UuidBinary.decode(UuidBinary.encode(id)));
    }

    @Test void uuidV7GeneratedAndRequired() {
        var id = UuidV7.generate();
        assertEquals(7, id.version());
        assertEquals(2, id.variant());
        assertEquals(id, UuidBinary.decode(UuidBinary.encode(id)));
        assertThrows(IllegalArgumentException.class, () -> UuidV7.require(UUID.randomUUID(), "order_id"));
    }
}
