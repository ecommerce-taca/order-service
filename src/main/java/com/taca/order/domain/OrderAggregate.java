package com.taca.order.domain;

import java.util.List;

public record OrderAggregate(OrderSnapshot order, List<OrderItem> items,
                             List<OrderVoucher> vouchers, Invoice invoice) {
    public OrderAggregate {
        if (order == null || items == null || items.isEmpty() || vouchers == null || invoice == null)
            throw new IllegalArgumentException("Incomplete order graph");
        items = List.copyOf(items);
        vouchers = List.copyOf(vouchers);
        if (!invoice.orderId().equals(order.id()) || invoice.totalAmount() != order.amounts().grandTotal())
            throw new IllegalArgumentException("Invoice differs from order");
        UuidV7.require(order.id(), "order_id");
        UuidV7.require(order.checkoutGroupId(), "checkout_group_id");
        for (OrderItem item : items) UuidV7.require(item.id(), "order_item_id");
        if (order.paymentMethod().equals("COD") && order.status() != OrderStatus.PENDING_INVENTORY)
            throw new IllegalArgumentException("COD must await Inventory commit before confirmation");
        if (order.paymentMethod().equals("VNPAY") && order.status() != OrderStatus.PENDING_PAYMENT)
            throw new IllegalArgumentException("VNPAY must await payment");
        long subtotal = 0, tax = 0, discountAllocated = 0, shop = 0, platform = 0, freeship = 0;
        try {
            for (OrderItem item : items) {
                if (!item.orderId().equals(order.id()) || !item.shopId().equals(order.shopId()))
                    throw new IllegalArgumentException("Item belongs to another order/shop");
                subtotal = Math.addExact(subtotal, item.lineTotal());
                tax = Math.addExact(tax, item.taxAmount());
                discountAllocated = Math.addExact(discountAllocated, item.discountAllocated());
            }
            for (OrderVoucher voucher : vouchers) {
                if (!voucher.orderId().equals(order.id())) throw new IllegalArgumentException("Voucher belongs to another order");
                switch (voucher.scope()) {
                    case SHOP -> shop = Math.addExact(shop, voucher.discountAmount());
                    case PLATFORM -> platform = Math.addExact(platform, voucher.discountAmount());
                    case FREESHIP -> freeship = Math.addExact(freeship, voucher.discountAmount());
                }
            }
        } catch (ArithmeticException overflow) { throw new IllegalArgumentException("Aggregate amount overflow", overflow); }
        OrderAmounts amount = order.amounts();
        if (subtotal != amount.subtotal() || tax != amount.tax() || discountAllocated != amount.discount()
                || shop != amount.shopDiscount() || platform != amount.platformDiscount()
                || freeship != amount.freeshipDiscount())
            throw new IllegalArgumentException("Item/voucher totals differ from order");
    }
}
