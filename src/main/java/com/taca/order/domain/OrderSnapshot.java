package com.taca.order.domain;

import java.time.Instant;
import java.util.UUID;

public record OrderSnapshot(UUID id, String orderNumber, UUID checkoutGroupId, UUID buyerUserId,
                            String buyerEmail, UUID shopId, String shopNameSnapshot,
                            OrderStatus status, OrderAmounts amounts, String paymentMethod,
                            PaymentStatus paymentStatus, String addressSnapshot, long version,
                            Instant createdAt) { }
