package com.taca.order.domain;

import java.time.Instant;
import java.util.UUID;

public record Invoice(UUID id, UUID orderId, String invoiceNumber, Status status,
                      long totalAmount, String taxBreakdown, String pdfUrl, Instant issuedAt) {
    public enum Status { PENDING, ISSUED, VOIDED }

    public Invoice {
        if (id == null || orderId == null || status == null || totalAmount < 1 || taxBreakdown == null)
            throw new IllegalArgumentException("Invalid invoice");
        if (status == Status.PENDING && (invoiceNumber != null || issuedAt != null))
            throw new IllegalArgumentException("Pending invoice is not issued");
        if (status == Status.ISSUED && (invoiceNumber == null || issuedAt == null || pdfUrl == null))
            throw new IllegalArgumentException("Issued invoice requires number, time and PDF");
    }
}
