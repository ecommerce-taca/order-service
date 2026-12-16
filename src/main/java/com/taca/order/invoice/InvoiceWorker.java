package com.taca.order.invoice;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "order.invoice.enabled", havingValue = "true")
public class InvoiceWorker {
    private final InvoiceService invoices;
    public InvoiceWorker(InvoiceService invoices) { this.invoices = invoices; }
    @Scheduled(fixedDelayString = "${order.phase3.poll-ms:5000}")
    public void run() { invoices.issuePending(); }
}
