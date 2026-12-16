package com.taca.order.invoice;

import com.taca.order.internal.OrderRequestException;
import java.util.UUID;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class InvoiceDownloadController {
    private final InvoiceService invoices;
    public InvoiceDownloadController(InvoiceService invoices) { this.invoices = invoices; }

    @GetMapping("/orders/{orderId}/invoice/pdf")
    public ResponseEntity<byte[]> download(@PathVariable UUID orderId,
            @RequestHeader(value = "X-User-ID", required = false) String actor) {
        UUID buyer;
        try { buyer = UUID.fromString(actor); }
        catch (RuntimeException ex) { throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Thiếu buyer context"); }
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_PDF)
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=invoice-" + orderId + ".pdf")
                .body(invoices.download(orderId, buyer));
    }
}
