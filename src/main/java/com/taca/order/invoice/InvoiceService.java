package com.taca.order.invoice;

import com.taca.order.domain.UuidV7;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.UuidBinary;
import io.minio.BucketExistsArgs;
import io.minio.GetObjectArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

@Service
public class InvoiceService {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    private final String endpoint, access, secret, bucket, publicBaseUrl;

    public InvoiceService(JdbcTemplate jdbc, TransactionTemplate tx, ObjectMapper json,
            @Value("${order.invoice.minio-endpoint}") String endpoint,
            @Value("${order.invoice.minio-access-key:}") String access,
            @Value("${order.invoice.minio-secret-key:}") String secret,
            @Value("${order.invoice.bucket}") String bucket,
            @Value("${order.invoice.public-base-url:}") String publicBaseUrl) {
        this.jdbc = jdbc; this.tx = tx; this.json = json;
        this.endpoint = endpoint; this.access = access; this.secret = secret;
        this.bucket = bucket; this.publicBaseUrl = publicBaseUrl;
    }

    public void issuePending() {
        if (access.isBlank() || secret.isBlank() || publicBaseUrl.isBlank())
            throw new IllegalStateException("Invoice storage or public URL is not configured");
        List<UUID> ids = jdbc.query("SELECT i.order_id FROM invoices i JOIN orders o ON o.id=i.order_id "
                + "WHERE i.status='PENDING' AND o.payment_status='SUCCESS' "
                + "AND o.status IN ('CONFIRMED','PROCESSING','SHIPPED','DELIVERED') ORDER BY i.created_at LIMIT 50",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)));
        for (UUID orderId : ids) {
            try { issue(orderId); }
            catch (Exception ex) { org.slf4j.LoggerFactory.getLogger(getClass()).warn("Invoice issue retry order_id={}", orderId); }
        }
    }

    public void issue(UUID orderId) throws Exception {
        var rows = jdbc.query("SELECT i.id,i.status,o.order_number,o.grand_total,o.tax,o.buyer_user_id,o.buyer_email "
                        + "FROM invoices i JOIN orders o ON o.id=i.order_id WHERE i.order_id=? "
                        + "AND o.payment_status='SUCCESS' AND o.status IN ('CONFIRMED','PROCESSING','SHIPPED','DELIVERED')",
                (rs, n) -> new Candidate(UuidBinary.decode(rs.getBytes(1)), rs.getString(2), rs.getString(3),
                        rs.getLong(4), rs.getLong(5), UuidBinary.decode(rs.getBytes(6)), rs.getString(7)),
                UuidBinary.encode(orderId));
        if (rows.isEmpty() || !"PENDING".equals(rows.getFirst().status())) return;
        Candidate invoice = rows.getFirst();
        String number = "INV-" + invoice.orderNumber();
        String key = "invoices/" + invoice.id() + ".pdf";
        byte[] pdf = render(number, invoice, orderId);
        MinioClient storage = storage();
        if (!storage.bucketExists(BucketExistsArgs.builder().bucket(bucket).build()))
            storage.makeBucket(MakeBucketArgs.builder().bucket(bucket).build());
        storage.putObject(PutObjectArgs.builder().bucket(bucket).object(key)
                .stream(new ByteArrayInputStream(pdf), pdf.length, -1).contentType("application/pdf").build());
        String url = publicBaseUrl.replaceAll("/+$", "") + "/api/v1/orders/" + orderId + "/invoice/pdf";
        tx.executeWithoutResult(s -> {
            int changed = jdbc.update("UPDATE invoices i JOIN orders o ON o.id=i.order_id SET i.status='ISSUED', "
                    + "i.invoice_number=?,i.pdf_url=?,i.issued_at=NOW(6),i.updated_at=NOW(6) "
                    + "WHERE i.id=? AND i.status='PENDING' AND o.payment_status='SUCCESS' "
                    + "AND o.status IN ('CONFIRMED','PROCESSING','SHIPPED','DELIVERED')",
                    number, url, UuidBinary.encode(invoice.id()));
            if (changed == 0) return;
            Map<String, Object> payload = Map.of("invoice_id", invoice.id().toString(), "order_id", orderId.toString(),
                    "invoice_number", number, "order_code", invoice.orderNumber(), "total_amount", invoice.total(),
                    "invoice_url", url, "buyer", Map.of("user_id", invoice.buyerId().toString(), "email", invoice.email()));
            jdbc.update("INSERT INTO outbox_events (event_id,aggregate_type,aggregate_id,event_type,schema_version,payload,occurred_at,attempt_count) "
                    + "VALUES (?,?,?,?,?,?,NOW(6),0)", UuidBinary.encode(UuidV7.generate()), "INVOICE",
                    UuidBinary.encode(invoice.id()), "invoice.issued", 1, json.writeValueAsString(payload));
        });
    }

    public byte[] download(UUID orderId, UUID buyerId) {
        var ids = jdbc.query("SELECT i.id FROM invoices i JOIN orders o ON o.id=i.order_id "
                        + "WHERE i.order_id=? AND o.buyer_user_id=? AND i.status='ISSUED'",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(orderId), UuidBinary.encode(buyerId));
        if (ids.isEmpty()) throw new OrderRequestException("ORDER_INVOICE_NOT_READY", HttpStatus.NOT_FOUND, "Hóa đơn không tồn tại");
        try (var stream = storage().getObject(GetObjectArgs.builder().bucket(bucket)
                .object("invoices/" + ids.getFirst() + ".pdf").build())) { return stream.readAllBytes(); }
        catch (Exception ex) { throw new OrderRequestException("ORDER_DEPENDENCY_UNAVAILABLE", HttpStatus.SERVICE_UNAVAILABLE, "Không tải được hóa đơn"); }
    }

    private MinioClient storage() {
        if (access.isBlank() || secret.isBlank()) throw new IllegalStateException("Invoice storage is not configured");
        return MinioClient.builder().endpoint(endpoint).credentials(access, secret).build();
    }

    private byte[] render(String number, Candidate invoice, UUID orderId) throws Exception {
        List<String> lines = new ArrayList<>(List.of("INVOICE " + number, "Order " + invoice.orderNumber(),
                "Total VND " + invoice.total(), "Tax VND " + invoice.tax(), "Currency VND", "Items"));
        lines.addAll(jdbc.query("SELECT sku_id,quantity,unit_price,tax_rate_bps,tax_amount FROM order_items "
                        + "WHERE order_id=? ORDER BY id", (rs, n) -> UuidBinary.decode(rs.getBytes(1))
                        + " qty=" + rs.getInt(2) + " unit=" + rs.getLong(3) + " tax_bps=" + rs.getInt(4)
                        + " tax=" + rs.getLong(5), UuidBinary.encode(orderId)));
        try (PDDocument pdf = new PDDocument(); ByteArrayOutputStream bytes = new ByteArrayOutputStream()) {
            for (int offset = 0; offset < lines.size(); offset += 30) {
                PDPage page = new PDPage(); pdf.addPage(page);
                try (PDPageContentStream content = new PDPageContentStream(pdf, page)) {
                    content.beginText(); content.setFont(new PDType1Font(Standard14Fonts.FontName.HELVETICA), 10);
                    content.newLineAtOffset(50, 750);
                    for (String line : lines.subList(offset, Math.min(offset + 30, lines.size()))) {
                        content.showText(line); content.newLineAtOffset(0, -22);
                    }
                    content.endText();
                }
            }
            pdf.save(bytes); return bytes.toByteArray();
        }
    }

    private record Candidate(UUID id, String status, String orderNumber, long total, long tax, UUID buyerId, String email) { }
}
