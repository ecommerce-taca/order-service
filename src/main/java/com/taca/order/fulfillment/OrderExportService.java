package com.taca.order.fulfillment;

import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.UuidBinary;
import io.minio.BucketExistsArgs;
import io.minio.GetPresignedObjectUrlArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import io.minio.http.Method;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

@Service
public class OrderExportService {
    private static final List<String> COLUMNS = List.of("order_number", "status", "payment_method", "payment_status",
            "buyer_name_masked", "subtotal", "shop_discount", "platform_discount", "discount",
            "shipping_fee", "freeship_discount", "net_shipping_fee", "tax", "grand_total", "absorbed_amount", "placed_at");
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final String endpoint, access, secret, bucket;
    private final int ttl, maxRows;

    public OrderExportService(JdbcTemplate jdbc, ObjectMapper json,
            @Value("${order.export.minio-endpoint}") String endpoint,
            @Value("${order.export.minio-access-key:}") String access,
            @Value("${order.export.minio-secret-key:}") String secret,
            @Value("${order.export.bucket}") String bucket,
            @Value("${order.export.ttl-seconds:1800}") int ttl,
            @Value("${order.export.max-rows:10000}") int maxRows) {
        this.jdbc = jdbc; this.json = json; this.endpoint = endpoint; this.access = access;
        this.secret = secret; this.bucket = bucket; this.ttl = ttl; this.maxRows = Math.min(maxRows, 10000);
    }

    public Map<String, Object> export(List<UUID> shops, String status, String from, String to, String format) {
        if (ttl < 1 || ttl > 604800 || maxRows < 1 || shops.isEmpty()) throw unavailable("Export configuration không hợp lệ");
        String output = format == null ? "xlsx" : format.toLowerCase(java.util.Locale.ROOT);
        if (!output.equals("xlsx") && !output.equals("csv")) throw invalid("format không hợp lệ");
        Instant start = parse(from), end = parse(to);
        if (start != null && end != null && start.isAfter(end)) throw invalid("from lớn hơn to");
        if (status != null && !List.of("PENDING_INVENTORY", "PENDING_PAYMENT", "CONFIRMED", "PROCESSING",
                "SHIPPED", "DELIVERED", "CANCELLED").contains(status)) throw invalid("status không hợp lệ");
        String where = "shop_id IN (" + String.join(",", java.util.Collections.nCopies(shops.size(), "?")) + ")";
        List<Object> args = new ArrayList<>();
        shops.forEach(id -> args.add(UuidBinary.encode(id)));
        if (status != null) { where += " AND status=?"; args.add(status); }
        if (start != null) { where += " AND placed_at>=?"; args.add(Timestamp.from(start)); }
        if (end != null) { where += " AND placed_at<=?"; args.add(Timestamp.from(end)); }
        long count = jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE " + where, Long.class, args.toArray());
        if (count > maxRows) throw new OrderRequestException("ORDER_EXPORT_TOO_LARGE", HttpStatus.BAD_REQUEST,
                "Export vượt quá " + maxRows + " đơn; hãy lọc khoảng thời gian hẹp hơn");
        List<List<String>> rows = jdbc.query("SELECT order_number,status,payment_method,payment_status,address_snapshot,"
                        + "subtotal,shop_discount,platform_discount,discount,shipping_fee,freeship_discount,tax,grand_total,absorbed_amount,placed_at "
                        + "FROM orders WHERE " + where
                        + " ORDER BY placed_at DESC,id DESC LIMIT " + (maxRows + 1), (rs, n) -> {
                            long shippingFee = rs.getLong(10);
                            long freeshipDiscount = rs.getLong(11);
                            return List.of(
                                    rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
                                    maskedName(rs.getString(5)),
                                    Long.toString(rs.getLong(6)), Long.toString(rs.getLong(7)), Long.toString(rs.getLong(8)),
                                    Long.toString(rs.getLong(9)), Long.toString(shippingFee), Long.toString(freeshipDiscount),
                                    Long.toString(shippingFee - freeshipDiscount), Long.toString(rs.getLong(12)),
                                    Long.toString(rs.getLong(13)), Long.toString(rs.getLong(14)),
                                    rs.getTimestamp(15).toInstant().toString());
                        }, args.toArray());
        if (rows.size() > maxRows) throw new OrderRequestException("ORDER_EXPORT_TOO_LARGE", HttpStatus.BAD_REQUEST,
                "Export vượt quá " + maxRows + " đơn; hãy lọc khoảng thời gian hẹp hơn");
        byte[] bytes = output.equals("csv") ? csv(rows) : xlsx(rows);
        if (access.isBlank() || secret.isBlank()) throw unavailable("MinIO credentials chưa cấu hình");
        Instant now = Instant.now();
        String key = "orders/" + UUID.randomUUID() + "." + output;
        try {
            MinioClient client = MinioClient.builder().endpoint(endpoint).credentials(access, secret).build();
            if (!client.bucketExists(BucketExistsArgs.builder().bucket(bucket).build()))
                client.makeBucket(MakeBucketArgs.builder().bucket(bucket).build());
            client.putObject(PutObjectArgs.builder().bucket(bucket).object(key)
                    .stream(new ByteArrayInputStream(bytes), bytes.length, -1)
                    .contentType(output.equals("csv") ? "text/csv; charset=utf-8"
                            : "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet").build());
            String url = client.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder().method(Method.GET)
                    .bucket(bucket).object(key).expiry(ttl).build());
            return Map.of("export_url", url, "format", output, "row_count", rows.size(),
                    "generated_at", now.toString(), "expires_at", now.plusSeconds(ttl).toString());
        } catch (Exception ex) { throw unavailable("Không thể tạo export trên MinIO"); }
    }

    private String maskedName(String address) {
        try {
            String name = json.readTree(address).path("recipient_name").asText("");
            if (name.isBlank()) return "***";
            return name.substring(0, 1) + "***";
        } catch (RuntimeException ex) { return "***"; }
    }
    private static Instant parse(String value) {
        if (value == null || value.isBlank()) return null;
        try { return Instant.parse(value); }
        catch (RuntimeException ex) { throw invalid("from/to phải là ISO-8601 UTC"); }
    }
    static byte[] csv(List<List<String>> rows) {
        StringBuilder out = new StringBuilder("\uFEFF");
        out.append(String.join(",", COLUMNS)).append("\r\n");
        for (List<String> row : rows) {
            for (int i = 0; i < row.size(); i++) {
                if (i > 0) out.append(',');
                String value = row.get(i);
                if (!value.isEmpty() && "=+-@".indexOf(value.charAt(0)) >= 0) value = "'" + value;
                out.append('"').append(value.replace("\"", "\"\"")).append('"');
            }
            out.append("\r\n");
        }
        return out.toString().getBytes(StandardCharsets.UTF_8);
    }
    static byte[] xlsx(List<List<String>> rows) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (ZipOutputStream zip = new ZipOutputStream(out)) {
                entry(zip, "[Content_Types].xml", "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                        + "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\">"
                        + "<Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/>"
                        + "<Default Extension=\"xml\" ContentType=\"application/xml\"/>"
                        + "<Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/>"
                        + "<Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/></Types>");
                entry(zip, "_rels/.rels", "<?xml version=\"1.0\"?><Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
                        + "<Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>");
                entry(zip, "xl/workbook.xml", "<?xml version=\"1.0\"?><workbook xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\">"
                        + "<sheets><sheet name=\"Orders\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>");
                entry(zip, "xl/_rels/workbook.xml.rels", "<?xml version=\"1.0\"?><Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
                        + "<Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" Target=\"worksheets/sheet1.xml\"/></Relationships>");
                StringBuilder sheet = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?><worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>");
                sheetRow(sheet, COLUMNS, 1);
                for (int i = 0; i < rows.size(); i++) sheetRow(sheet, rows.get(i), i + 2);
                sheet.append("</sheetData></worksheet>");
                entry(zip, "xl/worksheets/sheet1.xml", sheet.toString());
            }
            return out.toByteArray();
        } catch (java.io.IOException ex) { throw new IllegalStateException(ex); }
    }
    private static void sheetRow(StringBuilder out, List<String> values, int number) {
        out.append("<row r=\"").append(number).append("\">");
        for (String value : values) out.append("<c t=\"inlineStr\"><is><t>").append(xml(value)).append("</t></is></c>");
        out.append("</row>");
    }
    private static String xml(String value) {
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&apos;");
    }
    private static void entry(ZipOutputStream zip, String name, String body) throws java.io.IOException {
        zip.putNextEntry(new ZipEntry(name)); zip.write(body.getBytes(StandardCharsets.UTF_8)); zip.closeEntry();
    }
    private static OrderRequestException invalid(String message) {
        return new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, message);
    }
    private static OrderRequestException unavailable(String message) {
        return new OrderRequestException("ORDER_DEPENDENCY_UNAVAILABLE", HttpStatus.SERVICE_UNAVAILABLE, message);
    }
}
