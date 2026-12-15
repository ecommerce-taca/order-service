package com.taca.order.fulfillment;

import com.taca.order.internal.OrderRequestException;
import com.taca.order.read.OrderReadController;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@RestController
public class FulfillmentController {
    private final FulfillmentService service;
    private final BulkAcceptService bulk;
    private final OrderExportService export;
    private final ObjectMapper json;
    public FulfillmentController(FulfillmentService service, BulkAcceptService bulk, OrderExportService export, ObjectMapper json) {
        this.service = service; this.bulk = bulk; this.export = export; this.json = json;
    }
    @GetMapping("/seller/orders/export")
    public Map<String, Object> export(@RequestHeader(value = "X-User-ID", required = false) String actor,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope,
            @RequestParam(required = false) String shop_id,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(required = false) String format) {
        return Map.of("data", export.export(OrderReadController.shops(actor, roles, scope, shop_id),
                status, from, to, format), "meta", Map.of("request_id", requestId()));
    }
    @PostMapping(value = "/seller/orders/bulk-accept", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> bulkAccept(@RequestHeader(value = "X-User-ID", required = false) String actor,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope,
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @RequestBody String raw) {
        List<UUID> shops = OrderReadController.shops(actor, roles, scope, null);
        try {
            JsonNode ids = json.readTree(raw).path("order_ids");
            if (!ids.isArray()) throw invalid("order_ids không hợp lệ");
            List<UUID> orderIds = new java.util.ArrayList<>();
            ids.forEach(id -> orderIds.add(UUID.fromString(id.asText())));
            return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON)
                    .body(bulk.accept(UUID.fromString(actor), shops, key, orderIds));
        } catch (IllegalArgumentException ex) { throw invalid("order_ids không hợp lệ"); }
    }
    @GetMapping("/seller/orders/{orderId}/shipment/carriers")
    public Map<String, Object> carriers(@PathVariable UUID orderId,
            @RequestHeader(value = "X-User-ID", required = false) String actor,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope) {
        List<UUID> shops = OrderReadController.shops(actor, roles, scope, null);
        return Map.of("data", service.carriers(orderId, shops), "meta", Map.of("request_id", requestId()));
    }
    @PatchMapping(value = "/seller/orders/{orderId}/fulfill", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> fulfill(@PathVariable UUID orderId,
            @RequestHeader(value = "X-User-ID", required = false) String actor,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope,
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @RequestBody String raw) {
        List<UUID> shops = OrderReadController.shops(actor, roles, scope, null);
        JsonNode body;
        try { body = json.readTree(raw); }
        catch (RuntimeException ex) { throw invalid("Body JSON không hợp lệ"); }
        if (body == null || !body.isObject() || !body.path("version").isIntegralNumber())
            throw invalid("action/version không hợp lệ");
        long version = body.path("version").longValue();
        String action = body.path("action").asText();
        if ("ACCEPT".equals(action)) return ResponseEntity.ok(Map.of("data", service.accept(orderId, shops, version),
                "meta", Map.of("request_id", requestId())));
        if ("SHIP".equals(action)) {
            var result = service.ship(orderId, shops, version, body.path("carrier").asText(), key);
            return ResponseEntity.status(result.httpStatus()).body(Map.of("data", result.data(),
                    "meta", Map.of("request_id", requestId())));
        }
        throw invalid("action không hợp lệ");
    }
    private static String requestId() { String id = MDC.get("request_id"); return id == null ? UUID.randomUUID().toString() : id; }
    private static OrderRequestException invalid(String message) {
        return new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, message);
    }
}
