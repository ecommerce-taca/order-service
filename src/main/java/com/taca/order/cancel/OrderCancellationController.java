package com.taca.order.cancel;

import com.taca.order.internal.OrderRequestException;
import java.util.Arrays;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@RestController
public class OrderCancellationController {
    private final OrderCancellationService service;
    private final ObjectMapper json;
    public OrderCancellationController(OrderCancellationService service, ObjectMapper json) {
        this.service = service; this.json = json;
    }

    @PatchMapping(value = "/orders/{orderId}/cancel", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> buyer(@PathVariable UUID orderId,
            @RequestHeader(value = "X-User-ID", required = false) String actor,
            @RequestHeader(value = "Idempotency-Key", required = false) String key, @RequestBody String body) {
        JsonNode request = body(body);
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(
                service.cancel(orderId, actor(actor), null, false, key, reason(request), version(request)));
    }

    @PostMapping(value = "/seller/orders/{orderId}/cancel", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> seller(@PathVariable UUID orderId,
            @RequestHeader(value = "X-User-ID", required = false) String actor,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope,
            @RequestHeader(value = "Idempotency-Key", required = false) String key, @RequestBody String body) {
        UUID actorId = actor(actor);
        if (roles == null || Arrays.stream(roles.split(",")).map(String::trim)
                .noneMatch(role -> role.equals("SELLER") || role.equals("SELLER_STAFF")))
            throw error("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Không có quyền seller");
        if (scope == null || scope.isBlank()) throw error("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Thiếu shop scope");
        JsonNode request = body(body);
        for (String candidate : scope.split(",")) {
            try {
                UUID shop = UUID.fromString(candidate.trim());
                // Scope is checked again against the order inside the transaction.
                if (shop.equals(shopForOrder(orderId)))
                    return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(
                            service.cancel(orderId, actorId, shop, true, key, reason(request), version(request)));
            } catch (IllegalArgumentException ex) { throw error("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Shop scope không hợp lệ"); }
        }
        throw error("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy đơn");
    }

    private UUID shopForOrder(UUID orderId) { return service.shopForOrder(orderId); }
    private JsonNode body(String raw) {
        try {
            JsonNode node = json.readTree(raw);
            if (node != null && node.isObject()) return node;
        } catch (RuntimeException ignored) { }
        throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "Body không hợp lệ");
    }
    private static String reason(JsonNode node) { return node.path("reason").asText(""); }
    private static long version(JsonNode node) {
        if (!node.path("version").isIntegralNumber()) throw error("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "version không hợp lệ");
        return node.path("version").longValue();
    }
    private static UUID actor(String value) {
        try { return UUID.fromString(value); }
        catch (RuntimeException ex) { throw error("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Actor context không hợp lệ"); }
    }
    private static OrderRequestException error(String code, HttpStatus status, String message) {
        return new OrderRequestException(code, status, message);
    }
}
