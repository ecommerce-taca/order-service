package com.taca.order.internal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/orders")
public class InternalOrderController {
    private final InternalOrderService service;
    private final byte[] token;

    public InternalOrderController(InternalOrderService service,
                                   @Value("${order.security.internal-token:}") String token) {
        this.service = service;
        this.token = token.getBytes(StandardCharsets.UTF_8);
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> create(@RequestHeader(value = "X-Internal-Service-Token", required = false) String supplied,
                                         @RequestHeader(value = "Idempotency-Key", required = false) String key,
                                         @RequestBody String body) {
        authorize(supplied);
        if (key == null || key.isBlank() || key.length() > 128)
            throw new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "Thiếu Idempotency-Key");
        return ResponseEntity.status(HttpStatus.CREATED).contentType(MediaType.APPLICATION_JSON).body(service.create(key, body));
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Object> findGroup(@RequestHeader(value = "X-Internal-Service-Token", required = false) String supplied,
                                         @RequestParam("checkout_group_id") String groupId) {
        authorize(supplied);
        try { return service.findGroup(UUID.fromString(groupId)); }
        catch (IllegalArgumentException ex) {
            throw new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "checkout_group_id phải là UUIDv7");
        }
    }

    @PostMapping("/checkout-groups/{groupId}/abort")
    public Map<String, Object> abort(@RequestHeader(value = "X-Internal-Service-Token", required = false) String supplied,
            @PathVariable UUID groupId) {
        authorize(supplied);
        try { return service.abortCreation(groupId); }
        catch (IllegalArgumentException ex) {
            throw new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "checkout_group_id phải là UUIDv7");
        }
    }

    private void authorize(String supplied) {
        if (token.length == 0 || supplied == null || !MessageDigest.isEqual(token, supplied.getBytes(StandardCharsets.UTF_8)))
            throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Internal token không hợp lệ");
    }
}
