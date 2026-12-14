package com.taca.order.read;

import com.taca.order.internal.OrderRequestException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OrderReadController {
    private final OrderReadService service;
    public OrderReadController(OrderReadService service) { this.service = service; }

    @GetMapping("/orders")
    public Map<String, Object> buyerList(@RequestHeader(value = "X-User-ID", required = false) String user,
            @RequestParam(required = false) String status, @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size) {
        return service.list("buyer_user_id", List.of(user(user)), status, page, size, false);
    }

    @GetMapping("/orders/{orderId}")
    public Map<String, Object> buyerDetail(@RequestHeader(value = "X-User-ID", required = false) String user,
            @PathVariable String orderId) {
        return service.detail(order(orderId), "buyer_user_id", List.of(user(user)), false);
    }

    @GetMapping("/orders/{orderId}/status")
    public Map<String, Object> buyerStatus(@RequestHeader(value = "X-User-ID", required = false) String user,
            @PathVariable String orderId) {
        return service.timeline(order(orderId), user(user));
    }

    @GetMapping("/orders/{orderId}/invoice")
    public Map<String, Object> buyerInvoice(@RequestHeader(value = "X-User-ID", required = false) String user,
            @PathVariable String orderId) {
        return service.invoice(order(orderId), "buyer_user_id", List.of(user(user)));
    }

    @GetMapping("/seller/orders")
    public Map<String, Object> sellerList(@RequestHeader(value = "X-User-ID", required = false) String user,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope,
            @RequestParam(required = false) String shop_id, @RequestParam(required = false) String status,
            @RequestParam(defaultValue = "1") int page, @RequestParam(defaultValue = "20") int size) {
        return service.list("shop_id", shops(user, roles, scope, shop_id), status, page, size, true);
    }

    @GetMapping("/seller/orders/{orderId}")
    public Map<String, Object> sellerDetail(@RequestHeader(value = "X-User-ID", required = false) String user,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope,
            @PathVariable String orderId) {
        return service.detail(order(orderId), "shop_id", shops(user, roles, scope, null), true);
    }

    @GetMapping("/seller/orders/{orderId}/invoice")
    public Map<String, Object> sellerInvoice(@RequestHeader(value = "X-User-ID", required = false) String user,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-User-Shop-Scope", required = false) String scope,
            @PathVariable String orderId) {
        return service.invoice(order(orderId), "shop_id", shops(user, roles, scope, null));
    }

    private static UUID user(String value) {
        if (value == null || value.isBlank()) throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Thiếu actor context");
        try { return UUID.fromString(value); }
        catch (IllegalArgumentException ex) { throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Actor context không hợp lệ"); }
    }

    private static UUID order(String value) {
        try { return UUID.fromString(value); }
        catch (IllegalArgumentException ex) { throw new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "orderId không hợp lệ"); }
    }

    private static List<UUID> shops(String user, String roles, String scope, String requested) {
        user(user);
        if (roles == null || java.util.Arrays.stream(roles.split(",")).map(String::trim)
                .noneMatch(role -> role.equals("SELLER") || role.equals("SELLER_STAFF")))
            throw new OrderRequestException("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Không có quyền seller");
        if (scope == null || scope.isBlank()) throw new OrderRequestException("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Không có shop scope");
        List<UUID> shops = new ArrayList<>();
        try { for (String part : scope.split(",")) shops.add(UUID.fromString(part.trim())); }
        catch (IllegalArgumentException ex) { throw new OrderRequestException("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Shop scope không hợp lệ"); }
        if (requested != null) {
            UUID shop;
            try { shop = UUID.fromString(requested); }
            catch (IllegalArgumentException ex) { throw new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "shop_id không hợp lệ"); }
            if (!shops.contains(shop)) throw new OrderRequestException("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Shop ngoài phạm vi");
            return List.of(shop);
        }
        return shops.stream().distinct().toList();
    }
}
