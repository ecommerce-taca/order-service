package com.taca.order.read;

import com.taca.order.internal.OrderRequestException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@RestController
@RequestMapping("/admin/orders")
public class AdminOrderReadController {

    private static final Set<String> ALLOWED_ROLES = Set.of("SUPER_ADMIN", "FINANCE_OPS", "SUPPORT_VIEWER");

    private final OrderReadService service;

    public AdminOrderReadController(OrderReadService service) {
        this.service = service;
    }

    @GetMapping
    public Map<String, Object> list(
            @RequestHeader(value = "X-User-ID", required = false) String user,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String q,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size
    ) {
        requireAdminRead(user, roles);
        return service.adminList(status, q, page, size);
    }

    @GetMapping("/{orderId}")
    public Map<String, Object> detail(
            @RequestHeader(value = "X-User-ID", required = false) String user,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @PathVariable String orderId
    ) {
        requireAdminRead(user, roles);
        return service.adminDetail(parseOrderId(orderId));
    }

    static void requireAdminRead(String user, String roles) {
        if (user == null || user.isBlank()) {
            throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Thiếu actor context");
        }
        try {
            UUID.fromString(user.trim());
        } catch (IllegalArgumentException ex) {
            throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Actor context không hợp lệ");
        }
        boolean allowed = roles != null && Arrays.stream(roles.split(","))
                .map(String::trim)
                .anyMatch(ALLOWED_ROLES::contains);
        if (!allowed) {
            throw new OrderRequestException("ORDER_FORBIDDEN", HttpStatus.FORBIDDEN, "Không có quyền xem đơn hàng quản trị");
        }
    }

    private static UUID parseOrderId(String value) {
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException ex) {
            throw new OrderRequestException("ORDER_INVALID_INPUT", HttpStatus.BAD_REQUEST, "orderId không hợp lệ");
        }
    }
}
