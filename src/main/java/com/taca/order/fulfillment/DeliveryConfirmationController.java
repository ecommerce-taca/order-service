package com.taca.order.fulfillment;

import com.taca.order.internal.OrderRequestException;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class DeliveryConfirmationController {
    private final DeliveryConfirmationService service;

    public DeliveryConfirmationController(DeliveryConfirmationService service) { this.service = service; }

    @PostMapping("/orders/{orderId}/confirm-delivery")
    public Map<String, Object> confirm(@PathVariable UUID orderId,
            @RequestHeader(value = "X-User-ID", required = false) String buyer) {
        UUID buyerId;
        try { buyerId = UUID.fromString(buyer); }
        catch (RuntimeException ex) {
            throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Actor context không hợp lệ");
        }
        return service.confirmByBuyer(orderId, buyerId);
    }
}
