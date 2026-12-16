package com.taca.order.integration;

import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OutboxOperationsController {
    private final JdbcTemplate jdbc;
    private final byte[] token;
    public OutboxOperationsController(JdbcTemplate jdbc, @Value("${order.security.ops-token:}") String token) {
        this.jdbc = jdbc; this.token = token.getBytes(StandardCharsets.UTF_8);
    }

    @PostMapping("/internal/ops/outbox/{eventId}/replay")
    public Map<String, Object> replay(@PathVariable UUID eventId,
            @RequestHeader(value = "X-Internal-Service-Token", required = false) String supplied) {
        if (token.length == 0 || supplied == null
                || !MessageDigest.isEqual(token, supplied.getBytes(StandardCharsets.UTF_8)))
            throw new OrderRequestException("ORDER_UNAUTHENTICATED", HttpStatus.UNAUTHORIZED, "Internal token không hợp lệ");
        int changed = jdbc.update("UPDATE outbox_events SET dlq_at=NULL,attempt_count=0,last_error=NULL,"
                        + "next_attempt_at=NULL,claim_until=NULL,claim_token=NULL "
                        + "WHERE event_id=? AND dlq_at IS NOT NULL AND published_at IS NULL",
                UuidBinary.encode(eventId));
        if (changed == 0) throw new OrderRequestException("ORDER_NOT_FOUND", HttpStatus.NOT_FOUND, "Không tìm thấy DLQ event");
        return Map.of("event_id", eventId.toString(), "status", "RETRY_PENDING");
    }
}
