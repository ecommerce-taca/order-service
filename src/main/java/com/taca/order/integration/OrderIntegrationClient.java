package com.taca.order.integration;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class OrderIntegrationClient {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final ObjectMapper json;
    private final String paymentUrl;
    private final String inventoryUrl;
    private final String paymentToken;
    private final String inventoryToken;

    public OrderIntegrationClient(ObjectMapper json,
            @Value("${order.integrations.payment-base-url}") String paymentUrl,
            @Value("${order.integrations.inventory-base-url}") String inventoryUrl,
            @Value("${order.integrations.payment-token:}") String paymentToken,
            @Value("${order.integrations.inventory-token:}") String inventoryToken) {
        this.json = json;
        this.paymentUrl = paymentUrl;
        this.inventoryUrl = inventoryUrl;
        this.paymentToken = paymentToken;
        this.inventoryToken = inventoryToken;
    }

    public JsonNode createPayment(String key, String body) {
        return post(paymentUrl + "/api/v1/payments", paymentToken, key, body);
    }

    public JsonNode refund(UUID paymentId, long amount, String reason, String key) {
        return refund(paymentId, null, amount, reason, key);
    }

    public JsonNode refund(UUID paymentId, UUID orderId, long amount, String reason, String key) {
        var payload = new java.util.LinkedHashMap<String, Object>();
        if (orderId != null) {
            payload.put("order_id", orderId.toString());
        }
        payload.put("amount", amount);
        payload.put("reason", reason);
        return post(paymentUrl + "/api/v1/payments/" + paymentId + "/refunds", paymentToken, key,
                json.writeValueAsString(payload));
    }

    public JsonNode refundStatus(UUID refundId) {
        return get(paymentUrl + "/api/v1/payments/refunds/" + refundId, paymentToken);
    }

    public JsonNode paymentStatus(UUID paymentId) {
        return get(paymentUrl + "/api/v1/payments/" + paymentId, paymentToken);
    }

    public JsonNode voidCod(UUID paymentId, String key) {
        return post(paymentUrl + "/api/v1/payments/" + paymentId + "/cod/void",
                paymentToken, key, "{}");
    }

    public JsonNode voidCodOrder(UUID paymentId, UUID orderId, String key) {
        return post(paymentUrl + "/api/v1/payments/" + paymentId + "/cod/orders/" + orderId + "/void",
                paymentToken, key, "{}");
    }

    public JsonNode commit(UUID reservationId, UUID orderId, String key) {
        return post(inventoryUrl + "/internal/inventory/reservations/" + reservationId + "/commit",
                inventoryToken, key, json.writeValueAsString(java.util.Map.of(
                        "order_id", orderId.toString(), "reason", "ORDER_CONFIRMED")));
    }

    public JsonNode release(UUID reservationId, String key) {
        return release(reservationId, key, "ORDER_CANCELLED");
    }

    public JsonNode release(UUID reservationId, String key, String reason) {
        String effectiveReason = (reason == null || reason.isBlank()) ? "ORDER_CANCELLED" : reason.trim();
        return post(inventoryUrl + "/internal/inventory/reservations/" + reservationId + "/release",
                inventoryToken, key, json.writeValueAsString(java.util.Map.of("reason", effectiveReason)));
    }

    public JsonNode getReservation(UUID reservationId) {
        return get(inventoryUrl + "/internal/inventory/reservations/" + reservationId, inventoryToken);
    }

    private JsonNode get(String url, String token) {
        if (token.isBlank()) throw new IllegalStateException("Internal integration token is not configured");
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(5))
                    .header("X-Internal-Service-Token", token)
                    .header("X-Request-ID", UUID.randomUUID().toString()).GET().build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200)
                throw new DependencyHttpException(response.statusCode(), "Dependency lookup HTTP " + response.statusCode());
            return json.readTree(response.body()).path("data");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Dependency lookup interrupted", ex);
        } catch (java.io.IOException ex) {
            throw new IllegalStateException("Dependency lookup unavailable", ex);
        }
    }

    private JsonNode post(String url, String token, String key, String body) {
        if (token.isBlank()) throw new IllegalStateException("Internal integration token is not configured");
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json")
                    .header("X-Internal-Service-Token", token)
                    .header("Idempotency-Key", key)
                    .header("X-Request-ID", UUID.randomUUID().toString())
                    .POST(HttpRequest.BodyPublishers.ofString(body)).build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300)
                throw new DependencyHttpException(response.statusCode(), "Dependency returned HTTP " + response.statusCode());
            return json.readTree(response.body()).path("data");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Dependency call interrupted", ex);
        } catch (java.io.IOException ex) {
            throw new IllegalStateException("Dependency unavailable", ex);
        }
    }

    public static final class DependencyHttpException extends IllegalStateException {
        private final int statusCode;

        public DependencyHttpException(int statusCode, String message) {
            super(message);
            this.statusCode = statusCode;
        }

        public int statusCode() {
            return statusCode;
        }

        public boolean isPermanentClientError() {
            return statusCode >= 400 && statusCode < 500
                    && statusCode != 408 && statusCode != 425 && statusCode != 429;
        }
    }
}
