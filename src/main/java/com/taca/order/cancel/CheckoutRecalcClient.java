package com.taca.order.cancel;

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
public class CheckoutRecalcClient {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final String baseUrl;
    private final String token;
    private final ObjectMapper json;
    public CheckoutRecalcClient(@Value("${order.integrations.checkout-base-url}") String baseUrl,
            @Value("${order.integrations.checkout-token:}") String token, ObjectMapper json) {
        this.baseUrl = baseUrl; this.token = token; this.json = json;
    }
    public JsonNode recalculate(UUID groupId, String key, String body) {
        if (token.isBlank()) throw new IllegalStateException("Checkout token missing");
        try {
            var request = HttpRequest.newBuilder(URI.create(baseUrl + "/internal/checkout-groups/" + groupId + "/recalculate"))
                    .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                    .header("X-Internal-Service-Token", token).header("Idempotency-Key", key)
                    .header("X-Request-ID", UUID.randomUUID().toString())
                    .POST(HttpRequest.BodyPublishers.ofString(body)).build();
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) throw new IllegalStateException("Checkout HTTP " + response.statusCode());
            return json.readTree(response.body()).path("data");
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); throw new IllegalStateException("Checkout interrupted", ex); }
        catch (java.io.IOException ex) { throw new IllegalStateException("Checkout unavailable", ex); }
    }
}
