package com.taca.order.fulfillment;

import com.taca.order.internal.OrderRequestException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class ShippingClient {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final ObjectMapper json;
    private final String authUrl, shipmentUrl, authToken, shipmentToken;
    public ShippingClient(ObjectMapper json,
            @Value("${order.integrations.auth-user-base-url:http://localhost:8081}") String authUrl,
            @Value("${order.integrations.shipment-base-url}") String shipmentUrl,
            @Value("${order.integrations.auth-user-token:}") String authToken,
            @Value("${order.integrations.shipment-token:}") String shipmentToken) {
        this.json = json; this.authUrl = authUrl; this.shipmentUrl = shipmentUrl;
        this.authToken = authToken; this.shipmentToken = shipmentToken;
    }
    public JsonNode pickup(UUID shopId) {
        var result = call("GET", authUrl + "/api/v1/internal/shops/" + shopId + "/pickup-address", authToken, null, null);
        if (result.status() == 409 && "SHOP_WAREHOUSE_MISSING".equals(result.errorCode()))
            throw new OrderRequestException("ORDER_STATE_INVALID", HttpStatus.CONFLICT, "Shop chưa có kho lấy hàng",
                    Map.of("reason", "SHOP_WAREHOUSE_MISSING"));
        if (result.status() != 200) throw unavailable("Auth User pickup unavailable");
        JsonNode data = result.data();
        if (!shopId.toString().equals(data.path("shop_id").asText())) throw unavailable("Pickup shop mismatch");
        return data;
    }
    public JsonNode quote(String body) {
        var result = call("POST", shipmentUrl + "/api/v1/internal/shipping/carrier-quotes", shipmentToken,
                UUID.randomUUID().toString(), body);
        if (result.status() != 200) throw unavailable("Shipment quote unavailable");
        return result.data();
    }
    public Result create(String key, String body) {
        Result result = call("POST", shipmentUrl + "/api/v1/internal/shipments", shipmentToken, key, body);
        if (result.status() == 200 || result.status() == 201 || result.status() == 202) return result;
        if (result.status() >= 400 && result.status() < 500 && !result.errorCode().isBlank())
            throw new OrderRequestException(result.errorCode(), HttpStatus.valueOf(result.status()),
                    "Shipment từ chối yêu cầu: " + result.errorCode());
        throw unavailable("Shipment create unavailable");
    }
    public Map<String, Object> fromAddress(JsonNode pickup) {
        JsonNode address = pickup.path("address");
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("contact_name", pickup.path("contact_name").asText());
        result.put("phone", pickup.path("contact_phone").asText());
        for (String key : java.util.List.of("line1", "line2", "ward", "district", "province", "postal_code"))
            if (!address.path(key).isMissingNode() && !address.path(key).isNull()) result.put(key, address.path(key).asText());
        return result;
    }
    public Map<String, Object> toAddress(JsonNode address) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("contact_name", address.path("recipient_name").asText(address.path("contact_name").asText()));
        result.put("phone", address.path("phone").asText());
        for (String key : java.util.List.of("line1", "line2", "ward", "district", "province", "postal_code"))
            if (!address.path(key).isMissingNode() && !address.path(key).isNull()) result.put(key, address.path(key).asText());
        return result;
    }
    private Result call(String method, String url, String token, String key, String body) {
        if (token == null || token.isBlank()) throw unavailable("Internal token missing");
        try {
            var builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(6))
                    .header("X-Internal-Service-Token", token).header("X-Request-ID", UUID.randomUUID().toString());
            if (key != null) builder.header("Idempotency-Key", key);
            if (method.equals("POST")) builder.header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            else builder.GET();
            HttpResponse<String> response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            JsonNode root = json.readTree(response.body());
            return new Result(response.statusCode(), root.path("data"), root.path("error").path("code").asText());
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); throw unavailable("Dependency interrupted"); }
        catch (java.io.IOException | RuntimeException ex) { throw unavailable("Dependency unavailable"); }
    }
    private static OrderRequestException unavailable(String reason) {
        return new OrderRequestException("ORDER_DEPENDENCY_UNAVAILABLE", HttpStatus.SERVICE_UNAVAILABLE, reason);
    }
    public record Result(int status, JsonNode data, String errorCode) { }
}
