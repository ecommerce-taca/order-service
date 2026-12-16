package com.taca.order.internal;

import org.springframework.http.HttpStatus;

public final class OrderRequestException extends RuntimeException {
    private final String code;
    private final HttpStatus status;
    private final java.util.Map<String, Object> details;

    public OrderRequestException(String code, HttpStatus status, String message) {
        this(code, status, message, java.util.Map.of());
    }

    public OrderRequestException(String code, HttpStatus status, String message, java.util.Map<String, Object> details) {
        super(message);
        this.code = code;
        this.status = status;
        this.details = java.util.Map.copyOf(details);
    }

    public String code() { return code; }
    public HttpStatus status() { return status; }
    public java.util.Map<String, Object> details() { return details; }
}
