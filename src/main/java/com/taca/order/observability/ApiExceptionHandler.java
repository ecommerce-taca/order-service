package com.taca.order.observability;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> handleUnexpected(
            Exception exception,
            HttpServletRequest request
    ) {
        String requestId = MDC.get("request_id");
        String traceId = MDC.get("trace_id");
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(Map.of(
                "error", Map.of(
                        "code", "ORDER_INTERNAL_ERROR",
                        "message", "Yêu cầu chưa thể xử lý.",
                        "details", Map.of(),
                        "trace_id", traceId == null ? requestId : traceId
                )
        ));
    }
}
