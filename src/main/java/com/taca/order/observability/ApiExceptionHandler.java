package com.taca.order.observability;

import com.taca.order.internal.OrderRequestException;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {
    @ExceptionHandler(OrderRequestException.class)
    public ResponseEntity<Map<String, Object>> handleOrderRequest(OrderRequestException exception) {
        String requestId = MDC.get("request_id");
        String traceId = MDC.get("trace_id");
        return ResponseEntity.status(exception.status()).body(Map.of("error", Map.of(
                "code", exception.code(), "message", exception.getMessage(),
                "details", exception.details(), "trace_id", traceId == null ? requestId : traceId)));
    }

    @ExceptionHandler({IllegalArgumentException.class, ArithmeticException.class})
    public ResponseEntity<Map<String, Object>> handleInvalidInput(RuntimeException exception) {
        String requestId = MDC.get("request_id");
        String traceId = MDC.get("trace_id");
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of("error", Map.of(
                "code", "ORDER_INVALID_INPUT", "message", "Dữ liệu đơn hàng không hợp lệ.",
                "details", Map.of(), "trace_id", traceId == null ? requestId : traceId)));
    }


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
