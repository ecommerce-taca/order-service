package com.taca.order.observability;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component("orderRequestContextFilter")
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestContextFilter extends OncePerRequestFilter {

    private static final Pattern REQUEST_ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");
    private static final Pattern TRACEPARENT = Pattern.compile(
            "00-[0-9a-fA-F]{32}-[0-9a-fA-F]{16}-[0-9a-fA-F]{2}");

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String suppliedId = request.getHeader("X-Request-ID");
        String requestId = suppliedId != null && REQUEST_ID.matcher(suppliedId).matches()
                ? suppliedId : UUID.randomUUID().toString();
        String traceparent = request.getHeader("traceparent");
        MDC.put("request_id", requestId);
        response.setHeader("X-Request-ID", requestId);
        if (traceparent != null && TRACEPARENT.matcher(traceparent).matches()) {
            response.setHeader("traceparent", traceparent);
            MDC.put("trace_id", traceparent.substring(3, 35).toLowerCase());
            MDC.put("span_id", traceparent.substring(36, 52).toLowerCase());
        }
        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove("request_id");
            MDC.remove("trace_id");
            MDC.remove("span_id");
        }
    }
}
