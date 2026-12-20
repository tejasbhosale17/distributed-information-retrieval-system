package com.retrieval.search;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.resource.NoResourceFoundException;

final class ApiErrors {
    static final String HEADER = "X-Correlation-ID";
    record ErrorBody(Error error) {}
    record Error(String code, String message, String correlationId, boolean retryable, List<String> details) {}
    static ErrorBody body(HttpServletRequest request, String code, String message, boolean retryable) {
        return new ErrorBody(new Error(code, message, (String) request.getAttribute(HEADER), retryable, List.of()));
    }
    static void write(ObjectMapper mapper, HttpServletRequest request, HttpServletResponse response,
            int status, String code, String message, boolean retryable) throws IOException {
        response.setStatus(status);
        if (status == 401) response.setHeader("WWW-Authenticate", "Bearer");
        response.setContentType("application/json");
        mapper.writeValue(response.getOutputStream(), body(request, code, message, retryable));
    }
}

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class CorrelationFilter extends OncePerRequestFilter {
    @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String id = request.getHeader(ApiErrors.HEADER);
        if (id == null || !id.matches("[A-Za-z0-9._-]{1,128}")) id = UUID.randomUUID().toString();
        request.setAttribute(ApiErrors.HEADER, id);
        response.setHeader(ApiErrors.HEADER, id);
        MDC.put("correlationId", id);
        try {
            chain.doFilter(request, response);
        } finally {
            MDC.remove("correlationId");
        }
    }
}

@RestControllerAdvice
class ErrorHandler {
    private static final Logger log = LoggerFactory.getLogger(ErrorHandler.class);
    @ExceptionHandler({MethodArgumentNotValidException.class, HttpMessageNotReadableException.class, InvalidSearchRequest.class})
    ResponseEntity<ApiErrors.ErrorBody> invalid(Exception e, HttpServletRequest request) {
        return ResponseEntity.badRequest().body(ApiErrors.body(request, "INVALID_REQUEST", "Invalid search request", false));
    }
    @ExceptionHandler(DependencyException.class)
    ResponseEntity<ApiErrors.ErrorBody> dependency(DependencyException e, HttpServletRequest request) {
        return ResponseEntity.status(e.status).header("Retry-After", "1")
                .body(ApiErrors.body(request, e.code, e.publicMessage, true));
    }
    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    ResponseEntity<ApiErrors.ErrorBody> media(HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE)
                .body(ApiErrors.body(request, "UNSUPPORTED_MEDIA_TYPE", "Content type must be application/json", false));
    }
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    ResponseEntity<ApiErrors.ErrorBody> method(HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED)
                .body(ApiErrors.body(request, "METHOD_NOT_ALLOWED", "Method not allowed", false));
    }
    @ExceptionHandler(NoResourceFoundException.class)
    ResponseEntity<ApiErrors.ErrorBody> missing(HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ApiErrors.body(request, "NOT_FOUND", "Resource not found", false));
    }
    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiErrors.ErrorBody> unexpected(Exception e, HttpServletRequest request) {
        log.error("Unexpected search error, correlationId={}", request.getAttribute(ApiErrors.HEADER), e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiErrors.body(request, "INTERNAL_ERROR", "An internal error occurred", false));
    }
}

class InvalidSearchRequest extends RuntimeException {}

class DependencyException extends RuntimeException {
    final HttpStatus status;
    final String code;
    final String publicMessage;
    DependencyException(HttpStatus status, String code, String publicMessage) {
        this.status = status;
        this.code = code;
        this.publicMessage = publicMessage;
    }
}
