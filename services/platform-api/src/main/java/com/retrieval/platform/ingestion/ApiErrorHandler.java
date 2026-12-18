package com.retrieval.platform.ingestion;

import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.multipart.support.MissingServletRequestPartException;

@RestControllerAdvice
class ApiErrorHandler {
    private static final Logger log = LoggerFactory.getLogger(ApiErrorHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<Map<String, Object>> api(ApiException e) {
        return response(e.status(), e.code(), e.getMessage(), e.retryable());
    }

    @ExceptionHandler({MethodArgumentNotValidException.class, HttpMessageNotReadableException.class,
            MissingRequestHeaderException.class, MissingServletRequestPartException.class,
            MethodArgumentTypeMismatchException.class, MaxUploadSizeExceededException.class})
    ResponseEntity<Map<String, Object>> invalid(Exception e) {
        return response(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Request validation failed", false);
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<Map<String, Object>> database(DataAccessException e) {
        log.error("Database operation failed", e);
        return response(HttpStatus.SERVICE_UNAVAILABLE, "DATABASE_UNAVAILABLE", "Database operation failed", true);
    }

    private ResponseEntity<Map<String, Object>> response(HttpStatus status, String code, String message, boolean retryable) {
        return ResponseEntity.status(status).body(Map.of("error", Map.of(
                "code", code, "message", message, "correlationId", MDC.get("correlationId"),
                "retryable", retryable, "details", List.of())));
    }
}
