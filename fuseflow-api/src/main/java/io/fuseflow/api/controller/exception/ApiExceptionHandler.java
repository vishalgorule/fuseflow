package io.fuseflow.api.controller.exception;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.persistence.spi.StoreException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Maps history and store errors to the documented error body.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(HistoryException.class)
    public ResponseEntity<Map<String, Object>> handleHistory(HistoryException e) {
        String code = e.code().name();
        HttpStatus status =
                switch (e.code()) {
                    case INVALID_ARGUMENT -> HttpStatus.BAD_REQUEST;
                    case NOT_FOUND -> HttpStatus.NOT_FOUND;
                    case ALREADY_EXISTS -> HttpStatus.CONFLICT;
                    case FAILED_PRECONDITION -> HttpStatus.PRECONDITION_FAILED;
                    case RESOURCE_EXHAUSTED -> HttpStatus.TOO_MANY_REQUESTS;
                    case DEADLINE_EXCEEDED -> HttpStatus.GATEWAY_TIMEOUT;
                    case UNAVAILABLE, OWNER_MISMATCH -> HttpStatus.SERVICE_UNAVAILABLE;
                    case NONDETERMINISTIC -> HttpStatus.CONFLICT;
                    case UNAUTHENTICATED -> HttpStatus.UNAUTHORIZED;
                    case PERMISSION_DENIED -> HttpStatus.FORBIDDEN;
                    case UNIMPLEMENTED -> HttpStatus.NOT_IMPLEMENTED;
                };
        return error(status, code, e.getMessage());
    }

    @ExceptionHandler(StoreException.class)
    public ResponseEntity<Map<String, Object>> handleStore(StoreException e) {
        HttpStatus status;
        String code;
        if (e instanceof StoreException.InvalidArgument) {
            status = HttpStatus.BAD_REQUEST;
            code = "INVALID_ARGUMENT";
        } else if (e instanceof StoreException.NotFound) {
            status = HttpStatus.NOT_FOUND;
            code = "NOT_FOUND";
        } else if (e instanceof StoreException.AlreadyExists) {
            status = HttpStatus.CONFLICT;
            code = "ALREADY_EXISTS";
        } else if (e instanceof StoreException.Conflict) {
            status = HttpStatus.CONFLICT;
            code = "FAILED_PRECONDITION";
        } else if (e instanceof StoreException.ResourceExhausted) {
            status = HttpStatus.TOO_MANY_REQUESTS;
            code = "RESOURCE_EXHAUSTED";
        } else if (e instanceof StoreException.Fenced) {
            return error(
                    HttpStatus.SERVICE_UNAVAILABLE, "OWNER_MISMATCH", "Shard ownership changed");
        } else {
            log.error("Unhandled store error", e);
            return error(
                    HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL", "Internal server error");
        }
        return error(status, code, e.getMessage());
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Map<String, Object>> handleUnreadable(HttpMessageNotReadableException e) {
        return error(HttpStatus.BAD_REQUEST, "INVALID_ARGUMENT", "Invalid request body");
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<Map<String, Object>> handleTypeMismatch(
            MethodArgumentTypeMismatchException e) {
        return error(
                HttpStatus.BAD_REQUEST,
                "INVALID_ARGUMENT",
                "Invalid value for parameter: " + e.getName());
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> handleUnexpected(Exception e) {
        log.error("Unhandled API error", e);
        return error(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL", "Internal server error");
    }

    private static ResponseEntity<Map<String, Object>> error(
            HttpStatus status, String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("message", message);
        body.put("requestId", null);
        body.put("details", Map.of());
        return ResponseEntity.status(status).body(body);
    }
}
