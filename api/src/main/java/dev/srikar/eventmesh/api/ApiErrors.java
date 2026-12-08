package dev.srikar.eventmesh.api;

import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;

@RestControllerAdvice
final class ApiErrors {
    @ExceptionHandler({MethodArgumentNotValidException.class, HttpMessageNotReadableException.class,
            MissingRequestHeaderException.class, MethodArgumentTypeMismatchException.class})
    ResponseEntity<Map<String,String>> invalid(Exception ignored) {
        return ResponseEntity.badRequest().body(Map.of("error", "invalid_request"));
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<Map<String,String>> status(ResponseStatusException error) {
        String code = switch (error.getStatusCode().value()) {
            case 400 -> "invalid_request";
            case 404 -> "not_found";
            case 409 -> "idempotency_conflict";
            default -> "request_failed";
        };
        return ResponseEntity.status(error.getStatusCode()).body(Map.of("error", code));
    }

    @ExceptionHandler(IllegalStateException.class)
    ResponseEntity<Map<String,String>> unavailable(IllegalStateException ignored) {
        return ResponseEntity.status(503).body(Map.of("error", "storage_unavailable"));
    }
}
