package io.keychain.queue;

import org.springframework.http.HttpStatus;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

@RestControllerAdvice
final class ApiErrors {
    record Error(String error) {}

    @ExceptionHandler(QueueService.NotFound.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    Error missing() { return new Error("Unknown queue"); }

    @ExceptionHandler(QueueService.AlreadyExists.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    Error duplicate() { return new Error("Queue already exists"); }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    Error invalid(IllegalArgumentException e) { return new Error(e.getMessage()); }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    Error malformed() { return new Error("Invalid JSON or field type"); }
}
