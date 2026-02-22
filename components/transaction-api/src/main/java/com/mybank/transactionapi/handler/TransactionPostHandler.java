package com.mybank.transactionapi.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mybank.transactionapi.dto.TransactionRequest;
import com.mybank.transactionapi.producer.TransactionCommandProducer;
import com.mybank.transactionapi.validation.TransactionRequestValidator;
import com.mybank.transactionapi.validation.ValidationResult;
import io.vertx.circuitbreaker.CircuitBreaker;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.ext.web.RoutingContext;
import io.vertx.kafka.client.producer.RecordMetadata;

import java.util.UUID;

/**
 * Handles POST /transactions. Validates request, produces to Kafka via circuit breaker, returns 202 with transactionId.
 */
public class TransactionPostHandler implements Handler<RoutingContext> {

    private static final String IDEMPOTENCY_KEY_HEADER = "X-Idempotency-Key";

    private final TransactionCommandProducer producer;
    private final CircuitBreaker circuitBreaker;
    private final TransactionRequestValidator validator;
    private final ObjectMapper objectMapper;
    private final Vertx vertx;

    public TransactionPostHandler(Vertx vertx, TransactionCommandProducer producer, CircuitBreaker circuitBreaker) {
        this(vertx, producer, circuitBreaker, new TransactionRequestValidator(), new ObjectMapper());
    }

    TransactionPostHandler(Vertx vertx, TransactionCommandProducer producer, CircuitBreaker circuitBreaker,
                          TransactionRequestValidator validator, ObjectMapper objectMapper) {
        this.vertx = vertx;
        this.producer = producer;
        this.circuitBreaker = circuitBreaker;
        this.validator = validator;
        this.objectMapper = objectMapper;
    }

    @Override
    public void handle(RoutingContext ctx) {
        String idempotencyKey = ctx.request().getHeader(IDEMPOTENCY_KEY_HEADER);
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            respondError(ctx, 400, "X-Idempotency-Key header is required");
            return;
        }

        vertx.<TransactionRequest>executeBlocking(promise -> {
            try {
                TransactionRequest request = objectMapper.readValue(
                        ctx.body().buffer().getBytes(),
                        TransactionRequest.class);
                promise.complete(request);
            } catch (Exception e) {
                promise.fail(e);
            }
        }).onSuccess(request -> {
            ValidationResult result = validator.validate(request);
            if (!result.valid()) {
                respondError(ctx, 400, result.errorMessage());
                return;
            }

            UUID transactionId = UUID.randomUUID();
            circuitBreaker.<RecordMetadata>execute(promise ->
                    producer.send(transactionId, idempotencyKey, request).onComplete(promise))
                    .onSuccess(metadata -> {
                        ctx.response()
                                .setStatusCode(202)
                                .putHeader("Content-Type", "application/json")
                                .end("{\"transactionId\":\"" + transactionId + "\"}");
                    })
                    .onFailure(err -> {
                        respondError(ctx, 503, "Failed to submit transaction: " + err.getMessage());
                    });
        }).onFailure(err -> {
            String message = err.getCause() != null ? err.getCause().getMessage() : err.getMessage();
            respondError(ctx, 400, "Invalid request body: " + message);
        });
    }

    private void respondError(RoutingContext ctx, int statusCode, String message) {
        ctx.response()
                .setStatusCode(statusCode)
                .putHeader("Content-Type", "application/json")
                .end("{\"error\":\"" + escapeJson(message) + "\"}");
    }

    private static String escapeJson(String s) {
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }
}
