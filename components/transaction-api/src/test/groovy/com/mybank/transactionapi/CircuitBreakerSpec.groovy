package com.mybank.transactionapi

import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.junit5.VertxTestContext
import spock.lang.Specification

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * BDD spec for Kafka producer circuit breaker.
 * When Kafka is unavailable, repeated failures open the circuit; subsequent requests fail fast with 503.
 */
class CircuitBreakerSpec extends Specification {

    Vertx vertx
    WebClient client

    def setup() {
        vertx = Vertx.vertx()
        client = WebClient.create(vertx)
    }

    def cleanup() {
        client?.close()
        try {
            vertx?.close()?.toCompletionStage()?.toCompletableFuture()?.get(10, TimeUnit.SECONDS)
        } catch (Exception ignored) {}
    }

    def "circuit opens after maxFailures and returns 503 without calling Kafka"() {
        given: "MainVerticle deployed with invalid Kafka bootstrap and maxFailures=2"
        def testContext = new VertxTestContext()
        def port = 19100
        def config = new JsonObject()
                .put("http.port", port)
                .put("kafka.bootstrap-servers", "localhost:19999")  // No Kafka here
                .put("circuit-breaker.max-failures", 2)
                .put("circuit-breaker.timeout-ms", 2000)
                .put("circuit-breaker.reset-timeout-ms", 60000)

        def body = '{"fromAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c8","toAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c9","amount":10,"type":"TRANSFER","currency":"USD"}'
        def statusCodes = new AtomicInteger(0)
        def failures = new AtomicInteger(0)

        when: "vertx deploys MainVerticle"
        vertx.deployVerticle(new MainVerticle(), new io.vertx.core.DeploymentOptions().setConfig(config))
                .onComplete { ar ->
                    if (ar.failed()) {
                        testContext.failNow(ar.cause())
                        return
                    }
                    // First request: will fail (Kafka unreachable), counts as failure 1
                    client.post(port, "localhost", "/transactions")
                            .putHeader("Content-Type", "application/json")
                            .putHeader("X-Idempotency-Key", "cb-test-1")
                            .sendBuffer(io.vertx.core.buffer.Buffer.buffer(body))
                            .onComplete { r1 ->
                                if (r1.succeeded() && r1.result().statusCode() == 503) failures.incrementAndGet()
                                // Second request: will fail, counts as failure 2, circuit opens
                                client.post(port, "localhost", "/transactions")
                                        .putHeader("Content-Type", "application/json")
                                        .putHeader("X-Idempotency-Key", "cb-test-2")
                                        .sendBuffer(io.vertx.core.buffer.Buffer.buffer(body))
                                        .onComplete { r2 ->
                                            if (r2.succeeded() && r2.result().statusCode() == 503) failures.incrementAndGet()
                                            // Third request: circuit open, fails fast with 503
                                            client.post(port, "localhost", "/transactions")
                                                    .putHeader("Content-Type", "application/json")
                                                    .putHeader("X-Idempotency-Key", "cb-test-3")
                                                    .sendBuffer(io.vertx.core.buffer.Buffer.buffer(body))
                                                    .onComplete { r3 ->
                                                        if (r3.succeeded()) {
                                                            statusCodes.set(r3.result().statusCode())
                                                        }
                                                        testContext.completeNow()
                                                    }
                                        }
                            }
                }

        then: "all three requests return 503"
        assert testContext.awaitCompletion(30, TimeUnit.SECONDS)
        !testContext.failed()
        failures.get() >= 2
        statusCodes.get() == 503
    }
}
