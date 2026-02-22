package com.mybank.transactionapi

import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.junit5.VertxTestContext
import io.vertx.kafka.client.consumer.KafkaConsumer
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker
import spock.lang.Shared
import spock.lang.Specification

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import java.util.UUID

/**
 * BDD spec for POST /transactions route.
 * Uses EmbeddedKafka to verify requests produce to transaction.commands and return 202.
 */
class TransactionPostRouteSpec extends Specification {

    @Shared
    EmbeddedKafkaBroker embeddedKafka

    Vertx vertx
    WebClient client

    def setupSpec() {
        embeddedKafka = new EmbeddedKafkaKraftBroker(1, 1, "transaction.commands")
        embeddedKafka.afterPropertiesSet()
    }

    def cleanupSpec() {
        embeddedKafka?.destroy()
    }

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

    def "POST /transactions with valid body returns 202 and transactionId"() {
        given: "MainVerticle deployed with embedded Kafka"
        def testContext = new VertxTestContext()
        def port = 19090
        def config = new JsonObject()
                .put("http.port", port)
                .put("kafka.bootstrap-servers", embeddedKafka.getBrokersAsString())

        when: "vertx deploys MainVerticle"
        vertx.deployVerticle(new MainVerticle(), new io.vertx.core.DeploymentOptions().setConfig(config))
                .onComplete { ar ->
                    if (ar.failed()) {
                        testContext.failNow(ar.cause())
                        return
                    }
                    def body = """
                        {
                            "fromAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                            "toAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
                            "amount": 100.50,
                            "type": "TRANSFER",
                            "currency": "USD"
                        }
                    """.trim()
                    client.post(port, "localhost", "/transactions")
                            .putHeader("Content-Type", "application/json")
                            .putHeader("X-Idempotency-Key", "test-key-123")
                            .sendBuffer(io.vertx.core.buffer.Buffer.buffer(body))
                            .onComplete { respAr ->
                                if (respAr.failed()) {
                                    testContext.failNow(respAr.cause())
                                    return
                                }
                                def response = respAr.result()
                                testContext.verify {
                                    assert response.statusCode() == 202
                                    assert response.bodyAsJsonObject().getString("transactionId") != null
                                    assert UUID.fromString(response.bodyAsJsonObject().getString("transactionId")) != null
                                }
                                testContext.completeNow()
                            }
                }

        then: "response is 202 with valid transactionId"
        assert testContext.awaitCompletion(15, TimeUnit.SECONDS)
        !testContext.failed()
    }

    def "POST /transactions without X-Idempotency-Key returns 400"() {
        given: "MainVerticle deployed"
        def testContext = new VertxTestContext()
        def port = 19091
        def config = new JsonObject()
                .put("http.port", port)
                .put("kafka.bootstrap-servers", embeddedKafka.getBrokersAsString())

        when: "POST without idempotency key"
        vertx.deployVerticle(new MainVerticle(), new io.vertx.core.DeploymentOptions().setConfig(config))
                .onComplete { ar ->
                    if (ar.failed()) {
                        testContext.failNow(ar.cause())
                        return
                    }
                    def body = '{"fromAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c8","toAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c9","amount":50,"type":"TRANSFER","currency":"USD"}'
                    client.post(port, "localhost", "/transactions")
                            .putHeader("Content-Type", "application/json")
                            .sendBuffer(io.vertx.core.buffer.Buffer.buffer(body))
                            .onComplete { respAr ->
                                if (respAr.failed()) {
                                    testContext.failNow(respAr.cause())
                                    return
                                }
                                def response = respAr.result()
                                testContext.verify {
                                    assert response.statusCode() == 400
                                    assert response.bodyAsJsonObject().getString("error")?.contains("X-Idempotency-Key")
                                }
                                testContext.completeNow()
                            }
                }

        then: "response is 400"
        assert testContext.awaitCompletion(15, TimeUnit.SECONDS)
        !testContext.failed()
    }

    def "POST /transactions with invalid body returns 400"() {
        given: "MainVerticle deployed"
        def testContext = new VertxTestContext()
        def port = 19092
        def config = new JsonObject()
                .put("http.port", port)
                .put("kafka.bootstrap-servers", embeddedKafka.getBrokersAsString())

        when: "POST with missing amount"
        vertx.deployVerticle(new MainVerticle(), new io.vertx.core.DeploymentOptions().setConfig(config))
                .onComplete { ar ->
                    if (ar.failed()) {
                        testContext.failNow(ar.cause())
                        return
                    }
                    def body = '{"fromAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c8","toAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c9","type":"TRANSFER","currency":"USD"}'
                    client.post(port, "localhost", "/transactions")
                            .putHeader("Content-Type", "application/json")
                            .putHeader("X-Idempotency-Key", "key-456")
                            .sendBuffer(io.vertx.core.buffer.Buffer.buffer(body))
                            .onComplete { respAr ->
                                if (respAr.failed()) {
                                    testContext.failNow(respAr.cause())
                                    return
                                }
                                def response = respAr.result()
                                testContext.verify {
                                    assert response.statusCode() == 400
                                    assert response.bodyAsJsonObject().getString("error") != null
                                }
                                testContext.completeNow()
                            }
                }

        then: "response is 400 with error message"
        assert testContext.awaitCompletion(15, TimeUnit.SECONDS)
        !testContext.failed()
    }

    def "POST /transactions produces message to transaction.commands"() {
        given: "consumer subscribed to transaction.commands"
        def testContext = new VertxTestContext()
        def port = 19093
        def receivedPayload = new AtomicReference<String>()

        def consumerConfig = [
                "bootstrap.servers"  : embeddedKafka.getBrokersAsString(),
                "key.deserializer"  : "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer": "org.apache.kafka.common.serialization.StringDeserializer",
                "group.id"          : "route-test-consumer",
                "auto.offset.reset" : "earliest"
        ]
        def consumer = KafkaConsumer.create(vertx, consumerConfig)
        consumer.handler { record -> receivedPayload.set(record.value()); testContext.completeNow() }
        consumer.subscribe(Set.of("transaction.commands"))

        and: "MainVerticle deployed"
        def config = new JsonObject()
                .put("http.port", port)
                .put("kafka.bootstrap-servers", embeddedKafka.getBrokersAsString())

        when: "POST valid TRANSFER"
        vertx.deployVerticle(new MainVerticle(), new io.vertx.core.DeploymentOptions().setConfig(config))
                .onComplete { ar ->
                    if (ar.failed()) {
                        testContext.failNow(ar.cause())
                        return
                    }
                    def body = '{"fromAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c8","toAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c9","amount":25.00,"type":"TRANSFER","currency":"EUR"}'
                    client.post(port, "localhost", "/transactions")
                            .putHeader("Content-Type", "application/json")
                            .putHeader("X-Idempotency-Key", "kafka-test-key")
                            .sendBuffer(io.vertx.core.buffer.Buffer.buffer(body))
                            .onFailure(testContext::failNow)
                }

        then: "consumer receives TransactionCommand JSON"
        assert testContext.awaitCompletion(15, TimeUnit.SECONDS)
        !testContext.failed()
        def payload = receivedPayload.get()
        payload != null
        payload.contains('"type":"TRANSFER"')
        payload.contains('"amount":25')
        payload.contains('"currency":"EUR"')
        payload.contains('"idempotencyKey":"kafka-test-key"')

        cleanup:
        consumer?.close()?.toCompletionStage()?.toCompletableFuture()?.get(5, TimeUnit.SECONDS)
    }
}
