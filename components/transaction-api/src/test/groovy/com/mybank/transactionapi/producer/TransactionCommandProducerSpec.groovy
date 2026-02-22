package com.mybank.transactionapi.producer

import com.mybank.transactionapi.dto.TransactionRequest
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.junit5.VertxTestContext
import io.vertx.kafka.client.consumer.KafkaConsumer
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker
import spock.lang.Shared
import spock.lang.Specification

import java.math.BigDecimal
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * BDD spec for TransactionCommandProducer.
 * Uses EmbeddedKafkaBroker to verify messages are produced correctly.
 */
class TransactionCommandProducerSpec extends Specification {

    @Shared
    EmbeddedKafkaBroker embeddedKafka
    Vertx vertx

    def setupSpec() {
        embeddedKafka = new EmbeddedKafkaKraftBroker(1, 1, "transaction.commands")
        embeddedKafka.afterPropertiesSet()
    }

    def cleanupSpec() {
        embeddedKafka?.destroy()
    }

    def setup() {
        vertx = Vertx.vertx()
    }

    def cleanup() {
        vertx?.close()
    }

    def "send produces JSON matching TransactionCommand schema to transaction.commands"() {
        given: "a producer and consumer connected to embedded Kafka"
        def bootstrapServers = embeddedKafka.getBrokersAsString()
        def producer = new TransactionCommandProducer(vertx, bootstrapServers)
        def testContext = new VertxTestContext()
        def receivedPayload = new AtomicReference<String>()

        def consumerConfig = [
                "bootstrap.servers"  : bootstrapServers,
                "key.deserializer"   : "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer" : "org.apache.kafka.common.serialization.StringDeserializer",
                "group.id"           : "test-consumer",
                "auto.offset.reset"  : "earliest"
        ]
        def consumer = KafkaConsumer.create(vertx, consumerConfig)
        consumer.handler { record ->
            receivedPayload.set(record.value())
            testContext.completeNow()
        }
        consumer.subscribe(Set.of("transaction.commands")).onComplete { ar ->
            if (ar.succeeded()) {
                def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
                def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
                def request = new TransactionRequest(fromId, toId, new BigDecimal("100.50"), "TRANSFER", "USD")
                def transactionId = UUID.fromString("550e8400-e29b-41d4-a716-446655440010")
                def idempotencyKey = "client-key-12345"

                producer.send(transactionId, idempotencyKey, request).onFailure(testContext::failNow)
            } else {
                testContext.failNow(ar.cause())
            }
        }

        when: "producer sends a TRANSFER command"
        // send happens in subscribe callback above
        testContext.awaitCompletion(10, TimeUnit.SECONDS)

        then: "consumer receives JSON matching TransactionCommand schema"
        !testContext.failed()
        def payload = receivedPayload.get()
        payload != null
        payload.contains('"transactionId":"550e8400-e29b-41d4-a716-446655440010"')
        payload.contains('"idempotencyKey":"client-key-12345"')
        payload.contains('"fromAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c8"')
        payload.contains('"toAccountId":"6ba7b810-9dad-11d1-80b4-00c04fd430c9"')
        payload.contains('"amount":100.5')
        payload.contains('"type":"TRANSFER"')
        payload.contains('"currency":"USD"')

        cleanup:
        awaitClose(producer, consumer)
    }

    def "send uses transactionId as Kafka message key"() {
        given: "a producer and consumer"
        def bootstrapServers = embeddedKafka.getBrokersAsString()
        def producer = new TransactionCommandProducer(vertx, bootstrapServers)
        def testContext = new VertxTestContext()
        def receivedKey = new AtomicReference<String>()

        def consumerConfig = [
                "bootstrap.servers"  : bootstrapServers,
                "key.deserializer"   : "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer" : "org.apache.kafka.common.serialization.StringDeserializer",
                "group.id"           : "test-consumer-2",
                "auto.offset.reset"  : "earliest"
        ]
        def consumer = KafkaConsumer.create(vertx, consumerConfig)
        consumer.handler { record ->
            receivedKey.set(record.key())
            testContext.completeNow()
        }
        consumer.subscribe(Set.of("transaction.commands")).onComplete { ar ->
            if (ar.succeeded()) {
                def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
                def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
                def request = new TransactionRequest(fromId, toId, new BigDecimal("50.00"), "TRANSFER", "USD")
                def transactionId = UUID.fromString("a1b2c3d4-e5f6-7890-abcd-ef1234567890")

                producer.send(transactionId, "key-xyz", request).onFailure(testContext::failNow)
            } else {
                testContext.failNow(ar.cause())
            }
        }

        when: "producer sends"
        testContext.awaitCompletion(10, TimeUnit.SECONDS)

        then: "message key is transactionId"
        !testContext.failed()
        receivedKey.get() == "a1b2c3d4-e5f6-7890-abcd-ef1234567890"

        cleanup:
        awaitClose(producer, consumer)
    }

    def "DEPOSIT omits fromAccountId in payload"() {
        given: "a producer and consumer"
        def bootstrapServers = embeddedKafka.getBrokersAsString()
        def producer = new TransactionCommandProducer(vertx, bootstrapServers)
        def testContext = new VertxTestContext()
        def receivedPayload = new AtomicReference<String>()

        def consumerConfig = [
                "bootstrap.servers"  : bootstrapServers,
                "key.deserializer"   : "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer" : "org.apache.kafka.common.serialization.StringDeserializer",
                "group.id"           : "test-consumer-3",
                "auto.offset.reset"  : "earliest"
        ]
        def consumer = KafkaConsumer.create(vertx, consumerConfig)
        consumer.handler { record ->
            receivedPayload.set(record.value())
            testContext.completeNow()
        }
        consumer.subscribe(Set.of("transaction.commands")).onComplete { ar ->
            if (ar.succeeded()) {
                def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
                def request = new TransactionRequest(null, toId, new BigDecimal("25.00"), "DEPOSIT", "EUR")
                def transactionId = UUID.randomUUID()

                producer.send(transactionId, "deposit-key", request).onFailure(testContext::failNow)
            } else {
                testContext.failNow(ar.cause())
            }
        }

        when: "producer sends DEPOSIT"
        testContext.awaitCompletion(10, TimeUnit.SECONDS)

        then: "payload does not contain fromAccountId"
        !testContext.failed()
        def payload = receivedPayload.get()
        payload != null
        !payload.contains("fromAccountId")
        payload.contains("toAccountId")
        payload.contains("DEPOSIT")

        cleanup:
        awaitClose(producer, consumer)
    }

    def "WITHDRAWAL omits toAccountId in payload"() {
        given: "a producer and consumer"
        def bootstrapServers = embeddedKafka.getBrokersAsString()
        def producer = new TransactionCommandProducer(vertx, bootstrapServers)
        def testContext = new VertxTestContext()
        def receivedPayload = new AtomicReference<String>()

        def consumerConfig = [
                "bootstrap.servers"  : bootstrapServers,
                "key.deserializer"   : "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer" : "org.apache.kafka.common.serialization.StringDeserializer",
                "group.id"           : "test-consumer-4",
                "auto.offset.reset"  : "earliest"
        ]
        def consumer = KafkaConsumer.create(vertx, consumerConfig)
        consumer.handler { record ->
            receivedPayload.set(record.value())
            testContext.completeNow()
        }
        consumer.subscribe(Set.of("transaction.commands")).onComplete { ar ->
            if (ar.succeeded()) {
                def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
                def request = new TransactionRequest(fromId, null, new BigDecimal("10.00"), "WITHDRAWAL", "USD")
                def transactionId = UUID.randomUUID()

                producer.send(transactionId, "withdraw-key", request).onFailure(testContext::failNow)
            } else {
                testContext.failNow(ar.cause())
            }
        }

        when: "producer sends WITHDRAWAL"
        testContext.awaitCompletion(10, TimeUnit.SECONDS)

        then: "payload does not contain toAccountId"
        !testContext.failed()
        def payload = receivedPayload.get()
        payload != null
        !payload.contains("toAccountId")
        payload.contains("fromAccountId")
        payload.contains("WITHDRAWAL")

        cleanup:
        awaitClose(producer, consumer)
    }

    private void awaitClose(TransactionCommandProducer producer, KafkaConsumer<String, String> consumer) {
        try {
            Future<Void> closeFuture = producer != null
                ? producer.close().compose { consumer?.close() ?: Future.succeededFuture() }
                : consumer?.close()
            closeFuture?.toCompletionStage()?.toCompletableFuture()?.get(5, TimeUnit.SECONDS)
        } catch (Exception ignored) {
            // Best-effort cleanup
        }
    }
}
