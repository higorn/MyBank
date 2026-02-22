package com.mybank.transactionapi.producer;

import com.mybank.transactionapi.dto.TransactionRequest;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import io.vertx.kafka.client.producer.RecordMetadata;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Produces TransactionCommand JSON to transaction.commands topic.
 */
public class TransactionCommandProducer {

    private static final String TOPIC = "transaction.commands";

    private final KafkaProducer<String, String> producer;
    private final TransactionCommandSerializer serializer;

    public TransactionCommandProducer(Vertx vertx, String bootstrapServers) {
        this(vertx, bootstrapServers, new TransactionCommandSerializer());
    }

    TransactionCommandProducer(Vertx vertx, String bootstrapServers, TransactionCommandSerializer serializer) {
        Map<String, String> config = new HashMap<>();
        config.put("bootstrap.servers", bootstrapServers);
        config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("acks", "1");
        this.producer = KafkaProducer.create(vertx, config);
        this.serializer = serializer;
    }

    /**
     * Sends TransactionCommand to Kafka. Uses transactionId as message key.
     */
    public Future<RecordMetadata> send(UUID transactionId, String idempotencyKey, TransactionRequest request) {
        try {
            String payload = serializer.toJson(transactionId, idempotencyKey, request);
            KafkaProducerRecord<String, String> record = KafkaProducerRecord.create(
                    TOPIC, transactionId.toString(), payload);
            return producer.send(record);
        } catch (Exception e) {
            return Future.failedFuture(e);
        }
    }

    /**
     * Closes the producer. Returns a Future that completes when the producer is fully closed.
     */
    public io.vertx.core.Future<Void> close() {
        return producer.close();
    }
}
