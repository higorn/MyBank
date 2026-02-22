package com.mybank.transactionapi;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;

public class TransactionApi {

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();

        JsonObject config = new JsonObject()
                .put("http.port", Integer.parseInt(System.getenv().getOrDefault("TRANSACTION_API_PORT", "8080")))
                .put("kafka.bootstrap-servers", System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));

        vertx.deployVerticle(new MainVerticle(), new DeploymentOptions().setConfig(config))
                .onSuccess(id -> System.out.println("MainVerticle deployed: " + id))
                .onFailure(err -> {
                    System.err.println("Failed to deploy MainVerticle: " + err.getMessage());
                    vertx.close();
                });
    }
}
