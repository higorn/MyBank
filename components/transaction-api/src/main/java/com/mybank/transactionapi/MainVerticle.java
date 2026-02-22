package com.mybank.transactionapi;

import com.mybank.transactionapi.handler.TransactionPostHandler;
import com.mybank.transactionapi.producer.TransactionCommandProducer;
import io.vertx.circuitbreaker.CircuitBreaker;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpServer;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;

public class MainVerticle extends AbstractVerticle {

    private TransactionCommandProducer producer;
    private CircuitBreaker circuitBreaker;

    @Override
    public void start(Promise<Void> startPromise) {
        int port = config().getInteger("http.port", 8080);
        String bootstrapServers = config().getString("kafka.bootstrap-servers", "localhost:9092");

        producer = new TransactionCommandProducer(vertx, bootstrapServers);

        var cbOptions = new CircuitBreakerOptions()
                .setMaxFailures(config().getInteger("circuit-breaker.max-failures", 5))
                .setTimeout(config().getInteger("circuit-breaker.timeout-ms", 5000))
                .setResetTimeout(config().getInteger("circuit-breaker.reset-timeout-ms", 10000));
        circuitBreaker = CircuitBreaker.create("kafka-producer", vertx, cbOptions);

        Router router = Router.router(vertx);
        router.route().handler(BodyHandler.create());

        router.get("/health").handler(rc -> rc.response()
                .putHeader("Content-Type", "application/json")
                .end("{\"status\":\"UP\"}"));

        router.post("/transactions").handler(new TransactionPostHandler(vertx, producer, circuitBreaker));

        HttpServer server = vertx.createHttpServer();
        server.requestHandler(router)
                .listen(port)
                .onSuccess(httpServer -> {
                    System.out.println("Transaction API listening on port " + httpServer.actualPort());
                    startPromise.complete();
                })
                .onFailure(startPromise::fail);
    }

    @Override
    public void stop(Promise<Void> stopPromise) {
        if (circuitBreaker != null) {
            circuitBreaker.close();
        }
        if (producer != null) {
            producer.close().onComplete(stopPromise);
        } else {
            stopPromise.complete();
        }
    }
}
