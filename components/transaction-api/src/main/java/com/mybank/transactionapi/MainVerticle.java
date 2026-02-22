package com.mybank.transactionapi;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpServer;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;

public class MainVerticle extends AbstractVerticle {

    @Override
    public void start(Promise<Void> startPromise) {
        int port = config().getInteger("http.port", 8080);

        Router router = Router.router(vertx);
        router.route().handler(BodyHandler.create());

        router.get("/health").handler(rc -> rc.response()
                .putHeader("Content-Type", "application/json")
                .end("{\"status\":\"UP\"}"));

        HttpServer server = vertx.createHttpServer();
        server.requestHandler(router)
                .listen(port)
                .onSuccess(httpServer -> {
                    System.out.println("Transaction API listening on port " + httpServer.actualPort());
                    startPromise.complete();
                })
                .onFailure(startPromise::fail);
    }
}
