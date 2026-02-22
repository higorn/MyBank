package com.mybank.transactionapi

import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.junit5.VertxTestContext
import spock.lang.Specification

import java.util.concurrent.TimeUnit

/**
 * BDD spec for Transaction API Vert.x HTTP server.
 * Verifies server starts and responds to health check.
 */
class TransactionApiApplicationSpec extends Specification {

    def "Vert.x HTTP server starts and listens on configured port"() {
        given: "Vert.x instance and test port"
        def vertx = Vertx.vertx()
        def testContext = new VertxTestContext()
        def port = 18080

        when: "MainVerticle is deployed with configured port"
        vertx.deployVerticle(
                new MainVerticle(),
                new io.vertx.core.DeploymentOptions().setConfig(new JsonObject().put("http.port", port))
        ).onComplete { deployAr ->
            if (deployAr.failed()) {
                testContext.failNow(deployAr.cause())
                return
            }
            def client = WebClient.create(vertx)
            client.get(port, "localhost", "/health").send().onComplete { responseAr ->
                if (responseAr.succeeded()) {
                    def response = responseAr.result()
                    testContext.verify {
                        assert response.statusCode() == 200
                        assert response.bodyAsString().contains("UP")
                    }
                    testContext.completeNow()
                } else {
                    testContext.failNow(responseAr.cause())
                }
            }
        }

        then: "server responds with 200 and status UP"
        assert testContext.awaitCompletion(10, TimeUnit.SECONDS)
        if (testContext.failed()) {
            throw testContext.failure()
        }

        cleanup:
        vertx?.close()
    }
}
