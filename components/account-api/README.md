# Account API

Spring Boot REST API that produces to `account.commands` Kafka topic.

## Building

```bash
mvn clean package
```

## Running

```bash
java -jar target/account-api-1.0.0.jar
```

Or with Spring Boot:

```bash
mvn spring-boot:run
```

## Spock Tests (Java 17 Required)

Tests use Spock with BDD style (`given`/`when`/`then`). **Spock/Groovy requires Java 17** for compilation—Groovy's ASM does not yet support Java 23 bytecode.

To run tests with Java 17:

```bash
export JAVA_HOME=/path/to/jdk-17  # e.g. $(/usr/libexec/java_home -v 17)
mvn clean test
```

Alternatively, configure [Maven Toolchains](https://maven.apache.org/guides/mini/guide-using-toolchains.html) with JDK 17 in `~/.m2/toolchains.xml`.

## Integration Tests

Integration tests verify the full flow: Account API → Kafka → Account Processor → PostgreSQL. They use `docker-compose.integration.yaml` for Postgres, Kafka, Redis, and account-processor (Docker required).

**Prerequisites:**
1. Start the integration stack from `infrastructure/`:
   ```bash
   cd infrastructure && docker compose -f docker-compose.integration.yaml up -d
   ```
2. Wait for containers to be healthy (Postgres: 5433, Kafka: 9093, Redis: 6380, account-processor)

**Run integration tests:**

```bash
mvn test -Pintegration
```

This runs all tests including `AccountApiIntegrationSpec`, which asserts:
- POST /accounts → command consumed → account persisted in DB
- PUT /accounts/{id} → UpdateAccountCommand → status change (e.g. FROZEN)
- DELETE /accounts/{id} → CloseAccountCommand → status CLOSED
