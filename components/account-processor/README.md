# Account Processor

Spring Boot + Apache Camel consumer for `account.commands` Kafka topic. Processes account commands (create, update, close) and persists to PostgreSQL with idempotency via Redis.

## Build

```bash
mvn clean package
```

## Run locally

1. Start infrastructure: `cd infrastructure && docker-compose up -d`
2. Run: `mvn spring-boot:run`

## Docker

### Build image

```bash
docker build -t account-processor:latest .
```

### Run with environment variables

All application properties can be overridden via environment variables (Spring Boot relaxed binding):

```bash
docker run -e SPRING_DATASOURCE_URL=jdbc:postgresql://postgres:5432/banking \
  -e SPRING_DATASOURCE_USERNAME=banking \
  -e SPRING_DATASOURCE_PASSWORD=banking \
  -e SPRING_DATA_REDIS_HOST=redis \
  -e SPRING_DATA_REDIS_PORT=6379 \
  -e CAMEL_COMPONENT_KAFKA_BROKERS=kafka:29092 \
  account-processor:latest
```

### Environment variables

| Variable | Property | Default | Description |
|----------|----------|---------|-------------|
| `SPRING_DATASOURCE_URL` | `spring.datasource.url` | `jdbc:postgresql://localhost:5432/banking` | PostgreSQL JDBC URL |
| `SPRING_DATASOURCE_USERNAME` | `spring.datasource.username` | `banking` | Database username |
| `SPRING_DATASOURCE_PASSWORD` | `spring.datasource.password` | `banking` | Database password |
| `SPRING_DATA_REDIS_HOST` | `spring.data.redis.host` | `localhost` | Redis host |
| `SPRING_DATA_REDIS_PORT` | `spring.data.redis.port` | `6379` | Redis port |
| `CAMEL_COMPONENT_KAFKA_BROKERS` | `camel.component.kafka.brokers` | `localhost:9092` | Kafka broker list |
| `CAMEL_DLQ_URI` | `camel.dlq.uri` | `kafka:dead-letter.queue` | Dead-letter queue URI for failed messages |

When running in docker-compose with the infrastructure stack, use service names: `postgres`, `redis`, `kafka:29092`.

## Tests

```bash
# Unit tests only
mvn test

# With integration tests (requires infrastructure: docker-compose up -d)
mvn test -Pintegration
```
