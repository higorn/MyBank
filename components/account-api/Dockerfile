# Build stage
FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build

# Copy pom and download dependencies (cached layer)
COPY pom.xml .
RUN mvn dependency:go-offline -B

# Copy source and build
COPY src ./src
RUN mvn package -Dmaven.test.skip=true -B

# Runtime stage (use -jammy for ARM64/Apple Silicon compatibility; alpine not supported on arm64)
FROM eclipse-temurin:17-jre-jammy

RUN groupadd -g 1000 appgroup && useradd -u 1000 -g appgroup -m -s /bin/bash appuser
WORKDIR /app

COPY --from=builder /build/target/account-api-*.jar app.jar

RUN chown -R appuser:appgroup /app
USER appuser

ENTRYPOINT ["java", "-jar", "app.jar"]
