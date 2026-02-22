# Build stage (context must be repo root - account-api has test-scoped account-processor dep;
# Maven resolves test deps even with maven.test.skip, and go-offline exclude filters don't work per MDEP-725)
FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build

# Build and install account-processor first (account-api test dependency - required for resolution)
COPY components/account-processor/pom.xml components/account-processor/
COPY components/account-processor/src components/account-processor/src
RUN cd components/account-processor && mvn install -Dmaven.test.skip=true -B

# Build account-api
COPY components/account-api/pom.xml components/account-api/
RUN cd components/account-api && mvn dependency:go-offline -B

COPY components/account-api/src components/account-api/src
RUN cd components/account-api && mvn package -Dmaven.test.skip=true -B

# Runtime stage (use -jammy for ARM64/Apple Silicon compatibility; alpine not supported on arm64)
FROM eclipse-temurin:17-jre-jammy

RUN groupadd -g 1000 appgroup && useradd -u 1000 -g appgroup -m -s /bin/bash appuser
WORKDIR /app

COPY --from=builder /build/components/account-api/target/account-api-*.jar app.jar

RUN chown -R appuser:appgroup /app
USER appuser

ENTRYPOINT ["java", "-jar", "app.jar"]
