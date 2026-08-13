FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /app

# Copy pom.xml and download dependencies
COPY pom.xml .
RUN mvn dependency:go-offline -B

# Copy source code
COPY src ./src

# Build the application
RUN mvn clean package -DskipTests

# Runtime stage - Use standard JRE instead of Alpine for RocksDB compatibility
FROM eclipse-temurin:17-jre

WORKDIR /app

# Install curl for downloading OpenTelemetry agent
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl procps && \
    rm -rf /var/lib/apt/lists/*

# Download OpenTelemetry Java agent
ARG OTEL_VERSION=2.2.0
RUN curl -L -o /app/opentelemetry-javaagent.jar \
    https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/download/v${OTEL_VERSION}/opentelemetry-javaagent.jar

# Create logs directory
RUN mkdir -p /app/logs

# Copy the built JAR from builder stage
COPY --from=builder /app/target/sapphire-kafka-streams-consumer-1.0.0.jar /app/app.jar

# Create state store directory
RUN mkdir -p /app/state

# Expose JMX port for monitoring
EXPOSE 9999

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD pgrep -f "sapphire-kafka-streams-consumer" || exit 1

# Run the application with OpenTelemetry agent
ENTRYPOINT ["java", \
    "-javaagent:/app/opentelemetry-javaagent.jar", \
    "-Djava.security.egd=file:/dev/./urandom", \
    "-Dcom.sun.management.jmxremote", \
    "-Dcom.sun.management.jmxremote.port=9999", \
    "-Dcom.sun.management.jmxremote.rmi.port=9999", \
    "-Dcom.sun.management.jmxremote.authenticate=false", \
    "-Dcom.sun.management.jmxremote.ssl=false", \
    "-jar", "/app/app.jar"]