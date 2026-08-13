# OpenTelemetry Local Setup Guide

This guide explains how to run the Kafka Streams application locally with OpenTelemetry instrumentation using IntelliJ IDEA.

## Prerequisites

1. **OpenTelemetry Collector** running locally (via your podman-compose setup)
2. **OpenTelemetry Java Agent** downloaded locally
3. **IntelliJ IDEA** (or any Java IDE)

## Step 1: Download OpenTelemetry Java Agent

### Option A: Manual Download (Recommended)

1. Visit the OpenTelemetry Java Instrumentation releases page:
   https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/latest

2. Download `opentelemetry-javaagent.jar` from the Assets section

3. Save it to your project root directory:
   ```
   C:/SapphireMasterClass/SapphireKafkaStreamsConsumer/sapphire-kafka-streams-consumer/opentelemetry-javaagent.jar
   ```

### Option B: Using Maven (Alternative)

Add this to your `pom.xml` to download the agent during build:

```xml
<plugin>
    <groupId>org.apache.maven.plugins</groupId>
    <artifactId>maven-dependency-plugin</artifactId>
    <version>3.6.1</version>
    <executions>
        <execution>
            <id>download-otel-agent</id>
            <phase>prepare-package</phase>
            <goals>
                <goal>copy</goal>
            </goals>
            <configuration>
                <artifactItems>
                    <artifactItem>
                        <groupId>io.opentelemetry.javaagent</groupId>
                        <artifactId>opentelemetry-javaagent</artifactId>
                        <version>2.10.0</version>
                        <type>jar</type>
                        <outputDirectory>${project.basedir}</outputDirectory>
                        <destFileName>opentelemetry-javaagent.jar</destFileName>
                    </artifactItem>
                </artifactItems>
            </configuration>
        </execution>
    </executions>
</plugin>
```

Then run: `mvn clean package`

### Option C: Using curl (Command Line)

```bash
curl -L -o opentelemetry-javaagent.jar https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/download/v2.10.0/opentelemetry-javaagent.jar
```

### Option D: PowerShell Script (If Allowed)

```powershell
.\download-otel-agent.ps1
```

## Step 2: Configure IntelliJ IDEA Run Configuration

### Option A: Using Environment Variables File

1. **Open Run/Debug Configurations**
   - Go to `Run` → `Edit Configurations...`
   - Select your main class configuration or create new one for `ActivityMetricsStreamApp`

2. **Add VM Options**
   - In the VM options field, add:
   ```
   -javaagent:opentelemetry-javaagent.jar
   ```
   
   Or use absolute path:
   ```
   -javaagent:C:/SapphireMasterClass/SapphireKafkaStreamsConsumer/sapphire-kafka-streams-consumer/opentelemetry-javaagent.jar
   ```

3. **Load Environment Variables**
   - Click on `Environment variables` field
   - Click the folder icon to load from file
   - Select `local.env` file
   - Or manually add the environment variables from `local.env`

4. **Apply and Run**
   - Click `Apply` then `OK`
   - Run the application

### Option B: Manual Configuration

1. **Open Run/Debug Configurations**
   - Go to `Run` → `Edit Configurations...`

2. **Set VM Options**
   ```
   -javaagent:opentelemetry-javaagent.jar
   -Dotel.service.name=kafka-streams-consumer
   -Dotel.traces.exporter=otlp
   -Dotel.metrics.exporter=otlp
   -Dotel.logs.exporter=otlp
   -Dotel.exporter.otlp.endpoint=http://localhost:4317
   -Dotel.exporter.otlp.protocol=grpc
   -Dotel.resource.attributes=service.name=kafka-streams-consumer,service.version=1.0.0,deployment.environment=local,environment=development
   -Dotel.instrumentation.logback.mdc-add-baggage=true
   -Dotel.instrumentation.kafka.enabled=true
   -Dotel.instrumentation.kafka.producer.enabled=true
   -Dotel.instrumentation.kafka.consumer.enabled=true
   -Dotel.metric.export.interval=30000
   ```

3. **Set Environment Variables**
   Add these in the Environment variables section:
   ```
   KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   SCHEMA_REGISTRY_URL=http://localhost:8081
   INPUT_TOPIC=health.metrics.activity
   ALERT_TOPIC=health.metrics.activity.alerts
   STATE_STORE_DIR=./state
   NUM_STREAM_THREADS=2
   MICROMETER_OTLP_ENDPOINT=http://localhost:4318
   ```

## Step 3: Verify OpenTelemetry is Working

After starting the application, you should see:

1. **Console logs** showing OTel initialization:
   ```
   [otel.javaagent] OpenTelemetry Javaagent enabled
   ```

2. **Traces and metrics** being sent to your OTel Collector at `localhost:4317`

3. **Micrometer metrics** being sent to `localhost:4318`

## Troubleshooting

### Agent Not Loading
- Verify the path to `opentelemetry-javaagent.jar` is correct
- Use absolute path if relative path doesn't work
- Check IntelliJ working directory matches project root

### Connection Refused to OTel Collector
- Ensure your podman-compose with OTel Collector is running
- Verify ports 4317 (gRPC) and 4318 (HTTP) are accessible
- Check `OTEL_EXPORTER_OTLP_ENDPOINT` points to correct host

### No Metrics/Traces Appearing
- Check OTel Collector logs for incoming data
- Verify `OTEL_TRACES_EXPORTER=otlp` and `OTEL_METRICS_EXPORTER=otlp` are set
- Enable debug logging: `-Dotel.javaagent.debug=true`

### Kafka Instrumentation Not Working
- Ensure Kafka instrumentation is enabled:
  - `-Dotel.instrumentation.kafka.enabled=true`
- Check application logs for Kafka-related spans

## Quick Start Commands

### Download Agent
```powershell
.\download-otel-agent.ps1
```

### Run from Command Line (Alternative to IntelliJ)
```powershell
# Build the application
mvn clean package

# Run with OTel agent
java -javaagent:opentelemetry-javaagent.jar `
  -Dotel.service.name=kafka-streams-consumer `
  -Dotel.exporter.otlp.endpoint=http://localhost:4317 `
  -Dotel.resource.attributes=service.name=kafka-streams-consumer,environment=local `
  -jar target/sapphire-kafka-streams-consumer-1.0.0.jar
```

## Environment Variables Reference

See `local.env` for complete list of environment variables used for local development.

Key variables:
- `OTEL_SERVICE_NAME`: Service identifier in traces/metrics
- `OTEL_EXPORTER_OTLP_ENDPOINT`: OTel Collector endpoint (gRPC)
- `MICROMETER_OTLP_ENDPOINT`: Micrometer metrics endpoint (HTTP)
- `OTEL_RESOURCE_ATTRIBUTES`: Additional resource attributes for telemetry

## Additional Resources

- [OpenTelemetry Java Agent Documentation](https://opentelemetry.io/docs/instrumentation/java/automatic/)
- [OpenTelemetry Collector Documentation](https://opentelemetry.io/docs/collector/)
- [Kafka Instrumentation](https://github.com/open-telemetry/opentelemetry-java-instrumentation/tree/main/instrumentation/kafka)