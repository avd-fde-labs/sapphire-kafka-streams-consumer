# Sapphire Kafka Streams Consumer

A Kafka Streams application that monitors health activity metrics and generates alerts when step counts fall below a threshold within a 5-minute window.

## Overview

This application consumes activity metrics from the `health.metrics.activity` Kafka topic and performs stateful stream processing to:
- Filter step count metrics
- Aggregate steps per user in 5-minute tumbling windows
- Generate alerts when total steps < 50 in any window
- Publish alerts to `health.metrics.activity.alerts` topic

## Architecture

### Key Components

1. **ActivityMetricsStreamApp** - Main application entry point
2. **ActivityMetricsTopology** - Kafka Streams topology definition
3. **StreamsConfigBuilder** - Configuration management
4. **StepCountAlert** - Alert data model
5. **JsonSerde** - Custom JSON serialization for alerts

### Stream Processing Flow

```
health.metrics.activity (Avro)
    ↓
Filter: metric_name == "health_activity_steps"
    ↓
SelectKey: user_id
    ↓
FlatMapValues: Extract data_points
    ↓
GroupByKey: user_id
    ↓
WindowedBy: 5-minute tumbling windows (30s grace period)
    ↓
Aggregate: Sum step values
    ↓
Suppress: Until window closes
    ↓
Filter: total_steps < 50
    ↓
Map: Create StepCountAlert
    ↓
health.metrics.activity.alerts (JSON)
```

## Prerequisites

- Java 17 or higher
- Apache Kafka 3.6.1+
- Confluent Schema Registry 7.6.0+
- Maven 3.8+

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker addresses |
| `SCHEMA_REGISTRY_URL` | `http://localhost:8081` | Schema Registry URL |
| `INPUT_TOPIC` | `health.metrics.activity` | Input topic name |
| `ALERT_TOPIC` | `health.metrics.activity.alerts` | Alert output topic |
| `STATE_STORE_DIR` | `/tmp/kafka-streams` | State store directory |
| `NUM_STREAM_THREADS` | `2` | Number of processing threads |
| `CLEAN_STATE_ON_START` | `false` | Clean state on startup |

### Application Properties

Configuration can also be set in `src/main/resources/application.properties`:

```properties
kafka.bootstrap.servers=localhost:9092
schema.registry.url=http://localhost:8081
input.topic=health.metrics.activity
alert.topic=health.metrics.activity.alerts
alert.step.threshold=50
alert.window.minutes=5
```

## Building the Application

### Generate Avro Classes

```bash
mvn clean generate-sources
```

This generates Java classes from the Avro schema in `src/main/avro/activity-metric.avsc`.

### Build JAR

```bash
mvn clean package
```

This creates a fat JAR: `target/sapphire-kafka-streams-consumer-1.0.0.jar`

## Running the Application

### Local Development

#### Without OpenTelemetry
```bash
# Start Kafka and Schema Registry first
# Then run the application
mvn exec:java -Dexec.mainClass="com.healthmetrics.streams.ActivityMetricsStreamApp"
```

#### With OpenTelemetry (Recommended)

For local development with OpenTelemetry instrumentation, see **[OTEL_LOCAL_SETUP.md](OTEL_LOCAL_SETUP.md)** for detailed instructions.

**Quick Setup:**
1. Download the OpenTelemetry Java Agent:
   - Visit: https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/latest
   - Download `opentelemetry-javaagent.jar` and save to project root
   - Or use Maven: add dependency plugin (see OTEL_LOCAL_SETUP.md)

2. Configure IntelliJ IDEA Run Configuration:
   - Add VM option: `-javaagent:opentelemetry-javaagent.jar`
   - Load environment variables from `local.env`
   - Run the application

3. Ensure your OTel Collector is running (via podman-compose)

The application will automatically send traces, metrics, and logs to your local OTel Collector at `localhost:4317`.

### Production Deployment

```bash
java -jar target/sapphire-kafka-streams-consumer-1.0.0.jar
```

### Docker Deployment

```bash
docker build -t sapphire-kafka-streams-consumer .
docker run -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
           -e SCHEMA_REGISTRY_URL=http://schema-registry:8081 \
           sapphire-kafka-streams-consumer
```

## Input Schema

The application expects Avro messages with the following schema:

```json
{
  "type": "record",
  "name": "ActivityMetric",
  "namespace": "com.healthmetrics.telemetry.activity",
  "fields": [
    {"name": "request_id", "type": "string"},
    {"name": "resource", "type": "Resource"},
    {"name": "scope", "type": "Scope"},
    {"name": "metric_name", "type": "ActivityMetricType"},
    {"name": "unit", "type": "string"},
    {"name": "data_points", "type": {"type": "array", "items": "DataPoint"}},
    {"name": "ingestion_timestamp", "type": "long"},
    {"name": "schema_version", "type": "int", "default": 1}
  ]
}
```

## Output Schema

Alerts are published as JSON with the following structure:

```json
{
  "userId": "user123",
  "deviceId": "device456",
  "windowStartTime": 1706875200000,
  "windowEndTime": 1706875500000,
  "totalSteps": 35,
  "alertTimestamp": 1706875530000,
  "alertMessage": "Low activity alert: User user123 recorded only 35 steps in 5-minute window (threshold: 50 steps)"
}
```

## Monitoring

### Logs

- **Application logs**: `logs/activity-metrics-stream.log`
- **Alert logs**: `logs/alerts.log`
- **Console output**: Real-time alerts and processing info

### Metrics

The application exposes Kafka Streams metrics via JMX. Key metrics to monitor:

- `kafka.streams:type=stream-metrics,client-id=*`
- `kafka.streams:type=stream-thread-metrics,thread-id=*`
- Window processing lag
- Alert generation rate

## Testing

### Unit Tests

```bash
mvn test
```

### Integration Tests

```bash
mvn verify
```

### Manual Testing

1. Start Kafka and Schema Registry
2. Create topics:
```bash
kafka-topics --create --topic health.metrics.activity --bootstrap-server localhost:9092
kafka-topics --create --topic health.metrics.activity.alerts --bootstrap-server localhost:9092
```

3. Produce test messages:
```bash
# Use kafka-avro-console-producer or custom producer
```

4. Consume alerts:
```bash
kafka-console-consumer --topic health.metrics.activity.alerts \
  --bootstrap-server localhost:9092 --from-beginning
```

## Windowing Strategy

- **Window Type**: Tumbling (non-overlapping)
- **Window Size**: 5 minutes
- **Grace Period**: 30 seconds (for late-arriving data)
- **Suppression**: Until window closes (emits only final result)

## Alert Logic

An alert is generated when:
1. Metric type is `health_activity_steps`
2. Window duration is 5 minutes
3. Total aggregated steps < 50
4. Window has closed (including grace period)

## Performance Considerations

- **Parallelism**: Configure `NUM_STREAM_THREADS` based on partition count
- **State Store**: Uses RocksDB for windowed aggregations
- **Memory**: Adjust `cache.max.bytes.buffering` for aggregation cache
- **Exactly-once**: Enabled by default for data consistency

## Troubleshooting

### Common Issues

1. **Schema Registry Connection Failed**
   - Verify `SCHEMA_REGISTRY_URL` is correct
   - Check network connectivity

2. **State Store Errors**
   - Ensure `STATE_STORE_DIR` is writable
   - Try setting `CLEAN_STATE_ON_START=true` for development

3. **No Alerts Generated**
   - Verify input topic has step metrics
   - Check log level is set to INFO or DEBUG
   - Confirm window aggregation is working

4. **High Lag**
   - Increase `NUM_STREAM_THREADS`
   - Scale horizontally (add more instances)
   - Check for processing bottlenecks

## Development

### Project Structure

```
src/
├── main/
│   ├── avro/
│   │   └── activity-metric.avsc          # Avro schema
│   ├── java/
│   │   └── com/healthmetrics/streams/
│   │       ├── ActivityMetricsStreamApp.java    # Main class
│   │       ├── config/
│   │       │   └── StreamsConfigBuilder.java    # Configuration
│   │       ├── model/
│   │       │   └── StepCountAlert.java          # Alert model
│   │       ├── serdes/
│   │       │   └── JsonSerde.java               # JSON serialization
│   │       └── topology/
│   │           └── ActivityMetricsTopology.java # Stream topology
│   └── resources/
│       ├── application.properties        # App configuration
│       └── logback.xml                   # Logging configuration
└── test/
    └── java/                             # Unit tests
```

### Adding New Features

1. Modify topology in `ActivityMetricsTopology.java`
2. Update configuration in `StreamsConfigBuilder.java`
3. Add tests
4. Update documentation

## License

Copyright © 2026 Health Metrics Inc.

## Support

For issues and questions:
- GitHub Issues: [repository-url]
- Email: support@healthmetrics.com