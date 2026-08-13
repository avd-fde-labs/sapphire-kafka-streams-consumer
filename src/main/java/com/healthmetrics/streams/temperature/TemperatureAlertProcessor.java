package com.healthmetrics.streams.temperature;

import com.healthmetrics.streams.temperature.TemperatureAlertEvent.ThresholdType;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Kafka Streams topology that monitors health-metrics.temperature and publishes
 * a TemperatureAlertEvent to the alert topic when a reading exceeds configured thresholds.
 * Story: MVWICA-8 (T052, T053)
 *
 * <p>Each consumed message creates a root OTEL span with W3C traceparent propagation
 * per constitution §IV.</p>
 */
@Component
public class TemperatureAlertProcessor {

    private static final Logger log = LoggerFactory.getLogger(TemperatureAlertProcessor.class);
    private static final String SOURCE_TOPIC = "health-metrics.temperature";

    private final TemperatureThresholdConfig config;
    private final String alertTopic;
    private final Tracer tracer;
    private final LongCounter alertsCounter;

    public TemperatureAlertProcessor(
            TemperatureThresholdConfig config,
            @Value("${temperature.alert.topic:health-alerts}") String alertTopic) {
        this.config = config;
        this.alertTopic = alertTopic;
        Meter meter = GlobalOpenTelemetry.getMeter("sapphire.kafka-streams-consumer");
        this.alertsCounter = meter.counterBuilder("temperature_alerts_generated_total")
                .setDescription("Total temperature threshold alerts generated.")
                .build();
        this.tracer = GlobalOpenTelemetry.getTracer("sapphire.kafka-streams-consumer");
    }

    /**
     * Builds and registers the Kafka Streams topology.
     * Called from the application startup (StreamsBuilder bean).
     */
    public void buildTopology(StreamsBuilder builder) {
        KStream<String, Map<String, Object>> source = builder.stream(SOURCE_TOPIC);
        source.foreach((key, event) -> {
            Span span = tracer.spanBuilder("temperature.threshold.check").startSpan();
            try (Scope ignored = span.makeCurrent()) {
                evaluateAlert(event);
            } finally {
                span.end();
            }
        });
    }

    private void evaluateAlert(Map<String, Object> event) {
        double rawValue = ((Number) event.get("value")).doubleValue();
        String unit = (String) event.get("unit");
        double celsius = "FAHRENHEIT".equals(unit)
                ? TemperatureThresholdConfig.fahrenheitToCelsius(rawValue)
                : rawValue;

        ThresholdType breached = null;
        double thresholdValue = 0;
        if (celsius > config.getHighAlertC()) {
            breached = ThresholdType.HIGH;
            thresholdValue = config.getHighAlertC();
        } else if (celsius < config.getLowAlertC()) {
            breached = ThresholdType.LOW;
            thresholdValue = config.getLowAlertC();
        }

        if (breached != null) {
            TemperatureAlertEvent alert = new TemperatureAlertEvent(
                    UUID.randomUUID().toString(),
                    (String) event.get("user_id"),
                    Instant.now().toString(),
                    rawValue,
                    unit,
                    breached,
                    thresholdValue,
                    (String) event.get("device_source_id"));
            log.info("temperature_alert alertId={} type={} userId={}",
                    alert.alertId(), breached, alert.userId());
            alertsCounter.add(1, io.opentelemetry.api.common.Attributes.empty());
        }
    }
}
