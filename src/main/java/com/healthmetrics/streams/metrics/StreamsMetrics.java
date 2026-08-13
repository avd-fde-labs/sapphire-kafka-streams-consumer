package com.healthmetrics.streams.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.registry.otlp.OtlpConfig;
import io.micrometer.registry.otlp.OtlpMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom metrics for Activity Metrics Stream application
 * Tracks processing performance, alerts, and data quality
 */
public class StreamsMetrics {
    
    private static final Logger logger = LoggerFactory.getLogger(StreamsMetrics.class);
    
    private final MeterRegistry registry;
    
    // Counters
    private final Counter messagesReceivedCounter;
    private final Counter messagesFilteredCounter;
    private final Counter dataPointsFlattenedCounter;
    private final Counter windowsProcessedCounter;
    private final Counter alertsGeneratedCounter;
    private final Counter processingErrorsCounter;
    
    // Timers
    private final Timer messageProcessingTimer;
    private final Timer windowAggregationTimer;
    
    // Gauges (using AtomicLong for thread-safe updates)
    private final AtomicLong activeWindowsCount;
    private final AtomicLong lastProcessingTimestamp;
    
    public StreamsMetrics() {
        this(createOtlpRegistry());
    }
    
    public StreamsMetrics(MeterRegistry registry) {
        this.registry = registry;
        logger.info("Initializing StreamsMetrics with registry: {}", registry.getClass().getSimpleName());
        
        // Initialize counters
        messagesReceivedCounter = Counter.builder("streams.messages.received")
            .description("Total number of activity metric messages received")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        messagesFilteredCounter = Counter.builder("streams.messages.filtered")
            .description("Number of messages filtered (non-step metrics)")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        dataPointsFlattenedCounter = Counter.builder("streams.datapoints.flattened")
            .description("Total number of data points flattened from messages")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        windowsProcessedCounter = Counter.builder("streams.windows.processed")
            .description("Total number of windows processed")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        alertsGeneratedCounter = Counter.builder("streams.alerts.generated")
            .description("Total number of low activity alerts generated")
            .tag("application", "activity-metrics-stream")
            .tag("alert_type", "low_activity")
            .register(registry);
        
        processingErrorsCounter = Counter.builder("streams.errors.processing")
            .description("Total number of processing errors")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        // Initialize timers
        messageProcessingTimer = Timer.builder("streams.processing.duration")
            .description("Time taken to process a message")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        windowAggregationTimer = Timer.builder("streams.window.aggregation.duration")
            .description("Time taken to aggregate data in a window")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        // Initialize gauges
        activeWindowsCount = new AtomicLong(0);
        Gauge.builder("streams.windows.active", activeWindowsCount, AtomicLong::get)
            .description("Number of currently active windows")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        lastProcessingTimestamp = new AtomicLong(System.currentTimeMillis());
        Gauge.builder("streams.processing.last.timestamp", lastProcessingTimestamp, AtomicLong::get)
            .description("Timestamp of last processed message")
            .tag("application", "activity-metrics-stream")
            .register(registry);
        
        logger.info("Custom metrics initialized successfully and will be exported to OpenTelemetry");
    }
    
    /**
     * Create an OTLP (OpenTelemetry Protocol) registry that exports metrics to OTel Collector
     * Uses separate endpoint from OTel Java Agent to avoid conflicts
     */
    private static MeterRegistry createOtlpRegistry() {
        // Use separate environment variable for Micrometer metrics (HTTP endpoint)
        // This allows OTel Java Agent to continue using gRPC endpoint
        String micrometerEndpoint = System.getenv().getOrDefault(
            "MICROMETER_OTLP_ENDPOINT",
            "http://otel-collector:4318"
        );
        
        // If MICROMETER_OTLP_ENDPOINT is not set, try to derive from OTEL_EXPORTER_OTLP_ENDPOINT
        if (System.getenv("MICROMETER_OTLP_ENDPOINT") == null) {
            String otelEndpoint = System.getenv("OTEL_EXPORTER_OTLP_ENDPOINT");
            if (otelEndpoint != null) {
                // Convert gRPC endpoint (4317) to HTTP endpoint (4318) for Micrometer
                micrometerEndpoint = otelEndpoint.replace(":4317", ":4318");
            }
        }
        
        final String finalEndpoint = micrometerEndpoint;
        
        OtlpConfig otlpConfig = new OtlpConfig() {
            @Override
            public String get(String key) {
                return null; // Use defaults
            }
            
            @Override
            public String url() {
                // OTLP HTTP metrics endpoint - Micrometer uses HTTP, not gRPC
                String url = finalEndpoint;
                if (!url.endsWith("/v1/metrics")) {
                    url = url + "/v1/metrics";
                }
                return url;
            }
            
            @Override
            public Duration step() {
                // Export metrics every 60 seconds
                return Duration.ofSeconds(60);
            }
        };
        
        OtlpMeterRegistry otlpRegistry = new OtlpMeterRegistry(otlpConfig, io.micrometer.core.instrument.Clock.SYSTEM);
        
        Logger logger = LoggerFactory.getLogger(StreamsMetrics.class);
        logger.info("=== Micrometer OTLP Metrics Configuration ===");
        logger.info("Micrometer metrics endpoint: {}", otlpConfig.url());
        logger.info("Export interval: {} seconds", otlpConfig.step().getSeconds());
        logger.info("Protocol: HTTP (Micrometer OTLP registry uses HTTP)");
        logger.info("Note: OTel Java Agent uses separate endpoint for system metrics");
        logger.info("============================================");
        
        return otlpRegistry;
    }
    
    // Counter methods
    public void incrementMessagesReceived() {
        messagesReceivedCounter.increment();
    }
    
    public void incrementMessagesFiltered() {
        messagesFilteredCounter.increment();
    }
    
    public void incrementDataPointsFlattened(int count) {
        dataPointsFlattenedCounter.increment(count);
    }
    
    public void incrementWindowsProcessed() {
        windowsProcessedCounter.increment();
    }
    
    public void incrementAlertsGenerated() {
        alertsGeneratedCounter.increment();
    }
    
    public void incrementProcessingErrors() {
        processingErrorsCounter.increment();
    }
    
    // Timer methods
    public Timer.Sample startMessageProcessingTimer() {
        return Timer.start(registry);
    }
    
    public void recordMessageProcessingTime(Timer.Sample sample) {
        sample.stop(messageProcessingTimer);
    }
    
    public Timer.Sample startWindowAggregationTimer() {
        return Timer.start(registry);
    }
    
    public void recordWindowAggregationTime(Timer.Sample sample) {
        sample.stop(windowAggregationTimer);
    }
    
    // Gauge methods
    public void setActiveWindowsCount(long count) {
        activeWindowsCount.set(count);
    }
    
    public void incrementActiveWindows() {
        activeWindowsCount.incrementAndGet();
    }
    
    public void decrementActiveWindows() {
        activeWindowsCount.decrementAndGet();
    }
    
    public void updateLastProcessingTimestamp() {
        lastProcessingTimestamp.set(System.currentTimeMillis());
    }
    
    // Utility methods
    public MeterRegistry getRegistry() {
        return registry;
    }
    
    public void logMetricsSummary() {
        logger.info("=== Metrics Summary ===");
        logger.info("Messages Received: {}", messagesReceivedCounter.count());
        logger.info("Messages Filtered: {}", messagesFilteredCounter.count());
        logger.info("Data Points Flattened: {}", dataPointsFlattenedCounter.count());
        logger.info("Windows Processed: {}", windowsProcessedCounter.count());
        logger.info("Alerts Generated: {}", alertsGeneratedCounter.count());
        logger.info("Processing Errors: {}", processingErrorsCounter.count());
        logger.info("Active Windows: {}", activeWindowsCount.get());
        logger.info("======================");
    }
}

// Made with Bob
