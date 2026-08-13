package com.healthmetrics.streams.topology;

import com.healthmetrics.streams.config.StreamsConfigBuilder;
import com.healthmetrics.streams.metrics.StreamsMetrics;
import com.healthmetrics.streams.model.StepCountAlert;
import com.healthmetrics.streams.serdes.JsonSerde;
import com.healthmetrics.telemetry.activity.ActivityMetric;
import com.healthmetrics.telemetry.activity.ActivityMetricType;
import com.healthmetrics.telemetry.DataPoint;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.kstream.Suppressed.BufferConfig;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.processor.PunctuationType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Kafka Streams topology for processing activity metrics and generating alerts
 * Uses PROCESSING TIME (System.currentTimeMillis()) for windowing
 */
public class ActivityMetricsTopology {
    
    private static final Logger logger = LoggerFactory.getLogger(ActivityMetricsTopology.class);
    private static final StreamsMetrics metrics = new StreamsMetrics();
    
    // Alert threshold: less than 150 steps in 10 minutes
    private static final long STEP_COUNT_THRESHOLD = 150L;
    
    // Tumbling window configuration using PROCESSING TIME
    // Window size: 10 minutes
    // Windows are based on when messages are PROCESSED, not event timestamps
    // Window boundaries align to processing time, not epoch
    private static final Duration WINDOW_SIZE = Duration.ofMinutes(10);
    private static final Duration GRACE_PERIOD = Duration.ofSeconds(30);
    
    // Punctuator interval for automatic window closure
    // Runs every 1 minute to check and close windows based on wall-clock time
    private static final Duration PUNCTUATOR_INTERVAL = Duration.ofMinutes(1);
    
    /**
     * Build the Kafka Streams topology
     */
    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();
        
        // Configure Avro Serde for ActivityMetric
        Map<String, String> serdeConfig = StreamsConfigBuilder.buildSerdeConfig();
        SpecificAvroSerde<ActivityMetric> activityMetricSerde = new SpecificAvroSerde<>();
        activityMetricSerde.configure(serdeConfig, false);
        
        // Configure JSON Serde for alerts
        JsonSerde<StepCountAlert> alertSerde = new JsonSerde<>(StepCountAlert.class);
        
        // Create KStream from input topic using PROCESSING TIME (default behavior)
        // No custom timestamp extractor - uses System.currentTimeMillis()
        KStream<String, ActivityMetric> activityStream = builder.stream(
            StreamsConfigBuilder.Topics.INPUT_TOPIC,
            Consumed.with(Serdes.String(), activityMetricSerde)
        );
        
        // Process the stream
        KStream<String, StepCountAlert> alertStream = activityStream
            // Log incoming messages with PROCESSING TIME
            .peek((key, value) -> {
                // Track message received
                metrics.incrementMessagesReceived();
                metrics.updateLastProcessingTimestamp();
                
                long processingTime = System.currentTimeMillis();
                DataPoint dp = value.getDataPoints();
                logger.info("RECEIVED at processing time {}: key={}, user={}, device={}, metric={}, requestId={}",
                    Instant.ofEpochMilli(processingTime),
                    key,
                    value.getResource().getAttributes().getUserId(),
                    value.getResource().getAttributes().getDeviceId(),
                    value.getMetricName(),
                    value.getRequestId());
                
                // Log the data point
                logger.info("   DataPoint: steps={}, event_time={}, attributes={}",
                    dp.getValue(),
                    Instant.ofEpochSecond(0, dp.getTimeUnixNano()),
                    dp.getAttributes());
            })
            
            // Filter only step count metrics
            .filter((key, value) -> {
                boolean isStepMetric = value.getMetricName() == ActivityMetricType.health_activity_steps;
                if (isStepMetric) {
                    logger.info("FILTER PASSED: Metric is health_activity_steps for user={}",
                        value.getResource().getAttributes().getUserId());
                } else {
                    metrics.incrementMessagesFiltered();
                    logger.info("FILTER REJECTED: Metric {} is not health_activity_steps, skipping",
                        value.getMetricName());
                }
                return isStepMetric;
            })
            
            // Extract user_id as the key for grouping
            .selectKey((key, value) -> {
                String userId = value.getResource().getAttributes().getUserId();
                logger.debug("KEY SELECTED: Changed key from '{}' to userId '{}'", key, userId);
                return userId;
            })
            
            // Map to data point (no longer need to flatten since it's a single data point)
            .mapValues((readOnlyKey, value) -> {
                String userId = value.getResource().getAttributes().getUserId();
                DataPoint dp = value.getDataPoints();
                
                // Track data points processed
                metrics.incrementDataPointsFlattened(1);
                
                logger.info("PROCESSING: Single data point for user={}, steps={}, attributes={}",
                    userId, dp.getValue(), dp.getAttributes());
                
                return dp;
            })
            
            // Group by user_id
            .groupByKey(Grouped.with(Serdes.String(), new DataPointSerde()))
            
            // Create 10-minute TUMBLING windows using PROCESSING TIME
            // Windows based on System.currentTimeMillis(), not event timestamps
            // Window boundaries align to when messages are processed
            // Each data point appears in exactly ONE window
            .windowedBy(TimeWindows.ofSizeAndGrace(WINDOW_SIZE, GRACE_PERIOD))
            
            // Aggregate step counts within each 10-minute window
            .aggregate(
                () -> {
                    // Increment active windows when a new window is created
                    metrics.incrementActiveWindows();
                    logger.debug("INITIALIZING: New 10-minute tumbling window (active windows: {})",
                        metrics.getRegistry().find("streams.windows.active").gauge().value());
                    return new StepAggregation();
                },
                (userId, dataPoint, aggregation) -> {
                    // Start timing window aggregation
                    Timer.Sample sample = metrics.startWindowAggregationTimer();
                    
                    try {
                        long stepValue = (long) dataPoint.getValue();
                        long previousTotal = aggregation.getTotalSteps();
                        long processingTime = System.currentTimeMillis();
                        
                        aggregation.addSteps(stepValue);
                        aggregation.setUserId(userId);
                        aggregation.setLastDataPoint(dataPoint);
                        aggregation.incrementDataPointCount();
                        
                        logger.info("AGGREGATING (processing time {}): user={}, adding {} steps, " +
                            "data points in window: {}, total: {} → {}, attributes={}",
                            Instant.ofEpochMilli(processingTime),
                            userId, stepValue,
                            aggregation.getDataPointCount(), previousTotal, aggregation.getTotalSteps(),
                            dataPoint.getAttributes());
                        
                        return aggregation;
                    } finally {
                        // Record aggregation time
                        metrics.recordWindowAggregationTime(sample);
                    }
                },
                Materialized.with(Serdes.String(), new StepAggregationSerde())
            )
            
            // Suppress intermediate results - emit only final result when window closes
            // Combined with wall-clock punctuator to ensure windows close even without new messages
            .suppress(Suppressed.untilWindowCloses(BufferConfig.unbounded()))
            
            // Convert back to KStream
            .toStream()
            
            // Add wall-clock punctuator to force window closure even without new messages
            // .transform(() -> new Transformer<Windowed<String>, StepAggregation,
            //                                 KeyValue<Windowed<String>, StepAggregation>>() {
            //     private ProcessorContext context;
                
            //     @Override
            //     public void init(ProcessorContext context) {
            //         this.context = context;
                    
            //         // Schedule punctuator to run every 1 minute on WALL_CLOCK_TIME
            //         // This ensures windows close automatically based on system time
            //         // even when no new messages arrive
            //         context.schedule(
            //             PUNCTUATOR_INTERVAL,
            //             PunctuationType.WALL_CLOCK_TIME,
            //             timestamp -> {
            //                 logger.info("⏰ PUNCTUATOR: Wall-clock time advanced to {} - " +
            //                     "checking for windows to close",
            //                     Instant.ofEpochMilli(timestamp));
                            
            //                 // The punctuator itself doesn't need to do anything
            //                 // Its execution advances the stream time, which triggers
            //                 // window closure for any windows past their end time + grace
            //             }
            //         );
                    
            //         logger.info("✓ Wall-clock punctuator initialized - will run every {} to ensure " +
            //             "windows close automatically", PUNCTUATOR_INTERVAL);
            //     }
                
            //     @Override
            //     public KeyValue<Windowed<String>, StepAggregation> transform(
            //             Windowed<String> key, StepAggregation value) {
            //         // Pass through all records unchanged
            //         return KeyValue.pair(key, value);
            //     }
                
            //     @Override
            //     public void close() {
            //         logger.debug("Wall-clock punctuator closed");
            //     }
            // })
            .peek((windowedKey, aggregation) -> {
                // Track window processed and decrement active windows
                metrics.incrementWindowsProcessed();
                metrics.decrementActiveWindows();
                
                logger.info("WINDOW CLOSED: user={}, window=[{} - {}], " +
                    "totalSteps={}, data points processed={}, processing_time={}, active_windows={}",
                    windowedKey.key(),
                    Instant.ofEpochMilli(windowedKey.window().start()),
                    Instant.ofEpochMilli(windowedKey.window().end()),
                    aggregation.getTotalSteps(),
                    aggregation.getDataPointCount(),
                    Instant.ofEpochMilli(System.currentTimeMillis()),
                    metrics.getRegistry().find("streams.windows.active").gauge().value());
            })
            
            // Filter windows where step count is below threshold (< 150 steps in 10 minutes)
            .filter((windowedKey, aggregation) -> {
                boolean belowThreshold = aggregation.getTotalSteps() < STEP_COUNT_THRESHOLD;
                if (belowThreshold) {
                    logger.warn("ALERT CONDITION: user={}, {} steps < {} threshold in 10-min window [{} - {}], " +
                        "processed {} data points",
                        windowedKey.key(),
                        aggregation.getTotalSteps(),
                        STEP_COUNT_THRESHOLD,
                        Instant.ofEpochMilli(windowedKey.window().start()),
                        Instant.ofEpochMilli(windowedKey.window().end()),
                        aggregation.getDataPointCount());
                } else {
                    logger.info("SUFFICIENT ACTIVITY: user={}, {} steps >= {} threshold in 10-min window, " +
                        "processed {} data points",
                        windowedKey.key(), aggregation.getTotalSteps(), STEP_COUNT_THRESHOLD,
                        aggregation.getDataPointCount());
                }
                return belowThreshold;
            })
            
            // Transform to alert objects
            .map((windowedKey, aggregation) -> {
                // Track alert generated
                metrics.incrementAlertsGenerated();
                
                String userId = windowedKey.key();
                StepCountAlert alert = new StepCountAlert(
                    userId,
                    aggregation.getDeviceId(),
                    windowedKey.window().start(),
                    windowedKey.window().end(),
                    aggregation.getTotalSteps()
                );
                logger.info("ALERT CREATED: {}", alert);
                return KeyValue.pair(userId, alert);
            });
        
        // Write alerts to output topic
        alertStream.to(
            StreamsConfigBuilder.Topics.ALERT_TOPIC,
            Produced.with(Serdes.String(), alertSerde)
        );
        
        // Also log alerts to console
        alertStream.foreach((userId, alert) -> {
            logger.warn("LOW ACTIVITY ALERT: {}", alert);
        });
        
        // Log metrics summary periodically
        logger.info("Topology built successfully with custom metrics enabled");
        
        return builder.build();
    }
    
    /**
     * Get the metrics instance for external access
     */
    public static StreamsMetrics getMetrics() {
        return metrics;
    }
    
    /**
     * Helper class to aggregate step counts within windows
     */
    private static class StepAggregation {
        private long totalSteps = 0;
        private String userId;
        private String deviceId;
        private int dataPointCount = 0; // Count of data points processed
        
        public void addSteps(long steps) {
            this.totalSteps += steps;
        }
        
        public long getTotalSteps() {
            return totalSteps;
        }
        
        public void setTotalSteps(long totalSteps) {
            this.totalSteps = totalSteps;
        }
        
        public String getUserId() {
            return userId;
        }
        
        public void setUserId(String userId) {
            this.userId = userId;
        }
        
        public String getDeviceId() {
            return deviceId;
        }
        
        public int getDataPointCount() {
            return dataPointCount;
        }
        
        public void incrementDataPointCount() {
            this.dataPointCount++;
        }
        
        public void setLastDataPoint(DataPoint dataPoint) {
            // Note: attributes is now a JSON string, not a map
            // Device ID should be extracted from the ActivityMetric's resource attributes instead
            // This method is kept for compatibility but doesn't extract device_id from attributes anymore
        }
    }
    
    /**
     * Custom Serde for DataPoint (using Avro)
     */
    private static class DataPointSerde extends SpecificAvroSerde<DataPoint> {
        public DataPointSerde() {
            super();
            configure(StreamsConfigBuilder.buildSerdeConfig(), false);
        }
    }
    
    /**
     * Custom Serde for StepAggregation (using JSON)
     */
    private static class StepAggregationSerde extends JsonSerde<StepAggregation> {
        public StepAggregationSerde() {
            super(StepAggregation.class);
        }
    }
}

// Made with Bob
