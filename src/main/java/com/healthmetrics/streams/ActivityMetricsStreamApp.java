package com.healthmetrics.streams;

import com.healthmetrics.streams.config.StreamsConfigBuilder;
import com.healthmetrics.streams.metrics.StreamsMetrics;
import com.healthmetrics.streams.topology.ActivityMetricsTopology;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Main application class for Health Metrics Activity Stream Consumer
 *
 * This application monitors activity metrics from health devices and generates
 * alerts when step counts fall below the threshold (150 steps) in a 15-minute tumbling window.
 *
 * Uses PROCESSING TIME (System.currentTimeMillis()) for windowing, not event timestamps.
 */
public class ActivityMetricsStreamApp {
    
    private static final Logger logger = LoggerFactory.getLogger(ActivityMetricsStreamApp.class);
    private static ScheduledExecutorService metricsScheduler;
    
    public static void main(String[] args) {
        logger.info("Starting Health Metrics Activity Stream Consumer with Custom Metrics...");
        
        // Build Kafka Streams configuration
        Properties config = StreamsConfigBuilder.buildStreamsConfig();
        
        // Build the topology
        Topology topology = ActivityMetricsTopology.buildTopology();
        
        // Log the topology description
        logger.info("Topology Description:\n{}", topology.describe());
        
        // Create Kafka Streams instance
        KafkaStreams streams = new KafkaStreams(topology, config);
        
        // Set up exception handler
        streams.setUncaughtExceptionHandler(exception -> {
            logger.error("Uncaught exception in stream processing", exception);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
        });
        
        // Set up state listener
        streams.setStateListener((newState, oldState) -> {
            logger.info("Stream state changed from {} to {}", oldState, newState);
        });
        
        // Get metrics instance
        StreamsMetrics metrics = ActivityMetricsTopology.getMetrics();
        
        // Schedule periodic metrics logging (every 2 minutes)
        metricsScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "metrics-logger");
            t.setDaemon(true);
            return t;
        });
        
        metricsScheduler.scheduleAtFixedRate(() -> {
            try {
                metrics.logMetricsSummary();
            } catch (Exception e) {
                logger.error("Error logging metrics summary", e);
            }
        }, 2, 2, TimeUnit.MINUTES);
        
        logger.info("Metrics logging scheduled to run every 2 minutes");
        
        // Add shutdown hook for graceful shutdown
        final CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread("streams-shutdown-hook") {
            @Override
            public void run() {
                logger.info("Shutdown signal received, closing Kafka Streams...");
                
                // Log final metrics summary
                logger.info("Logging final metrics summary...");
                metrics.logMetricsSummary();
                
                // Shutdown metrics scheduler
                if (metricsScheduler != null) {
                    metricsScheduler.shutdown();
                    try {
                        if (!metricsScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                            metricsScheduler.shutdownNow();
                        }
                    } catch (InterruptedException e) {
                        metricsScheduler.shutdownNow();
                        Thread.currentThread().interrupt();
                    }
                }
                
                streams.close();
                latch.countDown();
                logger.info("Kafka Streams closed successfully");
            }
        });
        
        try {
            // Clean up local state (useful for development/testing)
            // Comment out in production to preserve state across restarts
            if (Boolean.parseBoolean(System.getenv().getOrDefault("CLEAN_STATE_ON_START", "false"))) {
                logger.warn("Cleaning up local state store...");
                streams.cleanUp();
            }
            
            // Start the streams application
            logger.info("Starting Kafka Streams application...");
            streams.start();
            logger.info("Kafka Streams application started successfully");
            logger.info("Monitoring topic: {}", StreamsConfigBuilder.Topics.INPUT_TOPIC);
            logger.info("Alert topic: {}", StreamsConfigBuilder.Topics.ALERT_TOPIC);
            logger.info("Alert threshold: Step count < 150 in 10-minute tumbling window");
            logger.info("Window configuration: 10-minute non-overlapping windows, 30-second grace period");
            logger.info("Timestamp mode: PROCESSING TIME (System.currentTimeMillis())");
            logger.info("Window boundaries align to when messages are processed, not event timestamps");
            logger.info("Custom metrics enabled - tracking messages, windows, alerts, and performance");
            
            // Wait for shutdown signal
            latch.await();
            
        } catch (Exception e) {
            logger.error("Error running Kafka Streams application", e);
            System.exit(1);
        }
        
        logger.info("Application shutdown complete");
        System.exit(0);
    }
}

// Made with Bob
