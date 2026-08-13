package com.healthmetrics.streams.timestamp;

import com.healthmetrics.telemetry.activity.ActivityMetric;
import com.healthmetrics.telemetry.DataPoint;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * Custom timestamp extractor that uses the event time from DataPoint
 * instead of the message ingestion time
 */
public class DataPointTimestampExtractor implements TimestampExtractor {
    
    private static final Logger logger = LoggerFactory.getLogger(DataPointTimestampExtractor.class);
    
    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        Object value = record.value();
        
        if (value instanceof ActivityMetric) {
            ActivityMetric metric = (ActivityMetric) value;
            DataPoint dataPoint = metric.getDataPoints();
            
            if (dataPoint != null) {
                // Use the time_unix_nano from the data point as the event time
                long timeUnixNano = dataPoint.getTimeUnixNano();
                
                // Convert nanoseconds to milliseconds for Kafka Streams
                long timestampMillis = timeUnixNano / 1_000_000;
                
                logger.debug("Extracted timestamp: {} ({})",
                    timestampMillis,
                    Instant.ofEpochMilli(timestampMillis));
                
                return timestampMillis;
            }
        }
        
        // Fallback to partition time if we can't extract from data
        logger.warn("Could not extract timestamp from record, using partition time: {}", partitionTime);
        return partitionTime;
    }
}

// Made with Bob
