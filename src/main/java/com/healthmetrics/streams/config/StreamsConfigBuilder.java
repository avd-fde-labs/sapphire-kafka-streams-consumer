package com.healthmetrics.streams.config;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Configuration class for Kafka Streams application
 */
public class StreamsConfigBuilder {
    
    private static final String APPLICATION_ID = "health-metrics-activity-stream-consumer";
    private static final String BOOTSTRAP_SERVERS_DEFAULT = "localhost:9092";
    private static final String SCHEMA_REGISTRY_URL_DEFAULT = "http://localhost:8081";
    
    /**
     * Build Kafka Streams configuration properties
     */
    public static Properties buildStreamsConfig() {
        Properties props = new Properties();
        
        // Application ID - unique identifier for this stream processing application
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        
        // Kafka bootstrap servers
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                  getEnvOrDefault("KAFKA_BOOTSTRAP_SERVERS", BOOTSTRAP_SERVERS_DEFAULT));
        
        // Default key and value serdes
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class);
        
        // Schema Registry URL for Avro serialization
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                  getEnvOrDefault("SCHEMA_REGISTRY_URL", SCHEMA_REGISTRY_URL_DEFAULT));
        
        // Consumer configuration
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        // Processing guarantees
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        
        // State store configuration
        props.put(StreamsConfig.STATE_DIR_CONFIG,
                  getEnvOrDefault("STATE_STORE_DIR", "/tmp/kafka-streams"));
        
        // Commit interval - how often to save state
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 10000);
        
        // Cache size for aggregations
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 10 * 1024 * 1024L); // 10MB
        
        // Number of threads for parallel processing
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG,
                  Integer.parseInt(getEnvOrDefault("NUM_STREAM_THREADS", "2")));
        
        // Replication factor for internal topics
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        
        return props;
    }
    
    /**
     * Build Serde configuration for Avro
     */
    public static Map<String, String> buildSerdeConfig() {
        Map<String, String> serdeConfig = new HashMap<>();
        serdeConfig.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                       getEnvOrDefault("SCHEMA_REGISTRY_URL", SCHEMA_REGISTRY_URL_DEFAULT));
        return serdeConfig;
    }
    
    /**
     * Get environment variable or default value
     */
    private static String getEnvOrDefault(String envVar, String defaultValue) {
        String value = System.getenv(envVar);
        return value != null ? value : defaultValue;
    }
    
    /**
     * Get topic names from environment or use defaults
     */
    public static class Topics {
        public static final String INPUT_TOPIC = 
            getEnvOrDefault("INPUT_TOPIC", "health.metrics.activity");
        public static final String ALERT_TOPIC = 
            getEnvOrDefault("ALERT_TOPIC", "health.metrics.activity.alerts");
    }
}

// Made with Bob
