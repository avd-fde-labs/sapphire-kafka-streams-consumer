package com.healthmetrics.streams.temperature;

/**
 * Event published to the alert Kafka topic when a temperature threshold is breached.
 * Story: MVWICA-8 (T051)
 */
public record TemperatureAlertEvent(
    String alertId,
    String userId,
    String triggeredAt,
    double readingValue,
    String readingUnit,
    ThresholdType thresholdType,
    double thresholdValue,
    String deviceSourceId
) {
    /** Which threshold was breached. */
    public enum ThresholdType { HIGH, LOW }
}
