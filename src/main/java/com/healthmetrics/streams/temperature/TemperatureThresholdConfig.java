package com.healthmetrics.streams.temperature;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Operator-configured temperature alerting thresholds.
 * Story: MVWICA-8 (T050)
 *
 * <p>Bound from env vars {@code TEMP_HIGH_ALERT_C} and {@code TEMP_LOW_ALERT_C}.
 * All thresholds are in Celsius; Fahrenheit readings are converted before comparison.</p>
 */
@ConfigurationProperties(prefix = "temp")
public class TemperatureThresholdConfig {

    /** High-alert threshold in Celsius. Default: 37.5 */
    private double highAlertC = 37.5;

    /** Low-alert threshold in Celsius. Default: 35.0 */
    private double lowAlertC = 35.0;

    public double getHighAlertC() { return highAlertC; }
    public void setHighAlertC(double highAlertC) { this.highAlertC = highAlertC; }

    public double getLowAlertC() { return lowAlertC; }
    public void setLowAlertC(double lowAlertC) { this.lowAlertC = lowAlertC; }

    /** Converts a Fahrenheit value to Celsius for threshold comparison. */
    public static double fahrenheitToCelsius(double f) {
        return (f - 32.0) * 5.0 / 9.0;
    }
}
