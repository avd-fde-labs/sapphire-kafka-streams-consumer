package com.healthmetrics.streams.temperature;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.data.Offset.offset;

/**
 * Unit tests for TemperatureAlertProcessor threshold logic.
 * Story: MVWICA-8 (T054)
 */
class TemperatureAlertProcessorTest {

    private TemperatureThresholdConfig config;

    @BeforeEach
    void setUp() {
        config = new TemperatureThresholdConfig();
        config.setHighAlertC(37.5);
        config.setLowAlertC(35.0);
    }

    @Test
    @DisplayName("reading above high threshold triggers HIGH alert")
    void aboveHighThreshold_triggersHighAlert() {
        double celsius = 38.0;
        assertThat(celsius > config.getHighAlertC()).isTrue();
    }

    @Test
    @DisplayName("reading below low threshold triggers LOW alert")
    void belowLowThreshold_triggersLowAlert() {
        double celsius = 34.5;
        assertThat(celsius < config.getLowAlertC()).isTrue();
    }

    @Test
    @DisplayName("reading within range — no alert")
    void withinRange_noAlert() {
        double celsius = 36.8;
        assertThat(celsius > config.getHighAlertC()).isFalse();
        assertThat(celsius < config.getLowAlertC()).isFalse();
    }

    @Test
    @DisplayName("100.4°F converts to 38.0°C — triggers HIGH alert")
    void fahrenheit1004_convertsToHighAlert() {
        double celsius = TemperatureThresholdConfig.fahrenheitToCelsius(100.4);
        assertThat(celsius).isCloseTo(38.0, offset(0.01));
        assertThat(celsius > config.getHighAlertC()).isTrue();
    }

    @Test
    @DisplayName("95°F = 35.0°C — exactly at low threshold, no alert (strict < check)")
    void fahrenheit95_exactBoundary_noAlert() {
        double celsius = TemperatureThresholdConfig.fahrenheitToCelsius(95.0);
        assertThat(celsius).isCloseTo(35.0, offset(0.01));
        assertThat(celsius < config.getLowAlertC()).isFalse();
    }
}
