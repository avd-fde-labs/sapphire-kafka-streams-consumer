package com.healthmetrics.streams.model;

import java.time.Instant;
import java.util.Objects;

/**
 * Alert model for low step count notifications
 */
public class StepCountAlert {
    
    private String userId;
    private String deviceId;
    private long windowStartTime;
    private long windowEndTime;
    private long totalSteps;
    private long alertTimestamp;
    private String alertMessage;
    
    public StepCountAlert() {
    }
    
    public StepCountAlert(String userId, String deviceId, long windowStartTime,
                         long windowEndTime, long totalSteps) {
        this.userId = userId;
        this.deviceId = deviceId;
        this.windowStartTime = windowStartTime;
        this.windowEndTime = windowEndTime;
        this.totalSteps = totalSteps;
        this.alertTimestamp = System.currentTimeMillis();
        
        // Calculate window duration in minutes
        long windowDurationMinutes = (windowEndTime - windowStartTime) / (60 * 1000);
        
        this.alertMessage = String.format(
            "Low activity alert: User %s recorded only %d steps in %d-minute window (threshold: 150 steps)",
            userId, totalSteps, windowDurationMinutes
        );
    }
    
    // Getters and Setters
    public String getUserId() {
        return userId;
    }
    
    public void setUserId(String userId) {
        this.userId = userId;
    }
    
    public String getDeviceId() {
        return deviceId;
    }
    
    public void setDeviceId(String deviceId) {
        this.deviceId = deviceId;
    }
    
    public long getWindowStartTime() {
        return windowStartTime;
    }
    
    public void setWindowStartTime(long windowStartTime) {
        this.windowStartTime = windowStartTime;
    }
    
    public long getWindowEndTime() {
        return windowEndTime;
    }
    
    public void setWindowEndTime(long windowEndTime) {
        this.windowEndTime = windowEndTime;
    }
    
    public long getTotalSteps() {
        return totalSteps;
    }
    
    public void setTotalSteps(long totalSteps) {
        this.totalSteps = totalSteps;
    }
    
    public long getAlertTimestamp() {
        return alertTimestamp;
    }
    
    public void setAlertTimestamp(long alertTimestamp) {
        this.alertTimestamp = alertTimestamp;
    }
    
    public String getAlertMessage() {
        return alertMessage;
    }
    
    public void setAlertMessage(String alertMessage) {
        this.alertMessage = alertMessage;
    }
    
    @Override
    public String toString() {
        return "StepCountAlert{" +
                "userId='" + userId + '\'' +
                ", deviceId='" + deviceId + '\'' +
                ", windowStart=" + Instant.ofEpochMilli(windowStartTime) +
                ", windowEnd=" + Instant.ofEpochMilli(windowEndTime) +
                ", totalSteps=" + totalSteps +
                ", alertTimestamp=" + Instant.ofEpochMilli(alertTimestamp) +
                ", message='" + alertMessage + '\'' +
                '}';
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        StepCountAlert that = (StepCountAlert) o;
        return windowStartTime == that.windowStartTime &&
                windowEndTime == that.windowEndTime &&
                totalSteps == that.totalSteps &&
                Objects.equals(userId, that.userId) &&
                Objects.equals(deviceId, that.deviceId);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(userId, deviceId, windowStartTime, windowEndTime, totalSteps);
    }
}

// Made with Bob
