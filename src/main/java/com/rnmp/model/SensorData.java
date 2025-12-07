package com.rnmp.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class SensorData {
    @JsonProperty("key")
    private String key;

    @JsonProperty("value")
    private int value;

    @JsonProperty("timestamp")
    private long timestamp;

    public SensorData() {}

    public SensorData(String key, int value, long timestamp) {
        this.key = key;
        this.value = value;
        this.timestamp = timestamp;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public int getValue() {
        return value;
    }

    public void setValue(int value) {
        this.value = value;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "SensorData{" +
                "key='" + key + '\'' +
                ", value=" + value +
                ", timestamp=" + timestamp +
                '}';
    }
}