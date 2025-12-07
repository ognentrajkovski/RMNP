package com.rnmp.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class WindowAggregateResult {
    @JsonProperty("key")
    private String key;

    @JsonProperty("window_start")
    private long windowStart;

    @JsonProperty("window_end")
    private long windowEnd;

    @JsonProperty("min_value")
    private int minValue;

    @JsonProperty("max_value")
    private int maxValue;

    @JsonProperty("count")
    private long count;

    @JsonProperty("average")
    private double average;

    public WindowAggregateResult() {}

    public WindowAggregateResult(String key, long windowStart, long windowEnd,
                                  int minValue, int maxValue, long count, double average) {
        this.key = key;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.minValue = minValue;
        this.maxValue = maxValue;
        this.count = count;
        this.average = average;
    }

    // Getters and Setters
    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(long windowStart) {
        this.windowStart = windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(long windowEnd) {
        this.windowEnd = windowEnd;
    }

    public int getMinValue() {
        return minValue;
    }

    public void setMinValue(int minValue) {
        this.minValue = minValue;
    }

    public int getMaxValue() {
        return maxValue;
    }

    public void setMaxValue(int maxValue) {
        this.maxValue = maxValue;
    }

    public long getCount() {
        return count;
    }

    public void setCount(long count) {
        this.count = count;
    }

    public double getAverage() {
        return average;
    }

    public void setAverage(double average) {
        this.average = average;
    }

    @Override
    public String toString() {
        return "WindowAggregateResult{" +
                "key='" + key + '\'' +
                ", window_start=" + windowStart +
                ", window_end=" + windowEnd +
                ", min_value=" + minValue +
                ", count=" + count +
                ", average=" + average +
                ", max_value=" + maxValue +
                '}';
    }
}