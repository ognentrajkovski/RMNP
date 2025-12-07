package com.rnmp.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class WindowCountResult {
    @JsonProperty("key")
    private String key;

    @JsonProperty("window_start")
    private long windowStart;

    @JsonProperty("window_end")
    private long windowEnd;

    @JsonProperty("count")
    private long count;

    public WindowCountResult() {}

    public WindowCountResult(String key, long windowStart, long windowEnd, long count) {
        this.key = key;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.count = count;
    }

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

    public long getCount() {
        return count;
    }

    public void setCount(long count) {
        this.count = count;
    }

    @Override
    public String toString() {
        return "WindowCountResult{" +
                "key='" + key + '\'' +
                ", window_start=" + windowStart +
                ", window_end=" + windowEnd +
                ", count=" + count +
                '}';
    }
}