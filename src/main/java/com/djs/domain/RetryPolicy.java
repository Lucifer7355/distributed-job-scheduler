package com.djs.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

@Embeddable
public class RetryPolicy {

    @Column(name = "max_attempts")
    private int maxAttempts = 3;

    @Column(name = "initial_backoff_ms")
    private long initialBackoffMs = 1_000L;

    @Column(name = "max_backoff_ms")
    private long maxBackoffMs = 60_000L;

    @Column(name = "backoff_multiplier")
    private double backoffMultiplier = 2.0;

    public RetryPolicy() {
    }

    public RetryPolicy(int maxAttempts, long initialBackoffMs, long maxBackoffMs, double backoffMultiplier) {
        this.maxAttempts = maxAttempts;
        this.initialBackoffMs = initialBackoffMs;
        this.maxBackoffMs = maxBackoffMs;
        this.backoffMultiplier = backoffMultiplier;
    }

    public static RetryPolicy defaults() {
        return new RetryPolicy(3, 1_000L, 60_000L, 2.0);
    }

    public long nextBackoffMs(int attempt) {
        double delay = initialBackoffMs * Math.pow(backoffMultiplier, Math.max(0, attempt - 1));
        return Math.min(maxBackoffMs, (long) delay);
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public void setMaxAttempts(int maxAttempts) {
        this.maxAttempts = maxAttempts;
    }

    public long getInitialBackoffMs() {
        return initialBackoffMs;
    }

    public void setInitialBackoffMs(long initialBackoffMs) {
        this.initialBackoffMs = initialBackoffMs;
    }

    public long getMaxBackoffMs() {
        return maxBackoffMs;
    }

    public void setMaxBackoffMs(long maxBackoffMs) {
        this.maxBackoffMs = maxBackoffMs;
    }

    public double getBackoffMultiplier() {
        return backoffMultiplier;
    }

    public void setBackoffMultiplier(double backoffMultiplier) {
        this.backoffMultiplier = backoffMultiplier;
    }
}
