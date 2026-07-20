package com.djs.domain;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RetryPolicyTest {

    @Test
    void exponentialBackoffCapsAtMax() {
        RetryPolicy policy = new RetryPolicy(5, 1_000L, 8_000L, 2.0);
        assertEquals(1_000L, policy.nextBackoffMs(1));
        assertEquals(2_000L, policy.nextBackoffMs(2));
        assertEquals(4_000L, policy.nextBackoffMs(3));
        assertEquals(8_000L, policy.nextBackoffMs(4));
        assertEquals(8_000L, policy.nextBackoffMs(5));
    }
}
