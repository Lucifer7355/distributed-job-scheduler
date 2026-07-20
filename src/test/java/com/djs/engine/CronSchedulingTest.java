package com.djs.engine;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

class CronSchedulingTest {

    @Test
    void nextCronIsInTheFuture() {
        JobService service = new JobService(null, null, null, null, null);
        Instant after = Instant.parse("2026-07-20T10:00:00Z");
        Instant next = service.nextCronInstant("*/5 * * * *", after);
        assertTrue(next.isAfter(after));
        assertTrue(ChronoUnit.MINUTES.between(after, next) <= 5);
    }
}
