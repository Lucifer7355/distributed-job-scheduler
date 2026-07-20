package com.djs.domain;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

class PriorityOrderingTest {

    @Test
    void criticalOutranksLowInQueueScore() {
        long now = 1_720_000_000_000L;
        double critical = Priority.CRITICAL.weight() * 1e13d - now;
        double low = Priority.LOW.weight() * 1e13d - now;
        assertTrue(critical > low);
    }

    @Test
    void earlierJobWinsWithinSamePriority() {
        long earlier = 1_720_000_000_000L;
        long later = earlier + 60_000L;
        double scoreEarlier = Priority.NORMAL.weight() * 1e13d - earlier;
        double scoreLater = Priority.NORMAL.weight() * 1e13d - later;
        assertTrue(scoreEarlier > scoreLater);
    }
}
