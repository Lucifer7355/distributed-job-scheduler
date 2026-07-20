package com.djs.store;

import com.djs.domain.Priority;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Priority queue backed by a Redis sorted set.
 * Score = priorityWeight * 1e13 - availableAtEpochMs  (higher priority + earlier time wins).
 */
@Component
public class PriorityJobQueue {

    public static final String READY_QUEUE = "djs:queue:ready";
    public static final String DLQ = "djs:queue:dlq";

    private final StringRedisTemplate redis;

    public PriorityJobQueue(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public void enqueue(String instanceId, Priority priority, long availableAtEpochMs) {
        double score = priority.weight() * 1e13d - availableAtEpochMs;
        redis.opsForZSet().add(READY_QUEUE, instanceId, score);
    }

    public void enqueueDelayed(String instanceId, Priority priority, long availableAtEpochMs) {
        enqueue(instanceId, priority, availableAtEpochMs);
    }

    /**
     * Atomically claim the highest-priority due job (score high enough for now).
     */
    public String claimNext(long nowEpochMs) {
        // Max score for a job available now: CRITICAL(20)*1e13 - 0
        // Min score for jobs due at now: LOW(1)*1e13 - now
        // We pop highest score first, then verify availability via Postgres.
        Set<String> top = redis.opsForZSet().reverseRange(READY_QUEUE, 0, 0);
        if (top == null || top.isEmpty()) {
            return null;
        }
        String candidate = top.iterator().next();
        Long removed = redis.opsForZSet().remove(READY_QUEUE, candidate);
        if (removed == null || removed == 0) {
            return null; // another worker claimed it
        }
        return candidate;
    }

    public void moveToDeadLetter(String instanceId) {
        redis.opsForList().leftPush(DLQ, instanceId);
        redis.opsForZSet().remove(READY_QUEUE, instanceId);
    }

    public List<String> peekDeadLetters(int limit) {
        List<String> items = redis.opsForList().range(DLQ, 0, limit - 1);
        return items == null ? List.of() : new ArrayList<>(items);
    }

    public long readySize() {
        Long size = redis.opsForZSet().zCard(READY_QUEUE);
        return size == null ? 0 : size;
    }

    public long dlqSize() {
        Long size = redis.opsForList().size(DLQ);
        return size == null ? 0 : size;
    }

    public void remove(String instanceId) {
        redis.opsForZSet().remove(READY_QUEUE, instanceId);
    }
}
