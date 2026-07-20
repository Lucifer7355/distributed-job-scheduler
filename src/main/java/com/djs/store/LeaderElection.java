package com.djs.store;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.UUID;

/**
 * Single-leader election via Redis SET NX with periodic renewal.
 * Only the leader enqueues recurring cron firings.
 */
@Component
public class LeaderElection {

    private static final String LEADER_KEY = "djs:leader";

    private final StringRedisTemplate redis;
    private final String nodeId;
    private final Duration leaseTtl;

    public LeaderElection(
            StringRedisTemplate redis,
            @Value("${djs.node-id:}") String configuredNodeId,
            @Value("${djs.leader.lease-ms:10000}") long leaseMs
    ) {
        this.redis = redis;
        this.nodeId = configuredNodeId == null || configuredNodeId.isBlank()
                ? "node-" + UUID.randomUUID().toString().substring(0, 8)
                : configuredNodeId;
        this.leaseTtl = Duration.ofMillis(leaseMs);
    }

    public String nodeId() {
        return nodeId;
    }

    public boolean tryBecomeLeader() {
        Boolean acquired = redis.opsForValue().setIfAbsent(LEADER_KEY, nodeId, leaseTtl);
        if (Boolean.TRUE.equals(acquired)) {
            return true;
        }
        return renewIfLeader();
    }

    public boolean renewIfLeader() {
        String current = redis.opsForValue().get(LEADER_KEY);
        if (nodeId.equals(current)) {
            redis.expire(LEADER_KEY, leaseTtl);
            return true;
        }
        return false;
    }

    public boolean isLeader() {
        return nodeId.equals(redis.opsForValue().get(LEADER_KEY));
    }

    public String currentLeader() {
        return redis.opsForValue().get(LEADER_KEY);
    }
}
