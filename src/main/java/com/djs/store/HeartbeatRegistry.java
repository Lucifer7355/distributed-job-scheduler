package com.djs.store;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Worker heartbeat registry in Redis. Used for failure recovery when a worker dies mid-job.
 */
@Component
public class HeartbeatRegistry {

    private static final String KEY_PREFIX = "djs:heartbeat:";

    private final StringRedisTemplate redis;
    private final Duration ttl;

    public HeartbeatRegistry(
            StringRedisTemplate redis,
            @Value("${djs.heartbeat.ttl-ms:15000}") long ttlMs
    ) {
        this.redis = redis;
        this.ttl = Duration.ofMillis(ttlMs);
    }

    public void beat(String workerId) {
        redis.opsForValue().set(KEY_PREFIX + workerId, Instant.now().toString(), ttl);
    }

    public boolean isAlive(String workerId) {
        return Boolean.TRUE.equals(redis.hasKey(KEY_PREFIX + workerId));
    }

    public Map<String, String> allHeartbeats() {
        Set<String> keys = redis.keys(KEY_PREFIX + "*");
        Map<String, String> result = new HashMap<>();
        if (keys == null) {
            return result;
        }
        for (String key : keys) {
            String workerId = key.substring(KEY_PREFIX.length());
            result.put(workerId, redis.opsForValue().get(key));
        }
        return result;
    }
}
