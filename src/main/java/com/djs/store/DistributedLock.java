package com.djs.store;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.UUID;

/**
 * Redis-based distributed lock (SET NX PX + token compare-and-delete).
 */
@Component
public class DistributedLock {

    private static final String KEY_PREFIX = "djs:lock:";

    private final StringRedisTemplate redis;

    public DistributedLock(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public LockHandle tryAcquire(String name, Duration ttl) {
        String token = UUID.randomUUID().toString();
        Boolean ok = redis.opsForValue().setIfAbsent(KEY_PREFIX + name, token, ttl);
        if (Boolean.TRUE.equals(ok)) {
            return new LockHandle(name, token);
        }
        return null;
    }

    public void release(LockHandle handle) {
        if (handle == null) {
            return;
        }
        String key = KEY_PREFIX + handle.name();
        String current = redis.opsForValue().get(key);
        if (handle.token().equals(current)) {
            redis.delete(key);
        }
    }

    public record LockHandle(String name, String token) {
    }
}
