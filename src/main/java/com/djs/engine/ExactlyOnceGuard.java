package com.djs.engine;

import com.djs.domain.JobInstance;
import com.djs.store.DistributedLock;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Optional;

/**
 * Exactly-once execution guard:
 * 1) Redis distributed lock per instance id
 * 2) Optimistic status transition QUEUED/RETRYING -> RUNNING in Postgres
 * 3) Unique execution_token prevents duplicate durable rows
 */
@Component
public class ExactlyOnceGuard {

    private final DistributedLock lock;
    private final JobExecutionService executionService;

    public ExactlyOnceGuard(DistributedLock lock, JobExecutionService executionService) {
        this.lock = lock;
        this.executionService = executionService;
    }

    public ClaimResult tryClaim(String instanceId, String workerId, Duration lockTtl) {
        DistributedLock.LockHandle handle = lock.tryAcquire("job:" + instanceId, lockTtl);
        if (handle == null) {
            return ClaimResult.rejected("lock_held");
        }
        try {
            Optional<JobInstance> claimed = executionService.claim(instanceId, workerId);
            if (claimed.isEmpty()) {
                lock.release(handle);
                return ClaimResult.rejected("not_claimable");
            }
            return ClaimResult.accepted(claimed.get(), handle);
        } catch (RuntimeException e) {
            lock.release(handle);
            throw e;
        }
    }

    public void releaseLock(DistributedLock.LockHandle handle) {
        lock.release(handle);
    }

    public record ClaimResult(boolean claimed, JobInstance job, DistributedLock.LockHandle lock, String reason) {
        static ClaimResult accepted(JobInstance job, DistributedLock.LockHandle lock) {
            return new ClaimResult(true, job, lock, null);
        }

        static ClaimResult rejected(String reason) {
            return new ClaimResult(false, null, null, reason);
        }
    }
}
