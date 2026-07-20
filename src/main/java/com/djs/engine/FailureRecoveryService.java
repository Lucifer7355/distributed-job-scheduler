package com.djs.engine;

import com.djs.domain.JobInstance;
import com.djs.store.HeartbeatRegistry;
import com.djs.store.JobInstanceRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Failure recovery: if a worker dies while holding a RUNNING job,
 * re-queue it when the worker heartbeat expires.
 */
@Component
public class FailureRecoveryService {

    private static final Logger log = LoggerFactory.getLogger(FailureRecoveryService.class);

    private final JobInstanceRepository instances;
    private final HeartbeatRegistry heartbeat;
    private final JobExecutionService executionService;
    private final Duration staleAfter;

    public FailureRecoveryService(
            JobInstanceRepository instances,
            HeartbeatRegistry heartbeat,
            JobExecutionService executionService,
            @Value("${djs.recovery.stale-ms:45000}") long staleMs
    ) {
        this.instances = instances;
        this.heartbeat = heartbeat;
        this.executionService = executionService;
        this.staleAfter = Duration.ofMillis(staleMs);
    }

    @Scheduled(fixedDelayString = "${djs.recovery.poll-ms:5000}")
    public void recoverOrphanedJobs() {
        Instant staleBefore = Instant.now().minus(staleAfter);
        List<JobInstance> stale = instances.findStaleRunning(staleBefore);
        for (JobInstance job : stale) {
            if (job.getWorkerId() != null && heartbeat.isAlive(job.getWorkerId())) {
                continue;
            }
            log.warn("Recovering orphaned job {} from dead worker {}", job.getId(), job.getWorkerId());
            executionService.requeueOrphan(job);
        }
    }
}
