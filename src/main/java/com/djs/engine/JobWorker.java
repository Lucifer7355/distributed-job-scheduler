package com.djs.engine;

import com.djs.domain.JobInstance;
import com.djs.domain.JobStatus;
import com.djs.handler.JobHandlerRegistry;
import com.djs.store.DistributedLock;
import com.djs.store.HeartbeatRegistry;
import com.djs.store.JobInstanceRepository;
import com.djs.store.KafkaJobEventPublisher;
import com.djs.store.LeaderElection;
import com.djs.store.PriorityJobQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;

@Component
public class JobWorker {

    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);

    private final PriorityJobQueue queue;
    private final ExactlyOnceGuard exactlyOnce;
    private final JobInstanceRepository instances;
    private final JobExecutionService executionService;
    private final JobHandlerRegistry handlers;
    private final KafkaJobEventPublisher events;
    private final HeartbeatRegistry heartbeat;
    private final LeaderElection leaderElection;
    private final Duration lockTtl;
    private final int batchSize;

    public JobWorker(
            PriorityJobQueue queue,
            ExactlyOnceGuard exactlyOnce,
            JobInstanceRepository instances,
            JobExecutionService executionService,
            JobHandlerRegistry handlers,
            KafkaJobEventPublisher events,
            HeartbeatRegistry heartbeat,
            LeaderElection leaderElection,
            @Value("${djs.worker.lock-ttl-ms:30000}") long lockTtlMs,
            @Value("${djs.worker.batch-size:5}") int batchSize
    ) {
        this.queue = queue;
        this.exactlyOnce = exactlyOnce;
        this.instances = instances;
        this.executionService = executionService;
        this.handlers = handlers;
        this.events = events;
        this.heartbeat = heartbeat;
        this.leaderElection = leaderElection;
        this.lockTtl = Duration.ofMillis(lockTtlMs);
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${djs.worker.poll-ms:500}")
    public void pollAndExecute() {
        heartbeat.beat(leaderElection.nodeId());
        for (int i = 0; i < batchSize; i++) {
            String instanceId = queue.claimNext(System.currentTimeMillis());
            if (instanceId == null) {
                break;
            }
            ExactlyOnceGuard.ClaimResult claim = exactlyOnce.tryClaim(
                    instanceId, leaderElection.nodeId(), lockTtl
            );
            if (!claim.claimed()) {
                instances.findById(instanceId).ifPresent(job -> {
                    if (job.getStatus() == JobStatus.QUEUED || job.getStatus() == JobStatus.RETRYING) {
                        queue.enqueue(job.getId(), job.getPriority(), job.getAvailableAt().toEpochMilli());
                    }
                });
                continue;
            }
            executeClaimed(claim.job(), claim.lock());
        }
    }

    private void executeClaimed(JobInstance job, DistributedLock.LockHandle lock) {
        events.publish("STARTED", job.getId(), Map.of(
                "workerId", leaderElection.nodeId(),
                "attempt", job.getAttempt()
        ));
        try {
            handlers.require(job.getHandler()).execute(job);
            executionService.markSuccess(job);
            events.publish("SUCCEEDED", job.getId(), Map.of("attempt", job.getAttempt()));
        } catch (Exception ex) {
            log.warn("Job {} failed on attempt {}: {}", job.getId(), job.getAttempt(), ex.getMessage());
            executionService.markFailure(job, ex);
        } finally {
            exactlyOnce.releaseLock(lock);
        }
    }
}
