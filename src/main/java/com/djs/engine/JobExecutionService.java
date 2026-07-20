package com.djs.engine;

import com.djs.domain.JobDefinition;
import com.djs.domain.JobInstance;
import com.djs.domain.JobStatus;
import com.djs.domain.RetryPolicy;
import com.djs.store.JobDefinitionRepository;
import com.djs.store.JobInstanceRepository;
import com.djs.store.KafkaJobEventPublisher;
import com.djs.store.PriorityJobQueue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

@Service
public class JobExecutionService {

    private final JobInstanceRepository instances;
    private final JobDefinitionRepository definitions;
    private final PriorityJobQueue queue;
    private final KafkaJobEventPublisher events;

    public JobExecutionService(
            JobInstanceRepository instances,
            JobDefinitionRepository definitions,
            PriorityJobQueue queue,
            KafkaJobEventPublisher events
    ) {
        this.instances = instances;
        this.definitions = definitions;
        this.queue = queue;
        this.events = events;
    }

    @Transactional
    public Optional<JobInstance> claim(String instanceId, String workerId) {
        Optional<JobInstance> opt = instances.findById(instanceId);
        if (opt.isEmpty()) {
            return Optional.empty();
        }
        JobInstance job = opt.get();
        if (job.getStatus() != JobStatus.QUEUED && job.getStatus() != JobStatus.RETRYING) {
            return Optional.empty();
        }
        if (job.getAvailableAt().isAfter(Instant.now())) {
            return Optional.empty();
        }
        job.setStatus(JobStatus.RUNNING);
        job.setWorkerId(workerId);
        job.setAttempt(job.getAttempt() + 1);
        job.setStartedAt(Instant.now());
        job.setLastError(null);
        return Optional.of(instances.save(job));
    }

    @Transactional
    public void markSuccess(JobInstance job) {
        JobInstance managed = instances.findById(job.getId()).orElseThrow();
        managed.setStatus(JobStatus.SUCCEEDED);
        managed.setFinishedAt(Instant.now());
        managed.setLastError(null);
        instances.save(managed);
    }

    @Transactional
    public void markFailure(JobInstance job, Exception ex) {
        JobInstance managed = instances.findById(job.getId()).orElseThrow();
        String message = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
        if (message.length() > 1000) {
            message = message.substring(0, 1000);
        }
        managed.setLastError(message);

        RetryPolicy policy = definitions.findById(managed.getDefinitionId())
                .map(JobDefinition::getRetryPolicy)
                .orElse(RetryPolicy.defaults());

        if (managed.getAttempt() < managed.getMaxAttempts()) {
            long backoff = policy.nextBackoffMs(managed.getAttempt());
            Instant next = Instant.now().plusMillis(backoff);
            managed.setStatus(JobStatus.RETRYING);
            managed.setAvailableAt(next);
            managed.setFinishedAt(null);
            instances.save(managed);
            queue.enqueue(managed.getId(), managed.getPriority(), next.toEpochMilli());
            events.publish("RETRYING", managed.getId(), Map.of(
                    "attempt", managed.getAttempt(),
                    "nextAt", next.toString(),
                    "error", message
            ));
        } else {
            managed.setStatus(JobStatus.DEAD_LETTER);
            managed.setFinishedAt(Instant.now());
            instances.save(managed);
            queue.moveToDeadLetter(managed.getId());
            events.publish("DEAD_LETTER", managed.getId(), Map.of(
                    "attempt", managed.getAttempt(),
                    "error", message
            ));
        }
    }

    @Transactional
    public void requeueOrphan(JobInstance job) {
        String previousWorker = job.getWorkerId();
        JobInstance managed = instances.findById(job.getId()).orElseThrow();
        managed.setStatus(JobStatus.RETRYING);
        managed.setAvailableAt(Instant.now());
        managed.setLastError("Recovered after worker failure: " + previousWorker);
        managed.setWorkerId(null);
        instances.save(managed);
        queue.enqueue(managed.getId(), managed.getPriority(), managed.getAvailableAt().toEpochMilli());
        events.publish("RECOVERED", managed.getId(), Map.of(
                "previousWorker", String.valueOf(previousWorker),
                "status", JobStatus.RETRYING.name()
        ));
    }
}
