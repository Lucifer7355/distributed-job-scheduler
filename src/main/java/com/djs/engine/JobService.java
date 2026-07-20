package com.djs.engine;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import com.djs.api.dto.CreateJobRequest;
import com.djs.domain.JobDefinition;
import com.djs.domain.JobInstance;
import com.djs.domain.JobStatus;
import com.djs.domain.JobType;
import com.djs.domain.Priority;
import com.djs.domain.RetryPolicy;
import com.djs.handler.JobHandlerRegistry;
import com.djs.store.JobDefinitionRepository;
import com.djs.store.JobInstanceRepository;
import com.djs.store.KafkaJobEventPublisher;
import com.djs.store.PriorityJobQueue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class JobService {

    private final JobDefinitionRepository definitionRepository;
    private final JobInstanceRepository instanceRepository;
    private final PriorityJobQueue queue;
    private final KafkaJobEventPublisher events;
    private final JobHandlerRegistry handlers;
    private final CronParser cronParser = new CronParser(
            CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX)
    );

    public JobService(
            JobDefinitionRepository definitionRepository,
            JobInstanceRepository instanceRepository,
            PriorityJobQueue queue,
            KafkaJobEventPublisher events,
            JobHandlerRegistry handlers
    ) {
        this.definitionRepository = definitionRepository;
        this.instanceRepository = instanceRepository;
        this.queue = queue;
        this.events = events;
        this.handlers = handlers;
    }

    @Transactional
    public JobDefinition create(CreateJobRequest request) {
        if (!handlers.exists(request.handler())) {
            throw new IllegalArgumentException("Unknown handler: " + request.handler());
        }

        JobDefinition def = new JobDefinition();
        def.setName(request.name());
        def.setHandler(request.handler());
        def.setPayload(request.payload());
        def.setType(request.type());
        def.setPriority(request.priority() == null ? Priority.NORMAL : request.priority());
        def.setCronExpression(request.cronExpression());
        def.setRunAt(request.runAt());
        def.setRetryPolicy(toRetryPolicy(request));
        def.setEnabled(true);

        Instant now = Instant.now();
        switch (request.type()) {
            case ONCE -> {
                Instant runAt = request.runAt() == null ? now : request.runAt();
                def.setRunAt(runAt);
                def.setNextRunAt(runAt);
            }
            case DELAYED -> {
                if (request.runAt() == null) {
                    throw new IllegalArgumentException("DELAYED jobs require runAt");
                }
                def.setNextRunAt(request.runAt());
            }
            case RECURRING -> {
                if (request.cronExpression() == null || request.cronExpression().isBlank()) {
                    throw new IllegalArgumentException("RECURRING jobs require cronExpression");
                }
                def.setNextRunAt(nextCronInstant(request.cronExpression(), now));
            }
        }

        JobDefinition saved = definitionRepository.save(def);

        // Materialize immediately if due now; otherwise leader tick will fire when nextRunAt arrives.
        if (saved.getType() != JobType.RECURRING
                && saved.getNextRunAt() != null
                && !saved.getNextRunAt().isAfter(now)) {
            enqueueFromDefinition(saved, saved.getNextRunAt());
            saved.setNextRunAt(null);
            definitionRepository.save(saved);
        }

        return saved;
    }

    @Transactional
    public JobInstance enqueueFromDefinition(JobDefinition def, Instant availableAt) {
        JobInstance instance = new JobInstance();
        instance.setDefinitionId(def.getId());
        instance.setName(def.getName());
        instance.setHandler(def.getHandler());
        instance.setPayload(def.getPayload());
        instance.setPriority(def.getPriority());
        instance.setMaxAttempts(def.getRetryPolicy().getMaxAttempts());
        instance.setAttempt(0);
        instance.setStatus(JobStatus.QUEUED);
        instance.setAvailableAt(availableAt == null ? Instant.now() : availableAt);
        instance.setExecutionToken(UUID.randomUUID().toString().replace("-", ""));

        JobInstance saved = instanceRepository.save(instance);
        queue.enqueue(saved.getId(), saved.getPriority(), saved.getAvailableAt().toEpochMilli());
        events.publish("QUEUED", saved.getId(), Map.of(
                "definitionId", def.getId(),
                "priority", saved.getPriority().name(),
                "availableAt", saved.getAvailableAt().toString()
        ));
        return saved;
    }

    public Instant nextCronInstant(String cronExpression, Instant after) {
        Cron cron = cronParser.parse(cronExpression);
        ExecutionTime executionTime = ExecutionTime.forCron(cron);
        ZonedDateTime zdt = after.atZone(ZoneOffset.UTC);
        return executionTime.nextExecution(zdt)
                .orElseThrow(() -> new IllegalArgumentException("No next execution for cron: " + cronExpression))
                .toInstant();
    }

    public Optional<JobDefinition> getDefinition(String id) {
        return definitionRepository.findById(id);
    }

    public Optional<JobInstance> getInstance(String id) {
        return instanceRepository.findById(id);
    }

    public List<JobDefinition> listDefinitions() {
        return definitionRepository.findAll();
    }

    public List<JobInstance> listByStatus(JobStatus status) {
        return instanceRepository.findByStatusOrderByCreatedAtDesc(status);
    }

    private RetryPolicy toRetryPolicy(CreateJobRequest request) {
        RetryPolicy defaults = RetryPolicy.defaults();
        if (request.maxAttempts() != null) {
            defaults.setMaxAttempts(request.maxAttempts());
        }
        if (request.initialBackoffMs() != null) {
            defaults.setInitialBackoffMs(request.initialBackoffMs());
        }
        if (request.maxBackoffMs() != null) {
            defaults.setMaxBackoffMs(request.maxBackoffMs());
        }
        if (request.backoffMultiplier() != null) {
            defaults.setBackoffMultiplier(request.backoffMultiplier());
        }
        return defaults;
    }
}
