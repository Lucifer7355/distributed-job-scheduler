package com.djs.api.dto;

import com.djs.domain.JobInstance;
import com.djs.domain.JobStatus;
import com.djs.domain.Priority;

import java.time.Instant;

public record JobInstanceResponse(
        String id,
        String definitionId,
        String name,
        String handler,
        JobStatus status,
        Priority priority,
        int attempt,
        int maxAttempts,
        Instant availableAt,
        String workerId,
        String lastError,
        Instant startedAt,
        Instant finishedAt,
        String executionToken
) {
    public static JobInstanceResponse from(JobInstance job) {
        return new JobInstanceResponse(
                job.getId(),
                job.getDefinitionId(),
                job.getName(),
                job.getHandler(),
                job.getStatus(),
                job.getPriority(),
                job.getAttempt(),
                job.getMaxAttempts(),
                job.getAvailableAt(),
                job.getWorkerId(),
                job.getLastError(),
                job.getStartedAt(),
                job.getFinishedAt(),
                job.getExecutionToken()
        );
    }
}
