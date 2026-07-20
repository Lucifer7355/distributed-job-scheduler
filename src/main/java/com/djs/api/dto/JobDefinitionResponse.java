package com.djs.api.dto;

import com.djs.domain.JobDefinition;
import com.djs.domain.JobType;
import com.djs.domain.Priority;

import java.time.Instant;

public record JobDefinitionResponse(
        String id,
        String name,
        String handler,
        String payload,
        JobType type,
        Priority priority,
        String cronExpression,
        Instant runAt,
        Instant nextRunAt,
        boolean enabled,
        int maxAttempts
) {
    public static JobDefinitionResponse from(JobDefinition def) {
        return new JobDefinitionResponse(
                def.getId(),
                def.getName(),
                def.getHandler(),
                def.getPayload(),
                def.getType(),
                def.getPriority(),
                def.getCronExpression(),
                def.getRunAt(),
                def.getNextRunAt(),
                def.isEnabled(),
                def.getRetryPolicy().getMaxAttempts()
        );
    }
}
