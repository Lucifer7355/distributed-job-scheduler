package com.djs.api.dto;

import com.djs.domain.JobType;
import com.djs.domain.Priority;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

public record CreateJobRequest(
        @NotBlank String name,
        @NotBlank String handler,
        String payload,
        @NotNull JobType type,
        Priority priority,
        String cronExpression,
        Instant runAt,
        Integer maxAttempts,
        Long initialBackoffMs,
        Long maxBackoffMs,
        Double backoffMultiplier
) {
}
