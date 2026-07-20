package com.djs.domain;

public enum JobStatus {
    PENDING,
    SCHEDULED,
    QUEUED,
    RUNNING,
    SUCCEEDED,
    FAILED,
    RETRYING,
    CANCELLED,
    DEAD_LETTER
}
