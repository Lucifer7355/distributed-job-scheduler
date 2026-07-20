package com.djs.handler;

import com.djs.domain.JobInstance;

/**
 * Pluggable job handler — register implementations as Spring beans named by handler key.
 */
public interface JobHandler {
    String name();

    void execute(JobInstance job) throws Exception;
}
