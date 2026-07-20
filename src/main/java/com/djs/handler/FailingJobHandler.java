package com.djs.handler;

import com.djs.domain.JobInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class FailingJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(FailingJobHandler.class);

    @Override
    public String name() {
        return "fail";
    }

    @Override
    public void execute(JobInstance job) throws Exception {
        log.warn("[fail] intentionally failing jobId={}", job.getId());
        throw new IllegalStateException("Simulated failure for retry/DLQ demo: " + job.getPayload());
    }
}
