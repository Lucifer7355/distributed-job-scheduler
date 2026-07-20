package com.djs.handler;

import com.djs.domain.JobInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class EchoJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(EchoJobHandler.class);

    @Override
    public String name() {
        return "echo";
    }

    @Override
    public void execute(JobInstance job) {
        log.info("[echo] jobId={} payload={}", job.getId(), job.getPayload());
    }
}
