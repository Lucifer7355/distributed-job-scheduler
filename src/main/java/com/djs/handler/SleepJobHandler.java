package com.djs.handler;

import com.djs.domain.JobInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class SleepJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(SleepJobHandler.class);

    @Override
    public String name() {
        return "sleep";
    }

    @Override
    public void execute(JobInstance job) throws Exception {
        long ms = 500L;
        if (job.getPayload() != null && !job.getPayload().isBlank()) {
            ms = Long.parseLong(job.getPayload().trim());
        }
        log.info("[sleep] jobId={} sleeping {}ms", job.getId(), ms);
        Thread.sleep(ms);
    }
}
