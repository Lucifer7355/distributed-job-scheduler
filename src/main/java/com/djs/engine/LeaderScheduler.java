package com.djs.engine;

import com.djs.domain.JobDefinition;
import com.djs.domain.JobType;
import com.djs.store.JobDefinitionRepository;
import com.djs.store.LeaderElection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Leader-only cron dispatcher. Prevents duplicate recurring firings across nodes.
 */
@Component
public class LeaderScheduler {

    private static final Logger log = LoggerFactory.getLogger(LeaderScheduler.class);

    private final LeaderElection leaderElection;
    private final JobDefinitionRepository definitions;
    private final JobService jobService;

    public LeaderScheduler(
            LeaderElection leaderElection,
            JobDefinitionRepository definitions,
            JobService jobService
    ) {
        this.leaderElection = leaderElection;
        this.definitions = definitions;
        this.jobService = jobService;
    }

    @Scheduled(fixedDelayString = "${djs.leader.tick-ms:1000}")
    public void tick() {
        if (!leaderElection.tryBecomeLeader()) {
            return;
        }
        dispatchDueJobs();
    }

    @Transactional
    protected void dispatchDueJobs() {
        Instant now = Instant.now();
        List<JobDefinition> due = definitions.findDue(now);
        for (JobDefinition def : due) {
            try {
                jobService.enqueueFromDefinition(def, now);
                if (def.getType() == JobType.RECURRING) {
                    Instant next = jobService.nextCronInstant(def.getCronExpression(), now);
                    def.setNextRunAt(next);
                } else {
                    def.setNextRunAt(null);
                    def.setEnabled(false);
                }
                definitions.save(def);
                log.debug("Leader {} dispatched definition {}", leaderElection.nodeId(), def.getId());
            } catch (Exception e) {
                log.error("Failed to dispatch definition {}: {}", def.getId(), e.getMessage());
            }
        }
    }
}
