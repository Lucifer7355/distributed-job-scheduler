package com.djs.store;

import com.djs.domain.JobDefinition;
import com.djs.domain.JobType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;

public interface JobDefinitionRepository extends JpaRepository<JobDefinition, String> {

    List<JobDefinition> findByEnabledTrueAndType(JobType type);

    @Query("""
            select d from JobDefinition d
            where d.enabled = true
              and d.nextRunAt is not null
              and d.nextRunAt <= :now
            """)
    List<JobDefinition> findDue(Instant now);
}
