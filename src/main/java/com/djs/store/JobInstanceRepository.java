package com.djs.store;

import com.djs.domain.JobInstance;
import com.djs.domain.JobStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface JobInstanceRepository extends JpaRepository<JobInstance, String> {

    Optional<JobInstance> findByExecutionToken(String executionToken);

    List<JobInstance> findByStatusOrderByCreatedAtDesc(JobStatus status);

    @Query("""
            select j from JobInstance j
            where j.status in (com.djs.domain.JobStatus.QUEUED, com.djs.domain.JobStatus.RETRYING)
              and j.availableAt <= :now
            order by j.priority desc, j.availableAt asc
            """)
    List<JobInstance> findReady(Instant now);

    @Query("""
            select j from JobInstance j
            where j.status = com.djs.domain.JobStatus.RUNNING
              and j.startedAt < :staleBefore
            """)
    List<JobInstance> findStaleRunning(Instant staleBefore);

    long countByStatus(JobStatus status);
}
