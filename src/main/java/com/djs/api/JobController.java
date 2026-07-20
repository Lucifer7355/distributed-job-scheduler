package com.djs.api;

import com.djs.api.dto.ClusterStatusResponse;
import com.djs.api.dto.CreateJobRequest;
import com.djs.api.dto.JobDefinitionResponse;
import com.djs.api.dto.JobInstanceResponse;
import com.djs.domain.JobStatus;
import com.djs.engine.JobService;
import com.djs.store.HeartbeatRegistry;
import com.djs.store.JobInstanceRepository;
import com.djs.store.LeaderElection;
import com.djs.store.PriorityJobQueue;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1")
public class JobController {

    private final JobService jobService;
    private final LeaderElection leaderElection;
    private final PriorityJobQueue queue;
    private final HeartbeatRegistry heartbeat;
    private final JobInstanceRepository instances;

    public JobController(
            JobService jobService,
            LeaderElection leaderElection,
            PriorityJobQueue queue,
            HeartbeatRegistry heartbeat,
            JobInstanceRepository instances
    ) {
        this.jobService = jobService;
        this.leaderElection = leaderElection;
        this.queue = queue;
        this.heartbeat = heartbeat;
        this.instances = instances;
    }

    @PostMapping("/jobs")
    @ResponseStatus(HttpStatus.CREATED)
    public JobDefinitionResponse create(@Valid @RequestBody CreateJobRequest request) {
        try {
            return JobDefinitionResponse.from(jobService.create(request));
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }
    }

    @GetMapping("/jobs")
    public List<JobDefinitionResponse> listDefinitions() {
        return jobService.listDefinitions().stream().map(JobDefinitionResponse::from).toList();
    }

    @GetMapping("/jobs/{id}")
    public JobDefinitionResponse getDefinition(@PathVariable String id) {
        return jobService.getDefinition(id)
                .map(JobDefinitionResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Job not found"));
    }

    @GetMapping("/instances/{id}")
    public JobInstanceResponse getInstance(@PathVariable String id) {
        return jobService.getInstance(id)
                .map(JobInstanceResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Instance not found"));
    }

    @GetMapping("/instances")
    public List<JobInstanceResponse> listInstances(@RequestParam(defaultValue = "DEAD_LETTER") JobStatus status) {
        return jobService.listByStatus(status).stream().map(JobInstanceResponse::from).toList();
    }

    @GetMapping("/cluster/status")
    public ClusterStatusResponse clusterStatus() {
        Map<String, Long> counts = new LinkedHashMap<>();
        Arrays.stream(JobStatus.values()).forEach(s -> counts.put(s.name(), instances.countByStatus(s)));
        return new ClusterStatusResponse(
                leaderElection.nodeId(),
                leaderElection.isLeader(),
                leaderElection.currentLeader(),
                queue.readySize(),
                queue.dlqSize(),
                counts,
                heartbeat.allHeartbeats(),
                queue.peekDeadLetters(20)
        );
    }
}
