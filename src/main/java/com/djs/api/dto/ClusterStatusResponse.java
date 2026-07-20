package com.djs.api.dto;

import java.util.List;
import java.util.Map;

public record ClusterStatusResponse(
        String nodeId,
        boolean leader,
        String currentLeader,
        long readyQueueSize,
        long dlqSize,
        Map<String, Long> jobCountsByStatus,
        Map<String, String> workerHeartbeats,
        List<String> deadLetterPeek
) {
}
