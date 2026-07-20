package com.djs.handler;

import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class JobHandlerRegistry {

    private final Map<String, JobHandler> handlers = new HashMap<>();

    public JobHandlerRegistry(List<JobHandler> handlerList) {
        for (JobHandler handler : handlerList) {
            handlers.put(handler.name(), handler);
        }
    }

    public JobHandler require(String name) {
        JobHandler handler = handlers.get(name);
        if (handler == null) {
            throw new IllegalArgumentException("Unknown job handler: " + name);
        }
        return handler;
    }

    public boolean exists(String name) {
        return handlers.containsKey(name);
    }
}
