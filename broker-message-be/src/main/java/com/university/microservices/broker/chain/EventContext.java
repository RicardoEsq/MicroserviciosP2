package com.university.microservices.broker.chain;

import lombok.Getter;
import lombok.Setter;
import java.util.HashMap;
import java.util.Map;

@Getter
@Setter
public class EventContext {
    private final String eventType;
    private final String referenceId;
    private final Map<String, Object> payload;
    private boolean stopChain = false;

    public EventContext(String eventType, String referenceId, Map<String, Object> payload) {
        this.eventType = eventType;
        this.referenceId = referenceId;
        this.payload = payload;
    }
}
