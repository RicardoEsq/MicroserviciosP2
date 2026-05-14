package com.university.microservices.broker.chain;

public interface EventStep {
    void execute(EventContext context) throws Exception;
    void setNext(EventStep nextStep);
}
