package com.university.microservices.broker.chain.step;

import com.university.microservices.broker.chain.EventContext;
import com.university.microservices.broker.chain.EventStep;

public abstract class AbstractEventStep implements EventStep {
    private EventStep nextStep;

    @Override
    public void setNext(EventStep nextStep) {
        this.nextStep = nextStep;
    }

    @Override
    public void execute(EventContext context) throws Exception {
        process(context);
        if (!context.isStopChain() && nextStep != null) {
            nextStep.execute(context);
        }
    }

    protected abstract void process(EventContext context) throws Exception;
}
