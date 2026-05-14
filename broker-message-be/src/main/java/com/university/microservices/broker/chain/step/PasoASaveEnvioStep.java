package com.university.microservices.broker.chain.step;

import com.university.microservices.broker.chain.EventContext;
import com.university.microservices.broker.model.Envio;
import com.university.microservices.broker.repository.EnvioRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class PasoASaveEnvioStep extends AbstractEventStep {

    private final EnvioRepository envioRepository;

    @Override
    protected void process(EventContext context) {
        log.info("PASO: Verificando condiciones para guardar en tabla envios para {}", context.getEventType());
        
        boolean shouldSave = false;
        String status = String.valueOf(context.getPayload().getOrDefault("status", ""));

        if ("ORDER_STATUS".equals(context.getEventType())) {
            if ("PAGADO".equalsIgnoreCase(status)) {
                shouldSave = true;
            } else {
                log.info("Orden {} no está PAGADA (status={}), no se guarda en envios", context.getReferenceId(), status);
                context.setStopChain(true);
            }
        } else if ("PAYMENT_RECEIVED".equals(context.getEventType())) {
            boolean isFullyPaid = (Boolean) context.getPayload().getOrDefault("fullyPaid", false);
            if (isFullyPaid) {
                shouldSave = true;
            } else {
                log.info("Orden {} no pagada completamente, no se guarda en envios", context.getReferenceId());
                context.setStopChain(true);
            }
        }

        if (shouldSave) {
            Envio envio = new Envio();
            envio.setOrderId(context.getReferenceId());
            envio.setStatus(status.isEmpty() ? "PROCESANDO" : status);
            envioRepository.save(envio);
            log.info("Guardado en tabla envios: OrderID={}", context.getReferenceId());
        }
    }
}
