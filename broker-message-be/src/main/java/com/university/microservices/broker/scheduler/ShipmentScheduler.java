package com.university.microservices.broker.scheduler;

import com.university.microservices.broker.model.Envio;
import com.university.microservices.broker.repository.EnvioRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class ShipmentScheduler {

    private final EnvioRepository envioRepository;

    @Scheduled(fixedDelay = 10000)
    public void processShipments() {
        log.info("Checking pending shipments...");
        List<Envio> pendingEnvios = envioRepository.findByStatusNot("ENVIADO");

        for (Envio envio : pendingEnvios) {
            log.info("EMAIL: Confirmación de envío para la orden: {}", envio.getOrderId());
            envio.setStatus("ENVIADO");
            envioRepository.save(envio);
            log.info("Orden {} marcada como ENVIADA", envio.getOrderId());
        }
    }
}
