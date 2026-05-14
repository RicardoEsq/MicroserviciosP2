package com.university.microservices.broker.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.university.microservices.broker.chain.EventContext;
import com.university.microservices.broker.chain.step.EventEmailStep;
import com.university.microservices.broker.chain.step.PasoASaveEnvioStep;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class EventConsumer {

    private final EventEmailStep emailStep;
    private final PasoASaveEnvioStep saveEnvioStep;
    private final ObjectMapper mapper = new ObjectMapper();

    @Value("${app.kafka.topics.order-status-changed}")
    private String orderStatusTopic;

    @Value("${app.kafka.topics.payment-received}")
    private String paymentReceivedTopic;

    @Value("${app.kafka.topics.inventory-update}")
    private String inventoryUpdateTopic;

    @PostConstruct
    public void init() {
        // Flujo Orden: Email -> SaveEnvio (el save verifica status == PAGADO)
        // Flujo Pago: Email -> SaveEnvio (el save verifica fullyPaid == true)
        emailStep.setNext(saveEnvioStep);
    }

    @KafkaListener(topics = "${app.kafka.topics.order-status-changed}", groupId = "broker-message-group")
    public void consumeOrderStatus(String payload) {
        log.info("Received order status event: {}", payload);
        processEvent("ORDER_STATUS", payload, "orderId");
    }

    @KafkaListener(topics = "${app.kafka.topics.payment-received}", groupId = "broker-message-group")
    public void consumePaymentReceived(String payload) {
        log.info("Received payment received event: {}", payload);
        processEvent("PAYMENT_RECEIVED", payload, "orderId");
    }

    @KafkaListener(topics = "${app.kafka.topics.inventory-update}", groupId = "broker-message-group")
    public void consumeInventoryUpdate(String payload) {
        log.info("Received inventory update event: {}", payload);
        processEvent("INVENTORY_UPDATE", payload, "orderId");
    }

    private void processEvent(String type, String payload, String idKey) {
        try {
            Map<String, Object> data = mapper.readValue(payload, new TypeReference<Map<String, Object>>() {});
            String referenceId = String.valueOf(data.getOrDefault(idKey, "UNKNOWN"));
            
            EventContext context = new EventContext(type, referenceId, data);
            emailStep.execute(context);
            
        } catch (Exception e) {
            log.error("Error processing event {}: {}", type, e.getMessage());
        }
    }
}
