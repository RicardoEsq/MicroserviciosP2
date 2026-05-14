package com.university.microservices.broker.chain.step;

import com.university.microservices.broker.chain.EventContext;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class EventEmailStep extends AbstractEventStep {

    private final JavaMailSender mailSender;

    @Override
    protected void process(EventContext context) {
        String eventName = "Event";
        if ("ORDER_STATUS".equals(context.getEventType())) {
            eventName = "Estatus de Orden Actualizado";
        } else if ("PAYMENT_RECEIVED".equals(context.getEventType())) {
            eventName = "Pago Recibido";
        }

        log.info("EMAIL: Notificación de {} para la referencia: {}. Detalles: {}", 
                 eventName, context.getReferenceId(), context.getPayload());

        try {
            SimpleMailMessage message = new SimpleMailMessage();
            message.setFrom("noreply@university.com");
            message.setTo("customer@university.com");
            message.setSubject("Notificación de " + eventName);
            message.setText("Hola,\n\nSe ha procesado un evento de tipo: " + eventName + 
                            "\nReferencia: " + context.getReferenceId() + 
                            "\nDetalles: " + context.getPayload().toString() + 
                            "\n\nGracias.");
            
            mailSender.send(message);
            log.info("EMAIL: Correo enviado exitosamente a Mailhog");
        } catch (Exception e) {
            log.error("EMAIL: Error enviando correo", e);
        }
    }
}
