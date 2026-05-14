package com.university.microservices.ordenes_service.controller;

import com.university.microservices.ordenes_service.model.Orden;
import com.university.microservices.ordenes_service.repository.OrdenRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/ordenes")
public class OrdenController {

    private static final Logger log = LoggerFactory.getLogger(OrdenController.class);

    @Autowired
    private OrdenRepository ordenRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.order-status-changed}")
    private String orderStatusTopic;

    @Value("${app.kafka.topics.inventory-update}")
    private String inventoryUpdateTopic;

    @PostMapping
    public ResponseEntity<?> createOrden(@RequestBody Orden orden) {
        try {
            if (orden.getProductosIds() == null || orden.getProductosIds().isEmpty()) {
                throw new RuntimeException("La orden debe contener productos.");
            }
            orden.setStatus("CREATED");
            Orden saved = ordenRepository.save(orden);
            
            // Emitir evento de actualización de inventario
            try {
                Map<String, Object> inventoryEvent = new HashMap<>();
                inventoryEvent.put("orderId", saved.getId());
                inventoryEvent.put("productosIds", saved.getProductosIds());
                inventoryEvent.put("action", "RESERVE");
                kafkaTemplate.send(inventoryUpdateTopic, saved.getId(), new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(inventoryEvent));
            } catch (Exception e) {
                log.error("Error sending inventory update event", e);
            }
            
            return new ResponseEntity<>(saved, HttpStatus.CREATED);
        } catch (Exception e) {
            Map<String, Object> payload = new HashMap<>();
            payload.put("data", orden);
            payload.put("action", "CREATE_ORDER");
            payload.put("error", e.getMessage());
            try {
                kafkaTemplate.send("order_retry_jobs", orden.getId() != null ? orden.getId() : "NEW", new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(payload));
            } catch (Exception jsonEx) {}
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body("Error, enviado a reintento: " + e.getMessage());
        }
    }

    @GetMapping("/{id}")
    public ResponseEntity<Orden> getOrdenById(@PathVariable String id) {
        return ordenRepository.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/usuario/{usuarioId}")
    public ResponseEntity<List<Orden>> getOrdenesByUsuario(@PathVariable String usuarioId) {
        return ResponseEntity.ok(ordenRepository.findByUsuarioId(usuarioId));
    }

    @PutMapping("/{id}")
    public ResponseEntity<?> updateOrden(@PathVariable String id, @RequestBody Orden ordenDetails) {
        try {
            return ordenRepository.findById(id).map(orden -> {
                List<String> oldProducts = orden.getProductosIds();
                orden.setProductosIds(ordenDetails.getProductosIds());
                orden.setTotal(ordenDetails.getTotal());
                Orden saved = ordenRepository.save(orden);

                if (oldProducts != null && !oldProducts.equals(ordenDetails.getProductosIds())) {
                    try {
                        Map<String, Object> inventoryEvent = new HashMap<>();
                        inventoryEvent.put("orderId", id);
                        inventoryEvent.put("productosIds", saved.getProductosIds());
                        inventoryEvent.put("action", "RESERVE");
                        kafkaTemplate.send(inventoryUpdateTopic, id, new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(inventoryEvent));
                    } catch (Exception e) {
                        log.error("Error sending inventory update event on PUT", e);
                    }
                }

                return ResponseEntity.ok(saved);
            }).orElse(ResponseEntity.notFound().build());
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body("Error actualizando orden: " + e.getMessage());
        }
    }

    @PutMapping("/{id}/status")
    public ResponseEntity<?> updateOrdenStatus(@PathVariable String id, @RequestParam String status) {
        try {
            return ordenRepository.findById(id).map(orden -> {
                orden.setStatus(status);
                Orden saved = ordenRepository.save(orden);
                
                // Emitir evento de cambio de estatus
                try {
                    Map<String, Object> statusEvent = new HashMap<>();
                    statusEvent.put("orderId", id);
                    statusEvent.put("status", status);
                    kafkaTemplate.send(orderStatusTopic, id, new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(statusEvent));
                } catch (Exception e) {
                    log.error("Error sending order status change event", e);
                }
                
                return ResponseEntity.ok(saved);
            }).orElse(ResponseEntity.notFound().build());
        } catch (Exception e) {
            Map<String, Object> payload = new HashMap<>();
            payload.put("id", id);
            payload.put("status", status);
            payload.put("action", "UPDATE_ORDER_STATUS");
            payload.put("error", e.getMessage());
            try {
                kafkaTemplate.send("order_retry_jobs", id, new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(payload));
            } catch (Exception jsonEx) {}
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body("Error, enviado a reintento: " + e.getMessage());
        }
    }
}
