package com.university.microservices.productos_service.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.university.microservices.productos_service.model.Producto;
import com.university.microservices.productos_service.repository.ProductoRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

@Service
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);
    private final ProductoRepository productoRepository;
    private final ObjectMapper mapper = new ObjectMapper();

    public InventoryConsumer(ProductoRepository productoRepository) {
        this.productoRepository = productoRepository;
    }

    @KafkaListener(topics = "inventory_update_events", groupId = "productos-group")
    public void consumeInventoryUpdate(String payload) {
        log.info("Received inventory update event: {}", payload);
        try {
            Map<String, Object> data = mapper.readValue(payload, new TypeReference<Map<String, Object>>() {});
            List<String> productosIds = (List<String>) data.get("productosIds");
            String action = (String) data.get("action");

            if (productosIds != null) {
                for (String id : productosIds) {
                    productoRepository.findById(id).ifPresent(producto -> {
                        int currentStock = producto.getQuantity() != null ? producto.getQuantity() : 0;
                        if ("RESERVE".equals(action)) {
                            producto.setQuantity(currentStock - 1);
                        } else if ("RESTORE".equals(action)) {
                            producto.setQuantity(currentStock + 1);
                        }
                        productoRepository.save(producto);
                        log.info("Updated stock for product {}: new quantity {}", id, producto.getQuantity());
                    });
                }
            }
        } catch (Exception e) {
            log.error("Error processing inventory update: {}", e.getMessage());
        }
    }
}
