package br.com.microservices.orchestrated.inventoryservice.core.consumer;

import br.com.microservices.orchestrated.inventoryservice.core.utils.JsonUtil;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@AllArgsConstructor
public class InventoryConsumer {

    private final JsonUtil jsonUtil;

    @KafkaListener (
            groupId = "${spring.kafka.consumer.group-id}",
            topics = "${spring.kafka.topic.inventory-fail}"
    )
    public void consumeFailEvent(String payload) {
        log.info("Recebendo rollback notification event from inventory-fail topic with values: {}", payload);
        var event = jsonUtil.toEvent(payload);
        log.info("Evento recebido: {}", event!=null?event.toString():"(nulo)");
    }

    @KafkaListener (
            groupId = "${spring.kafka.consumer.group-id}",
            topics = "${spring.kafka.topic.inventory-success}"
    )
    public void consumeSuccessEvent(String payload) {
        log.info("Recebendo inventory-success notification event from inventory-success topic with values: {}", payload);
        var event = jsonUtil.toEvent(payload);
        log.info("Evento recebido: {}", event!=null?event.toString():"(nulo)");
    }

}
