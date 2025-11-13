package br.com.microservices.orchestrated.productvalidationservice.core.consumer;

import br.com.microservices.orchestrated.productvalidationservice.core.service.ProductValidationService;
import br.com.microservices.orchestrated.productvalidationservice.core.utils.JsonUtil;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@AllArgsConstructor
public class ProductValidationConsumer {

    private final ProductValidationService productValidationService;
    private final JsonUtil jsonUtil;

    @KafkaListener (
            groupId = "${spring.kafka.consumer.group-id}",
            topics = "${spring.kafka.topic.product-validation-fail}"
    )
    public void consumeFailEvent(String payload) {
        log.info("Recebendo rollback notification event from product-validation-fail topic with values: {}", payload);
        var event = jsonUtil.toEvent(payload);
        //log.info("Evento recebido: {}", event!=null?event.toString():"(nulo)");
        productValidationService.rollbackEvent(event);
    }

    @KafkaListener (
            groupId = "${spring.kafka.consumer.group-id}",
            topics = "${spring.kafka.topic.product-validation-success}"
    )
    public void consumeSuccessEvent(String payload) {
        log.info("Recebendo product-validation-success notification event from product-validation-success topic with values: {}", payload);
        var event = jsonUtil.toEvent(payload);
        //log.info("Evento recebido: {}", event!=null?event.toString():"(nulo)");
        productValidationService.validateExistingProducts(event);
    }

}
