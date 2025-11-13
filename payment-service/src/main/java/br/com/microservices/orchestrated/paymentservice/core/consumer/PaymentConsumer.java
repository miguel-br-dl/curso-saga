package br.com.microservices.orchestrated.paymentservice.core.consumer;

import br.com.microservices.orchestrated.paymentservice.core.service.PaymentService;
import br.com.microservices.orchestrated.paymentservice.core.utils.JsonUtil;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@AllArgsConstructor
public class PaymentConsumer {

    private final JsonUtil jsonUtil;
    private final PaymentService paymentService;

    @KafkaListener (
            groupId = "${spring.kafka.consumer.group-id}",
            topics = "${spring.kafka.topic.payment-fail}"
    )
    public void consumeFailEvent(String payload) {
        log.info("Recebendo rollback notification event from payment-fail topic with values: {}", payload);
        var event = jsonUtil.toEvent(payload);
        //log.info("Evento recebido: {}", event!=null?event.toString():"(nulo)");
        paymentService.realizeRefund(event);
    }

    @KafkaListener (
            groupId = "${spring.kafka.consumer.group-id}",
            topics = "${spring.kafka.topic.payment-success}"
    )
    public void consumeSuccessEvent(String payload) {
        log.info("Recebendo payment-success notification event from payment-success topic with values: {}", payload);
        var event = jsonUtil.toEvent(payload);
        //log.info("Evento recebido: {}", event!=null?event.toString():"(nulo)");
        paymentService.realizePayment(event);
    }

}
