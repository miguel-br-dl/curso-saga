package br.com.microservices.orchestrated.orchestratorservice.core.producer;

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@AllArgsConstructor
public class SagaOrchestratorProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void sendEvent(String payload, String topic) {
        try {
            log.info("Enviando dados para o topico {} com valores {}", topic, payload);
            kafkaTemplate.send(topic, payload);
        }catch(Exception ex) {
            log.error("Erro enviando dado para o topico {} com valores {}", topic, payload, ex);
        }
    }
}
