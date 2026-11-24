package org.example.service;

import org.example.event.CommandeEvent;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@ConditionalOnProperty(name = "app.role", havingValue = "commandes")
public class CommandeProducer {

    private final KafkaTemplate<String, CommandeEvent> kafkaTemplate;
    private final String topic;

    public CommandeProducer(
            KafkaTemplate<String, CommandeEvent> kafkaTemplate,
            org.springframework.core.env.Environment environment) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = environment.getProperty("app.kafka.topic", "commandes-creees");
    }

    public CompletableFuture<SendResult<String, CommandeEvent>> publish(CommandeEvent commande) {
        return kafkaTemplate.send(topic, commande.clientId().toString(), commande);
    }
}
