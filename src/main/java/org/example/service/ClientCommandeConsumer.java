package org.example.service;

import org.example.event.CommandeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

@Service
@ConditionalOnProperty(name = "app.role", havingValue = "clients")
public class ClientCommandeConsumer {

    private static final Logger log = LoggerFactory.getLogger(ClientCommandeConsumer.class);
    private final Map<Long, Long> commandesParClient = new ConcurrentHashMap<>();

    @KafkaListener(
            topics = "${app.kafka.topic:commandes-creees}",
            groupId = "${spring.kafka.consumer.group-id:clients-group}")
    public void onCommande(CommandeEvent commande) {
        long total = commandesParClient.merge(commande.clientId(), 1L, Long::sum);
        log.info("Commande reçue: client={}, produit={}, montant={}, totalCommandesClient={}",
                commande.clientId(), commande.produit(), commande.montant(), total);
    }

    public Map<Long, Long> getCommandesParClient() {
        return new TreeMap<>(commandesParClient);
    }
}
