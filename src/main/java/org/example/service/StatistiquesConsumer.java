package org.example.service;

import org.example.event.CommandeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.ZoneOffset;
import java.time.YearMonth;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

@Service
@ConditionalOnProperty(name = "app.role", havingValue = "statistiques")
public class StatistiquesConsumer {

    private static final Logger log = LoggerFactory.getLogger(StatistiquesConsumer.class);
    private final Map<String, Long> commandesParProduit = new ConcurrentHashMap<>();
    private final Map<YearMonth, BigDecimal> chiffreAffairesParMois = new ConcurrentHashMap<>();

    @KafkaListener(
            topics = "${app.kafka.topic:commandes-creees}",
            groupId = "${spring.kafka.consumer.group-id:statistiques-group}")
    public void onCommande(CommandeEvent commande) {
        YearMonth mois = YearMonth.from(commande.dateCreation().atZone(ZoneOffset.UTC));
        long totalProduit = commandesParProduit.merge(commande.produit(), 1L, Long::sum);
        BigDecimal chiffreAffaires = chiffreAffairesParMois.merge(
                mois, commande.montant(), BigDecimal::add);
        log.info("Statistiques mises à jour: produit={}, totalProduit={}, mois={}, chiffreAffaires={}",
                commande.produit(), totalProduit, mois, chiffreAffaires);
    }

    public Map<String, Long> getCommandesParProduit() {
        return new TreeMap<>(commandesParProduit);
    }

    public Map<YearMonth, BigDecimal> getChiffreAffairesParMois() {
        return new TreeMap<>(chiffreAffairesParMois);
    }
}
