package org.example.controller;

import org.example.service.StatistiquesConsumer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.YearMonth;
import java.util.Map;

@RestController
@RequestMapping("/statistiques")
@ConditionalOnProperty(name = "app.role", havingValue = "statistiques")
public class StatistiquesController {

    private final StatistiquesConsumer consumer;

    public StatistiquesController(StatistiquesConsumer consumer) {
        this.consumer = consumer;
    }

    @GetMapping
    public Snapshot getStatistiques() {
        return new Snapshot(
                consumer.getCommandesParProduit(),
                consumer.getChiffreAffairesParMois());
    }

    public record Snapshot(
            Map<String, Long> commandesParProduit,
            Map<YearMonth, BigDecimal> chiffreAffairesParMois) {
    }
}
