package org.example.service;

import org.example.event.CommandeEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class StatistiquesConsumerTest {

    @Test
    void aggregatesOrdersByProductAndUtcMonth() {
        StatistiquesConsumer consumer = new StatistiquesConsumer();
        Instant date = Instant.parse("2026-10-12T10:00:00Z");

        consumer.onCommande(new CommandeEvent("1", 2L, "PC", new BigDecimal("1200"), date));
        consumer.onCommande(new CommandeEvent("2", 3L, "PC", new BigDecimal("800"), date));
        consumer.onCommande(new CommandeEvent("3", 2L, "Clavier", new BigDecimal("80"), date));

        YearMonth month = YearMonth.from(date.atZone(ZoneOffset.UTC));
        assertEquals(Map.of("PC", 2L, "Clavier", 1L), consumer.getCommandesParProduit());
        assertEquals(Map.of(month, new BigDecimal("2080")), consumer.getChiffreAffairesParMois());
    }
}
