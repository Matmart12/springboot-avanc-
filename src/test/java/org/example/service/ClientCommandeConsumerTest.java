package org.example.service;

import org.example.event.CommandeEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ClientCommandeConsumerTest {

    @Test
    void maintainsOrderTotalsPerClient() {
        ClientCommandeConsumer consumer = new ClientCommandeConsumer();

        consumer.onCommande(new CommandeEvent("1", 2L, "PC", new BigDecimal("1200"), Instant.now()));
        consumer.onCommande(new CommandeEvent("2", 2L, "Clavier", new BigDecimal("80"), Instant.now()));
        consumer.onCommande(new CommandeEvent("3", 3L, "PC", new BigDecimal("1200"), Instant.now()));

        assertEquals(Map.of(2L, 2L, 3L, 1L), consumer.getCommandesParClient());
    }
}
