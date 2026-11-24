package org.example.event;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.time.Instant;

public record CommandeEvent(
        @JsonProperty("commande_id") String commandeId,
        @JsonProperty("client_id") Long clientId,
        String produit,
        BigDecimal montant,
        @JsonProperty("date_creation") Instant dateCreation) {
}
