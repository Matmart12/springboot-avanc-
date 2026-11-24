package org.example.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

import java.math.BigDecimal;

public record CommandeRequest(
        @NotNull @Positive
        @JsonProperty("client_id") Long clientId,
        @NotBlank
        String produit,
        @NotNull @PositiveOrZero
        BigDecimal montant) {
}
