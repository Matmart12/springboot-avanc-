package org.example.controller;

import io.github.resilience4j.retry.annotation.Retry;
import org.example.dto.CommandeRequest;
import org.example.event.CommandeEvent;
import org.example.model.Client;
import org.example.service.CommandeProducer;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.http.ResponseEntity;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;
import org.springframework.context.annotation.*;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/commandes")
@ConditionalOnProperty(name = "app.role", havingValue = "commandes")
public class CommandeController {
    private final RestTemplate restTemplate;
    private final CommandeProducer producer;
    private final RestTemplateBuilder restTemplateBuilder;

    public CommandeController(CommandeProducer producer, RestTemplateBuilder restTemplateBuilder, RestTemplate restTemplate) {
        this.producer = producer;
        this.restTemplateBuilder = restTemplateBuilder;
        this.restTemplate=restTemplate;
    }

    @PostMapping
    public CompletableFuture<ResponseEntity<CommandeEvent>> create(@Valid @RequestBody CommandeRequest request) {
        CommandeEvent event = new CommandeEvent(
                UUID.randomUUID().toString(),
                request.clientId(),
                request.produit(),
                request.montant(),
                Instant.now());

        return producer.publish(event)
                .thenApply(ignored -> ResponseEntity.accepted().body(event));
    }
    @Retry(name="clientService")
    @CircuitBreaker(
            name="clientService",
            fallbackMethod = "clientFallback"
    )
    @GetMapping("/{id}")
    public String getCommande(@PathVariable Long id){
        Client client= restTemplate.getForObject("http://clients:8081/clients/1", Client.class);
        return "Commande " +id + " pour le/la client(e) " + client.nom() + "\n";
    }

    public String clientFallback(Long id, Throwable exception){
        return "Service Client indisponible. " + "Commande "+ id + " traite en mode  d grad.\n";
    }
}