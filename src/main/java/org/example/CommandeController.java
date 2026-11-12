package org.example;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/commandes")
@ConditionalOnProperty(name = "app.role", havingValue = "commandes")
public class CommandeController {

    private final CommandeProducer producer;

    public CommandeController(CommandeProducer producer) {
        this.producer = producer;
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
}
