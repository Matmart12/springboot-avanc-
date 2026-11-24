package org.example.controller;

import org.example.service.ClientCommandeConsumer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/clients")
@ConditionalOnProperty(name = "app.role", havingValue = "clients")
public class ClientCommandesController {

    private final ClientCommandeConsumer consumer;

    public ClientCommandesController(ClientCommandeConsumer consumer) {
        this.consumer = consumer;
    }

    @GetMapping("/commandes")
    public Map<Long, Long> getCommandesParClient() {
        return consumer.getCommandesParClient();
    }
}
