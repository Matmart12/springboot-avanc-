package org.example.controller;

import org.example.model.Client;
import org.springframework.web.bind.annotation.*;
@RestController
@RequestMapping("/clients")
public class ClientControler {
    @GetMapping("/{id}")
    public Client getClient(@PathVariable Long id){
        return new Client(id, "Alice");
    }

}
