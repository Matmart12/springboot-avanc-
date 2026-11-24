package org.example.serviceb.controller;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.util.List;

@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "serviceb")
public class ServiceBRestController {

    private final DiscoveryClient discoveryClient;
    private final RestClient restClient;

    public ServiceBRestController(DiscoveryClient discoveryClient, RestClient.Builder restClientBuilder) {
        this.discoveryClient = discoveryClient;
        this.restClient = restClientBuilder.build();
    }

    @GetMapping("/helloEureka")
    public String helloEureka() {
        List<ServiceInstance> instances = discoveryClient.getInstances("servicea");
        if (instances.isEmpty()) {
            return "servicea n'est pas (encore) enregistré dans Eureka.";
        }
        return restClient.get()
                .uri(instances.get(0).getUri() + "/helloWorld")
                .retrieve()
                .body(String.class);
    }
}
