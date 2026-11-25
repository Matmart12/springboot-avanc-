package org.example.philosopher;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

@Component
@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "philosopher")
public class PhilosopherRole {

    @Value("${app.philosopher.name:P1}")
    private String name;

    @Value("${app.philosopher.cycles:3}")
    private int cycles;

    private final DiscoveryClient discoveryClient;
    private final RestClient restClient;
    private volatile String state = "THINKING";
    private volatile long logicalClock;
    private volatile int currentCycle;
    private volatile boolean running = true;
    private Thread philosopherThread;

    public PhilosopherRole(DiscoveryClient discoveryClient, RestClient.Builder restClientBuilder) {
        this.discoveryClient = discoveryClient;
        this.restClient = restClientBuilder.build();
    }

    @PostConstruct
    public void start() {
        philosopherThread = new Thread(this::live, "philosopher-" + name);
        philosopherThread.setDaemon(true);
        philosopherThread.start();
    }

    @PreDestroy
    public void stop() {
        running = false;
        if (philosopherThread != null) {
            philosopherThread.interrupt();
        }
    }

    @GetMapping("/philosopher/status")
    public PhilosopherStatus status() {
        return new PhilosopherStatus(name, state, logicalClock, currentCycle, cycles);
    }

    private void live() {
        sleep(3000);

        for (int cycle = 1; cycle <= cycles && running; cycle++) {
            currentCycle = cycle;

            setState("THINKING");
            sleepRandom(800, 2200);

            setState("HUNGRY");
            sleepRandom(300, 1000);

            setState("EATING");
            sleepRandom(700, 1800);

            setState("THINKING");
        }

        if (running) {
            state = "DONE";
            emit("DONE");
        }
    }

    private void setState(String newState) {
        state = newState;
        emit(newState);
    }

    private void emit(String eventState) {
        logicalClock++;
        PhilosopherEvent event = new PhilosopherEvent(
                name,
                eventState,
                logicalClock,
                currentCycle,
                Instant.now()
        );

        for (int attempt = 0; attempt < 30 && running; attempt++) {
            var instances = discoveryClient.getInstances("philosopher-monitor");
            if (!instances.isEmpty()) {
                ServiceInstance monitor = instances.get(0);
                try {
                    restClient.post()
                            .uri(monitor.getUri().toString() + "/monitor/events")
                            .body(event)
                            .retrieve()
                            .toBodilessEntity();
                    return;
                } catch (Exception ignored) {
                    // Eureka or the monitor may still be starting.
                }
            }
            sleep(500);
        }
    }

    private void sleepRandom(int minimumMillis, int maximumMillis) {
        sleep(ThreadLocalRandom.current().nextInt(minimumMillis, maximumMillis + 1));
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    public record PhilosopherStatus(
            String name,
            String state,
            long logicalClock,
            int currentCycle,
            int plannedCycles
    ) {
    }
}
