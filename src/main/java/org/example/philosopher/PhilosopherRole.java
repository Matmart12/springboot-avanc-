package org.example.philosopher;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.example.philosopher.part3.HttpClients;
import org.example.philosopher.part3.MonitorPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

@Component
@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "philosopher")
public class PhilosopherRole {

    private static final Logger logger = LoggerFactory.getLogger(PhilosopherRole.class);

    @Value("${app.philosopher.name:P1}")
    private String name;

    @Value("${app.philosopher.id:1}")
    private int philosopherId;

    @Value("${app.philosopher.count:5}")
    private int philosopherCount;

    @Value("${app.philosopher.cycles:3}")
    private int cycles;

    /** false : partie 1 (philosophes gâtés, aucune ressource partagée). */
    @Value("${app.philosopher.supervised:true}")
    private boolean supervised;

    private final DiscoveryClient discoveryClient;
    private final RestClient restClient;
    private final RestClient probeClient;
    private volatile String state = "THINKING";
    private volatile long logicalClock;
    private volatile int currentCycle;
    private volatile boolean running = true;
    private Thread philosopherThread;

    public PhilosopherRole(DiscoveryClient discoveryClient, RestClient.Builder restClientBuilder) {
        this.discoveryClient = discoveryClient;
        this.restClient = restClientBuilder.build();
        this.probeClient = HttpClients.withTimeout(restClientBuilder.clone(), Duration.ofSeconds(2));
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
        awaitMonitor();

        for (int cycle = 1; cycle <= cycles && running; cycle++) {
            currentCycle = cycle;

            setState("THINKING");
            sleepRandom(500, 1000);

            setState("HUNGRY");
            sleepRandom(100, 500);
            int firstFork = philosopherId;
            int secondFork = philosopherId % philosopherCount + 1;
            if (supervised && !acquireForks(firstFork, secondFork)) {
                break;
            }

            try {
                setState("EATING");
                sleepRandom(100, 500);
            } finally {
                if (supervised) {
                    releaseFork(secondFork);
                    releaseFork(firstFork);
                }
            }

            setState("THINKING");
        }

        if (running) {
            state = "DONE";
            emit("DONE");
        }
    }

    /** Le moniteur met environ 1 minute à répondre : attendre pour ne perdre aucun événement. */
    private void awaitMonitor() {
        try (MonitorPublisher probe = new MonitorPublisher(discoveryClient, probeClient)) {
            probe.awaitMonitor(Duration.ofMinutes(3));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    private boolean acquireForks(int... forkIds) {
        Set<Integer> missingForks = new LinkedHashSet<>();
        Set<Integer> acquiredForks = new LinkedHashSet<>();
        for (int forkId : forkIds) {
            missingForks.add(forkId);
        }

        while (running && !missingForks.isEmpty()) {
            Iterator<Integer> iterator = missingForks.iterator();
            while (iterator.hasNext() && running) {
                int forkId = iterator.next();
                if (tryAcquireFork(forkId)) {
                    acquiredForks.add(forkId);
                    iterator.remove();
                }
            }

            if (!missingForks.isEmpty() && running) {
                sleep(1000);
            }
        }

        if (!missingForks.isEmpty()) {
            for (int forkId : acquiredForks) {
                releaseFork(forkId);
            }
            return false;
        }
        return true;
    }

    private boolean tryAcquireFork(int forkId) {
        try {
            ServiceInstance supervisor = findSupervisor();
            if (supervisor == null) {
                emitAction("SUPERVISOR_UNAVAILABLE", forkId);
                return false;
            }

            String baseUrl = supervisor.getUri().toString() + "/supervisor/forks/" + forkId;
            emitAction("REQUEST_FORK", forkId);
            SupervisorRole.ForkAvailability availability = restClient.get()
                    .uri(baseUrl + "/availability")
                    .retrieve()
                    .body(SupervisorRole.ForkAvailability.class);
            if (availability != null && availability.available()) {
                SupervisorRole.ForkResult result = restClient.post()
                        .uri(baseUrl + "/acquire")
                        .body(new SupervisorRole.ForkRequest(name))
                        .retrieve()
                        .body(SupervisorRole.ForkResult.class);
                if (result != null && result.successful()) {
                    emitAction("FORK_ACQUIRED", forkId);
                    return true;
                }
                emitAction("FORK_ACQUISITION_FAILED", forkId);
            } else {
                emitAction("FORK_UNAVAILABLE", forkId);
            }
        } catch (RestClientException exception) {
            emitAction("SUPERVISOR_REQUEST_FAILED", forkId);
            logger.warn("Philosopher {} could not contact the supervisor for fork {}: {}",
                    name, forkId, exception.getMessage());
        }
        return false;
    }

    private void releaseFork(int forkId) {
        try {
            ServiceInstance supervisor = findSupervisor();
            if (supervisor == null) {
                emitAction("SUPERVISOR_UNAVAILABLE", forkId);
                logger.warn("Cannot release fork {} for philosopher {}: supervisor is unavailable", forkId, name);
                return;
            }
            emitAction("RELEASE_FORK", forkId);
            SupervisorRole.ForkResult result = restClient.post()
                    .uri(supervisor.getUri().toString() + "/supervisor/forks/" + forkId + "/release")
                    .body(new SupervisorRole.ForkRequest(name))
                    .retrieve()
                    .body(SupervisorRole.ForkResult.class);
            if (result != null && result.successful()) {
                emitAction("FORK_RELEASED", forkId);
            } else {
                emitAction("FORK_RELEASE_FAILED", forkId);
                logger.warn("Supervisor did not release fork {} for philosopher {}", forkId, name);
            }
        } catch (RestClientException exception) {
            emitAction("FORK_RELEASE_FAILED", forkId);
            logger.warn("Could not release fork {} for philosopher {}: {}",
                    forkId, name, exception.getMessage());
        }
    }

    private ServiceInstance findSupervisor() {
        var instances = discoveryClient.getInstances("supervisor-service");
        return instances.isEmpty() ? null : instances.get(0);
    }

    private void setState(String newState) {
        state = newState;
        emit(newState);
    }

    private void emit(String eventState) {
        emit(eventState, null, null);
    }

    private void emitAction(String action, int forkId) {
        emit(state, action, forkId);
    }

    private void emit(String eventState, String action, Integer forkId) {
        logicalClock++;
        PhilosopherEvent event = new PhilosopherEvent(
                name,
                eventState,
                logicalClock,
                currentCycle,
                Instant.now(),
                action,
                forkId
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
