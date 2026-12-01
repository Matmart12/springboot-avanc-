package org.example.philosopher.part3;

import org.example.philosopher.PhilosopherEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Envoie les événements au moniteur depuis un thread dédié : un moniteur lent ou absent
 * ne retarde jamais un repas. L'horodatage est pris par l'appelant, au moment du fait.
 */
public class MonitorPublisher implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(MonitorPublisher.class);
    /** Environ 3 minutes : le moniteur met à peu près 1 minute à devenir accessible. */
    private static final int ATTEMPTS = 360;

    private final DiscoveryClient discoveryClient;
    private final RestClient restClient;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "monitor-publisher");
        thread.setDaemon(true);
        return thread;
    });

    public MonitorPublisher(DiscoveryClient discoveryClient, RestClient restClient) {
        this.discoveryClient = discoveryClient;
        this.restClient = restClient;
    }

    public void publish(PhilosopherEvent event) {
        logger.info("{} clock={} state={} action={} fork={}", event.philosopher(),
                event.logicalClock(), event.state(), event.action(), event.fork());
        executor.execute(() -> deliver(event));
    }

    /**
     * Attend que le moniteur réponde, pour que le dîner soit visible dès son début.
     * L'attente est bornée : sans moniteur, le dîner commence quand même.
     */
    public void awaitMonitor(Duration maximum) throws InterruptedException {
        long start = System.nanoTime();
        while (System.nanoTime() - start < maximum.toNanos()) {
            try {
                var instances = discoveryClient.getInstances("philosopher-monitor");
                if (!instances.isEmpty()) {
                    restClient.get()
                            .uri(instances.get(0).getUri() + "/monitor/events")
                            .retrieve()
                            .toBodilessEntity();
                    logger.info("Monitor reachable after {} s",
                            Duration.ofNanos(System.nanoTime() - start).toSeconds());
                    return;
                }
            } catch (RuntimeException exception) {
                logger.debug("Monitor not reachable yet: {}", exception.getMessage());
            }
            Thread.sleep(500);
        }
        logger.warn("Monitor still unreachable after {} s, starting anyway", maximum.toSeconds());
    }

    private void deliver(PhilosopherEvent event) {
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            try {
                var instances = discoveryClient.getInstances("philosopher-monitor");
                if (!instances.isEmpty()) {
                    restClient.post()
                            .uri(instances.get(0).getUri() + "/monitor/events")
                            .body(event)
                            .retrieve()
                            .toBodilessEntity();
                    return;
                }
            } catch (RuntimeException exception) {
                logger.debug("Monitor not reachable: {}", exception.getMessage());
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        logger.warn("Event dropped after {} attempts: {}", ATTEMPTS, event);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
