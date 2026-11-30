package org.example.philosopher.part3.locking;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.example.philosopher.PhilosopherEvent;
import org.example.philosopher.part3.ForkPair;
import org.example.philosopher.part3.HttpClients;
import org.example.philosopher.part3.MonitorPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

/** Cycle d'un philosophe qui s'appuie sur un {@link ForkLock} (superviseur ou ZooKeeper). */
@RestController
@ConditionalOnExpression("'${app.role:}' == 'pair-philosopher' or '${app.role:}' == 'zk-philosopher'")
public class LockingPhilosopherRole {

    private static final Logger logger = LoggerFactory.getLogger(LockingPhilosopherRole.class);

    private final ForkLock forkLock;
    private final MonitorPublisher monitor;
    private final String name;
    private final int id;
    private final int count;
    private final int cycles;

    private volatile String state = "THINKING";
    private volatile long logicalClock;
    private volatile int currentCycle;
    private volatile int meals;
    private volatile boolean running = true;
    private Thread thread;

    public LockingPhilosopherRole(
            ForkLock forkLock,
            DiscoveryClient discoveryClient,
            RestClient.Builder builder,
            @Value("${app.philosopher.name:P1}") String name,
            @Value("${app.philosopher.id:1}") int id,
            @Value("${app.philosopher.count:5}") int count,
            @Value("${app.philosopher.cycles:10}") int cycles
    ) {
        this.forkLock = forkLock;
        this.monitor = new MonitorPublisher(
                discoveryClient, HttpClients.withTimeout(builder, Duration.ofSeconds(2)));
        this.name = name;
        this.id = id;
        this.count = count;
        this.cycles = cycles;
    }

    @PostConstruct
    public void start() {
        thread = new Thread(this::live, "philosopher-" + name);
        thread.setDaemon(true);
        thread.start();
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        running = false;
        if (thread != null) {
            thread.interrupt();
            thread.join(3000);
        }
        forkLock.close();
        monitor.close();
    }

    @GetMapping("/philosopher/status")
    public Status status() {
        return new Status(name, state, logicalClock, currentCycle, cycles, meals);
    }

    private void live() {
        try {
            monitor.awaitMonitor(Duration.ofMinutes(3));
            // cycles = 0 : boucle infinie.
            for (int cycle = 1; running && (cycles == 0 || cycle <= cycles); cycle++) {
                currentCycle = cycle;
                setState("THINKING");
                sleepRandom(300, 900);
                dine(forkLock.pairFor(id, cycle, count));
            }
            setState("DONE");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception exception) {
            logger.error("{} stopped on an unexpected error", name, exception);
            setState("FAILED");
        }
    }

    private void dine(ForkPair pair) throws Exception {
        setState("HUNGRY");
        forkLock.acquire(pair);
        try {
            setState("EATING");
            emit("FORK_ACQUIRED", pair.first());
            emit("FORK_ACQUIRED", pair.second());
            long end = System.nanoTime()
                    + Duration.ofMillis(ThreadLocalRandom.current().nextInt(200, 601)).toNanos();
            while (System.nanoTime() < end && forkLock.stillHeld()) {
                Thread.sleep(20);
            }
            if (forkLock.stillHeld()) {
                meals++;
            } else {
                emit("MEAL_ABORTED", null);
            }
        } finally {
            // Les événements sont horodatés avant que les fourchettes redeviennent disponibles.
            emit("FORK_RELEASED", pair.first());
            emit("FORK_RELEASED", pair.second());
            state = "THINKING";
            forkLock.release(pair);
        }
    }

    private void sleepRandom(int minimum, int maximum) throws InterruptedException {
        Thread.sleep(ThreadLocalRandom.current().nextInt(minimum, maximum + 1));
    }

    private void setState(String newState) {
        state = newState;
        emit(null, null);
    }

    private synchronized void emit(String action, Integer fork) {
        logicalClock++;
        monitor.publish(new PhilosopherEvent(
                name, state, logicalClock, currentCycle, Instant.now(), action, fork));
    }

    public record Status(
            String name, String state, long logicalClock, int currentCycle, int plannedCycles, int meals) {
    }
}
