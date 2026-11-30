package org.example.philosopher.part3.token;

import jakarta.annotation.PreDestroy;
import org.example.philosopher.PhilosopherEvent;
import org.example.philosopher.part3.ForkPair;
import org.example.philosopher.part3.HttpClients;
import org.example.philosopher.part3.MonitorPublisher;
import org.example.philosopher.part3.token.Messages.Announce;
import org.example.philosopher.part3.token.Messages.Announcement;
import org.example.philosopher.part3.token.Messages.Outbound;
import org.example.philosopher.part3.token.Messages.TokenTransfer;
import org.example.philosopher.part3.token.Messages.Transfer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Partie 3.3 : un microservice philosophe du protocole à jetons. Cette classe ne contient que
 * le transport HTTP et le cycle de vie ; les décisions sont prises par {@link TokenNode}.
 */
@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "token-philosopher")
public class TokenPhilosopherRole {

    private static final Logger logger = LoggerFactory.getLogger(TokenPhilosopherRole.class);

    private final DiscoveryClient discoveryClient;
    private final RestClient restClient;
    private final MonitorPublisher monitor;
    private final TokenNode node;
    private final String name;
    private final int id;
    private final int count;
    private final int cycles;
    private final long retransmitMillis;
    private final String peerPrefix;

    /** Une file par destinataire : un pair lent ne retarde pas les autres. */
    private final Map<Integer, ThreadPoolExecutor> senders = new HashMap<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private volatile int currentCycle;
    private volatile int meals;
    private volatile boolean finished;
    private volatile boolean running = true;
    private Thread thread;

    public TokenPhilosopherRole(
            DiscoveryClient discoveryClient,
            RestClient.Builder builder,
            @Value("${app.philosopher.name:P1}") String name,
            @Value("${app.philosopher.id:1}") int id,
            @Value("${app.philosopher.count:5}") int count,
            @Value("${app.philosopher.cycles:10}") int cycles,
            @Value("${app.token.retransmit-ms:500}") long retransmitMillis,
            @Value("${app.token.peer-prefix:token-philosopher-}") String peerPrefix
    ) {
        this.discoveryClient = discoveryClient;
        this.restClient = HttpClients.withTimeout(builder, Duration.ofSeconds(1));
        this.monitor = new MonitorPublisher(discoveryClient, restClient);
        this.name = name;
        this.id = id;
        this.count = count;
        this.cycles = cycles;
        this.retransmitMillis = retransmitMillis;
        this.peerPrefix = peerPrefix;
        this.node = new TokenNode(id, count, (state, action, fork, clock) -> monitor.publish(
                new PhilosopherEvent(name, state.name(), clock, currentCycle, Instant.now(), action, fork)));
        for (int peer = 1; peer <= count; peer++) {
            if (peer != id) {
                // File bornée : un message abandonné sera réémis par le minuteur.
                senders.put(peer, new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(100), new ThreadPoolExecutor.DiscardOldestPolicy()));
            }
        }
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        timer.scheduleWithFixedDelay(() -> dispatch(node.retransmit()),
                retransmitMillis, retransmitMillis, TimeUnit.MILLISECONDS);
        thread = new Thread(this::live, "philosopher-" + name);
        thread.setDaemon(true);
        thread.start();
    }

    @PreDestroy
    public void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
        }
        timer.shutdownNow();
        senders.values().forEach(ThreadPoolExecutor::shutdownNow);
        monitor.close();
    }

    @PostMapping("/token/requests")
    public void receiveRequest(@RequestBody Announcement announcement) {
        dispatch(node.onAnnouncement(announcement));
    }

    @PostMapping("/token/tokens")
    public void receiveToken(@RequestBody TokenTransfer token) {
        dispatch(node.onToken(token));
    }

    @GetMapping("/philosopher/status")
    public Status status() {
        return new Status(name, finished, cycles, meals, node.snapshot());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public String rejectInvalidMessage(IllegalArgumentException exception) {
        return exception.getMessage();
    }

    private void live() {
        try {
            awaitPeers();
            monitor.awaitMonitor(Duration.ofMinutes(3));
            // cycles = 0 : boucle infinie.
            for (int cycle = 1; running && (cycles == 0 || cycle <= cycles); cycle++) {
                currentCycle = cycle;
                sleepRandom(300, 900);
                dispatch(node.request(ForkPair.rotating(id, cycle, count)));
                while (node.state() != TokenNode.State.EATING) {
                    Thread.sleep(20);
                }
                sleepRandom(200, 600);
                meals++;
                dispatch(node.finishEating());
            }
            // Le service reste actif : il continue à transmettre les jetons qu'il détient.
            finished = true;
            logger.info("{} finished its {} meals", name, meals);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Attend que tous les pairs soient enregistrés dans Eureka. */
    private void awaitPeers() throws InterruptedException {
        for (int peer = 1; peer <= count; peer++) {
            while (peer != id && find(peer) == null) {
                Thread.sleep(500);
            }
        }
        logger.info("{} sees all {} peers", name, count - 1);
    }

    private ServiceInstance find(int peer) {
        var instances = discoveryClient.getInstances(peerPrefix + peer);
        return instances.isEmpty() ? null : instances.get(0);
    }

    private void dispatch(List<Outbound> messages) {
        for (Outbound message : messages) {
            ThreadPoolExecutor sender = senders.get(message.to());
            if (!sender.isShutdown()) {
                sender.execute(() -> deliver(message));
            }
        }
    }

    private void deliver(Outbound message) {
        try {
            ServiceInstance peer = find(message.to());
            if (peer == null) {
                return;
            }
            if (message instanceof Announce announce) {
                post(peer, "/token/requests", announce.announcement());
            } else if (message instanceof Transfer transfer) {
                post(peer, "/token/tokens", transfer.token());
                node.onTokenAcknowledged(transfer.token().fork(), transfer.token().version());
            }
        } catch (RuntimeException exception) {
            // Perte ou délai : le minuteur réémettra.
            logger.debug("{} could not reach P{}: {}", name, message.to(), exception.getMessage());
        }
    }

    private void post(ServiceInstance peer, String path, Object body) {
        restClient.post().uri(peer.getUri() + path).body(body).retrieve().toBodilessEntity();
    }

    private void sleepRandom(int minimum, int maximum) throws InterruptedException {
        Thread.sleep(ThreadLocalRandom.current().nextInt(minimum, maximum + 1));
    }

    public record Status(
            String name, boolean finished, int plannedCycles, int meals, TokenNode.Snapshot protocol) {
    }
}
