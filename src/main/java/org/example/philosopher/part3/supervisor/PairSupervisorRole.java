package org.example.philosopher.part3.supervisor;

import org.example.philosopher.part3.ForkPair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;

/** Superviseur des parties 3.1 (sans verrou) et 3.2 (avec verrou). */
@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "pair-supervisor")
public class PairSupervisorRole {

    private static final Logger logger = LoggerFactory.getLogger(PairSupervisorRole.class);

    private final ForkTable table;
    private final boolean locking;

    public PairSupervisorRole(
            @Value("${app.supervisor.forks:5}") int forkCount,
            @Value("${app.supervisor.locking:true}") boolean locking,
            @Value("${app.supervisor.race-window-ms:0}") long raceWindowMillis
    ) {
        Runnable raceWindow = () -> pause(raceWindowMillis);
        this.locking = locking;
        this.table = locking
                ? new LockedForkTable(forkCount, raceWindow)
                : new ForkTable(forkCount, raceWindow);
        logger.info("Pair supervisor started: locking={}, raceWindowMs={}", locking, raceWindowMillis);
    }

    @PostMapping("/supervisor/pairs/acquire")
    public PairResult acquire(@RequestBody PairRequest request) {
        ForkPair pair = validate(request);
        try {
            return new PairResult(table.acquire(pair, request.philosopher()));
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, exception.getMessage());
        }
    }

    @PostMapping("/supervisor/pairs/release")
    public PairResult release(@RequestBody PairRequest request) {
        ForkPair pair = validate(request);
        try {
            table.release(pair, request.philosopher());
            return new PairResult(true);
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, exception.getMessage());
        }
    }

    @GetMapping("/supervisor/pairs")
    public SupervisorStatus status() {
        return new SupervisorStatus(locking, table.violations(), table.owners());
    }

    private ForkPair validate(PairRequest request) {
        if (request == null || request.philosopher() == null || request.philosopher().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "A philosopher name is required");
        }
        try {
            return new ForkPair(request.first(), request.second());
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, exception.getMessage());
        }
    }

    private static void pause(long millis) {
        if (millis <= 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    public record PairRequest(String philosopher, int first, int second) {
    }

    public record PairResult(boolean successful) {
    }

    public record SupervisorStatus(boolean locking, long violations, Map<Integer, String> owners) {
    }
}
