package org.example.philosopher;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "supervisor")
public class SupervisorRole {

    private final Map<Integer, String> forkOwners;

    public SupervisorRole(@Value("${app.supervisor.forks:5}") int forkCount) {
        if (forkCount < 2) {
            throw new IllegalArgumentException("The supervisor must manage at least two forks");
        }
        forkOwners = new LinkedHashMap<>();
        for (int fork = 1; fork <= forkCount; fork++) {
            forkOwners.put(fork, null);
        }
    }

    @GetMapping("/supervisor/forks")
    public synchronized List<ForkAvailability> forks() {
        return forkOwners.entrySet().stream()
                .map(entry -> availability(entry.getKey(), entry.getValue()))
                .toList();
    }

    @GetMapping("/supervisor/forks/{forkId}/availability")
    public synchronized ForkAvailability availability(@PathVariable int forkId) {
        return availability(forkId, ownerOf(forkId));
    }

    @PostMapping("/supervisor/forks/{forkId}/acquire")
    public synchronized ForkResult acquire(
            @PathVariable int forkId,
            @RequestBody ForkRequest request
    ) {
        requirePhilosopher(request);
        String owner = ownerOf(forkId);
        if (owner == null || owner.equals(request.philosopher())) {
            forkOwners.put(forkId, request.philosopher());
            return new ForkResult(forkId, true, request.philosopher());
        }
        return new ForkResult(forkId, false, owner);
    }

    @PostMapping("/supervisor/forks/{forkId}/release")
    public synchronized ForkResult release(
            @PathVariable int forkId,
            @RequestBody ForkRequest request
    ) {
        requirePhilosopher(request);
        String owner = ownerOf(forkId);
        if (request.philosopher().equals(owner)) {
            forkOwners.put(forkId, null);
            return new ForkResult(forkId, true, null);
        }
        return new ForkResult(forkId, false, owner);
    }

    private ForkAvailability availability(int forkId, String owner) {
        return new ForkAvailability(forkId, owner == null, owner);
    }

    private String ownerOf(int forkId) {
        String owner = forkOwners.get(forkId);
        if (owner == null && !forkOwners.containsKey(forkId)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown fork: " + forkId);
        }
        return owner;
    }

    private void requirePhilosopher(ForkRequest request) {
        if (request == null || request.philosopher() == null || request.philosopher().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "A philosopher name is required");
        }
    }

    public record ForkRequest(String philosopher) {
    }

    public record ForkAvailability(int fork, boolean available, String owner) {
    }

    public record ForkResult(int fork, boolean successful, String owner) {
    }
}
