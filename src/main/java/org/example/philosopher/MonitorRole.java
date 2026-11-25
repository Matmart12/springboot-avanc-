package org.example.philosopher;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@ConditionalOnProperty(name = "app.role", havingValue = "philosopher-monitor")
public class MonitorRole {

    private final List<PhilosopherEvent> history = new ArrayList<>();
    private final Map<String, PhilosopherEvent> latest = new LinkedHashMap<>();

    @PostMapping("/monitor/events")
    public synchronized void receiveEvent(@RequestBody PhilosopherEvent event) {
        history.add(event);
        latest.put(event.philosopher(), event);
    }

    @GetMapping("/monitor/dashboard")
    public synchronized MonitorDashboard dashboard() {
        return new MonitorDashboard(
                new ArrayList<>(latest.values()),
                new ArrayList<>(history)
        );
    }

    @GetMapping("/monitor/events")
    public synchronized List<PhilosopherEvent> events() {
        return new ArrayList<>(history);
    }

    public record MonitorDashboard(
            List<PhilosopherEvent> latestByPhilosopher,
            List<PhilosopherEvent> history
    ) {
    }
}
