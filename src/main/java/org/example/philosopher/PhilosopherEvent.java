package org.example.philosopher;

import java.time.Instant;

public record PhilosopherEvent(
        String philosopher,
        String state,
        long logicalClock,
        int cycle,
        Instant timestamp,
        String action,
        Integer fork
) {
    public PhilosopherEvent(
            String philosopher,
            String state,
            long logicalClock,
            int cycle,
            Instant timestamp
    ) {
        this(philosopher, state, logicalClock, cycle, timestamp, null, null);
    }
}
