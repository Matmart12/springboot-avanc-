package org.example.philosopher;

import java.time.Instant;

public record PhilosopherEvent(
        String philosopher,
        String state,
        long logicalClock,
        int cycle,
        Instant timestamp
) {
}
