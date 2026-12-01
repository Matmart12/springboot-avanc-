package org.example.philosopher.part3;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ForkPairTest {

    @Test
    void rejectsTwiceTheSameFork() {
        assertThrows(IllegalArgumentException.class, () -> new ForkPair(2, 2));
    }

    @Test
    void neighbourRuleWrapsAroundTheTable() {
        assertEquals(new ForkPair(5, 1), ForkPair.neighbours(5, 5));
    }

    @Test
    void rotatingRuleStartsAsTheClassicRing() {
        for (int id = 1; id <= 5; id++) {
            assertEquals(ForkPair.neighbours(id, 5), ForkPair.rotating(id, 1, 5));
        }
    }

    @Test
    void everyPhilosopherEventuallyRequestsEveryPair() {
        for (int id = 1; id <= 5; id++) {
            Set<Set<Integer>> pairs = new HashSet<>();
            for (long sequence = 1; sequence <= 20; sequence++) {
                ForkPair pair = ForkPair.rotating(id, sequence, 5);
                pairs.add(Set.of(pair.first(), pair.second()));
            }
            assertEquals(10, pairs.size());
        }
    }

    @Test
    void sameSequenceNumberSpreadsTheLoadEvenly() {
        for (long sequence = 1; sequence <= 40; sequence++) {
            Map<Integer, Integer> uses = new HashMap<>();
            for (int id = 1; id <= 5; id++) {
                ForkPair pair = ForkPair.rotating(id, sequence, 5);
                uses.merge(pair.first(), 1, Integer::sum);
                uses.merge(pair.second(), 1, Integer::sum);
            }
            assertEquals(Map.of(1, 2, 2, 2, 3, 2, 4, 2, 5, 2), uses);
        }
    }
}
