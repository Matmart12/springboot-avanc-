package org.example.philosopher.part3.supervisor;

import org.example.philosopher.part3.ForkPair;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Etat partagé des fourchettes, réservées par paire.
 * Cette classe ne verrouille rien : voir {@link LockedForkTable}.
 */
public class ForkTable {

    private final Map<Integer, String> owners = new ConcurrentHashMap<>();
    private final AtomicLong violations = new AtomicLong();
    private final int forkCount;
    private final Runnable betweenCheckAndReserve;

    /**
     * @param betweenCheckAndReserve exécuté entre la vérification et la réservation. Sert à élargir
     *                               la fenêtre de course (démonstration et tests).
     */
    public ForkTable(int forkCount, Runnable betweenCheckAndReserve) {
        if (forkCount < 2) {
            throw new IllegalArgumentException("The supervisor must manage at least two forks");
        }
        this.forkCount = forkCount;
        this.betweenCheckAndReserve = betweenCheckAndReserve;
    }

    /** Réserve les deux fourchettes ou aucune. Idempotent pour le même philosophe. */
    public boolean acquire(ForkPair pair, String philosopher) {
        requireKnown(pair);
        if (!freeFor(pair.first(), philosopher) || !freeFor(pair.second(), philosopher)) {
            return false;
        }
        betweenCheckAndReserve.run();
        reserve(pair.first(), philosopher);
        reserve(pair.second(), philosopher);
        return true;
    }

    /** Libère uniquement les fourchettes possédées par ce philosophe. Peut être répété sans effet. */
    public void release(ForkPair pair, String philosopher) {
        requireKnown(pair);
        owners.remove(pair.first(), philosopher);
        owners.remove(pair.second(), philosopher);
    }

    public Map<Integer, String> owners() {
        return new TreeMap<>(owners);
    }

    /** Nombre de fois où une fourchette a été attribuée alors qu'un autre la possédait. */
    public long violations() {
        return violations.get();
    }

    private boolean freeFor(int fork, String philosopher) {
        String owner = owners.get(fork);
        return owner == null || owner.equals(philosopher);
    }

    private void reserve(int fork, String philosopher) {
        String previous = owners.put(fork, philosopher);
        if (previous != null && !previous.equals(philosopher)) {
            violations.incrementAndGet();
        }
    }

    private void requireKnown(ForkPair pair) {
        if (pair.higher() > forkCount) {
            throw new IllegalArgumentException("Unknown fork: " + pair.higher());
        }
    }
}
