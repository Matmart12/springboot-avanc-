package org.example.philosopher.part3.locking;

import org.example.philosopher.part3.ForkPair;

/** Moyen d'obtenir l'usage exclusif de deux fourchettes. */
public interface ForkLock extends AutoCloseable {

    /** Bloque jusqu'à obtenir les deux fourchettes. */
    void acquire(ForkPair pair) throws Exception;

    /** Faux si l'exclusivité ne peut plus être garantie pendant le repas. */
    default boolean stillHeld() {
        return true;
    }

    void release(ForkPair pair) throws Exception;

    /** Règle d'attribution des fourchettes utilisée avec ce verrou. */
    ForkPair pairFor(int philosopher, long sequence, int count);

    @Override
    default void close() {
    }
}
