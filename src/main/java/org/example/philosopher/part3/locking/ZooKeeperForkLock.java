package org.example.philosopher.part3.locking;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.framework.state.ConnectionState;
import org.example.philosopher.part3.ForkPair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Partie 3.4 : un verrou distribué ZooKeeper (recette Curator) par fourchette.
 * <p>
 * Interblocage évité par ordre total : la fourchette de plus petit numéro est toujours prise
 * en premier. La file d'attente de chaque verrou est servie dans l'ordre d'arrivée.
 * Les noeuds étant éphémères, les verrous d'un philosophe mort sont libérés à la fin de sa session.
 * <p>
 * Comme le verrou Curator est lié à un thread, acquire et release doivent venir du même thread.
 */
public class ZooKeeperForkLock implements ForkLock {

    private static final Logger logger = LoggerFactory.getLogger(ZooKeeperForkLock.class);
    private static final String ROOT = "/philosophes/forks/F";

    private final CuratorFramework client;
    private volatile boolean connectionTrusted = true;
    private InterProcessMutex lower;
    private InterProcessMutex higher;

    /** @param client client Curator déjà démarré ; il est fermé avec ce verrou. */
    public ZooKeeperForkLock(CuratorFramework client) {
        this.client = client;
        client.getConnectionStateListenable().addListener((ignored, state) -> {
            if (state == ConnectionState.SUSPENDED || state == ConnectionState.LOST) {
                connectionTrusted = false;
                logger.warn("ZooKeeper connection {}: current locks can no longer be trusted", state);
            }
        });
    }

    @Override
    public void acquire(ForkPair pair) throws Exception {
        client.blockUntilConnected();
        InterProcessMutex first = new InterProcessMutex(client, ROOT + pair.lower());
        InterProcessMutex second = new InterProcessMutex(client, ROOT + pair.higher());
        connectionTrusted = true;
        first.acquire();
        try {
            second.acquire();
        } catch (Exception exception) {
            first.release();
            throw exception;
        }
        lower = first;
        higher = second;
    }

    @Override
    public boolean stillHeld() {
        return connectionTrusted;
    }

    @Override
    public void release(ForkPair pair) throws Exception {
        try {
            release(higher);
        } finally {
            release(lower);
            higher = null;
            lower = null;
        }
    }

    private void release(InterProcessMutex mutex) throws Exception {
        if (mutex != null && mutex.isAcquiredInThisProcess()) {
            mutex.release();
        }
    }

    @Override
    public ForkPair pairFor(int philosopher, long sequence, int count) {
        return ForkPair.rotating(philosopher, sequence, count);
    }

    @Override
    public void close() {
        client.close();
    }
}
