package org.example.philosopher.part3.supervisor;

import org.example.philosopher.part3.ForkPair;

import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Partie 3.2 : « vérifier puis réserver » devient une section critique protégée par un verrou.
 * Le verrou équitable sert les threads dans leur ordre d'arrivée.
 */
public class LockedForkTable extends ForkTable {

    private final ReentrantLock lock = new ReentrantLock(true);

    public LockedForkTable(int forkCount, Runnable betweenCheckAndReserve) {
        super(forkCount, betweenCheckAndReserve);
    }

    @Override
    public boolean acquire(ForkPair pair, String philosopher) {
        lock.lock();
        try {
            return super.acquire(pair, philosopher);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void release(ForkPair pair, String philosopher) {
        lock.lock();
        try {
            super.release(pair, philosopher);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Map<Integer, String> owners() {
        lock.lock();
        try {
            return super.owners();
        } finally {
            lock.unlock();
        }
    }
}
