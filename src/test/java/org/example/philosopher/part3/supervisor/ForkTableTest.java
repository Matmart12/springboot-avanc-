package org.example.philosopher.part3.supervisor;

import org.example.philosopher.part3.ForkPair;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ForkTableTest {

    /** 3.1 : deux threads passent la vérification avant que l'un des deux ait réservé. */
    @Test
    void withoutLockTwoPhilosophersObtainTheSameFork() throws Exception {
        CyclicBarrier bothChecked = new CyclicBarrier(2);
        ForkTable table = new ForkTable(5, () -> await(bothChecked));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> p1 = pool.submit(() -> table.acquire(new ForkPair(1, 2), "P1"));
            Future<Boolean> p2 = pool.submit(() -> table.acquire(new ForkPair(2, 3), "P2"));

            assertTrue(p1.get(5, TimeUnit.SECONDS));
            assertTrue(p2.get(5, TimeUnit.SECONDS), "fork 2 was granted twice");
            assertEquals(1, table.violations());
        } finally {
            pool.shutdownNow();
        }
    }

    /** 3.2 : le même entrelacement est impossible, le second thread attend le verrou. */
    @Test
    void withLockTheSecondPhilosopherCannotEnterTheCriticalSection() throws Exception {
        CyclicBarrier bothChecked = new CyclicBarrier(2);
        AtomicInteger barrierTimeouts = new AtomicInteger();
        ForkTable table = new LockedForkTable(5, () -> {
            try {
                bothChecked.await(300, TimeUnit.MILLISECONDS);
            } catch (TimeoutException | BrokenBarrierException expected) {
                barrierTimeouts.incrementAndGet();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> p1 = pool.submit(() -> table.acquire(new ForkPair(1, 2), "P1"));
            Future<Boolean> p2 = pool.submit(() -> table.acquire(new ForkPair(2, 3), "P2"));

            boolean first = p1.get(5, TimeUnit.SECONDS);
            boolean second = p2.get(5, TimeUnit.SECONDS);
            assertTrue(first ^ second, "exactly one of the two requests succeeds");
            assertEquals(1, barrierTimeouts.get(), "the winner waited alone inside the section");
            assertEquals(0, table.violations());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void withLockManyConcurrentRequestsNeverShareAFork() throws Exception {
        ForkTable table = new LockedForkTable(5, Thread::yield);
        AtomicIntegerArray users = new AtomicIntegerArray(6);
        AtomicInteger overlaps = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            List<Future<?>> tasks = new ArrayList<>();
            for (int id = 1; id <= 5; id++) {
                ForkPair pair = ForkPair.neighbours(id, 5);
                String name = "P" + id;
                tasks.add(pool.submit(() -> {
                    for (int meal = 0; meal < 500; meal++) {
                        while (!table.acquire(pair, name)) {
                            Thread.yield();
                        }
                        for (int fork : new int[]{pair.first(), pair.second()}) {
                            if (users.incrementAndGet(fork) != 1) {
                                overlaps.incrementAndGet();
                            }
                        }
                        users.decrementAndGet(pair.first());
                        users.decrementAndGet(pair.second());
                        table.release(pair, name);
                    }
                }));
            }
            for (Future<?> task : tasks) {
                task.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(0, overlaps.get());
        assertEquals(0, table.violations());
        assertEquals(Map.of(), table.owners());
    }

    @Test
    void refusalReservesNothing() {
        ForkTable table = new LockedForkTable(5, () -> { });
        assertTrue(table.acquire(new ForkPair(2, 3), "P2"));

        assertFalse(table.acquire(new ForkPair(1, 2), "P1"));

        assertEquals(Map.of(2, "P2", 3, "P2"), table.owners());
    }

    @Test
    void repeatingARequestOrAReleaseIsHarmless() {
        ForkTable table = new LockedForkTable(5, () -> { });
        ForkPair pair = new ForkPair(1, 2);
        assertTrue(table.acquire(pair, "P1"));
        assertTrue(table.acquire(pair, "P1"), "a lost reply can be retried");

        table.release(pair, "P2");
        assertEquals(Map.of(1, "P1", 2, "P1"), table.owners(), "only the owner releases");

        table.release(pair, "P1");
        table.release(pair, "P1");
        assertEquals(Map.of(), table.owners());
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(5, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException(exception);
        }
    }
}
