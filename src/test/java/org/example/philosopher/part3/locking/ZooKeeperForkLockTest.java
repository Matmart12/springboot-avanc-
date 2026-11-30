package org.example.philosopher.part3.locking;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.example.philosopher.part3.ForkPair;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Utilise un vrai serveur ZooKeeper embarqué. */
class ZooKeeperForkLockTest {

    private static TestingServer server;

    @BeforeAll
    static void startZooKeeper() throws Exception {
        server = new TestingServer();
    }

    @AfterAll
    static void stopZooKeeper() throws Exception {
        server.close();
    }

    private static ZooKeeperForkLock newLock() {
        CuratorFramework client = CuratorFrameworkFactory.newClient(
                server.getConnectString(), new RetryOneTime(100));
        client.start();
        return new ZooKeeperForkLock(client);
    }

    @Test
    void concurrentPhilosophersNeverShareAForkAndAllFinish() throws Exception {
        AtomicIntegerArray users = new AtomicIntegerArray(6);
        AtomicInteger overlaps = new AtomicInteger();
        AtomicInteger meals = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            List<Future<?>> tasks = new ArrayList<>();
            for (int id = 1; id <= 5; id++) {
                int philosopher = id;
                tasks.add(pool.submit(() -> {
                    try (ZooKeeperForkLock lock = newLock()) {
                        for (int sequence = 1; sequence <= 20; sequence++) {
                            ForkPair pair = lock.pairFor(philosopher, sequence, 5);
                            lock.acquire(pair);
                            for (int fork : new int[]{pair.first(), pair.second()}) {
                                if (users.incrementAndGet(fork) != 1) {
                                    overlaps.incrementAndGet();
                                }
                            }
                            Thread.sleep(2);
                            users.decrementAndGet(pair.first());
                            users.decrementAndGet(pair.second());
                            lock.release(pair);
                            meals.incrementAndGet();
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> task : tasks) {
                task.get(90, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(0, overlaps.get());
        assertEquals(100, meals.get());
    }

    /** Panne : la session d'un détenteur se ferme sans libération, les noeuds éphémères tombent. */
    @Test
    void forksOfADeadPhilosopherBecomeAvailable() throws Exception {
        ExecutorService dead = Executors.newSingleThreadExecutor();
        ExecutorService survivor = Executors.newSingleThreadExecutor();
        ZooKeeperForkLock first = newLock();
        try (ZooKeeperForkLock second = newLock()) {
            ForkPair pair = new ForkPair(1, 2);
            dead.submit(() -> {
                first.acquire(pair);
                return null;
            }).get(10, TimeUnit.SECONDS);

            CountDownLatch acquired = new CountDownLatch(1);
            Future<?> waiting = survivor.submit(() -> {
                second.acquire(pair);
                acquired.countDown();
                second.release(pair);
                return null;
            });
            assertFalse(acquired.await(500, TimeUnit.MILLISECONDS), "forks are still held");

            first.close();

            assertTrue(acquired.await(10, TimeUnit.SECONDS));
            waiting.get(10, TimeUnit.SECONDS);
        } finally {
            dead.shutdownNow();
            survivor.shutdownNow();
        }
    }
}
