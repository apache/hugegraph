/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.unit.concurrent;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import org.junit.Test;

import org.apache.hugegraph.concurrent.RowLock;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import com.google.common.collect.ImmutableSet;

public class RowLockTest extends BaseUnitTest {

    private static final int THREADS_NUM = 8;

    @Test
    public void testRowLock() {
        RowLock<Integer> lock = new RowLock<>();
        // Regular lock and unlock
        lock.lock(1);
        lock.unlock(1);

        // Lock one lock multiple times
        lock.lock(1);
        lock.lock(1);
        lock.unlock(1);
        lock.unlock(1);

        // Unlock one lock multiple times
        lock.lock(1);
        lock.unlock(1);
        lock.unlock(1);

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            lock.lock(null);
        }, e -> {
            Assert.assertContains("Lock key can't be null", e.getMessage());
        });

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            lock.unlock(null);
        }, e -> {
            Assert.assertContains("Unlock key can't be null", e.getMessage());
        });
    }

    @Test
    public void testQueuedOwnerAndNewcomerShareLock() throws Exception {
        RowLock<Integer> lock = new RowLock<>();
        int key = 1;
        AtomicInteger active = new AtomicInteger();
        CountDownLatch queuedAcquired = new CountDownLatch(1);
        CountDownLatch leave = new CountDownLatch(1);

        FutureTask<Boolean> queued = new FutureTask<>(() -> {
            lock.lock(key);
            boolean interrupted = Thread.interrupted();
            active.incrementAndGet();
            queuedAcquired.countDown();
            try {
                leave.await();
                return interrupted;
            } finally {
                active.decrementAndGet();
                lock.unlock(key);
            }
        });
        FutureTask<Void> newcomer = new FutureTask<>(() -> {
            lock.lock(key);
            active.incrementAndGet();
            try {
                leave.await();
                return null;
            } finally {
                active.decrementAndGet();
                lock.unlock(key);
            }
        });
        Thread queuedThread = daemonThread(queued, "queued-row-lock");
        Thread newcomerThread = daemonThread(newcomer, "new-row-lock");

        try {
            lock.lock(key);
            try {
                lock.lock(key);
                lock.unlock(key);
                queuedThread.start();
                awaitParked(queuedThread);
                Assert.assertEquals(1L, queuedAcquired.getCount());
                queuedThread.interrupt();
            } finally {
                lock.unlock(key);
            }

            Assert.assertTrue(queuedAcquired.await(10, TimeUnit.SECONDS));
            // The original owner may call unlock again without releasing the queued owner.
            lock.unlock(key);
            newcomerThread.start();
            // The newcomer can park only on the row lock or, if it entered, on leave.
            awaitParked(newcomerThread);
            Assert.assertEquals("Only one thread can own a row lock", 1, active.get());
        } finally {
            leave.countDown();
        }

        Assert.assertTrue(queued.get(10, TimeUnit.SECONDS));
        newcomer.get(10, TimeUnit.SECONDS);
        Assert.assertTrue(lockEntries(lock).isEmpty());
    }

    @Test
    public void testInterruptEndsTheWait() throws Exception {
        RowLock<Integer> lock = new RowLock<>();
        FutureTask<Void> waiter = new FutureTask<>(() -> {
            Assert.assertThrows(InterruptedException.class, () -> lock.tryLock(1, 1));
            // Nothing is held, so this must not free the lock of the other thread
            lock.unlock(1);
            return null;
        });
        Thread thread = daemonThread(waiter, "interrupted-row-lock");
        Assert.assertTrue(lock.tryLock(1, 1));
        try {
            thread.start();
            awaitParked(thread);
            thread.interrupt();
            waiter.get(10, TimeUnit.SECONDS);
            Assert.assertEquals(Set.of(1), lockEntries(lock).keySet());
        } finally {
            lock.unlock(1);
        }
        Assert.assertTrue(lockEntries(lock).isEmpty());
    }

    @Test
    public void testMaxWaiters() throws Exception {
        RowLock<Integer> lock = new RowLock<>();
        FutureTask<Boolean> waiter = new FutureTask<>(() -> {
            boolean locked = lock.tryLock(1, 1);
            lock.unlock(1);
            return locked;
        });
        FutureTask<Boolean> refused = new FutureTask<>(() -> {
            boolean locked = lock.tryLock(1, 1);
            // Nothing is held, so this must not free the lock of the other thread
            lock.unlock(1);
            return locked;
        });
        Thread thread = daemonThread(waiter, "waiting-row-lock");
        Assert.assertTrue(lock.tryLock(1, 1));
        try {
            thread.start();
            awaitParked(thread);
            daemonThread(refused, "refused-row-lock").start();
            Assert.assertFalse(refused.get(10, TimeUnit.SECONDS));
            Assert.assertFalse(waiter.isDone());
        } finally {
            lock.unlock(1);
        }
        Assert.assertTrue(waiter.get(10, TimeUnit.SECONDS));
        Assert.assertTrue(lockEntries(lock).isEmpty());
    }

    @Test
    public void testIdleKeysAreRemoved() throws ReflectiveOperationException {
        RowLock<Integer> lock = new RowLock<>();
        lock.lock(0);
        try {
            for (int key = 1; key <= 128; key++) {
                lock.lock(key);
                lock.unlock(key);
            }
            Assert.assertEquals(Set.of(0), lockEntries(lock).keySet());
        } finally {
            lock.unlock(0);
        }
        Assert.assertTrue(lockEntries(lock).isEmpty());
    }

    @Test
    public void testRowLockMultiRows() {
        RowLock<Integer> lock = new RowLock<>();
        lock.lockAll(ImmutableSet.of(1, 2, 3));
        lock.unlockAll(ImmutableSet.of(1, 2, 3));

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            lock.lockAll(null);
        }, e -> {
            Assert.assertContains("Lock keys can't be null", e.getMessage());
        });

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            lock.unlockAll(null);
        }, e -> {
            Assert.assertContains("Unlock keys can't be null", e.getMessage());
        });

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            lock.lockAll(ImmutableSet.of());
        }, e -> {
            Assert.assertContains("Lock keys can't be null or empty",
                                  e.getMessage());
        });

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            lock.unlockAll(ImmutableSet.of());
        }, e -> {
            Assert.assertContains("Unlock keys can't be null or empty",
                                  e.getMessage());
        });
    }

    @Test
    public void testRowLockWithMultiThreads() {
        RowLock<Integer> lock = new RowLock<>();
        Set<String> names = new HashSet<>(THREADS_NUM);
        List<Integer> keys = new ArrayList<>(5);
        Random random = new Random();
        for (int i = 0; i < 5; i++) {
            keys.add(random.nextInt(THREADS_NUM));
        }

        Assert.assertEquals(0, names.size());

        runWithThreads(THREADS_NUM, () -> {
            lock.lockAll(new HashSet<>(keys));
            names.add(Thread.currentThread().getName());
            lock.unlockAll(new HashSet<>(keys));
        });

        Assert.assertEquals(THREADS_NUM, names.size());
    }

    @Test
    public void testRowLockWithMultiThreadsLockOneKey() {
        RowLock<Integer> lock = new RowLock<>();
        Set<String> names = new HashSet<>(THREADS_NUM);

        Assert.assertEquals(0, names.size());

        Integer key = 1;
        runWithThreads(THREADS_NUM, () -> {
            lock.lock(key);
            names.add(Thread.currentThread().getName());
            lock.unlock(key);
        });

        Assert.assertEquals(THREADS_NUM, names.size());
    }

    @Test
    public void testRowLockWithMultiThreadsWithRandomKey() {
        RowLock<Integer> lock = new RowLock<>();
        Set<String> names = new HashSet<>(THREADS_NUM);

        Assert.assertEquals(0, names.size());

        runWithThreads(THREADS_NUM, () -> {
            List<Integer> keys = new ArrayList<>(5);
            Random random = new Random();
            for (int i = 0; i < 5; i++) {
                keys.add(random.nextInt(THREADS_NUM));
            }
            lock.lockAll(new HashSet<>(keys));
            names.add(Thread.currentThread().getName());
            lock.unlockAll(new HashSet<>(keys));
        });

        Assert.assertEquals(THREADS_NUM, names.size());
    }

    private static Thread daemonThread(Runnable task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }

    private static void awaitParked(Thread thread) {
        long started = System.nanoTime();
        while (thread.isAlive() && thread.getState() != Thread.State.WAITING &&
               System.nanoTime() - started < TimeUnit.SECONDS.toNanos(10)) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        Assert.assertEquals(Thread.State.WAITING, thread.getState());
    }

    private static Map<?, ?> lockEntries(RowLock<?> lock) throws ReflectiveOperationException {
        Field locks = RowLock.class.getDeclaredField("locks");
        locks.setAccessible(true);
        return (Map<?, ?>) locks.get(lock);
    }
}
