/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hugegraph.store.client.grpc;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import org.apache.hugegraph.store.HgKvEntry;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.HgKvOrderedIterator;
import org.apache.hugegraph.store.HgPageSize;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.client.util.PropertyUtil;

import io.grpc.Status;
import lombok.extern.slf4j.Slf4j;

/**
 * Batch query result merging, blocking queue working mode
 * Splitting of request tasks, creating multiple request queues
 */
@Slf4j
public class KvBatchScannerMerger implements KvCloseableIterator<HgKvIterator<HgKvEntry>>,
                                             HgPageSize {

    static int maxWaitCount = PropertyUtil.getInt("net.kv.scanner.wait.timeout", 60);
    protected final BlockingQueue<Supplier<HgKvIterator<HgKvEntry>>> queue =
            new LinkedBlockingQueue<>();
    private final KvBatchScanner.TaskSplitter taskSplitter;
    private final List<KvBatchScanner> scanners = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile boolean closed;
    private Supplier<HgKvIterator<HgKvEntry>> current = null;

    public KvBatchScannerMerger(KvBatchScanner.TaskSplitter splitter) {
        this.taskSplitter = splitter;
        splitter.setNotifier(this);
    }

    public void startTask() {
        taskSplitter.splitTask();
    }

    public void dataArrived(KvBatchScanner scanner, Supplier<HgKvIterator<HgKvEntry>> supplier)
            throws InterruptedException {
        queue.put(supplier);
    }

    void recordFailure(Throwable cause) {
        if (!this.closed && this.failure.compareAndSet(null, cause)) {
            // Wake the consumer and cancel siblings outside gRPC callback and sender locks.
            this.queue.offer(KvBatchScanner.NO_DATA);
            ForkJoinPool.commonPool().execute(this::close);
        }
    }

    boolean hasFailed() {
        return this.failure.get() != null;
    }

    final void checkFailure() {
        Throwable cause = this.failure.get();
        if (cause != null) {
            this.close();
            throw HgStoreClientException.of("Batch scan stream failed", cause);
        }
    }

    private void failWait() {
        this.recordFailure(Status.DEADLINE_EXCEEDED.withDescription("Timed out waiting for a batch scan stream")
                                                    .asRuntimeException());
        this.checkFailure();
    }

    @Override
    public boolean hasNext() {
        int waitTime = 0;
        while (current == null) {
            this.checkFailure();
            try {
                // Queue has data, and there are active queryers, tasks not yet allocated.
                if (!queue.isEmpty() || this.hasPendingWork()) {
                    current = queue.poll(1,
                                         TimeUnit.SECONDS);  // Regularly check if the client has
                    // been closed.
                } else {
                    break;
                }
                if (current == null) {
                    // Timeout retry
                    sendTimeout();
                    if (++waitTime > maxWaitCount && this.hasPendingWork()) {
                        // The last receipt can resume delivery on a remote executor.
                        current = queue.poll(1, TimeUnit.SECONDS);
                        if (current == null && queue.isEmpty() && this.hasPendingWork()) {
                            this.failWait();
                            break; // The iterator may have been explicitly closed.
                        }
                    }
                }
            } catch (InterruptedException e) {
                log.error("hasNext interrupted {}", e);
                throw new RuntimeException(e.getMessage(), e);
            }
        }
        this.checkFailure();
        return current != null && current != KvBatchScanner.NO_DATA;
    }

    private boolean hasPendingWork() {
        return !this.scanners.isEmpty() || !this.taskSplitter.isFinished();
    }

    @Override
    public HgKvIterator<HgKvEntry> next() {
        this.checkFailure();
        HgKvIterator<HgKvEntry> iterator = null;
        if (current != null) {
            iterator = current.get();
        }
        current = null;
        return iterator;
    }

    @Override
    public synchronized void close() {
        if (!this.closed) {
            this.closed = true;
            taskSplitter.close();
            scanners.forEach(c -> c.close());
        }
    }

    private void sendTimeout() {
        scanners.forEach(v -> {
            v.sendResponse();
        });
    }

    @Override
    public long getPageSize() {
        return 0;
    }

    public void registerScanner(KvBatchScanner closeable) {
        this.scanners.add(closeable);
    }

    /**
     * Return value < 0 indicates the task is finished.
     *
     * @param closeable
     * @return
     */
    public int unregisterScanner(KvBatchScanner closeable) {
        this.scanners.remove(closeable);
        try {
            taskSplitter.splitTask();
        } catch (Exception e) {
            log.error("exception ", e);
        }
        return taskSplitter.isFinished() && this.scanners.size() == 0 ?
               -1 : this.scanners.size();
    }

    public int getScannerCount() {
        return this.scanners.size();
    }

    /**
     * Assemble multiple ordered iterators of a Scanner into one iterator
     */
    class ScannerDataQueue {

        private final BlockingQueue<Supplier<HgKvIterator<HgKvEntry>>> queue =
                new LinkedBlockingQueue<>();
        private boolean ended;
        private HgKvOrderedIterator<HgKvEntry> iterator = null;
        private int currentSN = 0;
        private HgKvEntry entry;

        public int sn() {
            return currentSN;
        }

        public void add(Supplier<HgKvIterator<HgKvEntry>> supplier) {
            queue.add(supplier);
        }

        /**
         * Whether the iterator is valid, if there is no data, wait for the data to arrive.
         *
         * @return
         */
        public boolean hasNext() {
            int waitTime = 0;
            while (entry == null && !this.ended) {
                checkFailure();
                try {
                    Supplier<HgKvIterator<HgKvEntry>> current;
                    current = queue.poll(1,
                                         TimeUnit.SECONDS);  // Regularly check if the client has
                    // been closed.
                    if (current == null) {
                        if (++waitTime > maxWaitCount && queue.isEmpty()) {
                            failWait();
                            break;
                        }
                    } else if (current == KvBatchScanner.NO_DATA) {
                        this.ended = true;
                        break;
                    } else {
                        waitTime = 0;
                        iterator = (HgKvOrderedIterator<HgKvEntry>) current.get();
                        if (iterator != null && iterator.hasNext()) {
                            moveNext();
                        } else {
                            iterator = null;
                        }
                    }
                } catch (InterruptedException e) {
                    log.error("hasNext interrupted {}", e);
                    throw new RuntimeException(e.getMessage(), e);
                }
            }
            return entry != null;
        }

        public HgKvEntry next() {
            HgKvEntry current = entry;
            moveNext();
            return current;
        }

        private void moveNext() {
            if (iterator.hasNext()) {
                entry = iterator.next();
                currentSN = (int) iterator.getSequence();
            } else {
                entry = null;
                iterator = null;
            }
        }
    }

    /**
     * Merge sort for multiple Scanner return results
     */
    static class SortedScannerMerger extends KvBatchScannerMerger {

        // Each stream corresponds to a receive queue
        private final Map<KvBatchScanner, ScannerDataQueue> scannerQueues =
                new ConcurrentHashMap<>();

        public SortedScannerMerger(KvBatchScanner.TaskSplitter splitter) {
            super(splitter);
            queue.add(() -> {
                // Perform merge sort on the store's return result
                return new HgKvIterator<HgKvEntry>() {
                    private ScannerDataQueue iterator;
                    private int currentSN = 0;
                    private HgKvEntry entry;

                    @Override
                    public byte[] key() {
                        return entry.key();
                    }

                    @Override
                    public byte[] value() {
                        return entry.value();
                    }

                    @Override
                    public void close() {

                    }

                    @Override
                    public byte[] position() {
                        return new byte[0];
                    }

                    @Override
                    public void seek(byte[] position) {
                        throw new RuntimeException("not implemented");
                    }

                    @Override
                    public boolean hasNext() {
                        if (iterator == null || !iterator.hasNext() || currentSN != iterator.sn()) {
                            iterator = selectIterator();
                        }

                        checkFailure();
                        if (iterator != null) {
                            currentSN = iterator.sn();
                        }
                        return iterator != null;
                    }

                    @Override
                    public HgKvEntry next() {
                        checkFailure();
                        entry = iterator.next();
                        return entry;
                    }
                };
            });
        }

        /**
         * Pick an iterator with the smallest sn from multiple Scanners
         * If Scanner has no data, wait for the data to arrive.
         *
         * @return
         */
        private ScannerDataQueue selectIterator() {
            int sn = Integer.MAX_VALUE;
            ScannerDataQueue current = null;
            while (current == null && !scannerQueues.isEmpty()) {
                Iterator<KvBatchScanner> itr = scannerQueues.keySet().iterator();
                while (itr.hasNext()) {
                    KvBatchScanner key = itr.next();
                    ScannerDataQueue kvItr = scannerQueues.get(key);
                    if (!kvItr.hasNext()) {
                        scannerQueues.remove(key);
                        continue;
                    }
                    if (kvItr.sn() <= sn) {
                        sn = kvItr.sn();
                        current = kvItr;
                    }
                }
            }
            return current;
        }

        @Override
        public void registerScanner(KvBatchScanner scanner) {
            scannerQueues.putIfAbsent(scanner, new ScannerDataQueue());
            super.registerScanner(scanner);
        }

        @Override
        public int unregisterScanner(KvBatchScanner scanner) {
            dataArrived(scanner, KvBatchScanner.NO_DATA);
            return super.unregisterScanner(scanner);
        }

        @Override
        public void dataArrived(KvBatchScanner scanner,
                                Supplier<HgKvIterator<HgKvEntry>> supplier) {
            ScannerDataQueue queue = scannerQueues.get(scanner);
            if (queue != null) {
                queue.add(supplier);
            }
        }
    }
}
