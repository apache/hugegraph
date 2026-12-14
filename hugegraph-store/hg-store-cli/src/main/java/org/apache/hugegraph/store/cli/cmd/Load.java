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

package org.apache.hugegraph.store.cli.cmd;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.pd.cli.cmd.Command;
import org.apache.hugegraph.store.HgOwnerKey;
import org.apache.hugegraph.store.HgStoreClient;
import org.apache.hugegraph.store.HgStoreSession;
import org.apache.hugegraph.store.cli.util.HgCliUtil;
import org.apache.hugegraph.store.constant.HugeServerTables;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class Load extends Command {

    private static final int BATCH_SIZE = 100_000;
    private static final long PROGRESS_INTERVAL = 10_000_000;
    private final HgStoreClient storeClient;

    public Load(String pd) {
        super(pd);
        this.storeClient = HgStoreClient.create(this.config);
    }

    @Override
    public void action(String[] params) throws InterruptedException {
        if (params == null || params.length != 3 ||
            params[0].isBlank() || params[1].isBlank() || params[2].isBlank()) {
            throw new IllegalArgumentException("Usage: load <graph> <file1[,file2...]> <table>");
        }
        String table = params[2];
        if (!HugeServerTables.TABLES_MAP.containsKey(table)) {
            throw new IllegalArgumentException("Unknown Store table: " + table);
        }
        String[] filenames = params[1].split(",", -1);
        List<Path> files = new ArrayList<>(filenames.length);
        for (String filename : filenames) {
            if (filename.isEmpty()) {
                throw new IllegalArgumentException("Empty filename in the load file list");
            }
            files.add(Path.of(filename));
        }
        new ImportRun(params[0], table).run(files);
    }

    private final class ImportRun {

        private final String graph;
        private final String table;
        private final int workerCount = Runtime.getRuntime().availableProcessors() * 2;
        private final ExecutorService writers = Executors.newFixedThreadPool(this.workerCount);
        // Bound both pending and running writes while the file readers are producing batches.
        private final Semaphore writeSlots = new Semaphore(this.workerCount);
        private final CountDownLatch readingDone = new CountDownLatch(1);
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final AtomicLong acknowledged = new AtomicLong();
        private final AtomicLong skipped = new AtomicLong();
        private final long started = System.nanoTime();

        private ImportRun(String graph, String table) {
            this.graph = graph;
            this.table = table;
        }

        private void run(List<Path> files) throws InterruptedException {
            AtomicInteger remaining = new AtomicInteger(files.size());
            // Opening a named pipe can block before Java has an interruptible channel.
            ExecutorService readers = Executors.newFixedThreadPool(files.size(), task -> {
                Thread thread = new Thread(task, "store-load-reader");
                thread.setDaemon(true);
                return thread;
            });
            try {
                log.info("Starting load of {} input file(s)", files.size());
                for (Path file : files) {
                    readers.execute(() -> {
                        try {
                            this.read(file);
                        } finally {
                            if (remaining.decrementAndGet() == 0) {
                                this.readingDone.countDown();
                            }
                        }
                    });
                }
                readers.shutdown();
                this.readingDone.await();
                if (this.failure.get() != null) {
                    readers.shutdownNow();
                }
                writers.shutdown();
                writers.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
            } finally {
                readers.shutdownNow();
                writers.shutdownNow();
            }

            long count = this.acknowledged.get();
            Throwable cause = this.failure.get();
            if (cause != null) {
                throw new IllegalStateException(
                        "Load failed after " + count + " acknowledged entries; " +
                        "writes may already be visible. Skipped malformed lines: " +
                        this.skipped.get(), cause);
            }
            long millis = this.elapsedMillis();
            log.info("Load complete: {} acknowledged entries, {} skipped lines, {} ms, {} entries/s",
                     count, this.skipped.get(), millis, count * 1000 / Math.max(1, millis));
        }

        private void read(Path file) {
            try (BufferedReader reader = Files.newBufferedReader(file)) {
                List<String> batch = new ArrayList<>(BATCH_SIZE);
                while (this.failure.get() == null) {
                    String line = reader.readLine();
                    if (line == null) {
                        if (!batch.isEmpty()) {
                            this.submit(batch);
                        }
                        return;
                    }
                    batch.add(line);
                    if (batch.size() == BATCH_SIZE) {
                        this.submit(batch);
                        batch = new ArrayList<>(BATCH_SIZE);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                this.fail(e);
            } catch (IOException e) {
                this.fail(new IOException("Failed to read " + file, e));
            } catch (RuntimeException | Error e) {
                this.fail(e);
            }
        }

        private void fail(Throwable cause) {
            if (this.failure.compareAndSet(null, cause)) {
                this.readingDone.countDown();
            }
        }

        private void submit(List<String> batch) throws InterruptedException {
            this.writeSlots.acquire();
            if (this.failure.get() != null) {
                this.writeSlots.release();
                return;
            }
            try {
                this.writers.execute(() -> {
                    try {
                        // A queued batch can still be skipped after another task fails.
                        if (this.failure.get() == null) {
                            this.write(batch);
                        }
                    } catch (RuntimeException | Error e) {
                        this.fail(e);
                    } finally {
                        this.writeSlots.release();
                    }
                });
            } catch (RuntimeException | Error e) {
                this.writeSlots.release();
                throw e;
            }
        }

        private void write(List<String> batch) {
            HgStoreSession session = null;
            int rows = 0;
            try {
                for (String line : batch) {
                    int tab = line.indexOf('\t');
                    if (tab <= 0 || tab == line.length() - 1) {
                        this.skipped.incrementAndGet();
                        continue;
                    }
                    if (session == null) {
                        session = Load.this.storeClient.openSession(this.graph);
                        session.beginTx();
                    }
                    String owner = line.substring(0, tab);
                    HgOwnerKey key = HgCliUtil.toOwnerKey(owner, owner);
                    if (!session.put(this.table, key, HgCliUtil.toBytes(line.substring(tab + 1)))) {
                        throw new IllegalStateException("Store rejected a load entry");
                    }
                    rows++;
                }
                if (session != null) {
                    session.commit();
                }
            } catch (RuntimeException | Error e) {
                if (session != null) {
                    try {
                        if (session.isTx()) {
                            session.rollback();
                        }
                    } catch (RuntimeException rollback) {
                        if (rollback != e) {
                            e.addSuppressed(rollback);
                        }
                    }
                }
                throw e;
            }
            long count = this.acknowledged.addAndGet(rows);
            if ((count - rows) / PROGRESS_INTERVAL < count / PROGRESS_INTERVAL) {
                log.info("Load progress: {} acknowledged entries, {} ms", count, this.elapsedMillis());
            }
        }

        private long elapsedMillis() {
            return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - this.started);
        }
    }
}
