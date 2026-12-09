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

package org.apache.hugegraph.unit.rocksdb;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.hugegraph.backend.store.BackendEntry.BackendColumnIterator;
import org.apache.hugegraph.backend.store.rocksdb.OpenedRocksDB;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBMetrics;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBOptions;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBSessions;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBSessions.Session;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBStdSessions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.config.TypedOption;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.Env;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksObject;
import org.rocksdb.SstFileManager;
import org.rocksdb.Status;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

/**
 * Lifecycle and negative-path tests for {@link RocksDBStdSessions}. Every test
 * uses its own temporary directory so it never shares the fixed path used by
 * {@link BaseRocksDBUnitTest}.
 */
public class RocksDBStdSessionsLifecycleTest extends BaseUnitTest {

    private static final String TABLE = "lifecycle-table";

    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    private final List<RocksDBSessions> opened = new ArrayList<>();

    @BeforeClass
    public static void registerRocksDBOptions() {
        // Typed values in HugeConfig require the RocksDB options to be known
        if (!OptionSpace.containKey(RocksDBOptions.NUM_LEVELS.name())) {
            OptionSpace.register("rocksdb", RocksDBOptions.class.getName());
        }
    }

    @After
    public void closeOpenedSessions() {
        for (RocksDBSessions sessions : this.opened) {
            try {
                // Closes this thread's session and, when it is the last one, the DB
                sessions.close();
            } finally {
                if (sessions.databaseOpened()) {
                    sessions.forceCloseRocksDB();
                }
            }
        }
        this.opened.clear();
    }

    @Test
    public void testOperationsOnUnopenedTableAreRejected() throws Exception {
        RocksDBSessions sessions = this.open(this.newPath("unopened"));
        Session session = sessions.session();
        byte[] key = getBytes("k");

        Assert.assertThrows(BackendException.class, () -> {
            session.put("missing", key, getBytes("v"));
        }, e -> {
            Assert.assertContains("Table 'missing' is not opened", e.getMessage());
        });
        Assert.assertFalse(session.hasChanges());

        Assert.assertThrows(BackendException.class, () -> {
            session.get("missing", key);
        }, e -> {
            Assert.assertContains("Table 'missing' is not opened", e.getMessage());
        });
        Assert.assertThrows(BackendException.class, () -> {
            session.scan("missing");
        }, e -> {
            Assert.assertContains("Table 'missing' is not opened", e.getMessage());
        });
        Assert.assertThrows(BackendException.class, () -> {
            session.delete("missing", key);
        }, e -> {
            Assert.assertContains("Table 'missing' is not opened", e.getMessage());
        });
        Assert.assertThrows(BackendException.class, () -> {
            session.keyRange("missing");
        }, e -> {
            Assert.assertContains("Table 'missing' is not opened", e.getMessage());
        });

        // The opened table is still fully usable after the rejected calls
        session.put(TABLE, key, getBytes("v"));
        Assert.assertEquals(1, (int) session.commit());
        Assert.assertEquals("v", getString(session.get(TABLE, key)));
    }

    @Test
    public void testCreateTableTwiceKeepsDataAndDropMissingTableIsNoop() throws Exception {
        RocksDBSessions sessions = this.open(this.newPath("idempotent"));
        Session session = sessions.session();
        session.put(TABLE, getBytes("k"), getBytes("v"));
        session.commit();

        // Re-creating an existing table must not truncate or replace it
        sessions.createTable(TABLE);
        Assert.assertEquals("v", getString(session.get(TABLE, getBytes("k"))));

        // Dropping a table that never existed leaves the opened tables intact
        sessions.dropTable("never-created");
        Assert.assertTrue(sessions.existsTable(TABLE));
        Assert.assertFalse(sessions.existsTable("never-created"));

        sessions.dropTable(TABLE);
        Assert.assertFalse(sessions.existsTable(TABLE));
        // Dropping again after the table is gone is still a no-op
        sessions.dropTable(TABLE);
        Assert.assertFalse(sessions.openedTables().contains(TABLE));
    }

    @Test
    public void testRollbackDiscardsPendingWrites() throws Exception {
        RocksDBSessions sessions = this.open(this.newPath("rollback"));
        Session session = sessions.session();

        Assert.assertEquals(0, (int) session.commit());
        session.put(TABLE, getBytes("k2"), getBytes("v2"));
        Assert.assertEquals(1, (int) session.commit());

        session.put(TABLE, getBytes("k1"), getBytes("v1"));
        session.delete(TABLE, getBytes("k2"));
        Assert.assertTrue(session.hasChanges());

        session.rollback();
        Assert.assertFalse(session.hasChanges());
        Assert.assertEquals(0, (int) session.commit());
        // Neither the pending put nor the pending delete reached the DB
        Assert.assertNull(session.get(TABLE, getBytes("k1")));
        Assert.assertEquals("v2", getString(session.get(TABLE, getBytes("k2"))));
    }

    @Test
    public void testConcurrentCopiesCreateSameColumnFamilyOnce() throws Exception {
        RocksDBSessions owner = this.open(this.newPath("concurrent-create"));
        CountDownLatch preparingOptions = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        HugeConfig slow = new HugeConfig(owner.config()) {
            @Override
            public <T, R> R get(TypedOption<T, R> option) {
                if (option == RocksDBOptions.OPTIMIZE_MODE) {
                    preparingOptions.countDown();
                    try {
                        Assert.assertTrue(resume.await(10L, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                return super.get(option);
            }
        };
        RocksDBSessions alias = owner.copy(slow, "copy", "store");
        alias.session();
        String table = "shared-table";
        FutureTask<Void> first = new FutureTask<>(() -> {
            alias.createTable(table);
            return null;
        });
        FutureTask<Void> second = new FutureTask<>(() -> {
            owner.createTable(table);
            return null;
        });
        Thread creating = new Thread(first, "alias-create-table");
        Thread competing = new Thread(second, "owner-create-table");
        try {
            creating.start();
            Assert.assertTrue(preparingOptions.await(5L, TimeUnit.SECONDS));
            competing.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (competing.isAlive() && competing.getState() != Thread.State.BLOCKED &&
                   System.nanoTime() < deadline) {
                Thread.sleep(1L);
            }
            Thread.State state = competing.getState();
            resume.countDown();
            first.get(5L, TimeUnit.SECONDS);
            second.get(5L, TimeUnit.SECONDS);
            Assert.assertEquals(Thread.State.BLOCKED, state);

            owner.session().put(table, getBytes("key"), getBytes("value"));
            owner.session().commit();
            Assert.assertEquals("value", getString(alias.session().get(table, getBytes("key"))));
        } finally {
            resume.countDown();
            creating.join(5000L);
            competing.join(5000L);
            alias.close();
        }
    }

    @Test
    public void testCommittedDataSurvivesReopenButPendingWritesDoNot() throws Exception {
        String path = this.newPath("reopen");
        RocksDBSessions sessions = this.open(path);
        Session session = sessions.session();
        session.put(TABLE, getBytes("committed"), getBytes("v1"));
        session.commit();
        session.put(TABLE, getBytes("pending"), getBytes("v2"));
        Assert.assertTrue(session.hasChanges());

        Assert.assertTrue(sessions.close());
        Assert.assertFalse(sessions.databaseOpened());

        // Reopen without createTable(): existing column families are reloaded
        RocksDBSessions reopened = this.openWithoutTable(path);
        Assert.assertTrue(reopened.existsTable(TABLE));
        Session session2 = reopened.session();
        Assert.assertFalse(session2.hasChanges());
        Assert.assertEquals("v1", getString(session2.get(TABLE, getBytes("committed"))));
        Assert.assertNull(session2.get(TABLE, getBytes("pending")));
    }

    @Test
    public void testCloseReleasesFileManagerForBothOpenPaths() throws Exception {
        String path = this.newPath("size-manager");
        HugeConfig config = FakeObjects.newConfig();
        RocksDBStdSessions single = new RocksDBStdSessions(config, "db", "store", path, path);
        this.opened.add(single);
        single.createTable(TABLE);
        single.session().put(TABLE, getBytes("key"), getBytes("value"));
        single.session().commit();
        this.assertFileManagerCloses(single);

        RocksDBSessions existing = this.openWithoutTable(path);
        Assert.assertEquals("value", getString(existing.session().get(TABLE, getBytes("key"))));
        this.assertFileManagerCloses(existing);
    }

    @Test
    public void testDirectOwnerDoesNotCloseBorrowedFileManager() throws Exception {
        RocksDB.loadLibrary();
        String path = this.newPath("borrowed-size-manager");
        try (Options options = new Options().setCreateIfMissing(true);
             SstFileManager manager = new SstFileManager(Env.getDefault())) {
            options.setSstFileManager(manager);
            RocksDB database = RocksDB.open(options, path);
            try (OpenedRocksDB opened = new OpenedRocksDB(database, new HashMap<>(), manager)) {
                Assert.assertTrue(opened.totalSize() >= 0L);
            }
            Assert.assertTrue(manager.isOwningHandle());
        }
    }

    private void assertFileManagerCloses(RocksDBSessions sessions) {
        AtomicReference<OpenedRocksDB> reference = Whitebox.getInternalState(sessions, "rocksdb");
        OpenedRocksDB database = reference.get();
        SstFileManager manager = Whitebox.getInternalState(database, "sstFileManager");
        List<RocksObject> options = Whitebox.getInternalState(database, "openResources");
        Assert.assertTrue(manager.isOwningHandle());
        Assert.assertTrue(options.stream().allMatch(RocksObject::isOwningHandle));
        Assert.assertTrue(database.totalSize() >= 0L);
        Assert.assertTrue(sessions.close());
        Assert.assertFalse(sessions.databaseOpened());
        try {
            Assert.assertFalse(manager.isOwningHandle());
            Assert.assertTrue(options.stream().noneMatch(RocksObject::isOwningHandle));
            Assert.assertThrows(IllegalStateException.class, database::totalSize);
        } finally {
            // Keep this failure test from deliberately leaking the old owner's handle.
            manager.close();
        }
    }

    @Test
    public void testDiskUsageWaitsForSharedDatabaseReload() throws Exception {
        RocksDBSessions owner = this.open(this.newPath("size-during-reload"));
        RocksDBSessions alias = owner.copy(owner.config(), "copy", "store");
        alias.session();
        AtomicReference<OpenedRocksDB> reference = Whitebox.getInternalState(owner, "rocksdb");
        FutureTask<List<String>> metric = new FutureTask<>(() ->
                alias.property(RocksDBMetrics.KEY_DISK_USAGE));
        Thread reader = new Thread(metric, "test-disk-usage-during-reload");
        try {
            synchronized (reference) {
                reader.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (reader.isAlive() && reader.getState() != Thread.State.BLOCKED &&
                       System.nanoTime() < deadline) {
                    Thread.sleep(1L);
                }
                Assert.assertEquals(Thread.State.BLOCKED, reader.getState());
                owner.reloadRocksDB();
            }
            Assert.assertTrue(Long.parseLong(metric.get(5L, TimeUnit.SECONDS).get(0)) >= 0L);
        } finally {
            reader.join(5000L);
            alias.close();
        }
    }

    @Test
    public void testFailedInitialIngestReleasesDatabaseForRetry() throws Exception {
        String path = this.newPath("failed-initial-ingest");
        RocksDBSessions original = this.open(path);
        original.session().put(TABLE, getBytes("existing"), getBytes("retained"));
        original.session().commit();
        Assert.assertTrue(original.close());

        Path sstDirectory = this.temporary.newFolder("input").toPath();
        Path invalidSst = Files.createDirectories(sstDirectory.resolve(TABLE)).resolve("bad.sst");
        Files.writeString(invalidSst, "invalid sst contents");
        HugeConfig config = FakeObjects.newConfig();
        config.addProperty(RocksDBOptions.SST_PATH.name(), sstDirectory.toString());

        Assert.assertThrows(RocksDBException.class, () ->
                new RocksDBStdSessions(config, "db", "store", path, path, ImmutableList.of(TABLE)));
        Assert.assertTrue(Files.exists(invalidSst));

        Files.delete(invalidSst);
        RocksDBSessions reopened = this.openWithoutTable(path);
        Assert.assertTrue(reopened.existsTable(TABLE));
        Session session = reopened.session();
        Assert.assertEquals("retained", getString(session.get(TABLE, getBytes("existing"))));
        session.put(TABLE, getBytes("key"), getBytes("value"));
        Assert.assertEquals(1, (int) session.commit());
        Assert.assertEquals("value", getString(session.get(TABLE, getBytes("key"))));
    }

    @Test
    public void testLiveDatabaseCannotBeOpenedTwiceUntilClosed() throws Exception {
        String path = this.newPath("exclusive");
        RocksDBSessions sessions = this.open(path);
        sessions.session().put(TABLE, getBytes("k"), getBytes("v"));
        sessions.session().commit();

        Assert.assertThrows(RocksDBException.class, () -> {
            this.openWithoutTable(path);
        }, e -> {
            Assert.assertEquals(Status.Code.IOError, ((RocksDBException) e).getStatus().getCode());
        });
        // The failed open must not disturb the live instance
        Assert.assertTrue(sessions.databaseOpened());
        Assert.assertEquals("v", getString(sessions.session().get(TABLE, getBytes("k"))));

        Assert.assertTrue(sessions.close());
        RocksDBSessions reopened = this.openWithoutTable(path);
        Assert.assertEquals("v", getString(reopened.session().get(TABLE, getBytes("k"))));
    }

    @Test
    public void testClosedDatabaseRejectsTableAndSessionAccess() throws Exception {
        String path = this.newPath("closed");
        RocksDBSessions sessions = this.open(path);
        sessions.forceCloseRocksDB();
        Assert.assertFalse(sessions.databaseOpened());

        Assert.assertThrows(IllegalStateException.class, () -> {
            sessions.createTable("another-table");
        }, e -> {
            Assert.assertContains("RocksDB has been closed", e.getMessage());
        });
        Assert.assertThrows(IllegalStateException.class, () -> {
            sessions.dropTable(TABLE);
        }, e -> {
            Assert.assertContains("RocksDB has been closed", e.getMessage());
        });
        Assert.assertThrows(IllegalStateException.class, sessions::compactRange, e -> {
            Assert.assertContains("RocksDB has been closed", e.getMessage());
        });
        Assert.assertThrows(IllegalStateException.class, sessions::session, e -> {
            Assert.assertContains("session pool is closed", e.getMessage());
        });

        // Force close must release the database lock for a later owner
        RocksDBSessions reopened = this.openWithoutTable(path);
        Assert.assertTrue(reopened.databaseOpened());
        Assert.assertEquals(ImmutableSet.of("default", TABLE), reopened.openedTables());
    }

    @Test
    public void testScanIteratorCloseIsIdempotentAndStopsIteration() throws Exception {
        RocksDBSessions sessions = this.open(this.newPath("scan-close"));
        Session session = sessions.session();
        session.put(TABLE, getBytes("a1"), getBytes("1"));
        session.put(TABLE, getBytes("a2"), getBytes("2"));
        session.put(TABLE, getBytes("b1"), getBytes("3"));
        session.commit();

        BackendColumnIterator iter = session.scan(TABLE, getBytes("a"));
        Assert.assertTrue(iter.hasNext());
        Assert.assertEquals("a1", getString(iter.next().name));
        Assert.assertEquals("a1", getString(iter.position()));

        // Closing early releases the native iterator; further reads end cleanly
        iter.close();
        iter.close();
        Assert.assertFalse(iter.hasNext());
        Assert.assertThrows(NoSuchElementException.class, iter::next);

        // A fully consumed iterator clears its paging position
        BackendColumnIterator all = session.scan(TABLE, getBytes("a"));
        Assert.assertEquals("a1", getString(all.next().name));
        Assert.assertEquals("a2", getString(all.next().name));
        Assert.assertFalse(all.hasNext());
        Assert.assertNull(all.position());
        all.close();
    }

    @Test
    public void testMismatchedLevelCompressionsRejectedAndLockReleased() throws Exception {
        String path = this.newPath("bad-options");
        PropertiesConfiguration conf = new PropertiesConfiguration();
        conf.setProperty(RocksDBOptions.NUM_LEVELS.name(), "3");
        conf.setProperty(RocksDBOptions.LEVELS_COMPRESSIONS.name(), "[none, snappy]");
        HugeConfig badConfig = new HugeConfig(conf);

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            new RocksDBStdSessions(badConfig, "db", "store", path, path);
        }, e -> {
            Assert.assertContains(RocksDBOptions.LEVELS_COMPRESSIONS.name(), e.getMessage());
            Assert.assertContains("but got 2 != 3", e.getMessage());
        });

        // The failed open must not leave the database lock behind
        RocksDBSessions sessions = this.open(path);
        Assert.assertTrue(sessions.databaseOpened());
    }

    @Test
    public void testBuildSnapshotPathRequiresExistingSnapshot() throws Exception {
        File parent = this.temporary.newFolder("graph");
        File dataDir = new File(parent, "rocksdb-data/g");
        Assert.assertTrue(dataDir.getParentFile().mkdirs());
        String dataPath = dataDir.getAbsolutePath();
        RocksDBSessions sessions = this.open(dataPath);

        File expected = new File(parent, "snapshot_rocksdb-data/g");
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            sessions.buildSnapshotPath("snapshot");
        }, e -> {
            Assert.assertContains("doesn't exist", e.getMessage());
            Assert.assertContains(expected.getPath(), e.getMessage());
        });

        Assert.assertTrue(expected.mkdirs());
        Assert.assertEquals(expected.getPath(), sessions.buildSnapshotPath("snapshot"));
    }

    @Test
    public void testNonAsciiDataSurvivesReopen() throws Exception {
        String path = this.newPath("utf8");
        RocksDBSessions sessions = this.open(path);
        sessions.session().put(TABLE, getBytes("图-key"), getBytes("值-\uD83D\uDE00"));
        sessions.session().commit();
        Assert.assertTrue(sessions.close());

        RocksDBSessions reopened = this.openWithoutTable(path);
        Assert.assertEquals("值-\uD83D\uDE00",
                            getString(reopened.session().get(TABLE, getBytes("图-key"))));
        Assert.assertArrayEquals("图-key".getBytes(StandardCharsets.UTF_8), getBytes("图-key"));
    }

    private String newPath(String name) throws Exception {
        return new File(this.temporary.newFolder(name), "db").getAbsolutePath();
    }

    private RocksDBSessions open(String path) throws RocksDBException {
        RocksDBSessions sessions = this.openWithoutTable(path);
        sessions.createTable(TABLE);
        return sessions;
    }

    private RocksDBSessions openWithoutTable(String path) throws RocksDBException {
        // Passing no CF names still reopens every column family found on disk
        RocksDBSessions sessions = new RocksDBStdSessions(FakeObjects.newConfig(), "db",
                                                          "store", path, path,
                                                          ImmutableList.of());
        this.opened.add(sessions);
        return sessions;
    }

    private static byte[] getBytes(String str) {
        return str.getBytes(StandardCharsets.UTF_8);
    }

    private static String getString(byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }
}
