/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hugegraph.store.upgrade;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.junit.Rule;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import com.google.protobuf.Int64Value;

/** Exercises physical conversion and file locking on local RocksDB instances. */
public final class GraphIdRewriterTest {
    private static final String BUSINESS = "DEFAULT/business/g";
    private static final List<String> TABLES = List.of("g+v", "g+ie", "g+oe", "g+index", "g+task");

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private static void refused(ThrowingRunnable operation, String message) {
        Exception failure = assertThrows(Exception.class, operation);
        assertTrue(failure.toString(), failure.toString().contains(message));
    }

    private static byte[] key(int id, int row) {
        return ByteBuffer.allocate(9).putShort((short) id).put((byte) (1 + row % 2))
                         .putInt(row).putShort((short) (row % 65536)).array();
    }

    private static byte[] value(int row) {
        // Include opaque expiry-like bytes to catch accidental value re-serialization.
        return ByteBuffer.allocate(16).putLong(1800000000000L + row).putLong(row).array();
    }

    private static GraphIdMigrationPlan inspect(Path path, ColumnFamilyOptions options) throws Exception {
        try (var lock = new GraphIdRewriter.SourceLock(path);
             var db = new GraphIdRewriter.Database(path, options, true)) {
            GraphIdRewriter.digest(db, GraphIdMigrationPlan.LEGACY_ID);
            return new GraphIdMigrationPlan(GraphIdRewriter.digest(db), BUSINESS, Set.copyOf(TABLES));
        }
    }

    private static void seed(Path path, int rows) throws Exception {
        Files.createDirectory(path);
        try (Options options = new Options().setCreateIfMissing(true).setNumLevels(8);
             ColumnFamilyOptions cf = new ColumnFamilyOptions().setNumLevels(8);
             RocksDB db = RocksDB.open(options, path.toString())) {
            db.put("store-private-metadata".getBytes(StandardCharsets.UTF_8), new byte[]{5, 6});
            for (String table : TABLES) {
                try (ColumnFamilyHandle handle = db.createColumnFamily(
                        new ColumnFamilyDescriptor(table.getBytes(StandardCharsets.UTF_8), cf))) {
                    for (int row = 0; row < rows; row++) {
                        db.put(handle, key(65534, row), value(row));
                    }
                    try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
                        db.flush(flush, handle);
                    }
                }
            }
            try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
                db.flush(flush);
            }
        }
    }

    private static void seedExactBatch(Path path, int rows) throws Exception {
        Files.createDirectory(path);
        try (Options options = new Options().setCreateIfMissing(true).setNumLevels(8);
             ColumnFamilyOptions cf = new ColumnFamilyOptions().setNumLevels(8);
             RocksDB db = RocksDB.open(options, path.toString());
             ColumnFamilyHandle handle = db.createColumnFamily(
                     new ColumnFamilyDescriptor("g+v".getBytes(StandardCharsets.UTF_8), cf))) {
            for (int row = 0; row < rows; row++) {
                db.put(handle, key(65534, row * 2), value(row));
            }
            try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
                db.flush(flush, handle);
                db.flush(flush);
            }
        }
    }

    private static boolean canAcquireSourceLock(Path source, Path log) {
        try {
            Process contender = new ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"),
                    GraphIdRewriterTest.class.getName(), "try-lock", source.toString())
                    .redirectErrorStream(true).redirectOutput(log.toFile()).start();
            if (!contender.waitFor(10, TimeUnit.SECONDS)) {
                contender.destroyForcibly();
                contender.waitFor(10, TimeUnit.SECONDS);
                throw new IllegalStateException("Timed out waiting for lock contender");
            }
            int exit = contender.exitValue();
            if (exit == 0) {
                return true;
            }
            if (exit == 2) {
                return false;
            }
            throw new IllegalStateException("Lock contender failed with exit " + exit);
        } catch (Exception error) {
            throw new IllegalStateException("Failed to run lock contender", error);
        }
    }

    private static Map<String, String> physical(Path path) throws Exception {
        Map<String, String> result = new TreeMap<>();
        try (var files = Files.walk(path)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                result.put(path.relativize(file).toString(), Files.getLastModifiedTime(file) + ":" +
                           HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                                                                .digest(Files.readAllBytes(file))));
            }
        }
        return result;
    }

    private static final class OpenDb implements AutoCloseable {
        private final Options listing = new Options();
        private final DBOptions options = new DBOptions();
        private final ColumnFamilyOptions cf = new ColumnFamilyOptions().setNumLevels(8);
        private final List<ColumnFamilyHandle> handles = new ArrayList<>();
        private final Map<String, ColumnFamilyHandle> families = new TreeMap<>();
        private final RocksDB db;

        private OpenDb(Path path, boolean readOnly) throws Exception {
            List<byte[]> names = RocksDB.listColumnFamilies(this.listing, path.toString());
            List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
            names.forEach(name -> descriptors.add(new ColumnFamilyDescriptor(name, this.cf)));
            this.db = readOnly ? RocksDB.openReadOnly(this.options, path.toString(), descriptors, this.handles) :
                      RocksDB.open(this.options, path.toString(), descriptors, this.handles);
            for (int i = 0; i < names.size(); i++) {
                this.families.put(new String(names.get(i), StandardCharsets.UTF_8), this.handles.get(i));
            }
        }

        @Override
        public void close() {
            this.handles.forEach(ColumnFamilyHandle::close);
            this.db.close();
            this.cf.close();
            this.options.close();
            this.listing.close();
        }
    }

    // A different JVM is required to exercise process-scoped file locks.
    public static void main(String[] args) throws Exception {
        RocksDB.loadLibrary();
        if (args.length > 0 && args[0].equals("try-lock")) {
            try (FileChannel channel = FileChannel.open(Path.of(args[1]).resolve("LOCK"),
                                                        StandardOpenOption.WRITE);
                 FileLock lock = channel.tryLock()) {
                if (lock == null) {
                    System.exit(2);
                }
                return;
            } catch (Exception error) {
                System.err.println(error);
                System.exit(3);
            }
        }
        if (args.length > 0 && args[0].equals("hold")) {
            try (OpenDb db = new OpenDb(Path.of(args[1]), false)) {
                Files.writeString(Path.of(args[2]), "locked");
                System.in.read();
            }
            return;
        }
        throw new IllegalArgumentException("Expected hold or try-lock");
    }

    @Test
    public void rekeyAcrossTablesWithoutChangingSource() throws Exception {
        RocksDB.loadLibrary();
        Path root = this.tmp.getRoot().toPath();
        int rows = 2000;
        Path source = root.resolve("source");
        seed(source, rows);
        Map<String, String> original = physical(source);
        try (ColumnFamilyOptions cf = new ColumnFamilyOptions().setNumLevels(8).setMergeOperatorName("uint64add")) {
            GraphIdMigrationPlan plan = inspect(source, cf);
            assertEquals("Planning changed source files/mtimes", original, physical(source));
            try (var held = new GraphIdRewriter.SourceLock(source)) {
                refused(() -> inspect(source, cf), "already locked");
                assertFalse("Second invocation released the first source lock",
                            canAcquireSourceLock(source, root.resolve("contender.log")));
            }
            assertTrue("Source lock leaked", canAcquireSourceLock(source, root.resolve("unlocked.log")));
            GraphIdRewriter.Result result = GraphIdRewriter.convert(source, root.resolve("converted"), cf, plan);
            assertEquals((long) rows * TABLES.size(), result.converted());
            assertEquals("Conversion changed source files/mtimes", original, physical(source));
            try (OpenDb target = new OpenDb(result.database(), true)) {
                for (String table : TABLES) {
                    for (int row = 0; row < rows; row++) {
                        ColumnFamilyHandle handle = target.families.get(table);
                        assertArrayEquals(value(row), target.db.get(handle, key(0, row)));
                        assertNull(target.db.get(handle, key(65534, row)));
                    }
                }
                assertEquals(0L, Int64Value.parseFrom(target.db.get(GraphIdRewriter.slotKey(0))).getValue());
            }
            GraphIdRewriter.Result retry = GraphIdRewriter.convert(source, root.resolve("retry"), cf, plan);
            assertEquals(result.targetDigest(), retry.targetDigest());
            refused(() -> GraphIdRewriter.convert(source, root.resolve("converted"), cf, plan), "Output must be new");
            refused(() -> GraphIdRewriter.convert(source, source.resolve("nested"), cf, plan), "Output must be new");
            refused(() -> GraphIdRewriter.convert(source, root.resolve("interrupted"), cf, plan,
                                                  n -> {
                                                      throw new IllegalStateException("injected after durable batch");
                                                  }),
                    "injected after durable batch");
            assertTrue("Missing incomplete marker", Files.exists(root.resolve("interrupted/INCOMPLETE")));
            assertFalse("False certificate", Files.exists(root.resolve("interrupted/DB_VERIFIED_NOT_CLUSTER_READY")));
            assertEquals("Interrupted conversion changed original", original, physical(source));
            refused(() -> GraphIdRewriter.convert(source, root.resolve("lock-protected"), cf, plan, n -> {
                assertFalse("Copying the cold DB released the source lock",
                            canAcquireSourceLock(source, root.resolve("lock-contender.log")));
                throw new IllegalStateException("stop after lock retention check");
            }), "stop after lock retention check");
            assertTrue("Lock test output lost incomplete marker",
                       Files.exists(root.resolve("lock-protected/INCOMPLETE")));

            GraphIdRewriter.convert(source, root.resolve("after-interruption"), cf, plan);
            assertEquals("Retry changed original", original, physical(source));
            try (OpenDb changed = new OpenDb(source, false)) {
                changed.db.put("new-metadata".getBytes(StandardCharsets.UTF_8), new byte[]{9});
            }
            refused(() -> GraphIdRewriter.convert(source, root.resolve("stale"), cf, plan), "Stale source");
            assertFalse("Stale plan created output", Files.exists(root.resolve("stale")));
            try (OpenDb changed = new OpenDb(source, false)) {
                changed.db.put(("HUGEGRAPH/GRAPH_ID/" + BUSINESS).getBytes(StandardCharsets.UTF_8),
                               Int64Value.of(12).toByteArray());
            }
            var allocated = inspect(source, cf);
            refused(() -> GraphIdRewriter.convert(source, root.resolve("mixed"), cf, allocated),
                    "Prior GraphID allocation");
            // Adding a mapping alone leaves the physical records under the old prefix.
            try (OpenDb alias = new OpenDb(source, true)) {
                assertNull(alias.db.get(alias.families.get("g+v"), key(12, 0)));
                assertNotNull(alias.db.get(alias.families.get("g+v"), key(65534, 0)));
            }
            try (OpenDb mixed = new OpenDb(source, false)) {
                mixed.db.put(mixed.families.get("g+v"), key(7, 1), value(1));
            }
            refused(() -> inspect(source, cf), "Mixed prefixes");
        }
    }

    @Test
    public void refusePriorAllocationAndUnsafeOutput() throws Exception {
        RocksDB.loadLibrary();
        Path root = this.tmp.getRoot().toPath();
        try (ColumnFamilyOptions cf = new ColumnFamilyOptions().setNumLevels(8).setMergeOperatorName("uint64add")) {
            Path metadata = root.resolve("metadata");
            seedExactBatch(metadata, 2);
            try (OpenDb db = new OpenDb(metadata, false)) {
                db.db.put(new byte[]{0, 0, 7}, value(1));
            }
            // Only graph tables participate. A default-CF key may share the same bytes.
            var single = inspect(metadata, cf);
            assertTrue("Whole-table rule missed a key", single.rewrite("g+v", key(65534, 1))[1] == 0);
            try (OpenDb db = new OpenDb(metadata, false)) {
                db.db.put(GraphIdRewriter.slotKey(65534), Int64Value.of(65534).toByteArray());
            }
            var prior = inspect(metadata, cf);
            refused(() -> GraphIdRewriter.convert(metadata, root.resolve("invalid-slot"), cf, prior),
                    "Prior GraphID allocation");
            assertFalse("Reserved slot created output", Files.exists(root.resolve("invalid-slot")));

            Path exactSource = root.resolve("exact-batch-source");
            seedExactBatch(exactSource, 256);
            GraphIdMigrationPlan exactPlan = inspect(exactSource, cf);
            Path discovered = Files.createDirectories(root.resolve("store/db")).resolve("00000");
            seedExactBatch(discovered, 256);
            var dbPlan = inspect(discovered, cf);
            Path unsafe = discovered.resolveSibling("00000_999");
            refused(() -> GraphIdRewriter.convert(discovered, unsafe, cf, dbPlan), "outside the source Store");
            assertFalse("Created a higher DB version in Store discovery", Files.exists(unsafe));
            try {
                GraphIdRewriter.convert(exactSource, root.resolve("exact-batch-interrupted"), cf,
                                        exactPlan, n -> Thread.currentThread().interrupt());
                throw new AssertionError("Interrupted final batch returned success");
            } catch (InterruptedException expected) {
                assertTrue(expected.toString(), expected.getMessage().contains("Conversion interrupted"));
            } finally {
                Thread.interrupted();
            }
            assertTrue("Final-batch interruption lost incomplete marker",
                       Files.exists(root.resolve("exact-batch-interrupted/INCOMPLETE")));
            assertFalse(Files.exists(root.resolve("exact-batch-interrupted/DB_VERIFIED_NOT_CLUSTER_READY")));

        }
    }

    @Test
    public void respectNativeLocksAcrossProcesses() throws Exception {
        RocksDB.loadLibrary();
        Path root = this.tmp.getRoot().toPath();
        try (ColumnFamilyOptions cf = new ColumnFamilyOptions().setNumLevels(8).setMergeOperatorName("uint64add")) {
            Path locked = root.resolve("locked");
            seed(locked, 2);
            Path ready = root.resolve("lock-ready");
            Process holder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"), GraphIdRewriterTest.class.getName(),
                    "hold", locked.toString(), ready.toString()).redirectErrorStream(true)
                    .redirectOutput(root.resolve("holder.log").toFile()).start();
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!Files.exists(ready) && holder.isAlive() && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertTrue("Native lock holder did not start", Files.exists(ready));
                refused(() -> inspect(locked, cf), "locked");
            } finally {
                holder.getOutputStream().close();
                if (!holder.waitFor(10, TimeUnit.SECONDS)) {
                    holder.destroyForcibly();
                    holder.waitFor(10, TimeUnit.SECONDS);
                }
            }
            inspect(locked, cf);
        }
    }
}
