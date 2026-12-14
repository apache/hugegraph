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

package org.apache.hugegraph.store.util;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.rocksdb.access.RocksDBOptions;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.RocksDB;

public class PartitionMetaStoreWrapperIsolationTest {

    private static final int FIRST_ID = 7;
    private static final int SECOND_ID = 9;
    private static final String GRAPH = "graph";
    private static final String DEFAULT_CF = "default";

    @Rule
    public TemporaryFolder directory = new TemporaryFolder();

    private RocksDBSession firstPartition;
    private RocksDBSession secondPartition;

    @BeforeClass
    public static void initRocksDB() {
        RocksDB.loadLibrary();
        OptionSpace.register("rocksdb", RocksDBOptions.class.getName());
        RocksDBOptions.instance();
    }

    @Before
    public void openPartitions() throws IOException {
        HugeConfig config = new HugeConfig(Map.of("rocksdb.write_buffer_size", "1048576"));
        String root = this.directory.getRoot().getAbsolutePath();
        this.firstPartition = new RocksDBSession(config, root, "partition-" + FIRST_ID, 0);
        this.secondPartition = new RocksDBSession(config, root, "partition-" + SECOND_ID, 0);
    }

    @After
    public void closePartitions() {
        try (RocksDBSession first = this.firstPartition;
             RocksDBSession second = this.secondPartition) {
            // Close the owners once all operation leases have returned.
        }
    }

    @Test
    public void testInterleavedInstructionMarkersStayInTheirPartitions() throws Exception {
        byte[] firstKey = MetadataKeyHelper.getInstructionIdKey(100);
        byte[] secondKey = MetadataKeyHelper.getInstructionIdKey(200);
        byte[] marker = new byte[0];

        this.interleave(wrapper -> wrapper.put(FIRST_ID, firstKey, marker),
                        wrapper -> wrapper.put(SECOND_ID, secondKey, marker));

        assertNull("first marker must not be written into the second partition",
                   this.secondPartition.sessionOp().get(DEFAULT_CF, firstKey));
        assertArrayEquals(marker, this.firstPartition.sessionOp().get(DEFAULT_CF, firstKey));
        assertNull(this.firstPartition.sessionOp().get(DEFAULT_CF, secondKey));
        assertArrayEquals(marker, this.secondPartition.sessionOp().get(DEFAULT_CF, secondKey));

        this.interleave(wrapper -> assertArrayEquals(marker, wrapper.get(FIRST_ID, firstKey)),
                        wrapper -> assertNull(wrapper.get(SECOND_ID, firstKey)));
    }

    @Test
    public void testInterleavedPartitionMetadataStaysInItsPartition() throws Exception {
        byte[] firstKey = MetadataKeyHelper.getPartitionKey(GRAPH, FIRST_ID);
        byte[] secondKey = MetadataKeyHelper.getPartitionKey(GRAPH, SECOND_ID);
        byte[] prefix = MetadataKeyHelper.getPartitionPrefixKey(GRAPH);
        Metapb.Partition first = Metapb.Partition.newBuilder()
                                                 .setId(FIRST_ID).setGraphName(GRAPH).build();
        Metapb.Partition second = Metapb.Partition.newBuilder()
                                                  .setId(SECOND_ID).setGraphName(GRAPH).build();
        PartitionMetaStoreWrapper wrapper = new PartitionMetaStoreWrapper(() -> this::session);
        wrapper.put(FIRST_ID, firstKey, first.toByteArray());
        wrapper.put(SECOND_ID, secondKey, second.toByteArray());

        this.interleave(store -> assertEquals(first,
                                              store.get(FIRST_ID, firstKey, Metapb.Partition.parser())),
                        store -> assertEquals(second,
                                              store.get(SECOND_ID, secondKey, Metapb.Partition.parser())));
        this.interleave(store -> assertEquals(List.of(first),
                                              store.scan(FIRST_ID, Metapb.Partition.parser(), prefix)),
                        store -> assertEquals(List.of(second),
                                              store.scan(SECOND_ID, Metapb.Partition.parser(), prefix)));
        this.interleave(store -> store.delete(FIRST_ID, firstKey),
                        store -> store.delete(SECOND_ID, secondKey));

        assertNull(wrapper.get(FIRST_ID, firstKey));
        assertNull(wrapper.get(SECOND_ID, secondKey));
    }

    private void interleave(Consumer<PartitionMetaStoreWrapper> firstOperation,
                            Consumer<PartitionMetaStoreWrapper> secondOperation) throws Exception {
        CountDownLatch resolvingFirstSession = new CountDownLatch(1);
        CountDownLatch resumeFirst = new CountDownLatch(1);
        AtomicBoolean firstLookup = new AtomicBoolean(true);
        PartitionMetaStoreWrapper wrapper = new PartitionMetaStoreWrapper(() -> {
            // Pause the first operation during handler lookup, before the DB session is borrowed.
            if (firstLookup.getAndSet(false)) {
                resolvingFirstSession.countDown();
                await(resumeFirst);
            }
            return this::session;
        });

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> first = executor.submit(() -> firstOperation.accept(wrapper));
            await(resolvingFirstSession);
            secondOperation.accept(wrapper);
            resumeFirst.countDown();
            first.get(10, TimeUnit.SECONDS);
        } finally {
            resumeFirst.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private RocksDBSession session(int partitionId) {
        if (partitionId == FIRST_ID) {
            return this.firstPartition.clone();
        }
        assertEquals(SECOND_ID, partitionId);
        return this.secondPartition.clone();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue("timed out waiting for metadata operation", latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
