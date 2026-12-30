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

package org.apache.hugegraph.store.core.store.meta;

import static org.apache.hugegraph.store.constant.HugeServerTables.VERTEX_TABLE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import org.apache.hugegraph.rocksdb.access.RocksDBSession.BackendColumn;
import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.meta.PartitionManager;
import org.apache.hugegraph.store.meta.ShardGroup;
import org.apache.hugegraph.store.raft.PartitionStateMachine;
import org.apache.hugegraph.store.raft.RaftClosure;
import org.apache.hugegraph.store.raft.RaftOperation;
import org.apache.hugegraph.store.raft.RaftTaskHandler;
import org.apache.hugegraph.store.term.Bits;
import org.apache.hugegraph.store.term.HgPair;
import org.apache.hugegraph.store.util.HgStoreException;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.RaftGroupService;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.core.StateMachineAdapter;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.Task;
import com.alipay.sofa.jraft.option.NodeOptions;

/**
 * Reads of one partition on a store of a raft group with three members. The other two members only
 * hold the raft log, so a test can let them lead the group and acknowledge writes.
 */
public class PartitionReadTest {

    private static final String GRAPH = "partition-read";
    private static final byte PUT_ROW = 0x01;
    private static final byte[] PREFIX = {7};
    private static final byte[] OLD_VALUE = {1, 2};
    private static final byte[] VALUE = {3, 4};
    // A read must neither miss the first row nor return the old value of the second one
    private static final byte[] NEW_ROW = row(1);
    private static final byte[] UPDATED_ROW = row(2);

    @ClassRule
    public static TemporaryFolder storage = new TemporaryFolder();

    private static HgStoreEngine store;
    private static BusinessHandlerImpl handler;

    private final ExecutorService readers = Executors.newCachedThreadPool();
    private final List<RaftGroupService> others = new ArrayList<>();
    private volatile CountDownLatch applying = new CountDownLatch(0);
    private PartitionEngine engine;
    private int code;

    @BeforeClass
    public static void startStore() throws IOException {
        store = IsolatedStoreEngine.start(storage, 8);
        handler = (BusinessHandlerImpl) store.getBusinessHandler();
    }

    @AfterClass
    public static void stopStore() throws IOException {
        if (store != null) {
            IsolatedStoreEngine.stop(store);
        }
    }

    @After
    public void stopGroup() throws InterruptedException {
        this.applying.countDown();
        this.readers.shutdownNow();
        for (RaftGroupService other : this.others) {
            stop(other);
        }
    }

    @Test(timeout = 60000)
    public void testReadWaitsForRowsThatAreNotAppliedYet() throws Exception {
        Node leader = this.startGroup(0);
        this.moveLeaderTo(leader);
        this.writeRowsThatAreNotApplied(leader);

        this.assertReadsWaitForTheRows();
    }

    @Test(timeout = 60000)
    public void testReadFailsIfRowsStayUnapplied() throws Exception {
        Node leader = this.startGroup(1);
        this.moveLeaderTo(leader);
        this.writeRowsThatAreNotApplied(leader);

        for (Map.Entry<String, Future<byte[]>> read :
                this.startReads(NEW_ROW, UPDATED_ROW).entrySet()) {
            assertNotReadable(read.getKey(), read.getValue());
        }
    }

    @Test(timeout = 60000)
    public void testNewLeaderAnswersAfterItAppliedOlderRows() throws Exception {
        Node oldLeader = this.startGroup(2);
        this.moveLeaderTo(oldLeader);
        this.writeRowsThatAreNotApplied(oldLeader);
        Node node = this.engine.getRaftNode();
        await(() -> node.getLastLogIndex() >= oldLeader.getLastCommittedIndex(),
              "the row was not replicated");
        assertTrue(oldLeader.transferLeadershipTo(node.getNodeId().getPeerId()).isOk());
        await(this.engine::isLeader, "the store did not become the leader");

        this.assertReadsWaitForTheRows();
    }

    @Test(timeout = 60000)
    public void testLeaderWithoutMajorityFailsReads() throws Exception {
        this.startGroup(3);
        putRow(this.engine, NEW_ROW, VALUE);
        assertArrayEquals(VALUE, handler.doGet(GRAPH, this.code, VERTEX_TABLE, NEW_ROW));

        for (RaftGroupService other : this.others) {
            stop(other);
        }
        this.others.clear();
        // Within the lease no other member can have been elected, the answer is still right
        int electionTimeout = this.engine.getOptions().getRaftOptions().getElectionTimeoutMs();
        Thread.sleep(electionTimeout);

        for (Map.Entry<String, Future<byte[]>> read : this.startReads(NEW_ROW).entrySet()) {
            assertNotReadable(read.getKey(), read.getValue());
        }
    }

    @Test(timeout = 60000)
    public void testScanIsCompleteIfTheLeaderMovesMeanwhile() throws Exception {
        Node other = this.startGroup(4);
        int rows = 500;
        for (int i = 0; i < rows; i++) {
            putRow(this.engine, row(i), VALUE);
        }

        int found = 0;
        ScanIterator scan = handler.scanPrefix(GRAPH, this.code, VERTEX_TABLE, PREFIX);
        try {
            while (scan.hasNext()) {
                BackendColumn column = scan.next();
                assertArrayEquals(row(found), column.name);
                if (++found == rows / 2) {
                    this.moveLeaderTo(other);
                    putRow(other, row(rows), VALUE);
                }
            }
        } finally {
            scan.close();
        }
        assertEquals(rows, found);

        // A read that starts now has to see the row that the new leader acknowledged
        for (Map.Entry<String, Future<byte[]>> read : this.startReads(row(rows)).entrySet()) {
            assertArrayEquals(read.getKey(), VALUE, read.getValue().get());
        }
    }

    @Test(timeout = 60000)
    public void testHashRangeScanReadsThePartitionThatWasChecked() throws Exception {
        this.startGroup(7);
        putRow(this.engine, NEW_ROW, VALUE);

        // A split or a new route gives the code to another partition after the check
        PartitionManager changing = spy(store.getPartitionManager());
        doReturn(7, 5).when(changing).getPartitionIdByCode(GRAPH, this.code);
        Whitebox.setInternalState(handler, "partitionManager", changing);
        try {
            assertArrayEquals(VALUE, this.scanCode(NEW_ROW));
        } finally {
            Whitebox.setInternalState(handler, "partitionManager", store.getPartitionManager());
        }
    }

    @Test(timeout = 60000)
    public void testPartitionWithoutRaftGroup() throws Exception {
        // The raft group of a partition is created with its first write
        this.code = startCode(5);
        for (Map.Entry<String, Future<byte[]>> read : this.startReads(NEW_ROW).entrySet()) {
            assertNull(read.getKey(), read.getValue().get());
        }

        // A store that has not restored its partitions doesn't know if there was a write
        Whitebox.setInternalState(store, "partitionsRestored", false);
        try {
            for (Map.Entry<String, Future<byte[]>> read : this.startReads(NEW_ROW).entrySet()) {
                assertNotReadable(read.getKey(), read.getValue());
            }
        } finally {
            Whitebox.setInternalState(store, "partitionsRestored", true);
        }
    }

    @Test(timeout = 60000)
    public void testPartitionThatMovedAway() throws Exception {
        this.startGroup(6);
        putRow(this.engine, NEW_ROW, VALUE);
        assertArrayEquals(VALUE, handler.doGet(GRAPH, this.code, VERTEX_TABLE, NEW_ROW));

        // The data goes away while this store still leads the group
        List<Map<String, Future<byte[]>>> reads = new ArrayList<>();
        BusinessHandlerImpl deleting = spy(handler);
        doAnswer(call -> {
            Map<String, Future<byte[]>> during = this.startReads(NEW_ROW);
            for (Future<byte[]> read : during.values()) {
                await(read::isDone, "the read did not end");
            }
            reads.add(during);
            return call.callRealMethod();
        }).when(deleting).deletePartition(GRAPH, 6);
        Whitebox.setInternalState(store, "businessHandler", deleting);
        try {
            store.destroyPartitionEngine(6, List.of(GRAPH));
        } finally {
            Whitebox.setInternalState(store, "businessHandler", handler);
        }
        assertEquals(1, reads.size());

        // PD still names this store for the partition
        reads.add(this.startReads(NEW_ROW));
        for (Map<String, Future<byte[]>> results : reads) {
            for (Map.Entry<String, Future<byte[]>> read : results.entrySet()) {
                assertNotReadable(read.getKey(), read.getValue());
            }
        }
    }

    /**
     * Start a raft group with this store as leader and two more members.
     *
     * @return one of the other members
     */
    private Node startGroup(int group) throws Exception {
        var manager = store.getPartitionManager();
        var pd = manager.getPdProvider();
        manager.updateShardGroup(ShardGroup.from(pd.getShardGroup(group)));
        this.engine = store.createPartitionEngine(pd.getPartitionByID(GRAPH, group));
        assertNotNull(this.engine.waitForLeader(10000));
        await(() -> this.engine.getLeaderTerm() > 0, "the store did not become the leader");
        this.code = startCode(group);
        handler.createTable(GRAPH, group, VERTEX_TABLE);
        PartitionStateMachine stateMachine = Whitebox.getInternalState(this.engine, "stateMachine");
        stateMachine.addTaskHandler(new RowWriter());

        for (int i = 0; i < 2; i++) {
            RaftGroupService other = startMember(this.engine.getRaftNode().getGroupId());
            this.others.add(other);
            CompletableFuture<Status> added = new CompletableFuture<>();
            this.engine.getRaftNode().addPeer(other.getServerId(), added::complete);
            Status status = added.get(20, TimeUnit.SECONDS);
            assertTrue(status.toString(), status.isOk());
        }
        return this.others.get(0).getRaftNode();
    }

    private static RaftGroupService startMember(String group) throws IOException {
        int port;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = socket.getLocalPort();
        }
        NodeOptions options = new NodeOptions();
        options.setLogUri(storage.newFolder().getAbsolutePath());
        options.setRaftMetaUri(storage.newFolder().getAbsolutePath());
        options.setInitialConf(new Configuration());
        options.setElectionTimeoutMs(3000);
        options.setFsm(new StateMachineAdapter() {
            @Override
            public void onApply(com.alipay.sofa.jraft.Iterator entries) {
                while (entries.hasNext()) {
                    if (entries.done() != null) {
                        entries.done().run(Status.OK());
                    }
                    entries.next();
                }
            }
        });
        RaftGroupService member = new RaftGroupService(group, new PeerId("127.0.0.1", port),
                                                       options);
        assertNotNull(member.start());
        return member;
    }

    private static void stop(RaftGroupService member) throws InterruptedException {
        member.shutdown();
        member.join();
    }

    private void moveLeaderTo(Node other) throws InterruptedException {
        PeerId peer = other.getNodeId().getPeerId();
        // The transfer is refused while the member catches up
        await(() -> other.isLeader(false) ||
                    this.engine.getRaftNode().transferLeadershipTo(peer).isOk() &&
                    awaitTrue(() -> other.isLeader(false), 3000), "the leader did not move");
        await(() -> peer.equals(this.engine.getRaftNode().getLeaderId()),
              "the store does not follow the new leader");
    }

    private static byte[] row(int i) {
        return new byte[]{PREFIX[0], (byte) (i >> 8), (byte) i};
    }

    private static int startCode(int group) {
        var partition = store.getPartitionManager().getPdProvider().getPartitionByID(GRAPH, group);
        return Math.toIntExact(partition.getStartKey()) + 1;
    }

    /**
     * Write a row and wait until the leader acknowledged it.
     */
    private static void putRow(Node leader, byte[] key, byte[] value) throws Exception {
        CompletableFuture<Status> written = new CompletableFuture<>();
        leader.apply(new Task(ByteBuffer.wrap(rowOperation(key, value).getValues()),
                              (Closure) written::complete));
        assertTrue(written.get(10, TimeUnit.SECONDS).isOk());
    }

    private static void putRow(PartitionEngine leader, byte[] key,
                               byte[] value) throws Exception {
        CompletableFuture<Status> written = new CompletableFuture<>();
        leader.addRaftTask(rowOperation(key, value), written::complete);
        assertTrue(written.get(10, TimeUnit.SECONDS).isOk());
    }

    private static RaftOperation rowOperation(byte[] key, byte[] value) {
        byte[] request = ByteBuffer.allocate(1 + key.length + value.length)
                                   .put(PUT_ROW).put(key).put(value).array();
        return RaftOperation.create(PUT_ROW, request, request);
    }

    /**
     * Let the leader acknowledge a new row and an update while this store can't apply them.
     */
    private void writeRowsThatAreNotApplied(Node leader) throws Exception {
        putRow(leader, UPDATED_ROW, OLD_VALUE);
        await(() -> this.engine.getRaftNode().getLastAppliedLogIndex() >=
                    leader.getLastCommittedIndex(), "the store did not catch up");
        this.applying = new CountDownLatch(1);
        putRow(leader, NEW_ROW, VALUE);
        putRow(leader, UPDATED_ROW, VALUE);
    }

    private Map<String, Future<byte[]>> startReads(byte[]... keys) {
        Map<String, Callable<byte[]>> reads = new LinkedHashMap<>();
        for (byte[] key : keys) {
            this.addReads(reads, " of row " + key[key.length - 1], key);
        }
        Map<String, Future<byte[]>> started = new LinkedHashMap<>();
        reads.forEach((name, read) -> started.put(name, this.readers.submit(read)));
        return started;
    }

    private void addReads(Map<String, Callable<byte[]>> reads, String row, byte[] key) {
        reads.put("get" + row, () -> handler.doGet(GRAPH, this.code, VERTEX_TABLE, key));
        reads.put("batch get" + row, () -> {
            Iterator<HgPair<Integer, byte[]>> keys =
                    List.of(new HgPair<>(this.code, key)).iterator();
            List<byte[]> values = new ArrayList<>();
            handler.batchGet(GRAPH, VERTEX_TABLE, () -> keys.hasNext() ? keys.next() : null,
                             pair -> values.add(pair.getValue()));
            return values.isEmpty() ? null : values.get(0);
        });
        reads.put("prefix scan" + row,
                  () -> first(handler.scanPrefix(GRAPH, this.code, VERTEX_TABLE, key)));
        reads.put("range scan" + row,
                  () -> first(handler.scan(GRAPH, this.code, VERTEX_TABLE, key,
                                           new byte[]{(byte) (PREFIX[0] + 1)},
                                           ScanIterator.Trait.SCAN_LT_END)));
        reads.put("hash range scan" + row, () -> this.scanCode(key));
    }

    /**
     * Read all rows with the code of this test, like a scan of the whole graph in parts does.
     */
    private byte[] scanCode(byte[] key) {
        ScanIterator scan = handler.scan(GRAPH, this.code, VERTEX_TABLE, codeBytes(this.code),
                                         codeBytes(this.code + 1),
                                         ScanIterator.Trait.SCAN_HASHCODE, null);
        try {
            while (scan.hasNext()) {
                BackendColumn column = scan.next();
                // This scan leaves the code behind the key
                int length = column.name.length - Short.BYTES;
                if (Arrays.equals(key, Arrays.copyOf(column.name, length))) {
                    return column.value;
                }
            }
            return null;
        } finally {
            scan.close();
        }
    }

    private static byte[] codeBytes(int code) {
        byte[] bytes = new byte[Integer.BYTES];
        Bits.putInt(bytes, 0, code);
        return bytes;
    }

    private static byte[] first(ScanIterator scan) {
        try {
            return scan.hasNext() ? ((BackendColumn) scan.next()).value : null;
        } finally {
            scan.close();
        }
    }

    /**
     * A read has to wait until the rows are applied, it must not answer with less than them.
     */
    private void assertReadsWaitForTheRows() throws Exception {
        Map<String, Future<byte[]>> reads = this.startReads(NEW_ROW, UPDATED_ROW);
        Thread.sleep(500);
        this.applying.countDown();
        List<String> wrong = new ArrayList<>();
        for (Map.Entry<String, Future<byte[]>> read : reads.entrySet()) {
            byte[] value = read.getValue().get();
            if (!Arrays.equals(VALUE, value)) {
                wrong.add(read.getKey() + ": " + Arrays.toString(value));
            }
        }
        assertEquals("Answers without the last write", List.of(), wrong);
    }

    private static void assertNotReadable(String name, Future<byte[]> read) throws Exception {
        try {
            byte[] value = read.get(20, TimeUnit.SECONDS);
            fail(name + " answered " + (value == null ? "that there is no row" :
                                      "with " + Arrays.toString(value)));
        } catch (ExecutionException e) {
            assertTrue(name + ": " + e.getCause(), e.getCause() instanceof HgStoreException);
            assertEquals(name, HgStoreException.EC_PARTITION_NOT_READABLE,
                         ((HgStoreException) e.getCause()).getCode());
        } catch (TimeoutException e) {
            fail(name + " did not end");
        }
    }

    private static boolean awaitTrue(BooleanSupplier reached, long timeoutMs) {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!reached.getAsBoolean()) {
            if (System.nanoTime() - end > 0) {
                return false;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }

    private static void await(BooleanSupplier reached, String failure) {
        assertTrue(failure, awaitTrue(reached, 15000));
    }

    /**
     * Applies the rows that a test writes, as soon as the test lets it.
     */
    private final class RowWriter implements RaftTaskHandler {

        @Override
        public boolean invoke(int group, byte[] request, RaftClosure response) {
            return this.invoke(group, request[0], request, response);
        }

        @Override
        public boolean invoke(int group, byte operation, Object request, RaftClosure response) {
            if (operation != PUT_ROW) {
                return false;
            }
            try {
                applying.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            byte[] row = (byte[]) request;
            int valueAt = row.length - VALUE.length;
            handler.txBuilder(GRAPH, group)
                   .put(startCode(group), VERTEX_TABLE, Arrays.copyOfRange(row, 1, valueAt),
                        Arrays.copyOfRange(row, valueAt, row.length))
                   .build().commit();
            return true;
        }
    }
}
