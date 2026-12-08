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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.HashMap;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.cmd.response.UpdatePartitionResponse;
import org.apache.hugegraph.store.meta.MetadataKeyHelper;
import org.apache.hugegraph.store.meta.Partition;
import org.apache.hugegraph.store.meta.PartitionManager;
import org.apache.hugegraph.store.meta.ShardGroup;
import org.apache.hugegraph.store.options.HgStoreEngineOptions;
import org.apache.hugegraph.store.options.JobOptions;
import org.apache.hugegraph.store.options.RaftRocksdbOptions;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class PartitionRangeRaftTest {

    private static final String GRAPH = "range-raft-test";

    @ClassRule
    public static TemporaryFolder storage = new TemporaryFolder();

    private static HgStoreEngine store;

    @BeforeClass
    public static void startStore() throws IOException {
        HgStoreEngineOptions options = new HgStoreEngineOptions();
        options.setDataPath(storage.newFolder("data").getAbsolutePath());
        options.setRaftPath(storage.newFolder("raft").getAbsolutePath());
        options.getRaftOptions().setMaxSegmentFileSize(4 * 1024 * 1024);
        try (ServerSocket raft = reservePort();
             ServerSocket grpc = reservePort()) {
            options.setRaftAddress("127.0.0.1:" + raft.getLocalPort());
            options.setGrpcAddress("127.0.0.1:" + grpc.getLocalPort());
        }

        HgStoreEngineOptions.FakePdOptions topology = new HgStoreEngineOptions.FakePdOptions();
        topology.setStoreList(options.getGrpcAddress());
        topology.setPeersList(options.getRaftAddress());
        topology.setPartitionCount(1);
        topology.setShardCount(1);
        options.setFakePD(true);
        options.setFakePdOptions(topology);

        JobOptions jobs = new JobOptions();
        jobs.setUninterruptibleCore(2);
        jobs.setUninterruptibleMax(8);
        jobs.setUninterruptibleQueueSize(1024);
        options.setJobConfig(jobs);

        options.setRocksdbConfig(new HashMap<>());
        options.getRocksdbConfig().put("rocksdb.write_buffer_size", "1048576");
        RaftRocksdbOptions.initRocksdbGlobalConfig(options.getRocksdbConfig());

        store = HgStoreEngine.getInstance();
        assertTrue(store.init(options));
    }

    @AfterClass
    public static void stopStore() throws Exception {
        if (store != null) {
            store.shutdown();
        }
    }

    @Test(timeout = 20000)
    public void appliesALeftOnlyChange() throws Exception {
        Metapb.Partition partition = createPartition(0);
        assertAcknowledged(manager().updateRange(partition, 200, 900));
        assertStored(0, 200, 900, Metapb.PartitionState.PState_Normal);
        assertAcknowledged(manager().updateRange(partition, 0, 900));
        assertStored(0, 0, 900, Metapb.PartitionState.PState_Normal);
    }

    @Test(timeout = 20000)
    public void appliesARightOnlyChange() throws Exception {
        Metapb.Partition partition = createPartition(1);
        assertAcknowledged(manager().updateRange(partition, 100, 800));
        assertStored(1, 100, 800, Metapb.PartitionState.PState_Normal);
    }

    @Test(timeout = 20000)
    public void acceptsTheSameRangeTwice() throws Exception {
        Metapb.Partition partition = createPartition(2);
        assertAcknowledged(manager().updateRange(partition, 200, 800));
        assertStored(2, 200, 800, Metapb.PartitionState.PState_Normal);
        assertAcknowledged(manager().updateRange(partition, 200, 800));
        assertStored(2, 200, 800, Metapb.PartitionState.PState_Normal);
    }

    @Test(timeout = 20000)
    public void preservesRangeWhenOnlyStateChanges() throws Exception {
        Metapb.Partition partition = createPartition(3);
        assertAcknowledged(manager().updateState(partition,
                                                Metapb.PartitionState.PState_Offline));
        assertStored(3, 100, 900, Metapb.PartitionState.PState_Offline);
    }

    @Test(timeout = 20000)
    public void preservesBoundaryValuesAcceptedByTheRaftCommand() throws Exception {
        Metapb.Partition partition = createPartition(4);
        assertAcknowledged(manager().updateRange(partition, -1, 900));
        assertStored(4, 100, 900, Metapb.PartitionState.PState_Normal);
        assertAcknowledged(manager().updateRange(partition, 100, 0));
        assertStored(4, 100, 900, Metapb.PartitionState.PState_Normal);

        // PD can send a temporary empty subrange while splitting.
        assertAcknowledged(manager().updateRange(partition, 100, 100));
        assertStored(4, 100, 100, Metapb.PartitionState.PState_Normal);
    }

    private static ServerSocket reservePort() throws IOException {
        return new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
    }

    private static PartitionManager manager() {
        return store.getPartitionManager();
    }

    private static Metapb.Partition createPartition(int id) throws Exception {
        Metapb.Partition metadata = Metapb.Partition.newBuilder()
                                                   .setGraphName(GRAPH)
                                                   .setId(id)
                                                   .setStartKey(100)
                                                   .setEndKey(900)
                                                   .setVersion(1)
                                                   .setState(Metapb.PartitionState.PState_Normal)
                                                   .build();
        manager().updateShardGroup(ShardGroup.from(manager().getPdProvider().getShardGroup(id)));
        PartitionEngine engine = store.createPartitionEngine(new Partition(metadata));
        assertNotNull(engine);
        assertNotNull(engine.waitForLeader(5000));
        assertTrue(engine.isLeader());
        return metadata;
    }

    private static void assertAcknowledged(UpdatePartitionResponse response) {
        assertNotNull(response);
        assertTrue(String.valueOf(response.getStatus()), response.getStatus().isOK());
    }

    private static void assertStored(int id, int start, int end, Metapb.PartitionState state)
                                     throws Exception {
        Partition current = manager().findPartition(GRAPH, id);
        byte[] key = MetadataKeyHelper.getPartitionKey(GRAPH, id);
        Metapb.Partition saved = manager().getWrapper().get(id, key, Metapb.Partition.parser());
        assertNotNull(saved);
        assertEquals("RocksDB metadata must match the applied Raft state", current.getProtoObj(),
                     saved);
        assertEquals("start key", start, saved.getStartKey());
        assertEquals("end key", end, saved.getEndKey());
        assertEquals("partition state", state, saved.getState());
    }
}
