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

package org.apache.hugegraph.pd.client;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.hugegraph.pd.client.listener.PDEventListener;
import org.apache.hugegraph.pd.common.KVPair;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.MetaTask;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.Pdpb;

// TODO: Exceptions should be thrown rather than silenced.
public class PDClientTest extends BaseClientTest {

    @Test
    public void testDbCompaction() {
        System.out.println("testDbCompaction start");

        try {
            pdClient.dbCompaction("");
            pdClient.dbCompaction();
        } catch (PDException e) {
            e.printStackTrace();
        }

        System.out.println("pdclienttest testDbCompaction end");
    }

    @Test
    public void testRegisterStoreRejectsUnknownId() {
        // PD assigns positive IDs to new Stores and requires existing IDs from returning Stores.
        Metapb.Store store = Metapb.Store.newBuilder().setId(-1L).build();
        PDException error = Assert.assertThrows(PDException.class,
                                                () -> pdClient.registerStore(store));
        Assert.assertEquals(Pdpb.ErrorType.STORE_ID_NOT_EXIST_VALUE, error.getErrorCode());
    }

    @Test
    public void testCreateReadAndDeleteGraph() throws PDException {
        String name = "pd-client-test/" + UUID.randomUUID() + "/g";
        assertGraphAbsent(name);
        Metapb.Graph graph = Metapb.Graph.newBuilder().setGraphName(name)
                                         .setPartitionCount(1).build();
        Metapb.Graph created = pdClient.setGraph(graph);
        Metapb.Graph removed;
        try {
            Assert.assertEquals(name, created.getGraphName());
            Assert.assertEquals(1, created.getPartitionCount());
            Assert.assertEquals(created, pdClient.getGraph(name));
        } finally {
            removed = pdClient.delGraph(name);
        }
        Assert.assertEquals(created, removed);
        assertGraphAbsent(name);
        Assert.assertEquals(Metapb.Graph.getDefaultInstance(), pdClient.delGraph(name));
    }

    private void assertGraphAbsent(String name) {
        PDException error = Assert.assertThrows(PDException.class,
                                                () -> pdClient.getGraph(name));
        Assert.assertEquals(Pdpb.ErrorType.NOT_FOUND_VALUE, error.getErrorCode());
    }

    @Test
    public void testGetMissingStore() {
        PDException error = Assert.assertThrows(PDException.class, () -> pdClient.getStore(0L));
        Assert.assertEquals(Pdpb.ErrorType.STORE_ID_NOT_EXIST_VALUE, error.getErrorCode());
    }

    @Test
    public void testUpdateMissingStore() {
        Metapb.Store store = Metapb.Store.getDefaultInstance();
        PDException error = Assert.assertThrows(PDException.class, () -> pdClient.updateStore(store));
        Assert.assertEquals(Pdpb.ErrorType.STORE_ID_NOT_EXIST_VALUE, error.getErrorCode());
    }

    @Test
    public void testGraphStoreLookupRequiresActiveStore() throws Exception {
        String graph = "pd-client-test/" + UUID.randomUUID() + "/g";
        try (AutoCloseable removeGraph = () -> pdClient.delGraph(graph)) {
            PDException error = Assert.assertThrows(PDException.class,
                                                    () -> pdClient.getActiveStores(graph));
            Assert.assertEquals(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE, error.getErrorCode());
        }
        assertGraphAbsent(graph);
    }

    @Test
    public void testListStoresBeforeRegistration() throws PDException {
        Assert.assertTrue(pdClient.getAllStores("").isEmpty());
        Assert.assertTrue(pdClient.getActiveStores().isEmpty());
    }

//    @Test
//    public void testStoreHeartbeat(){
//        Metapb.StoreStats stats = Metapb.StoreStats.newBuilder().build();
//        try {
//            pdClient.storeHeartbeat(stats);
//        } catch (PDException e) {
//            e.printStackTrace();
//        }
//    }

    @Test
    public void testKeyToCode() {
        Assert.assertEquals(31912, pdClient.keyToCode("test", new byte[5]));
    }

    @Test
    public void testScanIncludesIntermediatePartition() throws PDException {
        PDClient client = Mockito.spy(PDClient.create(PDConfig.of("127.0.0.1:1", 250)));
        String graph = "scan";
        byte[] start = {1};
        byte[] end = {2};
        var first = scanPartition(graph, 0, 0, 128, 17L);
        var middle = scanPartition(graph, 1, 128, 256, 18L);
        var last = scanPartition(graph, 2, 256, 384, 19L);
        Mockito.doReturn(first).when(client).getPartition(graph, start);
        Mockito.doReturn(last).when(client).getPartition(graph, end);
        Mockito.doReturn(middle).when(client).getPartitionByCode(graph, 128L);
        Mockito.doReturn(last).when(client).getPartitionByCode(graph, 256L);

        var results = client.scanPartitions(graph, start, end);
        Assert.assertEquals(List.of(0, 1, 2), results.stream()
                                                     .map(KVPair::getKey).map(Metapb.Partition::getId)
                                                     .toList());
        Assert.assertEquals(List.of(17L, 18L, 19L), results.stream()
                                                            .map(KVPair::getValue)
                                                            .map(Metapb.Shard::getStoreId).toList());

        var single = client.scanPartitions(graph, start, start);
        Assert.assertEquals(1, single.size());
        Assert.assertEquals(first.getKey(), single.get(0).getKey());
        Assert.assertEquals(first.getValue(), single.get(0).getValue());
    }

    private static KVPair<Metapb.Partition, Metapb.Shard> scanPartition(
            String graph, int id, int start, int end, long store) {
        var partition = Metapb.Partition.newBuilder().setGraphName(graph).setId(id)
                                        .setStartKey(start).setEndKey(end).build();
        var leader = Metapb.Shard.newBuilder().setStoreId(store)
                                 .setRole(Metapb.ShardRole.Leader).build();
        return new KVPair<>(partition, leader);
    }

    @Test
    public void testQueryPartitionsFiltersById() throws Exception {
        String graph = "pd-client-query-test/" + UUID.randomUUID() + "/g";
        Metapb.Partition first = Metapb.Partition.newBuilder()
                                                .setGraphName(graph)
                                                .setId(0)
                                                .setStartKey(0)
                                                .setEndKey(128)
                                                .build();
        Metapb.Partition second = first.toBuilder()
                                       .setId(1)
                                       .setStartKey(128)
                                       .setEndKey(256)
                                       .build();
        try (AutoCloseable removeGraph = () -> pdClient.delGraph(graph)) {
            pdClient.updatePartition(List.of(first, second));
            Assert.assertEquals(List.of(first), pdClient.queryPartitions(0L, first.getId())
                                                        .stream()
                                                        .filter(p -> p.getGraphName().equals(graph))
                                                        .toList());
            Assert.assertEquals(List.of(second), pdClient.queryPartitions(0L, second.getId())
                                                         .stream()
                                                         .filter(p -> p.getGraphName().equals(graph))
                                                         .toList());
        }
    }

    @Test
    public void testUpdatePartitionLeader() {
        System.out.println("updatePartitionLeader start");

        pdClient.updatePartitionLeader("aaa", 0, 0L);
    }

    @Test
    public void testInvalidPartitionCache() {
        pdClient.invalidPartitionCache();
    }

    @Test
    public void testInvalidStoreCache() {
        pdClient.invalidStoreCache(0L);
    }

    @Test
    public void testUpdatePartitionCache() {
        Metapb.Partition partition = Metapb.Partition.newBuilder().build();
        Metapb.Shard leader = Metapb.Shard.newBuilder().build();
        pdClient.updatePartitionCache(partition, leader);
    }

    @Test
    public void testAllocateAndResetIdByKey() throws PDException {
        String key = "pd-client-test-" + UUID.randomUUID();
        try {
            Pdpb.GetIdResponse first = pdClient.getIdByKey(key, 3);
            Assert.assertEquals(0L, first.getId());
            Assert.assertEquals(3, first.getDelta());

            Pdpb.GetIdResponse second = pdClient.getIdByKey(key, 1);
            Assert.assertEquals(3L, second.getId());
            Assert.assertEquals(1, second.getDelta());

            Assert.assertEquals(0, pdClient.resetIdByKey(key).getResult());
            Assert.assertEquals(0L, pdClient.getIdByKey(key, 1).getId());
        } finally {
            pdClient.resetIdByKey(key);
        }
    }

    @Test
    public void testGetLeaderReturnsAddresses() throws PDException {
        Metapb.Member leader = pdClient.getLeader();
        Assert.assertFalse(leader.getGrpcUrl().isEmpty());
        Assert.assertFalse(leader.getRaftUrl().isEmpty());
    }

    @Test
    public void testGetMembersIncludesLeader() throws PDException {
        Pdpb.GetMembersResponse response = pdClient.getMembers();
        Assert.assertTrue(response.hasLeader());
        String leaderAddress = response.getLeader().getRaftUrl();
        Assert.assertFalse(leaderAddress.isEmpty());
        Assert.assertTrue(response.getMembersList().stream()
                                  .anyMatch(member -> leaderAddress.equals(member.getRaftUrl())));
    }

    @Test
    public void testGetClusterStatsBeforeStoreIsReady() throws PDException {
        Metapb.ClusterStats stats = pdClient.getClusterStats();
        Assert.assertEquals(Metapb.ClusterState.Cluster_Not_Ready, stats.getState());
        Assert.assertTrue(stats.getTimestamp() > 0);
    }

    @Test
    public void testAddEventListener() {
        PDEventListener listener = Mockito.mock(PDEventListener.class);
        pdClient.addEventListener(listener);
    }

    @Test
    public void testGetWatchClient() {
        pdClient.getWatchClient();
    }

    @Test
    public void testGetPulseReusesClient() {
        PDPulse pulse = pdClient.getPulse();
        Assert.assertNotNull(pulse);
        Assert.assertSame(pulse, pdClient.getPulse());
    }

    @Test
    public void testPartitionLookupRequiresActiveStore() throws Exception {
        String graph = "pd-client-test/" + UUID.randomUUID() + "/g";
        byte[] key = "test".getBytes(StandardCharsets.UTF_8);
        try (AutoCloseable removeGraph = () -> pdClient.delGraph(graph)) {
            PDException error = Assert.assertThrows(PDException.class,
                                                    () -> pdClient.getPartition(graph, key));
            Assert.assertEquals(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE, error.getErrorCode());
        }
        assertGraphAbsent(graph);
    }

    @Test
    public void testCreateUpdateAndDeleteGraphSpace() throws PDException {
        String space = "pd-client-space-" + UUID.randomUUID();
        Assert.assertTrue(pdClient.getGraphSpace(space).isEmpty());
        pdClient.setGraphSpace(space, 64L);
        try {
            assertSpaceLimit(space, 64L);
            pdClient.setGraphSpace(space, 128L);
            assertSpaceLimit(space, 128L);
        } finally {
            pdClient.deleteGraphSpace(space);
        }
        Assert.assertTrue(pdClient.getGraphSpace(space).isEmpty());
    }

    private void assertSpaceLimit(String name, long limit) throws PDException {
        List<Metapb.GraphSpace> matches = pdClient.getGraphSpace(name);
        Assert.assertEquals(1, matches.size());
        Assert.assertEquals(name, matches.get(0).getName());
        Assert.assertEquals(limit, matches.get(0).getStorageLimit());
    }

    @Test
    public void testSetPDConfigRejectsEvenShardCount() {
        PDException first = Assert.assertThrows(PDException.class,
                                                () -> pdClient.setPDConfig(0, "", 0, 0L));
        Assert.assertEquals(Pdpb.ErrorType.SET_CONFIG_SHARD_COUNT_ERROR_VALUE,
                            first.getErrorCode());
        PDException second = Assert.assertThrows(PDException.class,
                () -> pdClient.setPDConfig(Metapb.PDConfig.getDefaultInstance()));
        Assert.assertEquals(Pdpb.ErrorType.SET_CONFIG_SHARD_COUNT_ERROR_VALUE,
                            second.getErrorCode());
    }

    @Test
    public void testGetLatestPDConfigHasVersionAndPartitionSettings() throws PDException {
        Metapb.PDConfig config = pdClient.getPDConfig(0L);
        Assert.assertTrue(config.getVersion() > 0);
        Assert.assertTrue(config.getPartitionCount() > 0);
        Assert.assertTrue(config.getShardCount() > 0);
        Assert.assertEquals(1, config.getShardCount() % 2);
    }

    @Test
    public void testChangePeerListRejectsEvenNumberOfPeers() throws PDException {
        List<Metapb.Member> before = pdClient.getMembers().getMembersList();
        PDException error = Assert.assertThrows(PDException.class,
                                                () -> pdClient.changePeerList(
                                                        "127.0.0.1:8610,127.0.0.1:8611"));
        Assert.assertEquals(-1, error.getErrorCode());
        Assert.assertEquals(before, pdClient.getMembers().getMembersList());
    }

    @Test
    public void testSplitData() {
        try {
            pdClient.splitData();
            Assert.fail("Expected splitData() to reject an unready cluster");
        } catch (PDException e) {
            Assert.assertEquals(
                    Pdpb.ErrorType.Cluster_State_Forbid_Splitting_VALUE,
                    e.getErrorCode());
        }
    }

    @Test
    public void testBalancePartition() {
        try {
            pdClient.balancePartition();
        } catch (PDException e) {
            e.printStackTrace();
        }
    }

    @Test
    public void testMovePartition() {
        Pdpb.OperationMode mode = Pdpb.OperationMode.Auto;
        List<Pdpb.MovePartitionParam> params = new ArrayList<>(1);
        try {
            pdClient.movePartition(mode, params);
        } catch (PDException e) {
            e.printStackTrace();
        }
    }

    @Test
    public void testReportTask() {
        MetaTask.Task task = MetaTask.Task.newBuilder().build();
        try {
            pdClient.reportTask(task);
        } catch (PDException e) {
            e.printStackTrace();
        }
    }

    @Test
    public void testBalanceLeaders() {
        try {
            pdClient.balanceLeaders();
        } catch (PDException e) {
            assert e.getErrorCode() == 1001;
        }
    }

    @Test
    public void testDeleteMissingStore() {
        PDException error = Assert.assertThrows(PDException.class, () -> pdClient.delStore(0L));
        Assert.assertEquals(Pdpb.ErrorType.STORE_ID_NOT_EXIST_VALUE, error.getErrorCode());
    }

//    @Test
//    public void testgetQuota() {
//        try {
//            pdClient.getQuota();
//        } catch (PDException e) {
//            e.printStackTrace();
//        }
//    }

    @Test
    public void testPartitionMetadataIsScopedToItsGraph() throws Exception {
        String prefix = "pd-client-partition-test/" + UUID.randomUUID();
        String graph = prefix + "/first/g";
        String neighborGraph = prefix + "/neighbor/g";
        Metapb.Partition partition = Metapb.Partition.newBuilder()
                                                    .setGraphName(graph)
                                                    .setId(0)
                                                    .setStartKey(0)
                                                    .setEndKey(128)
                                                    .build();
        Metapb.Partition neighbor = partition.toBuilder().setGraphName(neighborGraph).build();

        try (AutoCloseable removeNeighbor = () -> pdClient.delGraph(neighborGraph)) {
            try (AutoCloseable removeGraph = () -> pdClient.delGraph(graph)) {
                Assert.assertTrue(pdClient.getPartitions(0L, graph).isEmpty());
                pdClient.updatePartition(List.of(partition, neighbor));
                Assert.assertEquals(List.of(partition), pdClient.getPartitions(0L, graph));

                Metapb.Partition updated = partition.toBuilder().setEndKey(256).build();
                pdClient.updatePartition(List.of(updated));
                Assert.assertEquals(List.of(updated), pdClient.getPartitions(0L, graph));
            }

            Assert.assertTrue(pdClient.getPartitions(0L, graph).isEmpty());
            Assert.assertEquals(List.of(neighbor), pdClient.getPartitions(0L, neighborGraph));
        }
    }

    @Test
    public void testDeleteMissingPartition() throws PDException {
        String graph = "pd-client-missing-partition-test/" + UUID.randomUUID() + "/g";
        Assert.assertEquals(Metapb.Partition.getDefaultInstance(), pdClient.delPartition(graph, 0));
    }

}
