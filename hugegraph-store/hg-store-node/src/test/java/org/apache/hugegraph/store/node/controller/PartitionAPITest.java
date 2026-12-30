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

package org.apache.hugegraph.store.node.controller;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.business.BusinessHandler;
import org.apache.hugegraph.store.meta.Partition;
import org.apache.hugegraph.store.node.grpc.HgStoreNodeService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.core.State;
import com.alipay.sofa.jraft.entity.PeerId;

public class PartitionAPITest {

    private static final String NOT_LEADER = "Not leader";

    @Test
    public void testGetPartitionsOnFollower() {
        PartitionEngine follower = mockEngine(1, false);
        PartitionEngine leader = mockEngine(2, true);
        PartitionAPI api = newApi(follower, leader);

        @SuppressWarnings("unchecked")
        List<PartitionAPI.Raft> rafts =
                (List<PartitionAPI.Raft>) api.getPartitions("").get("partitions");

        Assertions.assertEquals(2, rafts.size());
        PartitionAPI.Raft followerRaft = rafts.get(0);
        Assertions.assertEquals(1, followerRaft.getGroupId());
        Assertions.assertEquals(State.STATE_FOLLOWER.name(), followerRaft.getRole());
        Assertions.assertNull(followerRaft.getConf());
        Assertions.assertNull(followerRaft.getPeers());
        Assertions.assertNull(followerRaft.getLearners());

        PartitionAPI.Raft leaderRaft = rafts.get(1);
        Assertions.assertEquals(2, leaderRaft.getGroupId());
        Assertions.assertEquals(State.STATE_LEADER.name(), leaderRaft.getRole());
        Assertions.assertEquals("127.0.0.1:8510", leaderRaft.getConf());
        Assertions.assertEquals(Collections.singletonList(PeerId.parsePeer("127.0.0.1:8510")),
                            leaderRaft.getPeers());
    }

    @Test
    public void testGetPartitionsWhenLeaderStepsDown() {
        // isLeader() still returns true, but the node stepped down before listPeers()
        PartitionEngine steppedDown = mockEngine(1, true, false);
        PartitionAPI api = newApi(steppedDown);

        @SuppressWarnings("unchecked")
        List<PartitionAPI.Raft> rafts =
                (List<PartitionAPI.Raft>) api.getPartitions("").get("partitions");

        Assertions.assertEquals(1, rafts.size());
        PartitionAPI.Raft raft = rafts.get(0);
        Assertions.assertEquals(1, raft.getGroupId());
        Assertions.assertNull(raft.getConf());
        Assertions.assertNull(raft.getPeers());
        Assertions.assertNull(raft.getLearners());
    }

    @Test
    public void testGetPartitionOnLeader() throws Exception {
        PartitionEngine leader = mockEngine(2, true);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(newApi(leader)).build();

        mvc.perform(get("/v1/partition/2"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.groupId").value(2))
           .andExpect(jsonPath("$.role").value(State.STATE_LEADER.name()))
           .andExpect(jsonPath("$.peers.length()").value(1))
           .andExpect(jsonPath("$.learners.length()").value(0))
           .andExpect(jsonPath("$.conf").doesNotExist());
    }

    @Test
    public void testGetPartitionOnFollower() throws Exception {
        PartitionEngine follower = mockEngine(1, false);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(newApi(follower)).build();

        mvc.perform(get("/v1/partition/1"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.groupId").value(1))
           .andExpect(jsonPath("$.role").value(State.STATE_FOLLOWER.name()))
           .andExpect(jsonPath("$.peers").doesNotExist())
           .andExpect(jsonPath("$.learners").doesNotExist());
        verify(follower.getRaftNode(), never()).listPeers();
        verify(follower.getRaftNode(), never()).listLearners();
    }

    @Test
    public void testGetPartitionWhenLeaderStepsDownBetweenMembershipReads() throws Exception {
        PartitionEngine steppedDown = mockEngine(1, true);
        when(steppedDown.getRaftNode().listLearners())
                .thenThrow(new IllegalStateException(NOT_LEADER));
        when(steppedDown.getCommittedIndex()).thenReturn(23L);
        Partition partition = mock(Partition.class);
        when(partition.getId()).thenReturn(1);
        when(partition.getGraphName()).thenReturn("g");
        when(steppedDown.getPartitions()).thenReturn(Collections.singletonMap("g", partition));
        MockMvc mvc = MockMvcBuilders.standaloneSetup(newApi(steppedDown)).build();

        mvc.perform(get("/v1/partition/1"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.groupId").value(1))
           .andExpect(jsonPath("$.logIndex").value(23))
           .andExpect(jsonPath("$.partitions[0].graphName").value("g"))
           .andExpect(jsonPath("$.peers").doesNotExist())
           .andExpect(jsonPath("$.learners").doesNotExist());
    }

    @Test
    public void testGetMissingPartition() throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(newApi()).build();

        mvc.perform(get("/v1/partition/1"))
           .andExpect(status().isNotFound());
    }

    private static PartitionAPI newApi(PartitionEngine... engines) {
        Map<Integer, PartitionEngine> partitionEngines = new LinkedHashMap<>();
        for (PartitionEngine engine : engines) {
            partitionEngines.put(engine.getGroupId(), engine);
        }
        HgStoreEngine storeEngine = mock(HgStoreEngine.class);
        when(storeEngine.getBusinessHandler()).thenReturn(mock(BusinessHandler.class));
        when(storeEngine.getPartitionEngines()).thenReturn(partitionEngines);
        partitionEngines.forEach((id, engine) ->
                                 when(storeEngine.getPartitionEngine(id)).thenReturn(engine));
        HgStoreNodeService nodeService = mock(HgStoreNodeService.class);
        when(nodeService.getStoreEngine()).thenReturn(storeEngine);

        PartitionAPI api = new PartitionAPI();
        api.nodeService = nodeService;
        return api;
    }

    private static PartitionEngine mockEngine(int groupId, boolean isLeader) {
        return mockEngine(groupId, isLeader, isLeader);
    }

    private static PartitionEngine mockEngine(int groupId, boolean isLeader, boolean nodeLeads) {
        // Same contract as jraft NodeImpl: peer and learner lists are leader-only
        Node node = mock(Node.class);
        List<PeerId> peers = Collections.singletonList(PeerId.parsePeer("127.0.0.1:8510"));
        if (nodeLeads) {
            when(node.getNodeState()).thenReturn(State.STATE_LEADER);
            when(node.listPeers()).thenReturn(peers);
            when(node.listLearners()).thenReturn(Collections.emptyList());
        } else {
            when(node.getNodeState()).thenReturn(State.STATE_FOLLOWER);
            when(node.listPeers()).thenThrow(new IllegalStateException(NOT_LEADER));
            when(node.listLearners()).thenThrow(new IllegalStateException(NOT_LEADER));
        }

        PartitionEngine engine = mock(PartitionEngine.class);
        when(engine.getGroupId()).thenReturn(groupId);
        when(engine.isLeader()).thenReturn(isLeader);
        when(engine.getRaftNode()).thenReturn(node);
        when(engine.getPartitions()).thenReturn(Collections.emptyMap());
        if (nodeLeads) {
            when(engine.getCurrentConf()).thenReturn(new Configuration(peers));
        } else {
            when(engine.getCurrentConf()).thenThrow(new IllegalStateException(NOT_LEADER));
        }
        return engine;
    }
}
