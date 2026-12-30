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

package org.apache.hugegraph.backend.store.raft;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.hugegraph.backend.serializer.BinaryBackendEntry;
import org.apache.hugegraph.backend.store.BackendMutation;
import org.apache.hugegraph.backend.store.BackendStore;
import org.apache.hugegraph.backend.store.raft.rpc.RaftRequests.StoreAction;
import org.apache.hugegraph.backend.store.raft.rpc.RaftRequests.StoreType;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.Action;
import org.apache.hugegraph.util.LZ4Util;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import com.alipay.sofa.jraft.Iterator;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;
import com.google.common.util.concurrent.MoreExecutors;

public class StoreStateMachineTest {

    private final RaftContext context = Mockito.mock(RaftContext.class);
    private final BackendStore store = Mockito.mock(BackendStore.class);
    private StoreStateMachine machine;

    @Before
    public void setup() {
        Mockito.when(this.context.stores()).thenReturn(new RaftBackendStore[0]);
        Mockito.when(this.context.node()).thenReturn(Mockito.mock(RaftNode.class));
        Mockito.when(this.context.backendExecutor()).thenReturn(MoreExecutors.newDirectExecutorService());
        Mockito.when(this.context.originStore(Mockito.any())).thenReturn(this.store);
        this.machine = new StoreStateMachine(this.context);
    }

    @Test
    public void testFollowerInvalidatesAfterSystemCommit() {
        this.replay(StoreType.SYSTEM, HugeType.VERTEX);
        this.replay(StoreType.SYSTEM, HugeType.EDGE_OUT, HugeType.EDGE_IN);
        InOrder order = Mockito.inOrder(this.store, this.context);
        for (int i = 0; i < 2; i++) {
            order.verify(this.store).commitTx();
            order.verify(this.context).invalidateAuthCache();
        }
    }

    @Test
    public void testUnrelatedCommitsKeepGrants() {
        this.replay(StoreType.GRAPH, HugeType.VERTEX, HugeType.EDGE_OUT);
        this.replay(StoreType.SYSTEM, HugeType.TASK, HugeType.SERVER, HugeType.VARIABLE);
        Mockito.verify(this.store, Mockito.times(2)).commitTx();
        Mockito.verify(this.context, Mockito.never()).invalidateAuthCache();
    }

    @Test
    public void testFailedCommitDoesNotAdvanceVersion() {
        Mockito.doThrow(new IllegalStateException("Commit failed")).when(this.store).commitTx();
        Iterator iter = this.replay(StoreType.SYSTEM, HugeType.VERTEX);
        Mockito.verify(iter).setErrorAndRollback(Mockito.eq(1L), Mockito.any());
        Mockito.verify(this.store).commitTx();
        Mockito.verify(this.context, Mockito.never()).invalidateAuthCache();
    }

    @Test
    public void testOnlySystemResetInvalidatesAuth() {
        this.replay(new StoreCommand(StoreType.GRAPH, StoreAction.TRUNCATE, null));
        Mockito.verify(this.context, Mockito.never()).invalidateAuthCache();

        this.replay(new StoreCommand(StoreType.SYSTEM, StoreAction.TRUNCATE, null));
        this.replay(new StoreCommand(StoreType.SYSTEM, StoreAction.CLEAR, StoreCommand.wrap((byte) 1)));
        Mockito.verify(this.context, Mockito.times(2)).invalidateAuthCache();
    }

    @Test
    public void testSnapshotCanReplaceAuthWithoutIndividualCommits() {
        SnapshotReader reader = Mockito.mock(SnapshotReader.class);
        Assert.assertTrue(this.machine.onSnapshotLoad(reader));
        Mockito.verify(this.context).invalidateAuthCache();
    }

    private Iterator replay(StoreType type, HugeType... entries) {
        BackendMutation mutation = new BackendMutation();
        for (HugeType entry : entries) {
            mutation.add(new BinaryBackendEntry(entry, new byte[]{1, 2}), Action.DELETE);
        }
        byte[] data = StoreSerializer.writeMutations(List.of(mutation));
        return this.replay(new StoreCommand(type, StoreAction.COMMIT_TX, data));
    }

    private Iterator replay(StoreCommand command) {
        ByteBuffer log = LZ4Util.compress(command.data(), RaftContext.BLOCK_SIZE)
                                .forReadWritten().asByteBuffer();
        Iterator iter = Mockito.mock(Iterator.class);
        Mockito.when(iter.hasNext()).thenReturn(true, false);
        Mockito.when(iter.getData()).thenReturn(log);
        this.machine.onApply(iter);
        return iter;
    }
}
