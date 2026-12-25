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

import org.apache.hugegraph.backend.store.BackendStore;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.testutil.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.closure.ReadIndexClosure;
import com.alipay.sofa.jraft.error.RaftError;

public class RaftBackendStoreTest {

    private RaftContext context;
    private RaftNode node;

    @Before
    public void setup() {
        this.context = Mockito.mock(RaftContext.class);
        this.node = Mockito.mock(RaftNode.class);
        Mockito.when(this.context.node()).thenReturn(this.node);
    }

    @Test
    public void testWaitLatestReadsIndexWithoutSafeRead() {
        this.answerReadIndex(Status.OK());
        this.store(false).waitLatest();
        Mockito.verify(this.node).readIndex(Mockito.any(), Mockito.any());
    }

    @Test
    public void testWaitLatestFailsWithoutLeader() {
        this.answerReadIndex(new Status(RaftError.EPERM, "No leader"));
        Assert.assertThrows(BackendException.class, () -> this.store(false).waitLatest());
    }

    @Test
    public void testWaitLatestIsLeftToSafeRead() {
        // The read that follows waits by itself
        this.store(true).waitLatest();
        Mockito.verify(this.node, Mockito.never()).readIndex(Mockito.any(), Mockito.any());
    }

    private RaftBackendStore store(boolean safeRead) {
        Mockito.when(this.context.safeRead()).thenReturn(safeRead);
        return new RaftBackendStore(Mockito.mock(BackendStore.class), this.context);
    }

    private void answerReadIndex(Status status) {
        Mockito.doAnswer(call -> {
            ReadIndexClosure done = call.getArgument(1);
            done.run(status, 1L, call.getArgument(0));
            return null;
        }).when(this.node).readIndex(Mockito.any(), Mockito.any());
    }
}
