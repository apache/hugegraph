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

package org.apache.hugegraph.auth;

import java.util.Date;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.backend.query.QueryResults;
import org.apache.hugegraph.backend.serializer.AbstractSerializer;
import org.apache.hugegraph.backend.store.BackendEntry;
import org.apache.hugegraph.backend.tx.GraphTransaction;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.type.HugeType;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableList;

public class RevokedTokensTest {

    private GraphTransaction tx;
    private Runnable clear;
    private RevokedTokens tokens;

    @Before
    public void setup() {
        this.tx = Mockito.mock(GraphTransaction.class);
        this.clear = Mockito.mock(Runnable.class);

        VertexLabel label = Mockito.mock(VertexLabel.class);
        Mockito.when(label.id()).thenReturn(IdGenerator.of(-127L));
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        Mockito.when(graph.existsVertexLabel(RevokedTokens.REVOKED_TOKEN)).thenReturn(true);
        Mockito.when(graph.vertexLabel(RevokedTokens.REVOKED_TOKEN)).thenReturn(label);

        // One record that hasn't expired
        BackendEntry entry = Mockito.mock(BackendEntry.class);
        HugeVertex record = Mockito.mock(HugeVertex.class);
        Mockito.when(record.id()).thenReturn(IdGenerator.of("fingerprint"));
        Mockito.when(record.value(Mockito.anyString()))
               .thenReturn(new Date(System.currentTimeMillis() + 60000L));
        AbstractSerializer serializer = Mockito.mock(AbstractSerializer.class);
        Mockito.when(serializer.readVertex(graph, entry)).thenReturn(record);
        Mockito.when(this.tx.query(Mockito.any(Query.class))).thenAnswer(
                call -> new QueryResults<>(ImmutableList.of(entry).iterator(),
                                           call.<Query>getArgument(0)));

        HugeGraphParams params = Mockito.mock(HugeGraphParams.class);
        Mockito.when(params.graph()).thenReturn(graph);
        Mockito.when(params.serializer()).thenReturn(serializer);
        Mockito.when(params.systemTransaction()).thenReturn(this.tx);
        this.tokens = new RevokedTokens(params);
    }

    @Test
    public void testLookupWaitsForLatestWrites() {
        Id id = IdGenerator.of("fingerprint");
        Assert.assertFalse(this.tokens.contains("fingerprint"));

        InOrder order = Mockito.inOrder(this.tx);
        order.verify(this.tx).waitLatest();
        order.verify(this.tx).query(HugeType.VERTEX, id);

        Mockito.doThrow(new BackendException("No leader")).when(this.tx).waitLatest();
        Assert.assertThrows(BackendException.class, () -> this.tokens.contains("fingerprint"));
    }

    @Test
    public void testClearKeepsLatestRecords() {
        this.tokens.keep(this.clear, 1000L);

        InOrder order = Mockito.inOrder(this.tx, this.clear);
        order.verify(this.tx).waitLatest();
        order.verify(this.tx).query(Mockito.any(Query.class));
        order.verify(this.clear).run();
        order.verify(this.tx).addVertex(Mockito.<HugeVertex>any());
    }

    @Test
    public void testClearStopsIfRecordsAreNotReadable() {
        Mockito.doThrow(new BackendException("No leader")).when(this.tx).waitLatest();
        Assert.assertThrows(BackendException.class, () -> this.tokens.keep(this.clear, 1000L));
        Mockito.verify(this.clear, Mockito.never()).run();
    }

    @Test
    public void testFailedClearWritesRecordsBack() {
        BackendException failure = new BackendException("Clear failed");
        Mockito.doThrow(failure).when(this.clear).run();
        Assert.assertThrows(BackendException.class, () -> this.tokens.keep(this.clear, 1000L),
                            e -> Assert.assertSame(failure, e));
        Mockito.verify(this.tx).addVertex(Mockito.<HugeVertex>any());
    }

    @Test
    public void testClearRetriesToWriteRecordsBack() {
        Mockito.when(this.tx.addVertex(Mockito.<HugeVertex>any()))
               .thenThrow(new BackendException("Leader changed"))
               .thenReturn(null);
        this.tokens.keep(this.clear, 1000L);
        Mockito.verify(this.tx, Mockito.times(2)).addVertex(Mockito.<HugeVertex>any());
    }
}
