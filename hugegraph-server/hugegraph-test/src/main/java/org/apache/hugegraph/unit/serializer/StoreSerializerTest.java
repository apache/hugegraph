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

package org.apache.hugegraph.unit.serializer;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import org.apache.hugegraph.backend.serializer.BinaryBackendEntry;
import org.apache.hugegraph.backend.serializer.BinarySerializer;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.backend.store.BackendAction;
import org.apache.hugegraph.backend.store.BackendEntry;
import org.apache.hugegraph.backend.store.BackendMutation;
import org.apache.hugegraph.backend.store.raft.StoreCommand;
import org.apache.hugegraph.backend.store.raft.StoreSerializer;
import org.apache.hugegraph.backend.store.raft.rpc.RaftRequests.StoreAction;
import org.apache.hugegraph.backend.store.raft.rpc.RaftRequests.StoreType;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.structure.Index;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.Action;
import org.apache.hugegraph.type.define.Cardinality;
import org.apache.hugegraph.type.define.DataType;
import org.apache.hugegraph.type.define.IdStrategy;
import org.apache.hugegraph.type.define.IndexType;
import org.apache.hugegraph.unit.FakeObjects;
import org.junit.Test;

public class StoreSerializerTest {

    @Test
    public void testSerializeBackendMutation() {
        BinaryBackendEntry entry = new BinaryBackendEntry(HugeType.VERTEX,
                                                          new byte[]{1, 2});
        entry.column(new byte[]{1}, new byte[]{1});
        entry.column(new byte[]{2}, new byte[]{2});
        entry.column(new byte[]{127}, new byte[]{127});
        BackendMutation origin = new BackendMutation();
        origin.add(entry, Action.INSERT);
        byte[] bytes = StoreSerializer.writeMutation(origin);

        BytesBuffer buffer = BytesBuffer.wrap(bytes);
        BackendMutation actual = StoreSerializer.readMutation(buffer);
        Assert.assertEquals(1, actual.size());
        Iterator<BackendAction> iter = actual.mutation();
        while (iter.hasNext()) {
            BackendAction item = iter.next();
            Assert.assertEquals(Action.INSERT, item.action());
            BackendEntry e = item.entry();
            Assert.assertEquals(entry.type(), e.type());
            Assert.assertEquals(entry.id(), e.id());
            Assert.assertEquals(entry.subId(), e.subId());
            Assert.assertEquals(entry.ttl(), e.ttl());
            Assert.assertEquals(entry.columnsSize(), e.columnsSize());
            Assert.assertEquals(entry.columns(), e.columns());
        }
    }

    @Test
    public void testSerializeStoreCommand() {
        BinaryBackendEntry entry = new BinaryBackendEntry(HugeType.VERTEX,
                                                          new byte[]{1, 2});
        entry.column(new byte[]{1}, new byte[]{1});
        entry.column(new byte[]{2}, new byte[]{2});
        entry.column(new byte[]{127}, new byte[]{127});
        BackendMutation origin = new BackendMutation();
        origin.add(entry, Action.INSERT);
        byte[] mutationBytes = StoreSerializer.writeMutation(origin);

        StoreCommand command = new StoreCommand(StoreType.GRAPH,
                                                StoreAction.MUTATE,
                                                mutationBytes);
        Assert.assertEquals(StoreAction.MUTATE, command.action());
        Assert.assertArrayEquals(mutationBytes, command.data());

        byte[] commandBytes = command.data();
        StoreCommand actual = StoreCommand.fromBytes(commandBytes);
        Assert.assertEquals(StoreType.GRAPH, command.type());
        Assert.assertEquals(command.action(), actual.action());
        Assert.assertArrayEquals(command.data(), actual.data());
    }

    @Test
    public void testSerializeIndexLabelDeletion() {
        FakeObjects objects = new FakeObjects();
        Id baseId = IdGenerator.of(1L);
        Id intPk = IdGenerator.of(2L);
        Id floatPk = IdGenerator.of(3L);
        Id datePk = IdGenerator.of(4L);
        Id doublePk = IdGenerator.of(5L);
        Id textPk = IdGenerator.of(6L);
        objects.newPropertyKey(intPk, "age", DataType.INT, Cardinality.SINGLE);
        objects.newPropertyKey(floatPk, "score", DataType.FLOAT, Cardinality.SINGLE);
        objects.newPropertyKey(datePk, "created", DataType.DATE, Cardinality.SINGLE);
        objects.newPropertyKey(doublePk, "weight", DataType.DOUBLE, Cardinality.SINGLE);
        objects.newPropertyKey(textPk, "name", DataType.TEXT, Cardinality.SINGLE);
        objects.newVertexLabel(baseId, "person", IdStrategy.CUSTOMIZE_NUMBER,
                               intPk, floatPk, datePk, doublePk, textPk);

        IndexLabel[] labels = new IndexLabel[]{
                objects.newIndexLabel(IdGenerator.of(10L), "by-age", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.RANGE_INT, intPk),
                objects.newIndexLabel(IdGenerator.of(11L), "by-score", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.RANGE_FLOAT, floatPk),
                objects.newIndexLabel(IdGenerator.of(12L), "by-created", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.RANGE_LONG, datePk),
                objects.newIndexLabel(IdGenerator.of(13L), "by-weight", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.RANGE_DOUBLE, doublePk),
                objects.newIndexLabel(IdGenerator.of(14L), "by-name-sec", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.SECONDARY, textPk),
                objects.newIndexLabel(IdGenerator.of(15L), "by-name-search", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.SEARCH, textPk),
                objects.newIndexLabel(IdGenerator.of(16L), "by-name-shard", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.SHARD, textPk),
                objects.newIndexLabel(IdGenerator.of(17L), "by-name-uniq", HugeType.VERTEX_LABEL,
                                      baseId, IndexType.UNIQUE, textPk),
                IndexLabel.label(HugeType.VERTEX),
                IndexLabel.label(HugeType.EDGE)
        };

        BinarySerializer serializer = new BinarySerializer();
        for (IndexLabel label : labels) {
            Index index = new Index(objects.graph(), label);
            BackendEntry entry = serializer.writeIndex(index);

            BackendMutation origin = new BackendMutation();
            origin.add(entry, Action.DELETE);

            byte[] bytes = StoreSerializer.writeMutation(origin);
            BackendMutation actual = StoreSerializer.readMutation(BytesBuffer.wrap(bytes));
            Assert.assertEquals(1, actual.size());

            BackendAction item = actual.mutation().next();
            Assert.assertEquals(Action.DELETE, item.action());
            BackendEntry actualEntry = item.entry();
            Assert.assertEquals(entry.type(), actualEntry.type());
            Assert.assertEquals(entry.id(), actualEntry.id());
            Assert.assertEquals(label.id(), actualEntry.originId());
            Assert.assertNull(actualEntry.subId());
            Assert.assertEquals(0L, actualEntry.ttl());
            Assert.assertEquals(entry.columnsSize(), actualEntry.columnsSize());
            Assert.assertEquals(entry.columns(), actualEntry.columns());
        }

        Index rangeIndex = new Index(objects.graph(), labels[2]);
        BackendEntry rangeEntry = serializer.writeIndex(rangeIndex);
        BackendMutation batchMutation = new BackendMutation();
        batchMutation.add(rangeEntry, Action.DELETE);
        byte[] payload = StoreSerializer.writeMutations(Collections.singletonList(batchMutation));
        BytesBuffer batchBuffer = BytesBuffer.wrap(payload);
        batchBuffer.read(StoreCommand.HEADER_SIZE);
        List<BackendMutation> actualList = StoreSerializer.readMutations(batchBuffer);
        Assert.assertEquals(1, actualList.size());
        BackendAction actualItem = actualList.get(0).mutation().next();
        Assert.assertEquals(Action.DELETE, actualItem.action());
        Assert.assertEquals(rangeEntry.id(), actualItem.entry().id());
        Assert.assertEquals(labels[2].id(), actualItem.entry().originId());
        Assert.assertEquals(rangeEntry.columns(), actualItem.entry().columns());
    }

    @Test
    public void testSerializeRegularIndexMutation() {
        FakeObjects objects = new FakeObjects();
        Id baseId = IdGenerator.of(1L);
        Id datePk = IdGenerator.of(2L);
        Id namePk = IdGenerator.of(3L);
        objects.newPropertyKey(datePk, "created", DataType.DATE, Cardinality.SINGLE);
        objects.newPropertyKey(namePk, "name", DataType.TEXT, Cardinality.SINGLE);
        objects.newVertexLabel(baseId, "person", IdStrategy.CUSTOMIZE_NUMBER, datePk, namePk);

        IndexLabel rangeLabel = objects.newIndexLabel(IdGenerator.of(4L), "by-created",
                                                      HugeType.VERTEX_LABEL, baseId,
                                                      IndexType.RANGE_LONG, datePk);
        IndexLabel secondaryLabel = objects.newIndexLabel(IdGenerator.of(5L), "by-name",
                                                          HugeType.VERTEX_LABEL, baseId,
                                                          IndexType.SECONDARY, namePk);

        BinarySerializer serializer = new BinarySerializer();
        Index rangeIndex = new Index(objects.graph(), rangeLabel);
        rangeIndex.fieldValues(1700000000000L);
        rangeIndex.elementIds(IdGenerator.of(100L));
        BackendEntry rangeEntry = serializer.writeIndex(rangeIndex);

        Index secondaryIndex = new Index(objects.graph(), secondaryLabel);
        secondaryIndex.fieldValues("marko");
        secondaryIndex.elementIds(IdGenerator.of(101L));
        BackendEntry secondaryEntry = serializer.writeIndex(secondaryIndex);

        for (Action action : new Action[]{Action.APPEND, Action.ELIMINATE}) {
            BackendMutation origin = new BackendMutation();
            origin.add(rangeEntry, action);
            origin.add(secondaryEntry, action);

            BackendMutation actual = StoreSerializer.readMutation(
                    BytesBuffer.wrap(StoreSerializer.writeMutation(origin)));
            Assert.assertEquals(2, actual.size());

            BackendAction rangeItem = actual.mutation(HugeType.RANGE_LONG_INDEX).next();
            Assert.assertEquals(action, rangeItem.action());
            Assert.assertEquals(rangeEntry.id(), rangeItem.entry().id());
            Assert.assertEquals(rangeEntry.subId(), rangeItem.entry().subId());
            Assert.assertEquals(rangeEntry.columns(), rangeItem.entry().columns());
            Assert.assertTrue(rangeItem.entry().belongToMe(
                    rangeItem.entry().columns().iterator().next()));

            BackendAction secondaryItem = actual.mutation(HugeType.SECONDARY_INDEX).next();
            Assert.assertEquals(action, secondaryItem.action());
            Assert.assertEquals(secondaryEntry.originId(), secondaryItem.entry().originId());
            Assert.assertEquals(secondaryEntry.subId(), secondaryItem.entry().subId());
            Assert.assertEquals(secondaryEntry.columns(), secondaryItem.entry().columns());
            Assert.assertTrue(secondaryItem.entry().belongToMe(
                    secondaryItem.entry().columns().iterator().next()));
        }
    }

    @Test
    public void testSerializeSchemaAndGraphDeletionPreservesOriginId() {
        BinarySerializer serializer = new BinarySerializer();
        Id indexLabelId = IdGenerator.of(3L);
        Id vertexId = IdGenerator.of(42L);
        BackendEntry indexLabelEntry = serializer.writeId(HugeType.INDEX_LABEL, indexLabelId);
        BackendEntry vertexEntry = serializer.writeId(HugeType.VERTEX, vertexId);

        BackendMutation origin = new BackendMutation();
        origin.add(indexLabelEntry, Action.DELETE);
        origin.add(vertexEntry, Action.DELETE);

        BackendMutation actual = StoreSerializer.readMutation(
                BytesBuffer.wrap(StoreSerializer.writeMutation(origin)));
        Assert.assertEquals(2, actual.size());

        BackendAction actualLabel = actual.mutation(HugeType.INDEX_LABEL).next();
        Assert.assertEquals(Action.DELETE, actualLabel.action());
        Assert.assertEquals(indexLabelEntry.id(), actualLabel.entry().id());
        Assert.assertEquals(indexLabelId, actualLabel.entry().originId());

        BackendAction actualVertex = actual.mutation(HugeType.VERTEX).next();
        Assert.assertEquals(Action.DELETE, actualVertex.action());
        Assert.assertEquals(vertexEntry.id(), actualVertex.entry().id());
        Assert.assertEquals(vertexId, actualVertex.entry().originId());
    }
}
