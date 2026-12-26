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

package org.apache.hugegraph.struct.schema;

import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.AggregateType;
import org.apache.hugegraph.type.define.Cardinality;
import org.apache.hugegraph.type.define.DataType;
import org.apache.hugegraph.type.define.Frequency;
import org.apache.hugegraph.type.define.IdStrategy;
import org.apache.hugegraph.type.define.IndexType;
import org.apache.hugegraph.type.define.SchemaStatus;
import org.apache.hugegraph.util.DateUtil;
import org.junit.Assert;
import org.junit.Test;

public class SchemaElementTest {

    private static final String CREATE_TIME = "2026-05-14 10:11:12.345";

    @Test
    public void testCreateTimeNormalizationAtSharedBoundary() {
        PropertyKey key = new PropertyKey(null, IdGenerator.of(1), "created");
        key.userdata(Userdata.CREATE_TIME, CREATE_TIME);
        Assert.assertEquals(DateUtil.parse(CREATE_TIME),
                            key.userdata().get(Userdata.CREATE_TIME));

        Date date = DateUtil.now();
        key.userdata(Userdata.CREATE_TIME, date);
        Assert.assertSame(date, key.userdata().get(Userdata.CREATE_TIME));
        key.userdata(Userdata.CREATE_TIME, "");
        Assert.assertEquals("", key.userdata().get(Userdata.CREATE_TIME));
        key.userdata("note", CREATE_TIME);
        Assert.assertEquals(CREATE_TIME, key.userdata().get("note"));
    }

    @Test
    public void testPersistedSchemaUserdataRestoresDate() {
        Map<String, Object> userdata = new HashMap<>();
        userdata.put(Userdata.CREATE_TIME, CREATE_TIME);
        userdata.put("count", 42);
        Map<String, Object> serialized = new HashMap<>();
        serialized.put(VertexLabel.P.ID, 1);
        serialized.put(VertexLabel.P.NAME, "person");
        serialized.put(VertexLabel.P.STATUS, SchemaStatus.CREATED.string());
        serialized.put(VertexLabel.P.USERDATA, userdata);

        VertexLabel label = VertexLabel.fromMap(serialized, null);
        Assert.assertEquals(DateUtil.parse(CREATE_TIME),
                            label.userdata().get(Userdata.CREATE_TIME));
        Assert.assertEquals(42, label.userdata().get("count"));
        Assert.assertEquals(SchemaStatus.CREATED, label.status());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testInvalidCreateTimeRejected() {
        Userdata userdata = new Userdata();
        userdata.put(Userdata.CREATE_TIME, "not-a-date");
    }

    @Test(expected = IllegalArgumentException.class)
    public void testNullBulkUserdataRejected() {
        new PropertyKey(null, IdGenerator.of(1), "created").userdata((Userdata) null);
    }

    @Test
    public void testCopyPreservesIdentityAndStatus() {
        PropertyKey key = new PropertyKey(null, IdGenerator.of(1), "created");
        key.userdata("note", "unchanged");
        key.status(SchemaStatus.CREATING);
        SchemaElement copy = key.copy();
        Assert.assertNotSame(key, copy);
        Assert.assertEquals(key, copy);
        Assert.assertEquals(key.hashCode(), copy.hashCode());
        Assert.assertEquals(key.status(), copy.status());
        Assert.assertEquals(key.userdata(), copy.userdata());
    }

    @Test
    public void testUpdateDoesNotChangeCollectionsInUse() {
        EdgeLabel label = new EdgeLabel(null, IdGenerator.of(1), "knows");
        Id a = IdGenerator.of(2);
        Id b = IdGenerator.of(3);
        Id c = IdGenerator.of(4);

        assertReplaced(label::properties, Set.of(),
                       () -> label.property(a), Set.of(a));
        assertReplaced(label::properties, Set.of(a),
                       () -> label.properties(b, c), Set.of(a, b, c));
        assertReplaced(label::nullableKeys, Set.of(),
                       () -> label.nullableKey(a), Set.of(a));
        assertReplaced(label::nullableKeys, Set.of(a),
                       () -> label.nullableKeys(b, c), Set.of(a, b, c));
        assertReplaced(label::indexLabels, Set.of(),
                       () -> label.addIndexLabels(a, b), Set.of(a, b));
        assertReplaced(label::indexLabels, Set.of(a, b),
                       () -> label.addIndexLabel(c), Set.of(a, b, c));
        assertReplaced(label::indexLabels, Set.of(a, b, c),
                       () -> label.removeIndexLabel(b), Set.of(a, c));
        assertReplaced(label::links, Set.of(),
                       () -> label.links(Pair.of(a, b)), Set.of(Pair.of(a, b)));
        assertReplaced(label::sortKeys, List.of(),
                       () -> label.sortKey(a), List.of(a));
        assertReplaced(label::sortKeys, List.of(a),
                       () -> label.sortKeys(b, c), List.of(a, b, c));

        Supplier<Collection<String>> keys = () -> label.userdata().keySet();
        assertReplaced(keys, Set.of(),
                       () -> label.userdata("k1", 1), Set.of("k1"));
        assertReplaced(keys, Set.of("k1"),
                       () -> label.userdata(Map.of("k2", 2, "k3", 3)),
                       Set.of("k1", "k2", "k3"));
        assertReplaced(keys, Set.of("k1", "k2", "k3"),
                       () -> label.removeUserdata("k1"), Set.of("k2", "k3"));
        assertReplaced(keys, Set.of("k2", "k3"),
                       () -> label.removeUserdata(new Userdata(Map.of("k2", ""))),
                       Set.of("k3"));
    }

    @Test
    public void testPersistedPropertyKeyDecodesAcrossLocales() {
        Map<String, Object> record = Map.of(PropertyKey.P.ID, 1,
                                            PropertyKey.P.NAME, "quantity",
                                            PropertyKey.P.STATUS, "creating",
                                            PropertyKey.P.DATA_TYPE, "int",
                                            PropertyKey.P.AGGREGATE_TYPE, "min",
                                            PropertyKey.P.CARDINALITY, "single");

        assertAcrossLocales(() -> {
            PropertyKey key = PropertyKey.fromMap(record, null);
            Assert.assertEquals(SchemaStatus.CREATING, key.status());
            Assert.assertEquals(DataType.INT, key.dataType());
            Assert.assertEquals(AggregateType.MIN, key.aggregateType());
            Assert.assertEquals(Cardinality.SINGLE, key.cardinality());
        });
    }

    @Test
    public void testPersistedVertexLabelDecodesAcrossLocales() {
        Map<String, Object> record = Map.of(VertexLabel.P.ID, 1,
                                            VertexLabel.P.NAME, "person",
                                            VertexLabel.P.STATUS, "creating",
                                            VertexLabel.P.ID_STRATEGY, "primary_key");

        assertAcrossLocales(() -> {
            VertexLabel label = VertexLabel.fromMap(record, null);
            Assert.assertEquals(SchemaStatus.CREATING, label.status());
            Assert.assertEquals(IdStrategy.PRIMARY_KEY, label.idStrategy());
        });
    }

    @Test
    public void testPersistedEdgeLabelDecodesAcrossLocales() {
        Map<String, Object> record = Map.of(EdgeLabel.P.ID, 1,
                                            EdgeLabel.P.NAME, "knows",
                                            EdgeLabel.P.STATUS, "creating",
                                            EdgeLabel.P.FREQUENCY, "single");

        assertAcrossLocales(() -> {
            EdgeLabel label = EdgeLabel.fromMap(record, null);
            Assert.assertEquals(SchemaStatus.CREATING, label.status());
            Assert.assertEquals(Frequency.SINGLE, label.frequency());
        });
    }

    @Test
    public void testPersistedIndexLabelDecodesAcrossLocales() {
        Map<String, Object> record = Map.of(IndexLabel.P.ID, 1,
                                            IndexLabel.P.NAME, "by_email",
                                            IndexLabel.P.STATUS, "creating",
                                            IndexLabel.P.BASE_TYPE, "vertex_label",
                                            IndexLabel.P.BASE_VALUE, "2",
                                            IndexLabel.P.INDEX_TYPE, "unique");

        assertAcrossLocales(() -> {
            IndexLabel label = IndexLabel.fromMap(record, null);
            Assert.assertEquals(SchemaStatus.CREATING, label.status());
            Assert.assertEquals(HugeType.VERTEX_LABEL, label.baseType());
            Assert.assertEquals(IdGenerator.of(2), label.baseValue());
            Assert.assertEquals(IndexType.UNIQUE, label.indexType());
        });
    }

    private static <T> void assertReplaced(Supplier<? extends Collection<T>> field,
                                           Collection<T> before, Runnable update,
                                           Collection<T> after) {
        Collection<T> inUse = field.get();
        update.run();
        Assert.assertEquals(before, inUse);
        Assert.assertEquals(after, field.get());
    }

    private static void assertAcrossLocales(Runnable assertions) {
        Locale original = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            Locale.setDefault(Locale.ROOT);
            assertions.run();
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertions.run();
        } finally {
            Locale.setDefault(original);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }
}
