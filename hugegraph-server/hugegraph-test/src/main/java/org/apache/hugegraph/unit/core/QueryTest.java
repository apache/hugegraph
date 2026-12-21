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

package org.apache.hugegraph.unit.core;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.List;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.StandardHugeGraph;
import org.apache.hugegraph.backend.query.QueryResults;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.exception.LimitExceedException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.query.Aggregate.AggregateFunc;
import org.apache.hugegraph.query.Condition;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.IdPrefixQuery;
import org.apache.hugegraph.query.IdQuery;
import org.apache.hugegraph.query.IdRangeQuery;
import org.apache.hugegraph.query.Query.Order;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.unit.FakeObjects;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

public class QueryTest {

    @Before
    public void setUp() throws Exception {
        resetDefaultCapacity();
    }

    @After
    public void tearDown() throws Exception {
        resetDefaultCapacity();
    }

    private static void resetDefaultCapacity() throws Exception {
        Field global = Query.class.getDeclaredField("configuredDefaultCapacity");
        global.setAccessible(true);
        global.set(null, null);

        Field pending = Query.class.getDeclaredField("pendingDefaultCapacity");
        pending.setAccessible(true);
        pending.set(null, null);

        Field pendingCount = Query.class.getDeclaredField(
                "pendingDefaultCapacityCount");
        pendingCount.setAccessible(true);
        pendingCount.setInt(null, 0);

        Field context = Query.class.getDeclaredField("CAPACITY_CONTEXT");
        context.setAccessible(true);
        ((ThreadLocal<?>) context.get(null)).remove();
    }

    @Test
    public void testContainsConditionOverloadVisibility() throws Exception {
        Assert.assertThrows(NoSuchMethodException.class,
                            () -> ConditionQuery.class.getMethod("containsCondition", Object.class));
        Assert.assertTrue(Modifier.isPrivate(ConditionQuery.class
                .getDeclaredMethod("containsCondition", Object.class).getModifiers()));
        Assert.assertTrue(Modifier.isPublic(ConditionQuery.class
                .getMethod("containsCondition", HugeKeys.class).getModifiers()));
        Assert.assertTrue(Modifier.isPublic(ConditionQuery.class
                .getMethod("containsCondition", Condition.RelationType.class).getModifiers()));

        ConditionQuery query = new ConditionQuery(HugeType.VERTEX);
        query.eq(HugeKeys.LABEL, IdGenerator.of(1L));
        Assert.assertTrue(query.containsCondition(HugeKeys.LABEL));
        Assert.assertFalse(query.containsCondition(HugeKeys.NAME));
        Assert.assertTrue(query.containsCondition(Condition.RelationType.EQ));
        Assert.assertFalse(query.containsCondition(Condition.RelationType.IN));
    }

    @Test
    public void testOrderBy() {
        Query query = new Query(HugeType.VERTEX);
        Assert.assertTrue(query.orders().isEmpty());

        query.order(HugeKeys.NAME, Order.ASC);
        Assert.assertEquals(ImmutableMap.of(HugeKeys.NAME, Order.ASC),
                            query.orders());
    }

    @Test
    public void testConditionWithoutLabel() {
        ConditionQuery query = new ConditionQuery(HugeType.EDGE);

        Assert.assertFalse(query.containsCondition(HugeKeys.LABEL));
        Assert.assertFalse(query.containsConditionValues(HugeKeys.LABEL));
        Assert.assertEquals(ImmutableSet.of(),
                            query.conditionValues(HugeKeys.LABEL));
        Assert.assertNull(query.singleConditionValueOrNull(HugeKeys.LABEL));
        Assert.assertNull(query.conditionValue(HugeKeys.LABEL));
        Assert.assertNull(query.condition(HugeKeys.LABEL));
    }

    @Test
    public void testConditionWithEqAndIn() {
        Id label1 = IdGenerator.of(1);
        Id label2 = IdGenerator.of(2);

        ConditionQuery query = new ConditionQuery(HugeType.EDGE);
        query.eq(HugeKeys.LABEL, label1);
        query.query(Condition.in(HugeKeys.LABEL,
                                 ImmutableList.of(label1, label2)));

        Assert.assertTrue(query.containsCondition(HugeKeys.LABEL));
        Assert.assertTrue(query.containsConditionValues(HugeKeys.LABEL));
        Assert.assertEquals(ImmutableSet.of(label1),
                            query.conditionValues(HugeKeys.LABEL));
        Assert.assertEquals(label1,
                            query.singleConditionValueOrNull(HugeKeys.LABEL));
        Assert.assertEquals(label1, query.conditionValue(HugeKeys.LABEL));
        Assert.assertEquals(label1, query.condition(HugeKeys.LABEL));
    }

    @Test
    public void testConditionWithSingleInValues() {
        Id label1 = IdGenerator.of(1);
        Id label2 = IdGenerator.of(2);

        ConditionQuery query = new ConditionQuery(HugeType.EDGE);
        query.query(Condition.in(HugeKeys.LABEL,
                                 ImmutableList.of(label1, label2)));

        Assert.assertTrue(query.containsCondition(HugeKeys.LABEL));
        Assert.assertTrue(query.containsConditionValues(HugeKeys.LABEL));
        Assert.assertEquals(ImmutableSet.of(label1, label2),
                            query.conditionValues(HugeKeys.LABEL));
        Assert.assertNull(query.singleConditionValueOrNull(HugeKeys.LABEL));
        Assert.assertThrows(IllegalStateException.class,
                            () -> query.conditionValue(HugeKeys.LABEL),
                            e -> Assert.assertContains("Illegal key 'LABEL'",
                                                       e.getMessage()));
        Assert.assertEquals(ImmutableList.of(label1, label2),
                            query.condition(HugeKeys.LABEL));
    }

    @Test
    public void testConditionWithEmptyInValues() {
        ConditionQuery query = new ConditionQuery(HugeType.EDGE);
        query.query(Condition.in(HugeKeys.LABEL, ImmutableList.of()));

        Assert.assertTrue(query.containsCondition(HugeKeys.LABEL));
        Assert.assertTrue(query.containsConditionValues(HugeKeys.LABEL));
        Assert.assertEquals(ImmutableSet.of(),
                            query.conditionValues(HugeKeys.LABEL));
        Assert.assertNull(query.singleConditionValueOrNull(HugeKeys.LABEL));
        Assert.assertNull(query.conditionValue(HugeKeys.LABEL));
        Assert.assertEquals(ImmutableList.of(),
                            query.condition(HugeKeys.LABEL));
    }

    @Test
    public void testConditionWithSingletonAndDuplicateInValues() {
        Id label = IdGenerator.of(1);
        for (List<Id> values : ImmutableList.of(ImmutableList.of(label),
                                                ImmutableList.of(label, label))) {
            ConditionQuery query = new ConditionQuery(HugeType.EDGE);
            query.query(Condition.in(HugeKeys.LABEL, values));
            Assert.assertEquals(values, query.condition(HugeKeys.LABEL));
            Assert.assertEquals(ImmutableSet.of(label), query.conditionValues(HugeKeys.LABEL));
            Assert.assertEquals(label, query.conditionValue(HugeKeys.LABEL));
            Assert.assertEquals(label, query.singleConditionValueOrNull(HugeKeys.LABEL));
        }
    }

    @Test
    public void testConditionWithConflictingEqAndIn() {
        Id label1 = IdGenerator.of(1);
        Id label2 = IdGenerator.of(2);
        Id label3 = IdGenerator.of(3);

        ConditionQuery query = new ConditionQuery(HugeType.EDGE);
        query.eq(HugeKeys.LABEL, label1);
        query.eq(HugeKeys.LABEL, label2);
        query.query(Condition.in(HugeKeys.LABEL,
                                 ImmutableList.of(label1, label3)));

        Assert.assertTrue(query.containsCondition(HugeKeys.LABEL));
        Assert.assertTrue(query.containsConditionValues(HugeKeys.LABEL));
        Assert.assertEquals(ImmutableSet.of(),
                            query.conditionValues(HugeKeys.LABEL));
        Assert.assertNull(query.singleConditionValueOrNull(HugeKeys.LABEL));
        Assert.assertNull(query.conditionValue(HugeKeys.LABEL));
        Assert.assertNull(query.condition(HugeKeys.LABEL));
    }

    @Test
    public void testConditionWithNonEqInLabel() {
        Id label = IdGenerator.of(1);

        ConditionQuery query = new ConditionQuery(HugeType.EDGE);
        query.neq(HugeKeys.LABEL, label);

        Assert.assertTrue(query.containsCondition(HugeKeys.LABEL));
        Assert.assertFalse(query.containsConditionValues(HugeKeys.LABEL));
        Assert.assertTrue(query.hasNeqCondition());
        Assert.assertEquals(ImmutableSet.of(),
                            query.conditionValues(HugeKeys.LABEL));
        Assert.assertNull(query.singleConditionValueOrNull(HugeKeys.LABEL));
        Assert.assertNull(query.conditionValue(HugeKeys.LABEL));
        Assert.assertNull(query.condition(HugeKeys.LABEL));
    }

    @Test
    public void testConditionWithMultipleMatchedInValues() {
        Id label1 = IdGenerator.of(1);
        Id label2 = IdGenerator.of(2);
        Id label3 = IdGenerator.of(3);
        Id label4 = IdGenerator.of(4);

        ConditionQuery query = new ConditionQuery(HugeType.EDGE);
        query.query(Condition.in(HugeKeys.LABEL,
                                 ImmutableList.of(label1, label2, label3)));
        query.query(Condition.in(HugeKeys.LABEL,
                                 ImmutableList.of(label1, label2, label4)));

        Assert.assertTrue(query.containsCondition(HugeKeys.LABEL));
        Assert.assertTrue(query.containsConditionValues(HugeKeys.LABEL));
        Assert.assertEquals(ImmutableSet.of(label1, label2),
                            query.conditionValues(HugeKeys.LABEL));
        Assert.assertNull(query.singleConditionValueOrNull(HugeKeys.LABEL));
        Assert.assertThrows(IllegalStateException.class,
                            () -> query.conditionValue(HugeKeys.LABEL),
                            e -> Assert.assertContains("Illegal key 'LABEL'",
                                                       e.getMessage()));
        Assert.assertThrows(IllegalStateException.class,
                            () -> query.condition(HugeKeys.LABEL),
                            e -> Assert.assertContains("Illegal key 'LABEL'",
                                                       e.getMessage()));
    }

    @Test
    public void testSkipOffsetAcrossBatches() {
        Query query = new Query(HugeType.VERTEX);
        query.offset(6L);
        query.limit(2L);

        Assert.assertTrue(query.skipOffsetIfNeeded(
                ImmutableSet.of(0, 1, 2, 3)).isEmpty());
        Assert.assertEquals(4L, query.actualOffset());

        Assert.assertEquals(ImmutableSet.of(6, 7),
                            query.skipOffsetIfNeeded(
                                    ImmutableSet.of(4, 5, 6, 7)));
        Assert.assertEquals(6L, query.actualOffset());
    }

    @Test
    public void testToString() {
        Query query = new Query(HugeType.VERTEX);
        Assert.assertEquals("`Query * from VERTEX`", query.toString());

        query.page("p1");
        Assert.assertEquals("`Query * from VERTEX page 'p1'`",
                            query.toString());

        query = new Query(HugeType.VERTEX);
        query.limit(10L);
        Assert.assertEquals("`Query * from VERTEX limit 10`", query.toString());

        query = new Query(HugeType.VERTEX);
        query.aggregate(AggregateFunc.COUNT, null);
        query.limit(10L);
        Assert.assertEquals("`Query count(*) from VERTEX limit 10`",
                            query.toString());

        query = new Query(HugeType.VERTEX);
        query.aggregate(AggregateFunc.MAX, "age");
        query.limit(10L);
        Assert.assertEquals("`Query max(age) from VERTEX limit 10`",
                            query.toString());

        query = new Query(HugeType.VERTEX);
        query.page("p2");
        query.limit(10L);
        Assert.assertEquals("`Query * from VERTEX page 'p2', limit 10`",
                            query.toString());

        query = new Query(HugeType.VERTEX);
        query.page("p3");
        query.offset(100L);
        query.limit(10L);
        Assert.assertEquals("`Query * from VERTEX page 'p3', offset 100, " +
                            "limit 10`", query.toString());

        query = new Query(HugeType.VERTEX);
        query.page("");
        query.offset(100L);
        query.limit(10L);
        query.order(HugeKeys.NAME, Order.ASC);
        query.order(HugeKeys.FIELDS, Order.DESC);
        Assert.assertEquals("`Query * from VERTEX page '', offset 100, " +
                            "limit 10, order by {NAME=ASC, FIELDS=DESC}`",
                            query.toString());

        IdQuery query2 = new IdQuery(HugeType.VERTEX, IdGenerator.of(1));
        query2.query(IdGenerator.of(3));
        query2.limit(10L);
        Assert.assertEquals("`Query * from VERTEX limit 10 where id in [1, 3]`",
                            query2.toString());

        ConditionQuery query3 = new ConditionQuery(HugeType.EDGE);
        query3.eq(HugeKeys.LABEL, 3);
        query3.gt(HugeKeys.PROPERTIES, 10);
        query3.lt(HugeKeys.PROPERTIES, 18);
        query3.limit(10L);
        String qStr = query3.toString();
        Assert.assertTrue(qStr.contains("`Query * from EDGE limit 10 where ["));
        Assert.assertTrue(qStr.contains("LABEL == 3"));
        Assert.assertTrue(qStr.contains("PROPERTIES > 10"));
        Assert.assertTrue(qStr.contains("PROPERTIES < 18"));

        ConditionQuery query4 = new ConditionQuery(HugeType.EDGE);
        query4.query(ImmutableSet.of(IdGenerator.of(1), IdGenerator.of(3)));
        query4.eq(HugeKeys.LABEL, 3);
        query4.lt(HugeKeys.PROPERTIES, 18);
        query4.limit(10L);
        qStr = query4.toString();
        Assert.assertTrue(qStr.contains("`Query * from EDGE limit 10 " +
                                        "where id in [1, 3] and ["));
        Assert.assertTrue(qStr.contains("LABEL == 3"));
        Assert.assertTrue(qStr.contains("PROPERTIES < 18"));
    }

    @Test
    public void testToStringOfIdRangeQuery() {
        IdRangeQuery query = new IdRangeQuery(HugeType.EDGE,
                                              IdGenerator.of(1),
                                              IdGenerator.of(3));
        query.limit(5L);
        Assert.assertEquals("`Query * from EDGE limit 5 where id in range " +
                            "[1, 3)`", query.toString());

        query = new IdRangeQuery(HugeType.EDGE, query,
                                 IdGenerator.of(1), true,
                                 IdGenerator.of(3), true);
        Assert.assertEquals("`Query * from EDGE limit 5 where id in range " +
                            "[1, 3]`", query.toString());

        query = new IdRangeQuery(HugeType.EDGE, null,
                                 IdGenerator.of(1), false,
                                 IdGenerator.of(3), true);
        Assert.assertEquals("`Query * from EDGE where id in range (1, 3]`",
                            query.toString());
    }

    @Test
    public void testToStringOfIdPrefixQuery() {
        IdPrefixQuery query = new IdPrefixQuery(HugeType.EDGE,
                                                IdGenerator.of(1));
        query.limit(5L);
        Assert.assertEquals("`Query * from EDGE limit 5 where id prefix " +
                            "with 1`", query.toString());

        query = new IdPrefixQuery(query,
                                  IdGenerator.of(12),
                                  IdGenerator.of(1));
        Assert.assertEquals("`Query * from EDGE limit 5 where id prefix " +
                            "with 1 and start with 12(inclusive)`",
                            query.toString());

        query = new IdPrefixQuery(query,
                                  IdGenerator.of(12), false,
                                  IdGenerator.of(1));
        Assert.assertEquals("`Query * from EDGE limit 5 where id prefix " +
                            "with 1 and start with 12(exclusive)`",
                            query.toString());
    }

    @Test
    public void testDefaultCapacity() {
        Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());
        Assert.assertEquals(Query.DEFAULT_CAPACITY,
                            new Query(HugeType.VERTEX).capacity());

        long previous = Query.defaultCapacity(123L);
        try {
            Assert.assertEquals(123L, Query.defaultCapacity());
            Assert.assertEquals(123L, new Query(HugeType.VERTEX).capacity());
        } finally {
            Query.defaultCapacity(previous);
        }
        Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());
    }

    @Test
    public void testInitDefaultCapacity() {
        Query.initDefaultCapacity(1234L, true);
        Assert.assertEquals(1234L, Query.defaultCapacity());
        Assert.assertEquals(1234L, new Query(HugeType.VERTEX).capacity());

        Query.initDefaultCapacity(1234L, true);
        Query.initDefaultCapacity(4321L, false);
        Assert.assertEquals(1234L, Query.defaultCapacity());

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            Query.initDefaultCapacity(4321L, true);
        }, e -> Assert.assertContains("conflicting value 4321",
                                      e.getMessage()));

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            Query.initDefaultCapacity(0L, true);
        }, e -> Assert.assertContains("must be positive", e.getMessage()));
    }

    @Test
    public void testDefaultCapacityRestoreAfterConfiguredDefault() {
        long previous = Query.defaultCapacity(123L);
        Query.initDefaultCapacity(4321L, true);
        Assert.assertEquals(123L, Query.defaultCapacity());
        Assert.assertEquals(4321L, Query.processDefaultCapacity());

        Query.defaultCapacity(previous);
        Assert.assertEquals(4321L, Query.defaultCapacity());
        Assert.assertEquals(4321L,
                            new Query(HugeType.VERTEX).capacity());
    }

    @Test
    public void testDefaultCapacityReservations() {
        Query.DefaultCapacityReservation first =
                Query.reserveDefaultCapacity(1111L, true);
        Query.DefaultCapacityReservation same =
                Query.reserveDefaultCapacity(1111L, true);
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            Query.reserveDefaultCapacity(2222L, true);
        }, e -> Assert.assertContains("conflicting value 2222", e.getMessage()));
        Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());

        first.cancel();
        Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            Query.reserveDefaultCapacity(2222L, true);
        });

        same.cancel();
        Query.DefaultCapacityReservation retry =
                Query.reserveDefaultCapacity(2222L, true);
        Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());
        retry.commit();
        Assert.assertEquals(2222L, Query.defaultCapacity());

        Query.DefaultCapacityReservation duplicate =
                Query.reserveDefaultCapacity(2222L, true);
        duplicate.cancel();
        Assert.assertEquals(2222L, Query.defaultCapacity());
    }

    @Test
    public void testCheckForceCapacityUsesProcessDefaultCapacity() {
        Query.initDefaultCapacity(3L, true);

        Query.checkForceCapacity(3L);
        Assert.assertThrows(LimitExceedException.class, () -> {
            Query.checkForceCapacity(4L);
        }, e -> Assert.assertContains("must <= 3", e.getMessage()));

        long previous = Query.defaultCapacity(Query.NO_CAPACITY);
        try {
            Assert.assertThrows(LimitExceedException.class, () -> {
                Query.checkForceCapacity(4L);
            }, e -> Assert.assertContains("must <= 3", e.getMessage()));
        } finally {
            Query.defaultCapacity(previous);
        }
    }

    @Test
    public void testBigCapacityUsesProcessDefaultCapacity() {
        Query.initDefaultCapacity(3L, true);
        Query query = new Query(HugeType.VERTEX);
        query.capacity(4L);
        Assert.assertTrue(query.bigCapacity());

        long previous = Query.defaultCapacity(100L);
        try {
            Assert.assertTrue(query.bigCapacity());
        } finally {
            Query.defaultCapacity(previous);
        }
    }

    @Test
    public void testFailedGraphOpenDoesNotCommitDefaultCapacity()
            throws Exception {
        HugeConfig failedConfig = FakeObjects.newConfig();
        failedConfig.setProperty(CoreOptions.STORE.name(),
                                 "query_capacity_failed_open");
        failedConfig.setProperty(CoreOptions.BACKEND.name(),
                                 "unregistered_backend");
        failedConfig.setProperty(CoreOptions.QUERY_DEFAULT_CAPACITY.name(), 1111L);

        Assert.assertThrows(RuntimeException.class, () -> {
            HugeFactory.open(failedConfig);
        }, e -> Assert.assertContains("Failed to load backend store provider",
                                      e.getMessage()));
        Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());

        HugeConfig retryConfig = FakeObjects.newConfig();
        retryConfig.setProperty(CoreOptions.STORE.name(),
                                "query_capacity_retry_open");
        retryConfig.setProperty(CoreOptions.QUERY_DEFAULT_CAPACITY.name(), 2222L);
        HugeGraph graph = HugeFactory.open(retryConfig);
        try {
            Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());
            ((StandardHugeGraph) graph).commitQueryDefaultCapacity();
            Assert.assertEquals(2222L, Query.defaultCapacity());
            Assert.assertEquals(2222L,
                                new Query(HugeType.VERTEX).capacity());
        } finally {
            graph.close();
        }
    }

    @Test
    public void testToIListUsesProcessDefaultCapacityUnderJobOverride() {
        Query.initDefaultCapacity(2L, true);
        long previous = Query.defaultCapacity(Query.NO_CAPACITY);
        try {
            Assert.assertThrows(IllegalArgumentException.class, () -> {
                QueryResults.toList(ImmutableList.of(1, 2, 3).iterator());
            }, e -> Assert.assertContains("exceeded capacity 2", e.getMessage()));
        } finally {
            Query.defaultCapacity(previous);
        }
    }

    @Test
    public void testGraphConfigCapacityAppliesOnCommit() throws Exception {
        HugeConfig config = FakeObjects.newConfig();
        config.setProperty(CoreOptions.STORE.name(), "query_default_capacity");
        config.setProperty(CoreOptions.QUERY_DEFAULT_CAPACITY.name(), 4321L);

        HugeGraph graph = HugeFactory.open(config);
        try {
            Assert.assertEquals(Query.DEFAULT_CAPACITY, Query.defaultCapacity());
            ((StandardHugeGraph) graph).commitQueryDefaultCapacity();
            Assert.assertEquals(4321L, Query.defaultCapacity());
            Assert.assertEquals(4321L, new Query(HugeType.VERTEX).capacity());
        } finally {
            graph.close();
        }
    }
}
