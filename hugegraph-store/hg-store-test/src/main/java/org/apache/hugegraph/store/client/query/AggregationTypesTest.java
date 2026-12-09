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


package org.apache.hugegraph.store.client.query;

import static org.apache.hugegraph.store.constant.HugeServerTables.VERTEX_TABLE;
import static org.apache.hugegraph.store.grpc.query.AggregationType.AVG;
import static org.apache.hugegraph.store.grpc.query.AggregationType.COUNT;
import static org.apache.hugegraph.store.grpc.query.AggregationType.MAX;
import static org.apache.hugegraph.store.grpc.query.AggregationType.MIN;
import static org.apache.hugegraph.store.grpc.query.AggregationType.SUM;
import static org.apache.hugegraph.store.query.func.AggregationFunctionParam.FieldType.DOUBLE;
import static org.apache.hugegraph.store.query.func.AggregationFunctionParam.FieldType.FLOAT;
import static org.apache.hugegraph.store.query.func.AggregationFunctionParam.FieldType.INTEGER;
import static org.apache.hugegraph.store.query.func.AggregationFunctionParam.FieldType.STRING;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.rocksdb.access.RocksDBSession.BackendColumn;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.grpc.query.AggregateFunc;
import org.apache.hugegraph.store.grpc.query.AggregationType;
import org.apache.hugegraph.store.grpc.query.QueryRequest;
import org.apache.hugegraph.store.node.grpc.query.QueryStages;
import org.apache.hugegraph.store.node.grpc.query.QueryUtil;
import org.apache.hugegraph.store.node.grpc.query.model.PipelineResult;
import org.apache.hugegraph.store.query.KvSerializer;
import org.apache.hugegraph.store.query.Tuple2;
import org.apache.hugegraph.store.query.func.AggregationFunctionParam;
import org.apache.hugegraph.store.query.func.AggregationFunctionParam.FieldType;
import org.apache.hugegraph.store.query.func.AggregationFunctions;
import org.apache.hugegraph.store.util.MultiKv;
import org.apache.hugegraph.store.util.SortShuffle;
import org.apache.hugegraph.structure.KvElement;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.google.protobuf.ByteString;

public class AggregationTypesTest {

    private static final Id FIELD = IdGenerator.of(7);
    private static final String GROUP = "group";
    private static final HexFormat HEX = HexFormat.of();

    @Rule
    public TemporaryFolder directory = new TemporaryFolder();

    private String previousSortDirectory;

    @Before
    public void setUp() {
        this.previousSortDirectory = SortShuffle.getBasePath();
        SortShuffle.setBasePath(this.directory.getRoot().getAbsolutePath() + File.separator);
    }

    @After
    public void tearDown() {
        SortShuffle.setBasePath(this.previousSortDirectory);
    }

    @Test
    public void negativeDoubleMaximumSurvivesPartitionMerging() {
        byte[] left = aggregatePartition(MAX, DOUBLE, -12.0d, -9.0d);
        byte[] right = aggregatePartition(MAX, DOUBLE, -3.25d, -20.0d);
        assertEquals(-3.25d, queryResult(AggregationFunctionParam.ofMax(DOUBLE, FIELD), left, right));
    }

    @Test
    public void negativeFloatMaximumUsesThePromotedPartialBuffer() {
        byte[] left = aggregatePartition(MAX, FLOAT, -9.0f, -5.0f);
        byte[] right = aggregatePartition(MAX, FLOAT, -3.25f, -20.0f);
        assertEquals(10, Byte.toUnsignedInt(left[4]));
        assertEquals(-3.25d, queryResult(AggregationFunctionParam.ofMax(FLOAT, FIELD), left, right));
    }

    @Test
    public void floatSumMergesLegacyAndCurrentDoubleAccumulators() {
        byte[] previous = HEX.parseHex("000000010a3ff4000000000000");
        byte[] next = aggregatePartition(SUM, FLOAT, 1.5f, 1.0f);
        assertArrayEquals(HEX.parseHex("000000010a4004000000000000"), next);
        assertEquals(3.75d, queryResult(AggregationFunctionParam.ofSum(FLOAT, FIELD), previous, next));
        assertEquals(3.75d, queryResult(AggregationFunctionParam.ofSum(FLOAT, FIELD), next, previous));
    }

    @Test
    public void floatAverageCombinesUnequalPartitionCounts() {
        byte[] left = aggregatePartition(AVG, FLOAT, 1.5f, 2.5f);
        byte[] right = aggregatePartition(AVG, FLOAT, 5.0f);
        assertEquals(3.0d, queryResult(AggregationFunctionParam.ofAvg(FLOAT, FIELD), left, right));
    }

    @Test
    public void floatAverageSkipsMissingValuesAcrossPartitions() {
        var average = AggregationFunctionParam.ofAvg(FLOAT, FIELD);
        byte[] left = aggregatePartition(AVG, FLOAT, 1.5f, null, 2.5f);
        byte[] right = aggregatePartition(AVG, FLOAT, 5.0f);
        byte[] missing = aggregatePartition(AVG, FLOAT, (Object) null);
        assertEquals(2.0d, queryResult(average, left));
        assertEquals(Double.NaN, queryResult(average, missing));
        assertEquals(3.0d, queryResult(average, left, missing, right));
    }

    @Test
    public void schemaLabelGroupingRejectsPropertyAverageAndKeepsCount() throws Exception {
        var request = QueryRequest.newBuilder().setSampleFactor(1.0).setTable(VERTEX_TABLE)
                                  .setGroupBySchemaLabel(true);
        var average = AggregateFunc.newBuilder().setFuncType(AVG).setType(FLOAT.getGenericType())
                                   .setField(ByteString.copyFrom(new BytesBuffer().writeId(FIELD).bytes()));
        var failure = assertThrows(IllegalArgumentException.class,
                                   () -> QueryUtil.buildPlan(request.clone().addFunctions(average).build()));
        assertEquals("Schema-label grouping requires a single COUNT", failure.getMessage());
        var count = AggregateFunc.newBuilder().setFuncType(COUNT);
        assertThrows(IllegalArgumentException.class,
                     () -> QueryUtil.buildPlan(request.clone().addFunctions(count).addFunctions(count).build()));

        var plan = QueryUtil.buildPlan(request.addFunctions(count).build());
        try {
            var column = BackendColumn.of(new byte[]{1}, new BytesBuffer().writeId(IdGenerator.of(7L)).bytes());
            plan.execute(new PipelineResult(column));
            plan.execute(new PipelineResult(column));
            var rows = (Iterator<?>) plan.execute(PipelineResult.EMPTY);
            var group = ((PipelineResult) rows.next()).getKv();
            assertEquals(List.of(7L), group.getKeys());
            assertEquals(2L, queryResult(AggregationFunctionParam.ofCount(),
                                         KvSerializer.toBytes(group.getValues())));
        } finally {
            plan.clear();
        }
    }

    @Test
    public void floatMinimumReadsFractionalValuesAcrossPartitions() {
        byte[] left = aggregatePartition(MIN, FLOAT, 1.25f, -5.5f);
        byte[] right = aggregatePartition(MIN, FLOAT, -0.5f, -10.25f);
        assertEquals(-10.25d, queryResult(AggregationFunctionParam.ofMin(FLOAT, FIELD), left, right));
    }

    @Test
    public void stringMinimumMergesWithLegacyStringBuffersInLexicalOrder() {
        byte[] legacy = HEX.parseHex("000000010400000005616c706861");
        byte[] current = aggregatePartition(MIN, STRING, "z", "beta", "omega");
        assertArrayEquals(HEX.parseHex("00000001040000000462657461"), current);
        assertEquals("alpha", queryResult(AggregationFunctionParam.ofMin(STRING, FIELD), current, legacy));
        assertEquals("alpha", queryResult(AggregationFunctionParam.ofMin(STRING, FIELD), legacy, current));
    }

    @Test
    public void stringExtremaTreatAnEmptyPartitionAsAnIdentity() {
        byte[] empty = HEX.parseHex("000000017f");
        byte[] min = aggregatePartition(MIN, STRING, "a", null, "z");
        byte[] max = aggregatePartition(MAX, STRING, "a", null, "z");
        var minQuery = AggregationFunctionParam.ofMin(STRING, FIELD);
        var maxQuery = AggregationFunctionParam.ofMax(STRING, FIELD);
        assertArrayEquals(empty, aggregatePartition(MIN, STRING, (Object) null));
        assertArrayEquals(empty, aggregatePartition(MAX, STRING, (Object) null));
        assertEquals("a", queryResult(minQuery, empty, min, empty));
        assertEquals("z", queryResult(maxQuery, empty, max, empty));
        assertNull(queryResult(minQuery, empty, empty));
        assertNull(queryResult(maxQuery, empty, empty));
    }

    @Test
    public void emptyFloatingPointPartitionsAreNeutralAtTheNumericLimits() {
        var maxQuery = AggregationFunctionParam.ofMax(DOUBLE, FIELD);
        assertEquals(-5.0d, queryResult(maxQuery, aggregatePartition(MAX, DOUBLE, (Object) null),
                                        aggregatePartition(MAX, DOUBLE, -5.0d)));
        assertEquals(Double.NEGATIVE_INFINITY,
                     queryResult(maxQuery, aggregatePartition(MAX, DOUBLE, Double.NEGATIVE_INFINITY)));
        var minQuery = AggregationFunctionParam.ofMin(DOUBLE, FIELD);
        assertEquals(Double.POSITIVE_INFINITY,
                     queryResult(minQuery, aggregatePartition(MIN, DOUBLE, Double.POSITIVE_INFINITY)));
    }

    @Test
    public void floatingPointExtremaIgnoreNaNWhenNumericValuesExist() {
        var max = AggregationFunctionParam.ofMax(DOUBLE, FIELD);
        var min = AggregationFunctionParam.ofMin(FLOAT, FIELD);
        byte[] nanMax = aggregatePartition(MAX, DOUBLE, Double.NaN);
        byte[] nanMin = aggregatePartition(MIN, FLOAT, Float.NaN);
        byte[] numericMax = aggregatePartition(MAX, DOUBLE, Double.NaN, -7.0d, Double.NaN);
        byte[] numericMin = aggregatePartition(MIN, FLOAT, Float.NaN, 6.5f, Float.NaN);
        assertEquals(-7.0d, queryResult(max, nanMax, numericMax));
        assertEquals(-7.0d, queryResult(max, numericMax, nanMax));
        assertEquals(6.5d, queryResult(min, nanMin, numericMin));
        assertEquals(6.5d, queryResult(min, numericMin, nanMin));
        assertEquals(Double.NaN, queryResult(max, nanMax, nanMax));
        assertEquals(Double.NaN, queryResult(min, nanMin, nanMin));
    }

    @Test
    public void floatingPointMaximumPrefersPositiveZeroInBothOrders() {
        var max = AggregationFunctionParam.ofMax(DOUBLE, FIELD);
        byte[] negative = aggregatePartition(MAX, DOUBLE, -0.0d);
        byte[] positive = aggregatePartition(MAX, DOUBLE, 0.0d);
        assertEquals(0.0d, queryResult(max, negative, positive));
        assertEquals(0.0d, queryResult(max, positive, negative));
        assertEquals(0.0d, queryResult(max, aggregatePartition(MAX, DOUBLE, -0.0d, 0.0d)));
        assertEquals(0.0d, queryResult(max, aggregatePartition(MAX, DOUBLE, 0.0d, -0.0d)));
    }

    @Test
    public void floatingPointMinimumPrefersNegativeZeroInBothOrders() {
        var min = AggregationFunctionParam.ofMin(FLOAT, FIELD);
        byte[] negative = aggregatePartition(MIN, FLOAT, -0.0f);
        byte[] positive = aggregatePartition(MIN, FLOAT, 0.0f);
        assertEquals(-0.0d, queryResult(min, positive, negative));
        assertEquals(-0.0d, queryResult(min, negative, positive));
        assertEquals(-0.0d, queryResult(min, aggregatePartition(MIN, FLOAT, 0.0f, -0.0f)));
        assertEquals(-0.0d, queryResult(min, aggregatePartition(MIN, FLOAT, -0.0f, 0.0f)));
    }

    @Test
    public void floatingPointPartitionsPreserveInfinityWithEmptyNeighbors() {
        var max = AggregationFunctionParam.ofMax(FLOAT, FIELD);
        var min = AggregationFunctionParam.ofMin(DOUBLE, FIELD);
        byte[] emptyMax = aggregatePartition(MAX, FLOAT, (Object) null);
        byte[] emptyMin = aggregatePartition(MIN, DOUBLE, (Object) null);
        assertEquals(Double.NEGATIVE_INFINITY,
                     queryResult(max, emptyMax, aggregatePartition(MAX, FLOAT, Float.NEGATIVE_INFINITY)));
        assertEquals(Double.POSITIVE_INFINITY,
                     queryResult(min, aggregatePartition(MIN, DOUBLE, Double.POSITIVE_INFINITY), emptyMin));
        assertEquals(Double.NaN, queryResult(max, emptyMax, emptyMax));
        assertEquals(Double.NaN, queryResult(min, emptyMin, emptyMin));
    }

    @Test
    public void explicitFloatAccumulatorAlsoUsesTheNegativeLimit() {
        var max = new AggregationFunctions.MaxFunction<Float, Float>(() -> 0.0f);
        max.iterate(-9.5f);
        max.iterate(-4.0f);
        assertEquals(Float.valueOf(-4.0f), max.reduce());
    }

    @Test
    public void explicitFloatMinimumAcceptsPositiveInfinity() {
        var min = new AggregationFunctions.MinFunction<Float, Float>(() -> 0.0f);
        min.iterate(Float.POSITIVE_INFINITY);
        assertEquals(Float.valueOf(Float.POSITIVE_INFINITY), min.reduce());
    }

    @Test
    public void integerAndDoubleSumsKeepTheirExistingResultTypes() {
        assertEquals(12, queryResult(AggregationFunctionParam.ofSum(INTEGER, FIELD),
                                     aggregatePartition(SUM, INTEGER, 4, 7),
                                     aggregatePartition(SUM, INTEGER, 1)));
        assertEquals(12.5d, queryResult(AggregationFunctionParam.ofSum(DOUBLE, FIELD),
                                        aggregatePartition(SUM, DOUBLE, 4.5d, 7.0d),
                                        aggregatePartition(SUM, DOUBLE, 1.0d)));
    }

    @Test
    public void mixedAggregationRowsKeepTypesAndFunctionOrder() {
        var serverFunctions = List.of(Tuple2.of(SUM, FLOAT.getGenericType()),
                                      Tuple2.of(MAX, DOUBLE.getGenericType()),
                                      Tuple2.of(MIN, STRING.getGenericType()));
        var clientFunctions = List.of(AggregationFunctionParam.ofSum(FLOAT, FIELD),
                                      AggregationFunctionParam.ofMax(DOUBLE, FIELD),
                                      AggregationFunctionParam.ofMin(STRING, FIELD));
        byte[] left = aggregatePartition(serverFunctions, List.of(List.of(1.25f, -4.0d, "zebra")));
        byte[] right = aggregatePartition(serverFunctions, List.of(List.of(2.5f, -2.0d, "alpha")));
        assertEquals(10, Byte.toUnsignedInt(left[4]));
        assertEquals(10, Byte.toUnsignedInt(left[13]));
        assertEquals(4, Byte.toUnsignedInt(left[22]));
        assertEquals(List.of(3.75d, -2.0d, "alpha"), queryResults(clientFunctions, left, right));
    }

    @Test
    public void parallelPartitionsKeepBothExtremaOfSharedGroups() throws Exception {
        var stage = QueryStages.ofAggStage();
        var functions = List.of(Tuple2.of(MAX, DOUBLE.getGenericType()),
                                Tuple2.of(MIN, STRING.getGenericType()));
        stage.init(new ArrayList<>(functions));
        var workers = Executors.newFixedThreadPool(4);
        var barrier = new CyclicBarrier(4);
        int groups = 256;
        record Extrema(double maximum, String minimum) {}
        var inputs = List.of(new Extrema(-3.0d, "omega"), new Extrema(-20.0d, "alpha"),
                             new Extrema(-7.0d, "beta"), new Extrema(-13.0d, "zeta"));
        try {
            var futures = inputs.stream().map(input -> workers.submit(() -> {
                for (int group = 0; group < groups; group++) {
                    barrier.await(5, TimeUnit.SECONDS);
                    stage.handleIterator(new PipelineResult(
                            MultiKv.of(List.of(group), List.of(input.maximum(), input.minimum()))));
                }
                return null;
            })).toList();
            for (var future : futures) {
                future.get(15, TimeUnit.SECONDS);
            }

            var rows = stage.handleIterator(PipelineResult.EMPTY);
            int seen = 0;
            while (rows.hasNext()) {
                var row = rows.next();
                if (row.isEmpty()) {
                    break;
                }
                byte[] partial = KvSerializer.toBytes(row.getKv().getValues());
                assertEquals(List.of(-3.0d, "alpha"), queryResults(
                        List.of(AggregationFunctionParam.ofMax(DOUBLE, FIELD),
                                AggregationFunctionParam.ofMin(STRING, FIELD)), partial));
                seen++;
            }
            assertEquals(groups, seen);
        } finally {
            workers.shutdownNow();
            stage.close();
        }
    }

    @Test
    public void scanWithNoRowsProducesNoGroup() {
        var stage = QueryStages.ofAggStage();
        stage.init(new ArrayList<>(List.of(Tuple2.of(MIN, STRING.getGenericType()))));
        try {
            var rows = stage.handleIterator(PipelineResult.EMPTY);
            assertTrue(rows.hasNext());
            assertTrue(rows.next().isEmpty());
            assertFalse(rows.hasNext());
        } finally {
            stage.close();
        }
        try (var result = new StreamFinalAggregationIterator<KvElement>(rowIterator(List.of()),
                                        List.of(AggregationFunctionParam.ofMin(STRING, FIELD)))) {
            assertFalse(result.hasNext());
        }
    }

    private static byte[] aggregatePartition(AggregationType operation, FieldType type, Object... records) {
        var rows = Arrays.stream(records).map(Collections::singletonList).toList();
        return aggregatePartition(List.of(Tuple2.of(operation, type.getGenericType())), rows);
    }

    private static byte[] aggregatePartition(List<Tuple2<AggregationType, String>> functions,
                                             List<List<Object>> records) {
        var stage = QueryStages.ofAggStage();
        stage.init(new ArrayList<>(functions));
        try {
            for (List<Object> record : records) {
                MultiKv row = MultiKv.of(List.of(GROUP), record);
                stage.handleIterator(new PipelineResult(row));
            }
            return KvSerializer.toBytes(stage.handleIterator(PipelineResult.EMPTY).next().getKv().getValues());
        } finally {
            stage.close();
        }
    }

    private static Object queryResult(AggregationFunctionParam function, byte[]... partitions) {
        return queryResults(List.of(function), partitions).get(0);
    }

    private static List<Object> queryResults(List<AggregationFunctionParam> functions, byte[]... partitions) {
        List<KvElement> rows = new ArrayList<>();
        for (byte[] bytes : partitions) {
            rows.add(KvElement.of(List.of(GROUP), KvSerializer.fromObjectBytes(bytes)));
        }
        try (var result = new StreamFinalAggregationIterator<KvElement>(rowIterator(rows), functions)) {
            assertTrue(result.hasNext());
            KvElement group = result.next();
            assertEquals(List.of(GROUP), group.getKeys());
            assertEquals(functions.size(), group.getValues().size());
            assertFalse(result.hasNext());
            return group.getValues();
        }
    }

    private static HgKvIterator<KvElement> rowIterator(List<KvElement> rows) {
        var iterator = rows.iterator();
        return new HgKvIterator<>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public KvElement next() {
                return iterator.next();
            }
        };
    }
}
