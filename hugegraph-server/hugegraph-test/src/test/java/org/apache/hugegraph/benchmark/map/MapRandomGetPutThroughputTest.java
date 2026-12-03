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

package org.apache.hugegraph.benchmark.map;

import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.benchmark.BenchmarkConstants;
import org.apache.hugegraph.util.collection.IntMap;
import org.apache.hugegraph.util.collection.IntMapByDynamicHash;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.ThreadParams;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

@OutputTimeUnit(TimeUnit.MILLISECONDS)
@BenchmarkMode({Mode.Throughput})
@Warmup(iterations = 2, time = 1000, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 6, time = 1000, timeUnit = TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(2)
public class MapRandomGetPutThroughputTest {

    @Param(value = {"1000", "10000", "100000", "1000000"})
    private int MAP_CAPACITY;

    private ConcurrentHashMap<Integer, Integer> concurrentHashMapWithoutCap;

    private ConcurrentHashMap<Integer, Integer> concurrentHashMapWithCap;

    private IntMap intMapBySegmentsWithCap;

    private IntMap intMapByDynamicHashWithoutCap;

    private IntMap intMapByDynamicHashWithCap;

    private static final int THREAD_COUNT = 8;
    private static final int SEGMENT_LIMIT = 8;

    private static final String OUTPUT_FILE_NAME = "map_random_get_put_result.json";

    @Setup(Level.Trial)
    public void prepareMap() {
        this.concurrentHashMapWithoutCap = new ConcurrentHashMap<>();
        this.concurrentHashMapWithCap = new ConcurrentHashMap<>(MAP_CAPACITY);
        this.intMapBySegmentsWithCap = new IntMap.IntMapBySegments(
                MAP_CAPACITY, Math.min(MAP_CAPACITY, SEGMENT_LIMIT));
        this.intMapByDynamicHashWithoutCap = new IntMapByDynamicHash();
        this.intMapByDynamicHashWithCap = new IntMapByDynamicHash(MAP_CAPACITY);
    }

    /**
     * The instantiated @State annotation only supports public classes.
     */
    @State(Scope.Thread)
    public static class ThreadState {

        private SplittableRandom random;
        private int nextIteration;

        @Setup(Level.Iteration)
        public void setup(ThreadParams params) {
            // Start from the same seed for this worker and iteration in every variant.
            long seed = ((long) params.getThreadIndex() << Integer.SIZE) + this.nextIteration++;
            this.random = new SplittableRandom(seed);
        }

        int nextKey(int capacity) {
            return this.random.nextInt(capacity);
        }

        boolean nextIsWrite() {
            return this.random.nextInt(10) == 0;
        }

        int nextValue() {
            return this.random.nextInt(Integer.MAX_VALUE);
        }
    }

    @Benchmark
    @Threads(THREAD_COUNT)
    public Integer randomGetPutOfConcurrentHashMapWithNoneInitCap(ThreadState state) {
        return this.randomGetPut(this.concurrentHashMapWithoutCap, state);
    }

    @Benchmark
    @Threads(THREAD_COUNT)
    public Integer randomGetPutOfConcurrentHashMapWithInitCap(ThreadState state) {
        return this.randomGetPut(this.concurrentHashMapWithCap, state);
    }

    @Benchmark
    @Threads(THREAD_COUNT)
    public int randomGetPutOfIntMapBySegmentsWithInitCap(ThreadState state) {
        return this.randomGetPut(this.intMapBySegmentsWithCap, state);
    }

    @Benchmark
    @Threads(THREAD_COUNT)
    public int randomGetPutOfIntMapByDynamicHashWithNoneCap(ThreadState state) {
        return this.randomGetPut(this.intMapByDynamicHashWithoutCap, state);
    }

    @Benchmark
    @Threads(THREAD_COUNT)
    public int randomGetPutOfIntMapByDynamicHashWithInitCap(ThreadState state) {
        return this.randomGetPut(this.intMapByDynamicHashWithCap, state);
    }

    private Integer randomGetPut(ConcurrentHashMap<Integer, Integer> map, ThreadState state) {
        int key = state.nextKey(MAP_CAPACITY);
        if (state.nextIsWrite()) {
            Integer value = state.nextValue();
            map.put(key, value);
            return value;
        }
        return map.get(key);
    }

    private int randomGetPut(IntMap map, ThreadState state) {
        int key = state.nextKey(MAP_CAPACITY);
        if (state.nextIsWrite()) {
            int value = state.nextValue();
            map.put(key, value);
            return value;
        }
        return map.get(key);
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(MapRandomGetPutThroughputTest.class.getSimpleName())
                .result(BenchmarkConstants.OUTPUT_PATH + OUTPUT_FILE_NAME)
                .resultFormat(ResultFormatType.JSON)
                .build();
        new Runner(opt).run();
    }
}
