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

import java.lang.reflect.Field;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

import org.apache.hugegraph.benchmark.map.MapRandomGetPutThroughputTest.ThreadState;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.util.collection.IntMap;
import org.junit.Test;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.infra.ThreadParams;

public class MapRandomGetPutWorkloadTest {

    private static final int[] CAPACITIES = {1000, 10000};

    @Test
    public void testIterationResetsWorkerWorkload() throws NoSuchMethodException {
        Assert.assertEquals(Level.Iteration, ThreadState.class.getMethod("setup", ThreadParams.class)
                                                            .getAnnotation(Setup.class).value());
        ThreadState first = worker(1);
        ThreadState second = worker(1);
        advance(first, 91);
        advance(second, 276);
        first.setup(threadParams(1));
        second.setup(threadParams(1));
        ThreadState fresh = worker(1);
        ThreadState previous = worker(1);
        fresh.setup(threadParams(1));
        boolean differsFromPreviousIteration = false;
        for (int operation = 0; operation < 100; operation++) {
            int key = fresh.nextKey(1000);
            boolean write = fresh.nextIsWrite();
            int value = write ? fresh.nextValue() : IntMap.NULL_VALUE;
            int previousKey = previous.nextKey(1000);
            boolean previousWrite = previous.nextIsWrite();
            int previousValue = previousWrite ? previous.nextValue() : IntMap.NULL_VALUE;
            differsFromPreviousIteration |= key != previousKey || value != previousValue;
            Assert.assertEquals(key, first.nextKey(1000));
            Assert.assertEquals(key, second.nextKey(1000));
            Assert.assertEquals(write, first.nextIsWrite());
            Assert.assertEquals(write, second.nextIsWrite());
            if (write) {
                Assert.assertEquals(value, first.nextValue());
                Assert.assertEquals(value, second.nextValue());
            }
        }
        Assert.assertTrue(differsFromPreviousIteration);
    }

    @Test
    public void testSeededWorkloadReachesEveryKey() {
        int operations = 250_000;
        for (int capacity : CAPACITIES) {
            ThreadState first = worker(0);
            ThreadState same = worker(0);
            ThreadState other = worker(1);
            BitSet keys = new BitSet(capacity);
            int writes = 0;
            boolean workersDiffer = false;
            for (int operation = 0; operation < operations; operation++) {
                int key = first.nextKey(capacity);
                boolean write = first.nextIsWrite();
                Assert.assertTrue(key >= 0 && key < capacity);
                Assert.assertEquals(key, same.nextKey(capacity));
                Assert.assertEquals(write, same.nextIsWrite());
                int otherKey = other.nextKey(capacity);
                boolean otherWrite = other.nextIsWrite();
                workersDiffer |= key != otherKey || write != otherWrite;
                keys.set(key);
                if (write) {
                    int value = first.nextValue();
                    Assert.assertTrue(value >= 0);
                    Assert.assertEquals(value, same.nextValue());
                    writes++;
                }
                if (otherWrite) {
                    other.nextValue();
                }
            }
            Assert.assertEquals(capacity, keys.cardinality());
            Assert.assertTrue(workersDiffer);
            Assert.assertEquals(0.10, writes / (double) operations, 0.01);
        }
    }

    @Test
    public void testAllMapVariantsFollowTheReferenceWorkload() throws ReflectiveOperationException {
        Field parameter = MapRandomGetPutThroughputTest.class.getDeclaredField("MAP_CAPACITY");
        parameter.setAccessible(true);
        for (int capacity : CAPACITIES) {
            MapRandomGetPutThroughputTest benchmark = new MapRandomGetPutThroughputTest();
            parameter.setInt(benchmark, capacity);
            benchmark.prepareMap();
            Map<Integer, Integer> reference = new HashMap<>();
            ThreadState workload = worker(0);
            ThreadState concurrentDefault = worker(0);
            ThreadState concurrentSized = worker(0);
            ThreadState segments = worker(0);
            ThreadState dynamicDefault = worker(0);
            ThreadState dynamicSized = worker(0);
            BitSet updatedKeys = new BitSet(capacity);
            boolean readUpdatedKey = false;
            for (int operation = 0; operation < 25_000; operation++) {
                int key = workload.nextKey(capacity);
                Integer expected;
                if (workload.nextIsWrite()) {
                    expected = workload.nextValue();
                    Integer previous = reference.put(key, expected);
                    if (previous != null && !previous.equals(expected)) {
                        updatedKeys.set(key);
                    }
                } else {
                    expected = reference.get(key);
                    readUpdatedKey |= updatedKeys.get(key);
                }
                int expectedInt = expected == null ? IntMap.NULL_VALUE : expected;
                Assert.assertEquals(expected,
                                    benchmark.randomGetPutOfConcurrentHashMapWithNoneInitCap(concurrentDefault));
                Assert.assertEquals(expected,
                                    benchmark.randomGetPutOfConcurrentHashMapWithInitCap(concurrentSized));
                Assert.assertEquals(expectedInt,
                                    benchmark.randomGetPutOfIntMapBySegmentsWithInitCap(segments));
                Assert.assertEquals(expectedInt,
                                    benchmark.randomGetPutOfIntMapByDynamicHashWithNoneCap(dynamicDefault));
                Assert.assertEquals(expectedInt,
                                    benchmark.randomGetPutOfIntMapByDynamicHashWithInitCap(dynamicSized));
            }
            Assert.assertTrue("Expected a read after a changed value was written", readUpdatedKey);
        }
    }

    private static void advance(ThreadState state, int operations) {
        for (int operation = 0; operation < operations; operation++) {
            state.nextKey(1000);
            if (state.nextIsWrite()) {
                state.nextValue();
            }
        }
    }

    private static ThreadState worker(int index) {
        ThreadState state = new ThreadState();
        state.setup(threadParams(index));
        return state;
    }

    private static ThreadParams threadParams(int index) {
        return new ThreadParams(index, 2, 0, 1, 0, 1, index, 2, index, 2);
    }
}
