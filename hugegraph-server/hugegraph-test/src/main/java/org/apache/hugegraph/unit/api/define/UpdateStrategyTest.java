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

package org.apache.hugegraph.unit.api.define;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.hugegraph.define.UpdateStrategy;
import org.apache.hugegraph.testutil.Assert;
import org.junit.Test;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

public class UpdateStrategyTest {

    @Test
    public void testCollectionStrategiesKeepOldValue() {
        // The old value may belong to an element in the cache
        for (UpdateStrategy strategy : new UpdateStrategy[]{UpdateStrategy.APPEND,
                                                            UpdateStrategy.ELIMINATE}) {
            boolean append = strategy == UpdateStrategy.APPEND;

            Set<String> oldSet = new HashSet<>(Arrays.asList("a", "b"));
            Object value = strategy.checkAndUpdateProperty(oldSet, ImmutableList.of("b", "c"));
            Assert.assertEquals(append ? ImmutableSet.of("a", "b", "c") : ImmutableSet.of("a"),
                                value);
            Assert.assertEquals(ImmutableSet.of("a", "b"), oldSet);

            List<String> oldList = Arrays.asList("a", "b");
            value = strategy.checkAndUpdateProperty(oldList, ImmutableList.of("b", "c"));
            Assert.assertEquals(append ? ImmutableList.of("a", "b", "b", "c") :
                                         ImmutableList.of("a"), value);
            Assert.assertEquals(ImmutableList.of("a", "b"), oldList);
        }
    }
}
