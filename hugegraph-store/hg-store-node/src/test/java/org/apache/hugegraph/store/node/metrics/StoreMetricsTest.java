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

package org.apache.hugegraph.store.node.metrics;

import java.util.Map;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.meta.Partition;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class StoreMetricsTest {

    @Test
    public void testCountRecoveringPartitions() {
        Map<String, Map<Integer, Partition>> partitions = Map.of(
                "g1", Map.of(1, partition(Metapb.PartitionState.PState_Normal),
                             2, partition(Metapb.PartitionState.PState_Warn)),
                "g2", Map.of(3, partition(Metapb.PartitionState.PState_Offline),
                             4, partition(Metapb.PartitionState.PState_Fault)));

        Assertions.assertEquals(3, StoreMetrics.countRecoveringPartitions(partitions));
    }

    @Test
    public void testCountRecoveringPartitionsWithNoPartitions() {
        Assertions.assertEquals(0, StoreMetrics.countRecoveringPartitions(Map.of()));
    }

    private static Partition partition(Metapb.PartitionState state) {
        return new Partition(Metapb.Partition.newBuilder().setState(state).build());
    }
}
