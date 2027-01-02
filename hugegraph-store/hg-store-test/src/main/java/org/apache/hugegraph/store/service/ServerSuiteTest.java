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

package org.apache.hugegraph.store.service;

import org.apache.hugegraph.rocksdb.access.RocksDBScanIteratorCloseTest;
import org.apache.hugegraph.store.business.OrderedMultiPartitionIteratorTest;
import org.apache.hugegraph.store.node.grpc.query.AggregativeCountTtlTest;
import org.apache.hugegraph.store.node.grpc.query.AggregativeQueryLifecycleTest;
import org.apache.hugegraph.store.node.grpc.query.AggregativeQueryShutdownTest;
import org.apache.hugegraph.store.node.grpc.query.FilterIteratorContractTest;
import org.apache.hugegraph.store.node.grpc.query.IntersectionSpillIteratorTest;
import org.apache.hugegraph.store.node.grpc.query.OrderByStageTest;
import org.apache.hugegraph.store.node.grpc.query.ProjectionStageTest;
import org.apache.hugegraph.store.node.grpc.query.TopStageConcurrencyTest;
import org.apache.hugegraph.store.node.grpc.query.UnaryQueryLifecycleTest;
import org.apache.hugegraph.store.node.grpc.BatchScanHalfCloseTest;
import org.apache.hugegraph.store.node.grpc.BatchWriteReceiptTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

import lombok.extern.slf4j.Slf4j;

@RunWith(Suite.class)
@Suite.SuiteClasses({
        RocksDBScanIteratorCloseTest.class,
        OrderedMultiPartitionIteratorTest.class,
        ScanContextCleanupTest.class,
        ContextClosedListenerTest.class,
        StoreProcessLifecycleTest.class,
        TTLCleanerCleanupTest.class,
        GrpcShutdownBarrierTest.class,
        PartitionEngineShutdownTest.class,
        AggregativeCountTtlTest.class,
        AggregativeQueryLifecycleTest.class,
        AggregativeQueryShutdownTest.class,
        FilterIteratorContractTest.class,
        IntersectionSpillIteratorTest.class,
        OrderByStageTest.class,
        TopStageConcurrencyTest.class,
        ProjectionStageTest.class,
        UnaryQueryLifecycleTest.class,
        BatchScanHalfCloseTest.class,
        BatchWriteReceiptTest.class,
        ScanLifecycleTest.class,
        ScanShutdownTest.class,
        GraphPartitionScanLifecycleTest.class,
        GraphPartitionScanShutdownTest.class
})

@Slf4j

public class ServerSuiteTest {
}
