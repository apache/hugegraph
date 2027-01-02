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

package org.apache.hugegraph.store.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.store.business.itrv2.BatchGetIterator;
import org.apache.hugegraph.store.node.grpc.query.AggregativeQueryObserver;
import org.apache.hugegraph.store.node.grpc.query.model.PipelineResult;
import org.apache.hugegraph.store.node.grpc.query.model.QueryPlan;
import org.apache.hugegraph.store.node.grpc.query.stages.LimitStage;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.junit.Test;

import io.grpc.stub.StreamObserver;

/**
 * A limited id scan must stop reading ids once the limit stage has stopped it.
 */
public class AggregativeQueryObserverLimitTest {

    private static QueryTypeParam idParam(int id) {
        return QueryTypeParam.ofIdScanParam(new byte[]{(byte) id}, -1);
    }

    private static void setPlan(AggregativeQueryObserver observer, QueryPlan plan) throws
                                                                                    Exception {
        Field field = AggregativeQueryObserver.class.getDeclaredField("plan");
        field.setAccessible(true);
        field.set(observer, plan);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLimitedIdScanStopsReadingIdsAfterLimit() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AggregativeQueryObserver observer = new AggregativeQueryObserver(
                    mock(StreamObserver.class), pool, 1000, 16);

            LimitStage limit = new LimitStage();
            limit.init(1);
            QueryPlan plan = new QueryPlan();
            plan.addStage(limit);
            setPlan(observer, plan);

            // ids 2 and 4 have a stored value; 3, 5 and 6 are absent
            List<QueryTypeParam> ids = List.of(idParam(2), idParam(4), idParam(3), idParam(5),
                                               idParam(6));
            AtomicInteger lookups = new AtomicInteger();
            BatchGetIterator source = new BatchGetIterator(ids.iterator(), param -> {
                lookups.incrementAndGet();
                byte id = param.getStart()[0];
                return id == 2 || id == 4 ? new byte[]{id} : null;
            });

            ScanIterator pipeline = observer.executePlainPipeline(source);

            assertTrue(pipeline.hasNext());
            assertNotNull(pipeline.next());
            assertEquals(1, lookups.get());

            // the next record reaches the limit stage and stops the scan
            assertTrue(pipeline.hasNext());
            assertSame(PipelineResult.EMPTY, pipeline.next());
            assertEquals(2, lookups.get());

            // the limit is reached, so hasNext() must not read the remaining ids
            assertFalse(pipeline.hasNext());
            assertEquals(2, lookups.get());
        } finally {
            pool.shutdownNow();
        }
    }
}
