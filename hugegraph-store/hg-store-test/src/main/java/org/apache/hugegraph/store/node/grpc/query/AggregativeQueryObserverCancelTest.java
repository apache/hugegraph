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

package org.apache.hugegraph.store.node.grpc.query;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hugegraph.store.business.itrv2.BatchGetIterator;
import org.apache.hugegraph.store.grpc.query.QueryResponse;
import org.apache.hugegraph.store.node.grpc.query.model.QueryPlan;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.junit.Test;

import io.grpc.stub.StreamObserver;

/**
 * A client cancelling while a run of absent ids is being looked up must stop
 * the id lookups and must not be reported as a Store failure.
 */
public class AggregativeQueryObserverCancelTest {

    private static QueryTypeParam idParam(int id) {
        return QueryTypeParam.ofIdScanParam(new byte[]{(byte) id}, -1);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    @Test(timeout = 5000)
    @SuppressWarnings("unchecked")
    public void testCancelDuringAbsentIdBatchStopsTheLookups() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            StreamObserver<QueryResponse> sender = mock(StreamObserver.class);
            AggregativeQueryObserver observer = new AggregativeQueryObserver(sender, pool, 1000,
                                                                             16);
            setField(observer, "plan", new QueryPlan());
            // a started query, as onNext() would have marked it
            setField(observer, "pendingTasks", 1);

            List<QueryTypeParam> ids = new ArrayList<>();
            for (int i = 0; i < 1000; i++) {
                ids.add(idParam(i + 1));
            }
            AtomicInteger lookups = new AtomicInteger();
            BatchGetIterator source = new BatchGetIterator(ids.iterator(), param -> {
                if (lookups.incrementAndGet() == 3) {
                    // the client cancels while the batch of absent ids is still being read
                    observer.cancel();
                }
                return null;
            }, observer::checkAttempt);
            setField(observer, "iterator", source);

            observer.sendData();

            // the check between attempts aborts the batch, so the remaining
            // absent ids are never looked up
            assertEquals(3, lookups.get());
            // a cancel is not a store failure: no error response is sent
            verify(sender, never()).onNext(any());
        } finally {
            pool.shutdownNow();
        }
    }
}
