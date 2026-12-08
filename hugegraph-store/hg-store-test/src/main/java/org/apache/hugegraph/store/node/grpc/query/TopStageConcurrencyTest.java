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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.id.IdUtil;
import org.apache.hugegraph.store.node.grpc.query.model.PipelineResult;
import org.apache.hugegraph.store.node.grpc.query.stages.TopStage;
import org.apache.hugegraph.structure.BaseElement;
import org.junit.Test;

import com.google.protobuf.ByteString;

public class TopStageConcurrencyTest {

    private static final Id SCORE = IdGenerator.of("score");

    @Test(timeout = 10000)
    public void testAscendingKeepsLowestScoreAcrossPartitions() throws Exception {
        assertKeepsBest(true, 30, 20, 10);
    }

    @Test(timeout = 10000)
    public void testDescendingKeepsHighestScoreAcrossPartitions() throws Exception {
        assertKeepsBest(false, 10, 20, 30);
    }

    private static void assertKeepsBest(boolean ascending, int seed, int worse, int better)
            throws Exception {
        TopStage stage = new TopStage();
        stage.init(1, List.of(ByteString.copyFrom(IdUtil.asBytes(SCORE))), ascending);
        stage.handleIterator(new PipelineResult(element(seed)));

        CountDownLatch comparing = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        BaseElement weaker = mock(BaseElement.class);
        when(weaker.<Integer>getPropertyValue(SCORE)).thenAnswer(call -> {
            comparing.countDown();
            assertTrue("The test must release the comparison", resume.await(5, TimeUnit.SECONDS));
            return worse;
        });
        BaseElement stronger = element(better);
        FutureTask<Void> weakerUpdate = update(stage, weaker);
        FutureTask<Void> strongerUpdate = update(stage, stronger);
        Thread weakerWorker = new Thread(weakerUpdate, "top-weaker-partition");
        Thread strongerWorker = new Thread(strongerUpdate, "top-stronger-partition");
        weakerWorker.setDaemon(true);
        strongerWorker.setDaemon(true);
        try {
            weakerWorker.start();
            assertTrue("The weaker worker must compare against the original head",
                       comparing.await(2, TimeUnit.SECONDS));
            strongerWorker.start();
            waitForAttempt(strongerUpdate, strongerWorker, weakerWorker);
            resume.countDown();
            strongerUpdate.get(2, TimeUnit.SECONDS);
            weakerUpdate.get(2, TimeUnit.SECONDS);

            var output = stage.handleIterator(PipelineResult.EMPTY);
            assertEquals(Integer.valueOf(better), output.next().getElement().<Integer>getPropertyValue(SCORE));
            assertSame(PipelineResult.EMPTY, output.next());
            assertFalse(output.hasNext());
        } finally {
            resume.countDown();
            weakerUpdate.cancel(true);
            strongerUpdate.cancel(true);
            stage.close();
        }
    }

    private static BaseElement element(int value) {
        BaseElement element = mock(BaseElement.class);
        when(element.<Integer>getPropertyValue(SCORE)).thenReturn(value);
        return element;
    }

    private static FutureTask<Void> update(TopStage stage, BaseElement element) {
        return new FutureTask<>(() -> {
            stage.handleIterator(new PipelineResult(element));
            return null;
        });
    }

    private static void waitForAttempt(FutureTask<Void> update, Thread contender, Thread owner)
            throws InterruptedException {
        var threads = ManagementFactory.getThreadMXBean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        // The contender either finishes or waits for the worker already doing the comparison.
        while (System.nanoTime() < deadline) {
            ThreadInfo info = threads.getThreadInfo(contender.getId());
            if (update.isDone() || (info != null && info.getLockOwnerId() == owner.getId())) {
                return;
            }
            Thread.sleep(1);
        }
        fail("The stronger worker must attempt the heap update");
    }
}
