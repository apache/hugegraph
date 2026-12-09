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

package org.apache.hugegraph.store.core.store.meta;

import static org.apache.hugegraph.store.constant.HugeServerTables.VERTEX_TABLE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.pd.grpc.pulse.CleanType;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.PartitionEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.cmd.request.CleanDataRequest;
import org.apache.hugegraph.store.meta.ShardGroup;
import org.apache.hugegraph.store.meta.TaskManager;
import org.apache.hugegraph.store.meta.asynctask.AsyncTask;
import org.apache.hugegraph.store.meta.asynctask.AsyncTaskState;
import org.apache.hugegraph.store.meta.asynctask.CleanTask;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CleanTaskTest {

    private static final int PARTITION = 0;
    private static final int IN_RANGE = 10;
    private static final int OUT_OF_RANGE = 40000;
    private static final byte[] KEY = {1};
    private static final byte[] VALUE = {2};

    @ClassRule
    public static TemporaryFolder storage = new TemporaryFolder();

    private static HgStoreEngine store;

    @BeforeClass
    public static void startStore() throws IOException {
        store = IsolatedStoreEngine.start(storage, 2);
    }

    @AfterClass
    public static void stopStore() throws Exception {
        if (store != null) {
            IsolatedStoreEngine.stop(store);
        }
    }

    @Test(timeout = 20000)
    public void replaysUnfinishedTaskReadFromDisk() throws Exception {
        this.assertReplay("clean-started", AsyncTaskState.START);
    }

    @Test(timeout = 20000)
    public void replaysFailedTaskReadFromDisk() throws Exception {
        this.assertReplay("clean-failed", AsyncTaskState.FAILED);
    }

    @Test(timeout = 20000)
    public void doesNotReplayCompletedTaskReadFromDisk() throws Exception {
        String graph = "clean-completed";
        TaskManager tasks = prepare(graph);
        CleanTask completed = persistAndRead(tasks, graph, AsyncTaskState.SUCCESS);

        completed.handleTask();
        assertEquals(1, tasks.scanAsyncTasks(PARTITION, graph).size());
        assertArrayEquals(VALUE, readRow(graph, IN_RANGE));
        assertArrayEquals(VALUE, readRow(graph, OUT_OF_RANGE));
    }

    private void assertReplay(String graph, AsyncTaskState initial) throws Exception {
        TaskManager tasks = prepare(graph);
        String neighbor = graph + "-neighbor";
        prepare(neighbor);
        CleanTask stored = persistAndRead(tasks, graph, initial);
        assertArrayEquals(VALUE, readRow(graph, IN_RANGE));
        assertArrayEquals(VALUE, readRow(graph, OUT_OF_RANGE));

        stored.handleTask();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        List<AsyncTask> progress;
        do {
            progress = tasks.scanAsyncTasks(PARTITION, graph);
            if (progress.size() == 2 && progress.stream().map(CleanTask.class::cast)
                                                .allMatch(task -> task.getState() == AsyncTaskState.SUCCESS)) {
                assertRecoveredRequest(graph, stored, progress);
                assertArrayEquals(VALUE, readRow(graph, IN_RANGE));
                assertArrayEquals(VALUE, readRow(neighbor, OUT_OF_RANGE));
                assertNull("row assigned to another partition must be cleaned",
                           readRow(graph, OUT_OF_RANGE));
                return;
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Cleanup did not finish: " + progress);
    }

    private static void assertRecoveredRequest(String graph, CleanTask stored,
                                               List<AsyncTask> progress) {
        CleanTask successor = progress.stream().map(CleanTask.class::cast)
                                      .filter(task -> !stored.getId().equals(task.getId()))
                                      .findFirst().orElseThrow();
        CleanDataRequest request = (CleanDataRequest) successor.getExtra();
        assertEquals(graph, request.getGraphName());
        assertEquals(PARTITION, request.getPartitionId());
        assertEquals(0, request.getKeyStart());
        assertEquals(32768, request.getKeyEnd());
        assertEquals(CleanType.CLEAN_TYPE_KEEP_RANGE, request.getCleanType());
    }

    private static CleanTask persistAndRead(TaskManager tasks, String graph, AsyncTaskState state) {
        CleanTask task = new CleanTask(PARTITION, graph, state, null);
        tasks.putAsyncTask(task);

        AsyncTask recovered = tasks.getOneAsyncTask(PARTITION, graph, task.getId());
        assertNotNull(recovered);
        assertEquals(CleanTask.class, recovered.getClass());
        CleanTask saved = (CleanTask) recovered;
        assertEquals(task.getId(), saved.getId());
        assertEquals(PARTITION, saved.getPartitionId());
        assertEquals(graph, saved.getGraphName());
        assertEquals(state, saved.getState());
        assertEquals(task.getType(), saved.getType());
        return saved;
    }

    private static TaskManager prepare(String graph) throws Exception {
        var manager = store.getPartitionManager();
        var pd = manager.getPdProvider();
        manager.updateShardGroup(ShardGroup.from(pd.getShardGroup(PARTITION)));
        PartitionEngine engine = store.createPartitionEngine(pd.getPartitionByID(graph, PARTITION));
        assertNotNull(engine);
        assertNotNull(engine.waitForLeader(5000));
        assertTrue(engine.isLeader());

        var handler = store.getBusinessHandler();
        handler.createTable(graph, PARTITION, VERTEX_TABLE);
        handler.txBuilder(graph, PARTITION)
               .put(IN_RANGE, VERTEX_TABLE, KEY, VALUE)
               .put(OUT_OF_RANGE, VERTEX_TABLE, KEY, VALUE)
               .build().commit();
        return engine.getTaskManager();
    }

    private static byte[] readRow(String graph, int code) {
        var handler = (BusinessHandlerImpl) store.getBusinessHandler();
        byte[] key = handler.getKeyCreator().getKey(PARTITION, graph, code, KEY);
        try (RocksDBSession session = handler.getSession(PARTITION)) {
            return session.sessionOp().get(VERTEX_TABLE, key);
        }
    }
}
