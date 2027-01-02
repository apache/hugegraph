/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.task;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.backend.query.QueryResults;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.core.BaseCoreTest;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.lock.LockResult;
import org.apache.hugegraph.meta.managers.TaskMetaManager;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.LockUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableList;

public class TaskAndResultSchedulerTest extends BaseCoreTest {

    @Before
    public void pauseTaskSchedule() {
        // On HStore the scheduler of the graph handles the tasks in this store too
        LockUtil.lock(this.graph().spaceGraphName(), LockUtil.GRAPH_LOCK);
    }

    @After
    public void resumeTaskSchedule() {
        LockUtil.unlock(this.graph().spaceGraphName(), LockUtil.GRAPH_LOCK);
    }

    @Test
    public void testMetadataOnlyReadsSkipLargeCompressedTaskResult() {
        Id id = IdGenerator.of(88901);
        TestDistributedTaskScheduler scheduler = this.newScheduler();

        try {
            scheduler.init();

            String largeResult = largeTaskResult();
            HugeTask<Object> task = newTask(id, "large-result-task",
                                            TaskStatus.SUCCESS, largeResult);
            scheduler.save(task);
            Assert.assertTrue(scheduler.taskResultVertexExists(id));

            HugeTask<?> taskWithResult = scheduler.task(id, true);
            Assert.assertEquals(largeResult, taskWithResult.result());
            Assert.assertGt(0, scheduler.resultReadCount());

            scheduler.resetResultReadCount();
            scheduler.forbidResultRead(true);

            HugeTask<?> taskWithoutResult = scheduler.task(id, false);
            assertTaskWithoutResult(taskWithoutResult, id);
            Assert.assertEquals(0, scheduler.resultReadCount());

            Iterator<HugeTask<Object>> tasks = scheduler.tasks(ImmutableList.of(id),
                                                               false);
            assertIteratorContainsTaskWithoutResult(tasks, id);
            Assert.assertEquals(0, scheduler.resultReadCount());

            tasks = scheduler.tasks(TaskStatus.SUCCESS, 10L, null, false);
            assertIteratorContainsTaskWithoutResult(tasks, id);
            Assert.assertEquals(0, scheduler.resultReadCount());

            tasks = scheduler.tasks(ImmutableList.of(id));
            assertIteratorContainsTaskWithoutResult(tasks, id);
            Assert.assertEquals(0, scheduler.resultReadCount());

            tasks = scheduler.tasks(TaskStatus.SUCCESS, 10L, null);
            assertIteratorContainsTaskWithoutResult(tasks, id);
            Assert.assertEquals(0, scheduler.resultReadCount());

            tasks = scheduler.queryMetadataTasksByStatus(TaskStatus.SUCCESS);
            assertIteratorContainsTaskWithoutResult(tasks, id);
            Assert.assertEquals(0, scheduler.resultReadCount());

            scheduler.forbidResultRead(false);
            scheduler.resetResultReadCount();

            tasks = scheduler.tasks(ImmutableList.of(id), true);
            assertIteratorContainsTaskWithResult(tasks, id, largeResult);
            Assert.assertGt(0, scheduler.resultReadCount());
        } finally {
            scheduler.forbidResultRead(false);
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testDistributedDeleteKeepsTaskResultRecoverable() {
        Id id = IdGenerator.of(88902);
        TestDistributedTaskScheduler scheduler = this.newScheduler();

        try {
            scheduler.init();

            HugeTask<Object> task = newTask(id, "delete-order-task",
                                            TaskStatus.SUCCESS, "\"result\"");
            scheduler.save(task);
            Assert.assertTrue(scheduler.taskVertexExists(id));
            Assert.assertTrue(scheduler.taskResultVertexExists(id));

            scheduler.failNextTaskResultDelete();
            Assert.assertThrows(HugeException.class, () -> {
                scheduler.delete(id, true);
            });

            Assert.assertTrue(scheduler.taskVertexExists(id));
            Assert.assertEquals(TaskStatus.DELETING, scheduler.taskStatus(id));
            Assert.assertTrue(scheduler.taskResultVertexExists(id));

            scheduler.cronSchedule();
            Assert.assertFalse(scheduler.taskVertexExists(id));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));
        } finally {
            scheduler.allowTaskResultDelete();
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testCompletedTaskAlwaysHasResult() {
        Id id = IdGenerator.of(88903);
        TestDistributedTaskScheduler scheduler = this.newScheduler();

        try {
            scheduler.init();
            for (TaskStatus status : new TaskStatus[]{TaskStatus.SUCCESS,
                                                      TaskStatus.FAILED}) {
                scheduler.save(newTask(id, "result-order-task",
                                       TaskStatus.RUNNING, null));
                List<String> steps = scheduler.recordStoredSteps(id);
                scheduler.save(newTask(id, "result-order-task", status,
                                       "\"result\""));

                // What a reader finds after each commit
                Assert.assertEquals(ImmutableList.of("RUNNING, result",
                                                     status + ", result"),
                                    steps);
                Assert.assertEquals("\"result\"", scheduler.task(id).result());
                scheduler.deleteFromDBForTest(id);
            }
        } finally {
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testTaskIsNotCompletedWithoutResult() {
        Id id = IdGenerator.of(88904);
        TestDistributedTaskScheduler scheduler = this.newScheduler();
        HugeTask<Object> task = newTask(id, "lost-result-task",
                                        TaskStatus.SUCCESS, "\"result\"");

        try {
            scheduler.init();
            scheduler.save(newTask(id, "lost-result-task",
                                   TaskStatus.RUNNING, null));

            // The result can't be stored
            scheduler.failNextTaskResultSave();
            Assert.assertThrows(HugeException.class, () -> {
                scheduler.save(task);
            });
            Assert.assertEquals(TaskStatus.RUNNING, scheduler.taskStatus(id));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));

            // The server stops after the first of the two commits
            scheduler.afterNextCommit(() -> {
                throw new HugeException("Mock server stop after commit");
            });
            Assert.assertThrows(HugeException.class, () -> {
                scheduler.save(task);
            });
            Assert.assertEquals(TaskStatus.RUNNING, scheduler.taskStatus(id));

            scheduler.save(task);
            Assert.assertEquals(TaskStatus.SUCCESS, scheduler.taskStatus(id));
            Assert.assertEquals("\"result\"", scheduler.task(id).result());
        } finally {
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testTaskCompletedDuringSaveHasResult() {
        Id id = IdGenerator.of(88906);
        TestDistributedTaskScheduler scheduler = this.newScheduler();
        HugeTask<Object> task = newTask(id, "completed-during-save-task",
                                        TaskStatus.RUNNING, null);

        try {
            scheduler.init();
            // The worker completes the task just before save() takes its status
            scheduler.beforeNextTaskVertex(() -> {
                task.overwriteStatus(TaskStatus.SUCCESS);
                Whitebox.setInternalState(task, "result", "\"result\"");
            });
            scheduler.save(task);

            Assert.assertEquals(TaskStatus.SUCCESS, scheduler.taskStatus(id));
            Assert.assertEquals("\"result\"", scheduler.task(id).result());
        } finally {
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testNoResultIsLeftForDeletedTask() {
        Id id = IdGenerator.of(88905);
        TestDistributedTaskScheduler scheduler = this.newScheduler();

        try {
            scheduler.init();
            scheduler.save(newTask(id, "deleted-task",
                                   TaskStatus.DELETING, null));

            // The worker of a task that is being deleted ends later
            scheduler.save(newTask(id, "deleted-task", TaskStatus.SUCCESS,
                                   "\"result\""));
            Assert.assertEquals(TaskStatus.DELETING, scheduler.taskStatus(id));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));

            scheduler.save(newTask(id, "deleted-task", TaskStatus.DELETING,
                                   "\"result\""));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));

            scheduler.cronSchedule();
            Assert.assertFalse(scheduler.taskVertexExists(id));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));

            // The server stopped after it stored the result, before the status
            scheduler.save(newTask(id, "deleted-task", TaskStatus.RUNNING,
                                   "\"result\""));
            Assert.assertTrue(scheduler.taskResultVertexExists(id));
            scheduler.save(newTask(id, "deleted-task", TaskStatus.DELETING,
                                   null));
            scheduler.cronSchedule();
            Assert.assertFalse(scheduler.taskVertexExists(id));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));
        } finally {
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testTaskMarkedDeletingBeforeSaveTakesStatus() throws Exception {
        this.testTaskMarkedDeletingDuringSave(IdGenerator.of(88907), true);
    }

    @Test
    public void testTaskMarkedDeletingAfterSaveTakesStatus() throws Exception {
        this.testTaskMarkedDeletingDuringSave(IdGenerator.of(88908), false);
    }

    private void testTaskMarkedDeletingDuringSave(Id id, boolean before)
            throws Exception {
        TestDistributedTaskScheduler scheduler = this.newScheduler();
        ExecutorService threads = Executors.newFixedThreadPool(2);
        CountDownLatch paused = new CountDownLatch(1);
        CountDownLatch resumed = new CountDownLatch(1);

        try {
            scheduler.init();
            scheduler.save(newTask(id, "marked-task", TaskStatus.RUNNING, null));
            HugeTask<Object> task = newTask(id, "marked-task",
                                            TaskStatus.SUCCESS, "\"result\"");
            List<String> steps = scheduler.recordStoredSteps(id);

            Runnable pause = () -> {
                paused.countDown();
                await(resumed);
            };
            if (before) {
                scheduler.beforeNextTaskVertex(pause);
            } else {
                scheduler.afterNextTaskVertex(pause);
            }
            Future<?> save = threads.submit(() -> scheduler.save(task));
            await(paused);
            // It marks the live task, then waits for the task DB thread
            Future<?> mark = threads.submit(() -> scheduler.markDeleting(task));
            while (task.status() != TaskStatus.DELETING) {
                Assert.assertFalse(mark.isDone());
                Thread.sleep(1L);
            }
            resumed.countDown();
            save.get(30L, TimeUnit.SECONDS);
            mark.get(30L, TimeUnit.SECONDS);

            // The save is skipped as a whole, only the mark is stored
            Assert.assertEquals(ImmutableList.of("DELETING, no result"), steps);

            scheduler.cronSchedule();
            Assert.assertFalse(scheduler.taskVertexExists(id));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));
        } finally {
            resumed.countDown();
            threads.shutdownNow();
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testTaskWithLostResultIsFailedOrRetried() {
        Id id = IdGenerator.of(88909);
        TestDistributedTaskScheduler scheduler = this.newScheduler();
        HugeConfig config = this.params().configuration();
        int oldRetry = config.get(CoreOptions.TASK_RETRY);

        try {
            scheduler.init();
            for (int i = 0; i < 4; i++) {
                int retry = i % 2;
                boolean stopped = i >= 2;
                config.setProperty(CoreOptions.TASK_RETRY.name(), retry);
                scheduler.save(newTask(id, "recovered-task",
                                       TaskStatus.RUNNING, null));
                if (stopped) {
                    // The server stops between the result and the status
                    scheduler.afterNextCommit(() -> {
                        throw new HugeException("Mock server stop after commit");
                    });
                } else {
                    scheduler.failNextTaskResultSave();
                }
                Assert.assertThrows(HugeException.class, () -> {
                    scheduler.save(newTask(id, "recovered-task",
                                           TaskStatus.SUCCESS, "\"result\""));
                });
                Assert.assertEquals(stopped, scheduler.taskResultVertexExists(id));

                scheduler.cronSchedule();
                HugeTask<Object> task = scheduler.task(id);
                Assert.assertNull(task.result());
                Assert.assertEquals(retry, task.retries());
                if (retry == 0) {
                    Assert.assertEquals(TaskStatus.FAILED, task.status());
                    scheduler.cronSchedule();
                    Assert.assertEquals(TaskStatus.FAILED,
                                        scheduler.taskStatus(id));
                } else {
                    Assert.assertEquals(TaskStatus.NEW, task.status());
                    // The second run of the task
                    task.overwriteStatus(TaskStatus.SUCCESS);
                    Whitebox.setInternalState(task, "result", "\"again\"");
                    scheduler.save(task);
                    task = scheduler.task(id);
                    Assert.assertEquals(TaskStatus.SUCCESS, task.status());
                    Assert.assertEquals("\"again\"", task.result());
                }
                scheduler.deleteFromDBForTest(id);
            }
        } finally {
            config.setProperty(CoreOptions.TASK_RETRY.name(), oldRetry);
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testNoResultIsLeftFromLastAttempt() {
        Id id = IdGenerator.of(88910);
        TestDistributedTaskScheduler scheduler = this.newScheduler();
        HugeConfig config = this.params().configuration();
        int oldRetry = config.get(CoreOptions.TASK_RETRY);

        try {
            scheduler.init();
            scheduler.save(newTask(id, "retried-task", TaskStatus.FAILED,
                                   "\"error\""));
            config.setProperty(CoreOptions.TASK_RETRY.name(), 0);
            scheduler.cronSchedule();
            Assert.assertEquals(TaskStatus.FAILED, scheduler.taskStatus(id));
            Assert.assertEquals("\"error\"", scheduler.task(id).result());

            config.setProperty(CoreOptions.TASK_RETRY.name(), 1);
            scheduler.cronSchedule();
            Assert.assertEquals(TaskStatus.NEW, scheduler.taskStatus(id));
            Assert.assertNull(scheduler.task(id).result());

            // The server stopped after it saved the result, then a cancel came
            scheduler.save(newTask(id, "retried-task", TaskStatus.CANCELLING,
                                   "\"result\""));
            scheduler.cronSchedule();
            Assert.assertEquals(TaskStatus.CANCELLED, scheduler.taskStatus(id));
            Assert.assertNull(scheduler.task(id).result());
        } finally {
            config.setProperty(CoreOptions.TASK_RETRY.name(), oldRetry);
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testDeleteDuringRetryKeepsResult() throws Exception {
        Id id = IdGenerator.of(88911);
        TestDistributedTaskScheduler scheduler = this.newScheduler();
        TestDistributedTaskScheduler other = this.newScheduler();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch paused = new CountDownLatch(1);
        CountDownLatch resumed = new CountDownLatch(1);
        List<Future<?>> retry = new ArrayList<>();
        TaskMetaManager oldLocks = useLocalTaskLocks(() -> { });

        try {
            scheduler.init();
            scheduler.save(newTask(id, "retried-task", TaskStatus.FAILED,
                                   "\"error\""));

            // The delete reads FAILED, then another server retries the task
            scheduler.afterNextTaskRead(() -> {
                lockTask(id);
                other.save(newTask(id, "retried-task", TaskStatus.RUNNING, null));
                other.afterNextCommit(() -> {
                    paused.countDown();
                    await(resumed);
                });
                retry.add(worker.submit(() -> {
                    other.save(newTask(id, "retried-task", TaskStatus.SUCCESS,
                                       "\"again\""));
                }));
                await(paused);
            });
            Throwable refused = null;
            try {
                scheduler.delete(id, true);
            } catch (IllegalStateException e) {
                refused = e;
            }
            resumed.countDown();
            retry.get(0).get(30L, TimeUnit.SECONDS);
            unlockTask(id);

            HugeTask<Object> task = scheduler.task(id);
            Assert.assertEquals(TaskStatus.SUCCESS, task.status());
            Assert.assertEquals("\"again\"", task.result());
            Assert.assertNotNull(refused);
            Assert.assertContains("locked by another server", refused.getMessage());

            scheduler.delete(id, true);
            Assert.assertFalse(scheduler.taskVertexExists(id));
            Assert.assertFalse(scheduler.taskResultVertexExists(id));
        } finally {
            resumed.countDown();
            worker.shutdownNow();
            useTaskLocks(oldLocks);
            scheduler.deleteFromDBForTest(id);
            other.closeAndShutdown();
            scheduler.closeAndShutdown();
        }
    }

    @Test
    public void testDeleteFailedTaskChecksItAgain() {
        Id id = IdGenerator.of(88912);
        TestDistributedTaskScheduler scheduler = this.newScheduler();
        TaskMetaManager oldLocks = useLocalTaskLocks(() -> unlockTask(id));

        try {
            scheduler.init();
            for (boolean force : new boolean[]{true, false}) {
                scheduler.save(newTask(id, "retried-task", TaskStatus.FAILED,
                                       "\"error\""));
                // Another server sets it to NEW, and unlocks it a moment later
                scheduler.afterNextTaskRead(() -> {
                    lockTask(id);
                    scheduler.updateStatusWithLock(id, TaskStatus.FAILED,
                                                   TaskStatus.NEW);
                });
                scheduler.delete(id, force);
                if (!force) {
                    // Like every task that is not completed
                    Assert.assertEquals(TaskStatus.DELETING,
                                        scheduler.taskStatus(id));
                    scheduler.cronSchedule();
                }
                Assert.assertFalse(scheduler.taskVertexExists(id));
                Assert.assertFalse(scheduler.taskResultVertexExists(id));
            }
        } finally {
            useTaskLocks(oldLocks);
            scheduler.deleteFromDBForTest(id);
            scheduler.closeAndShutdown();
        }
    }

    private static TaskMetaManager useLocalTaskLocks(Runnable onFailure) {
        // Task locks need PD, there is none with the other backends
        Set<String> held = ConcurrentHashMap.newKeySet();
        TaskMetaManager locks = Mockito.mock(TaskMetaManager.class);
        Mockito.when(locks.tryLockTask(Mockito.any(), Mockito.any(),
                                       Mockito.anyString())).thenAnswer(call -> {
            LockResult result = new LockResult();
            result.lockSuccess(held.add(call.getArgument(2)));
            if (!result.lockSuccess()) {
                onFailure.run();
            }
            return result;
        });
        Mockito.doAnswer(call -> held.remove(call.<String>getArgument(2)))
               .when(locks).unlockTask(Mockito.any(), Mockito.any(),
                                       Mockito.anyString(), Mockito.any());
        TaskMetaManager oldLocks = Whitebox.getInternalState(MetaManager.instance(),
                                                             "taskMetaManager");
        useTaskLocks(locks);
        return oldLocks;
    }

    private static void useTaskLocks(TaskMetaManager locks) {
        Whitebox.setInternalState(MetaManager.instance(), "taskMetaManager", locks);
    }

    private static void lockTask(Id id) {
        Assert.assertTrue(MetaManager.instance().tryLockTask("", "", id.asString())
                                     .lockSuccess());
    }

    private static void unlockTask(Id id) {
        MetaManager.instance().unlockTask("", "", id.asString(), new LockResult());
    }

    private static void await(CountDownLatch latch) {
        try {
            Assert.assertTrue(latch.await(30L, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new HugeException("Interrupted while waiting", e);
        }
    }

    private TestDistributedTaskScheduler newScheduler() {
        return new TestDistributedTaskScheduler(this.params());
    }

    private static HugeTask<Object> newTask(Id id, String name,
                                            TaskStatus status, String result) {
        HugeTask<Object> task = new HugeTask<>(id, null, new EmptyCallable());
        task.type("test");
        task.name(name);
        task.overwriteStatus(status);
        Whitebox.setInternalState(task, "result", result);
        return task;
    }

    private static void assertTaskWithoutResult(HugeTask<?> task, Id id) {
        Assert.assertEquals(id, task.id());
        Assert.assertNull(task.result());
    }

    private static void assertIteratorContainsTaskWithoutResult(
            Iterator<HugeTask<Object>> tasks, Id id) {
        boolean matched = false;
        while (tasks.hasNext()) {
            HugeTask<?> task = tasks.next();
            if (id.equals(task.id())) {
                assertTaskWithoutResult(task, id);
                matched = true;
            }
        }
        Assert.assertTrue(matched);
    }

    private static void assertIteratorContainsTaskWithResult(
            Iterator<HugeTask<Object>> tasks, Id id, String result) {
        boolean matched = false;
        while (tasks.hasNext()) {
            HugeTask<?> task = tasks.next();
            if (id.equals(task.id())) {
                Assert.assertEquals(id, task.id());
                Assert.assertEquals(result, task.result());
                matched = true;
            }
        }
        Assert.assertTrue(matched);
    }

    private static String largeTaskResult() {
        char[] chars = new char[1024 * 1024 + 257];
        int value = 0x12345678;
        for (int i = 0; i < chars.length; i++) {
            value = value * 1103515245 + 12345;
            chars[i] = (char) ('a' + ((value >>> 16) & 0x0F));
        }
        return new String(chars);
    }

    public static class EmptyCallable extends TaskCallable<Object> {

        public EmptyCallable() {
            // pass
        }

        @Override
        public Object call() {
            return null;
        }
    }

    private static class TestDistributedTaskScheduler
            extends DistributedTaskScheduler {

        private final ScheduledThreadPoolExecutor schedulerExecutor;
        private final ExecutorService taskDbExecutor;
        private final ExecutorService schemaTaskExecutor;
        private final ExecutorService olapTaskExecutor;
        private final ExecutorService gremlinTaskExecutor;
        private final ExecutorService ephemeralTaskExecutor;
        private final AtomicInteger resultReadCount;
        private volatile boolean forbidResultRead;
        private volatile boolean failNextTaskResultDelete;
        private volatile boolean failNextTaskResultSave;
        private volatile Consumer<HugeVertex> afterAddVertex;
        private volatile Runnable beforeTaskVertex;
        private volatile Runnable afterTaskVertex;
        private volatile Runnable afterTaskRead;

        TestDistributedTaskScheduler(HugeGraphParams graph) {
            this(graph, new ScheduledThreadPoolExecutor(1),
                 Executors.newSingleThreadExecutor(),
                 Executors.newSingleThreadExecutor(),
                 Executors.newSingleThreadExecutor(),
                 Executors.newSingleThreadExecutor(),
                 Executors.newSingleThreadExecutor());
        }

        private TestDistributedTaskScheduler(
                HugeGraphParams graph,
                ScheduledThreadPoolExecutor schedulerExecutor,
                ExecutorService taskDbExecutor,
                ExecutorService schemaTaskExecutor,
                ExecutorService olapTaskExecutor,
                ExecutorService gremlinTaskExecutor,
                ExecutorService ephemeralTaskExecutor) {
            super(graph, schedulerExecutor, taskDbExecutor, schemaTaskExecutor,
                  olapTaskExecutor, gremlinTaskExecutor, ephemeralTaskExecutor);
            this.schedulerExecutor = schedulerExecutor;
            this.taskDbExecutor = taskDbExecutor;
            this.schemaTaskExecutor = schemaTaskExecutor;
            this.olapTaskExecutor = olapTaskExecutor;
            this.gremlinTaskExecutor = gremlinTaskExecutor;
            this.ephemeralTaskExecutor = ephemeralTaskExecutor;
            this.resultReadCount = new AtomicInteger();
            this.forbidResultRead = false;
            this.failNextTaskResultDelete = false;
            this.failNextTaskResultSave = false;
            this.afterAddVertex = null;
            this.beforeTaskVertex = null;
            this.afterTaskVertex = null;
            this.afterTaskRead = null;
        }

        @Override
        protected HugeTaskResult queryTaskResult(Id taskid) {
            this.resultReadCount.incrementAndGet();
            this.checkResultReadAllowed();
            return super.queryTaskResult(taskid);
        }

        @Override
        protected Iterator<HugeTaskResult> queryTaskResult(List<Id> taskIds) {
            this.resultReadCount.incrementAndGet();
            this.checkResultReadAllowed();
            return super.queryTaskResult(taskIds);
        }

        @Override
        protected void deleteTaskResultFromTx(Id taskId) {
            if (this.failNextTaskResultDelete) {
                this.failNextTaskResultDelete = false;
                throw new HugeException("Mock task result delete failure");
            }
            super.deleteTaskResultFromTx(taskId);
        }

        @Override
        protected boolean isLockedTask(String taskId) {
            return false;
        }

        @Override
        protected boolean updateStatusWithLock(Id id, TaskStatus prestatus,
                                               TaskStatus status) {
            // Task locks need PD, there is none with the other backends
            return super.updateStatus(id, prestatus, status);
        }

        public void markDeleting(HugeTask<?> task) {
            Whitebox.invoke(DistributedTaskScheduler.class,
                            new Class<?>[]{HugeTask.class},
                            "markTaskDeleting", this, task);
        }

        public <V> HugeTask<V> deleteFromDBForTest(Id id) {
            return super.deleteFromDB(id);
        }

        public Iterator<HugeTask<Object>> queryMetadataTasksByStatus(
                TaskStatus status) {
            return super.queryTaskWithoutResultByStatus(status);
        }

        public boolean taskVertexExists(Id id) {
            return this.vertexExists(id);
        }

        public boolean taskResultVertexExists(Id id) {
            return this.vertexExists(HugeTaskResult.genId(id));
        }

        public TaskStatus taskStatus(Id id) {
            return this.task(id, false).status();
        }

        public int resultReadCount() {
            return this.resultReadCount.get();
        }

        public void resetResultReadCount() {
            this.resultReadCount.set(0);
        }

        public void forbidResultRead(boolean forbid) {
            this.forbidResultRead = forbid;
        }

        /**
         * Record what a reader finds in the store after each following commit
         */
        public List<String> recordStoredSteps(Id id) {
            List<String> steps = new ArrayList<>();
            this.afterAddVertex = vertex -> {
                HugeTask<?> task = HugeTask.fromVertex(this.stored(id), false);
                boolean result = this.stored(HugeTaskResult.genId(id)) != null;
                steps.add(task.status() + (result ? ", result" : ", no result"));
            };
            return steps;
        }

        public void beforeNextTaskVertex(Runnable action) {
            this.beforeTaskVertex = action;
        }

        public void afterNextTaskVertex(Runnable action) {
            this.afterTaskVertex = action;
        }

        public void failNextTaskResultSave() {
            this.failNextTaskResultSave = true;
        }

        public void afterNextCommit(Runnable action) {
            this.afterAddVertex = vertex -> {
                this.afterAddVertex = null;
                action.run();
            };
        }

        public void afterNextTaskRead(Runnable action) {
            this.afterTaskRead = action;
        }

        @Override
        protected <V> HugeTask<V> taskWithoutResult(Id id) {
            HugeTask<V> task = super.taskWithoutResult(id);
            Runnable action = this.afterTaskRead;
            if (action != null) {
                this.afterTaskRead = null;
                action.run();
            }
            return task;
        }

        @Override
        protected TaskAndResultTransaction tx() {
            if (this.taskTx == null) {
                this.taskTx = new TaskAndResultTransaction(
                              this.graph, this.graph.loadSystemStore()) {
                    @Override
                    public HugeVertex constructTaskVertex(HugeTask<?> task) {
                        Runnable action = beforeTaskVertex;
                        if (action != null) {
                            beforeTaskVertex = null;
                            action.run();
                        }
                        HugeVertex vertex = super.constructTaskVertex(task);
                        action = afterTaskVertex;
                        if (action != null) {
                            afterTaskVertex = null;
                            action.run();
                        }
                        return vertex;
                    }

                    @Override
                    public HugeVertex addVertex(HugeVertex vertex) {
                        return addTaskVertex(vertex, super::addVertex);
                    }
                };
            }
            return this.taskTx;
        }

        private HugeVertex addTaskVertex(HugeVertex vertex,
                                         UnaryOperator<HugeVertex> add) {
            if (this.failNextTaskResultSave &&
                TaskAndResultTransaction.TASKRESULT.equals(vertex.label())) {
                this.failNextTaskResultSave = false;
                throw new HugeException("Mock task result save failure");
            }
            HugeVertex added = add.apply(vertex);
            if (this.afterAddVertex != null) {
                this.afterAddVertex.accept(added);
            }
            return added;
        }

        private HugeVertex stored(Object id) {
            return (HugeVertex) QueryResults.one(this.tx().queryTaskInfos(id));
        }

        public void failNextTaskResultDelete() {
            this.failNextTaskResultDelete = true;
        }

        public void allowTaskResultDelete() {
            this.failNextTaskResultDelete = false;
        }

        public void closeAndShutdown() {
            try {
                this.close();
            } finally {
                this.schedulerExecutor.shutdownNow();
                this.taskDbExecutor.shutdownNow();
                this.schemaTaskExecutor.shutdownNow();
                this.olapTaskExecutor.shutdownNow();
                this.gremlinTaskExecutor.shutdownNow();
                this.ephemeralTaskExecutor.shutdownNow();
            }
        }

        private boolean vertexExists(Object id) {
            return this.call(() -> this.stored(id) != null);
        }

        private void checkResultReadAllowed() {
            if (this.forbidResultRead) {
                throw new AssertionError("Unexpected task result read");
            }
        }
    }
}
