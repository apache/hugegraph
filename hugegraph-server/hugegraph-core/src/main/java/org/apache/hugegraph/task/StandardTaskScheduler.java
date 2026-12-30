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

package org.apache.hugegraph.task;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.backend.page.PageInfo;
import org.apache.hugegraph.query.Condition;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.backend.query.QueryResults;
import org.apache.hugegraph.backend.store.BackendStore;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.exception.ConnectionException;
import org.apache.hugegraph.exception.NotFoundException;
import org.apache.hugegraph.iterator.ExtendableIterator;
import org.apache.hugegraph.iterator.MapperIterator;
import org.apache.hugegraph.job.EphemeralJob;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.task.HugeTask.P;
import org.apache.hugegraph.task.TaskCallable.SysTaskCallable;
import org.apache.hugegraph.task.TaskManager.ContextCallable;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.util.Blob;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.Log;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.slf4j.Logger;

import com.google.common.collect.ImmutableMap;

public class StandardTaskScheduler implements TaskScheduler {

    private static final Logger LOG = Log.logger(StandardTaskScheduler.class);

    private final HugeGraphParams graph;
    private final ServerInfoManager serverManager;

    private final ExecutorService taskExecutor;
    private final ExecutorService taskDbExecutor;

    private final Map<Id, HugeTask<?>> tasks;
    private final Map<Id, List<PendingTask>> executions;

    private volatile TaskTransaction taskTx;
    private boolean admissionClosed;
    private int cancellations;

    public StandardTaskScheduler(HugeGraphParams graph,
                                 ExecutorService taskExecutor,
                                 ExecutorService taskDbExecutor) {
        E.checkNotNull(graph, "graph");
        E.checkNotNull(taskExecutor, "taskExecutor");
        E.checkNotNull(taskDbExecutor, "dbExecutor");

        this.graph = graph;
        this.taskExecutor = taskExecutor;
        this.taskDbExecutor = taskDbExecutor;

        this.serverManager = new ServerInfoManager(graph);
        this.tasks = new ConcurrentHashMap<>();
        this.executions = new ConcurrentHashMap<>();

        this.taskTx = null;
    }

    private static boolean sleep(long ms) {
        try {
            Thread.sleep(ms);
            return true;
        } catch (InterruptedException ignored) {
            // Ignore InterruptedException
            return false;
        }
    }

    @Override
    public HugeGraph graph() {
        return this.graph.graph();
    }

    @Override
    public String graphName() {
        return this.graph.name();
    }

    @Override
    public String spaceGraphName() {
        return this.graph.spaceGraphName();
    }

    @Override
    public synchronized int pendingTasks() {
        return this.tasks.size() + this.cancellations;
    }

    private TaskTransaction tx() {
        // NOTE: only the owner thread can access task tx
        if (this.taskTx == null) {
            /*
             * NOTE: don't synchronized(this) to avoid potential deadlock
             * when multiple threads are accessing task transaction.
             * We use this.serverManager as a monitor here for thread safety.
             */
            synchronized (this.serverManager) {
                if (this.taskTx == null) {
                    BackendStore store = this.graph.loadSystemStore();
                    TaskTransaction tx = new TaskTransaction(this.graph, store);
                    assert this.taskTx == null; // maybe reentrant?
                    this.taskTx = tx;
                }
            }
        }
        assert this.taskTx != null;
        return this.taskTx;
    }

    @Override
    public synchronized <V> void restoreTasks() {
        this.checkAdmission();
        List<HugeTask<V>> taskList = new ArrayList<>();
        // Single-node mode: restore pending tasks without server filtering.
        // Don't restore legacy SCHEDULING/SCHEDULED tasks globally; they were
        // owned by the removed master-worker scheduler.
        for (TaskStatus status : TaskStatus.PENDING_STATUSES) {
            String page = this.supportsPaging() ? PageInfo.PAGE_NONE : null;
            do {
                Iterator<HugeTask<V>> iter;
                for (iter = this.findTask(status, PAGE_SIZE, page, false);
                     iter.hasNext(); ) {
                    HugeTask<V> task = iter.next();
                    taskList.add(task);
                }
                if (page != null) {
                    page = PageInfo.pageInfo(iter);
                }
            } while (page != null);
        }
        for (HugeTask<V> task : taskList) {
            LOG.info("restore task {}", task);
            this.restore(task);
        }
        try {
            this.graph.graphTransaction().commit();
        } finally {
            this.graph.closeTx();
        }
    }

    private <V> Future<?> restore(HugeTask<V> task) {
        E.checkArgumentNotNull(task, "Task can't be null");
        E.checkArgument(!this.tasks.containsKey(task.id()),
                        "Task '%s' is already in the queue", task.id());
        E.checkArgument(!task.isDone() && !task.completed(),
                        "No need to restore completed task '%s' with status %s",
                        task.id(), task.status());
        task.status(TaskStatus.RESTORING);
        task.retry();
        return this.submitTask(task);
    }

    @Override
    public synchronized <V> Future<?> schedule(HugeTask<V> task) {
        this.checkAdmission();
        E.checkArgumentNotNull(task, "Task can't be null");

        /*
         * Just submit to queue if status=QUEUED (means re-schedule task)
         * NOTE: schedule() method may be called multi times by
         * HugeTask.checkDependenciesSuccess() method
         */
        if (task.status() == TaskStatus.QUEUED) {
            return this.resubmitTask(task);
        }

        /*
         * Due to EphemeralJob won't be serialized and deserialized through
         * shared storage, submit EphemeralJob immediately on any node
         */
        if (task.callable() instanceof EphemeralJob) {
            // NOTE: we don't need to save EphemeralJob task
            task.status(TaskStatus.QUEUED);
            return this.submitTask(task);
        }

        task.status(TaskStatus.QUEUED);
        return this.submitTask(task, true);
    }

    private <V> Future<?> submitTask(HugeTask<V> task) {
        return this.submitTask(task, false);
    }

    private <V> Future<?> submitTask(HugeTask<V> task, boolean saveAfterQueued) {
        int size = this.tasks.size() + 1;
        E.checkArgument(size <= MAX_PENDING_TASKS,
                        "Pending tasks size %s has exceeded the max limit %s",
                        size, MAX_PENDING_TASKS);
        this.initTaskCallable(task);
        assert !this.tasks.containsKey(task.id()) : task;
        this.tasks.put(task.id(), task);
        if (saveAfterQueued) {
            try {
                this.save(task);
            } catch (RuntimeException e) {
                this.tasks.remove(task.id());
                throw e;
            }
        }
        return this.submitExecution(task);
    }

    private <V> Future<?> resubmitTask(HugeTask<V> task) {
        E.checkArgument(task.status() == TaskStatus.QUEUED,
                        "Can't resubmit task '%s' with status %s",
                        task.id(), TaskStatus.QUEUED);
        E.checkArgument(this.tasks.containsKey(task.id()),
                        "Can't resubmit task '%s' not been submitted before",
                        task.id());
        return this.submitExecution(task);
    }

    private Future<?> submitExecution(HugeTask<?> task) {
        PendingTask pending = new PendingTask(task);
        this.executions.computeIfAbsent(task.id(), id -> new ArrayList<>()).add(pending);
        try {
            this.taskExecutor.execute(pending);
        } catch (RuntimeException | Error error) {
            this.finishExecution(pending);
            throw error;
        }
        return pending;
    }

    private synchronized void finishExecution(PendingTask pending) {
        List<PendingTask> outstanding = this.executions.get(pending.task.id());
        if (outstanding != null && outstanding.remove(pending) && outstanding.isEmpty()) {
            this.executions.remove(pending.task.id());
            this.tasks.remove(pending.task.id(), pending.task);
        }
    }

    private synchronized void cancelQueuedExecutions(Id id) {
        List<PendingTask> outstanding = this.executions.get(id);
        if (outstanding != null) {
            for (PendingTask pending : new ArrayList<>(outstanding)) {
                pending.cancelBeforeStart();
            }
        }
    }

    private final class PendingTask extends FutureTask<Void> {

        private final HugeTask<?> task;
        private final AtomicBoolean started = new AtomicBoolean();

        private PendingTask(HugeTask<?> task) {
            super(new ContextCallable<>(() -> {
                task.run();
                return null;
            }));
            this.task = task;
        }

        @Override
        public void run() {
            if (!this.started.compareAndSet(false, true)) {
                return;
            }
            try {
                super.run();
            } finally {
                // A cleanup failure must retain this owner and prevent close ACK.
                StandardTaskScheduler.this.graph.closeTx();
                StandardTaskScheduler.this.finishExecution(this);
            }
        }

        @Override
        protected void done() {
            if (this.isCancelled()) {
                // Cancelling the dispatch Future must not run HugeTask callbacks
                // on its caller or cancel a later dependency retry.
                this.cancelBeforeStart();
            }
        }

        private void cancelBeforeStart() {
            if (this.started.compareAndSet(false, true)) {
                super.cancel(false);
                if (StandardTaskScheduler.this.taskExecutor instanceof ThreadPoolExecutor) {
                    ((ThreadPoolExecutor) StandardTaskScheduler.this.taskExecutor).remove(this);
                }
                StandardTaskScheduler.this.finishExecution(this);
            }
        }
    }

    private void checkAdmission() {
        E.checkState(!this.admissionClosed, "Task scheduler for graph '%s' is closing",
                     this.spaceGraphName());
    }

    public <V> void initTaskCallable(HugeTask<V> task) {
        task.scheduler(this);

        TaskCallable<V> callable = task.callable();
        callable.task(task);
        callable.graph(this.graph());
        if (callable instanceof SysTaskCallable) {
            // Only authorized to the necessary tasks
            ((SysTaskCallable<V>) callable).params(this.graph);
        }
    }

    @Override
    public <V> void cancel(HugeTask<V> task) {
        E.checkArgumentNotNull(task, "Task can't be null");
        boolean callerTxOpen = this.graph.graph().tx().isOpen();
        HugeTask<?> memTask;
        synchronized (this) {
            if (task.completed() || task.cancelling()) {
                return;
            }
            memTask = this.tasks.get(task.id());
            if (memTask == null) {
                this.checkAdmission();
            }
            this.cancellations++;
        }
        // HugeTask.cancel() runs done/cancelled callbacks on this caller.
        // Do not hold the scheduler monitor while they wait for storage/workers.
        try {
            if (memTask != null) {
                boolean cancelled = memTask.cancel(true);
                if (cancelled) {
                    task.overwriteStatus(TaskStatus.CANCELLED);
                }
                return;
            }
            if (task.status(TaskStatus.CANCELLED)) {
                this.save(task);
                return;
            }
            throw new HugeException("Can't cancel task '%s' in status %s",
                                    task.id(), task.status());
        } finally {
            if (memTask != null && memTask.isCancelled()) {
                this.cancelQueuedExecutions(task.id());
            }
            // Keep the callback registered until its own transaction really closes.
            if (!callerTxOpen) {
                this.graph.closeTx();
            }
            synchronized (this) {
                this.cancellations--;
            }
        }
    }

    @Override
    public ServerInfoManager serverManager() {
        return this.serverManager;
    }
    @Override
    public void taskDone(HugeTask<?> task) {
        // Logical completion/cancellation can precede the worker's final cleanup.
        if (!this.executions.containsKey(task.id())) {
            this.remove(task);
        }
        // Single-node mode: no need to manage load
        LOG.debug("Task '{}' done", task.id());
    }

    protected void remove(HugeTask<?> task) {
        this.remove(task, false);
    }

    protected void remove(HugeTask<?> task, boolean force) {
        E.checkNotNull(task, "remove task");
        if (this.executions.containsKey(task.id())) {
            return;
        }
        HugeTask<?> delTask = this.tasks.remove(task.id());
        if (delTask != null && delTask != task) {
            LOG.warn("Task '{}' may be inconsistent status {}(expect {})",
                     task.id(), task.status(), delTask.status());
        }
        assert force || delTask == null || delTask.completed() ||
               delTask.cancelling() || delTask.isCancelled() : delTask;
    }

    @Override
    public <V> void save(HugeTask<V> task) {
        LOG.debug("Saving task: {}", task);
        task.scheduler(this);
        E.checkArgumentNotNull(task, "Task can't be null");
        this.call(() -> {
            // Completion can save after deletion, while this exact
            // execution owner is still retained for native cleanup.
            if (task.status() == TaskStatus.DELETING && this.tasks.get(task.id()) == task &&
                QueryResults.one(this.tx().queryTaskInfos(task.id())) == null) {
                return null;
            }
            // Construct vertex from task
            HugeVertex vertex = this.tx().constructVertex(task);
            // Delete index of old vertex to avoid stale index
            this.tx().deleteIndex(vertex);
            // Add or update task info to backend store
            return this.tx().addVertex(vertex);
        });
    }

    @Override
    public void init() {
        this.call(() -> this.tx().initSchema());
    }

    @Override
    public synchronized boolean close() {
        this.admissionClosed = true;
        // Running tasks still need the task DB transaction to persist done().
        // Retain the scheduler and its owners until a later close attempt.
        if (this.pendingTasks() != 0) {
            return false;
        }
        Throwable failure = null;
        boolean closed = false;
        try {
            if (!this.taskDbExecutor.isShutdown()) {
                this.call(() -> {
                    Throwable workerFailure = null;
                    for (Runnable close : new Runnable[]{() -> {
                        try {
                            this.tx().close();
                        } catch (ConnectionException ignored) {
                            // ConnectionException means no connection established
                        }
                    }, this.graph::closeTx}) {
                        try {
                            close.run();
                        } catch (RuntimeException | Error error) {
                            if (workerFailure == null) {
                                workerFailure = error;
                            } else if (workerFailure != error) {
                                workerFailure.addSuppressed(error);
                            }
                        }
                    }
                    if (workerFailure instanceof Error matchedError) {
                        throw matchedError;
                    }
                    if (workerFailure != null) {
                        throw (RuntimeException) workerFailure;
                    }
                });
            }
        } catch (RuntimeException | Error error) {
            failure = error;
            throw error;
        } finally {
            try {
                closed = this.serverManager.close();
            } catch (RuntimeException | Error error) {
                if (failure == null) {
                    throw error;
                }
                if (failure != error) {
                    failure.addSuppressed(error);
                }
            }
        }
        return closed;
    }

    @Override
    public <V> HugeTask<V> task(Id id) {
        return this.task(id, true);
    }

    @Override
    public <V> HugeTask<V> task(Id id, boolean withResult) {
        E.checkArgumentNotNull(id, "Parameter task id can't be null");
        @SuppressWarnings("unchecked")
        HugeTask<V> task = (HugeTask<V>) this.tasks.get(id);
        if (task != null && task.status() != TaskStatus.DELETING) {
            return withResult ? task : task.copyWithoutResult();
        }
        return this.findTask(id, withResult);
    }

    @Override
    public TaskResultSnapshot taskResultSnapshot(Id id) {
        E.checkArgumentNotNull(id, "Parameter task id can't be null");
        HugeTask<?> task = this.tasks.get(id);
        if (task != null && task.status() != TaskStatus.SUCCESS) {
            return new TaskResultSnapshot(id, task.status(), null);
        }

        TaskResultSnapshot snapshot = this.call(() -> {
            Iterator<Vertex> vertices = this.tx().queryTaskInfos(id);
            HugeVertex vertex = (HugeVertex) QueryResults.one(vertices);
            if (vertex == null) {
                return task == null ? null :
                       new TaskResultSnapshot(id, task.status(), null);
            }

            TaskStatus status = task == null ?
                                HugeTask.fromVertex(vertex, false).status() :
                                task.status();
            if (status != TaskStatus.SUCCESS) {
                return new TaskResultSnapshot(id, status, null);
            }
            Blob blob = vertex.getPropertyValue(
                    vertex.graph().propertyKey(P.RESULT).id());
            byte[] result = blob == null ? null : blob.bytes();
            return new TaskResultSnapshot(id, status, result);
        });
        if (snapshot == null) {
            throw new NotFoundException("Can't find task with id '%s'", id);
        }
        return snapshot;
    }

    @Override
    public TaskResultMetadata taskResultMetadata(Id id) {
        E.checkArgumentNotNull(id, "Parameter task id can't be null");
        HugeTask<?> task = this.tasks.get(id);
        if (task != null && task.status() != TaskStatus.SUCCESS) {
            return new TaskResultMetadata(id, task.status(), false);
        }

        TaskResultMetadata metadata = this.call(() -> {
            Iterator<Vertex> vertices = this.tx().queryTaskInfos(id);
            HugeVertex vertex = (HugeVertex) QueryResults.one(vertices);
            if (vertex == null) {
                return task == null ? null :
                       new TaskResultMetadata(id, task.status(), false);
            }

            TaskStatus status = task == null ?
                                HugeTask.fromVertex(vertex, false).status() :
                                task.status();
            if (status != TaskStatus.SUCCESS) {
                return new TaskResultMetadata(id, status, false);
            }
            boolean hasResult = vertex.hasProperty(
                    vertex.graph().propertyKey(P.RESULT).id());
            return new TaskResultMetadata(id, status, hasResult);
        });
        if (metadata == null) {
            throw new NotFoundException("Can't find task with id '%s'", id);
        }
        return metadata;
    }

    @Override
    public <V> Iterator<HugeTask<V>> tasks(List<Id> ids) {
        return this.tasks(ids, true);
    }

    @Override
    public <V> Iterator<HugeTask<V>> tasks(List<Id> ids,
                                           boolean withResult) {
        List<Id> taskIdsNotInMem = new ArrayList<>();
        List<HugeTask<V>> taskInMem = new ArrayList<>();
        for (Id id : ids) {
            @SuppressWarnings("unchecked")
            HugeTask<V> task = (HugeTask<V>) this.tasks.get(id);
            if (task != null && task.status() != TaskStatus.DELETING) {
                taskInMem.add(withResult ? task : task.copyWithoutResult());
            } else {
                taskIdsNotInMem.add(id);
            }
        }
        ExtendableIterator<HugeTask<V>> iterator;
        if (taskInMem.isEmpty()) {
            iterator = new ExtendableIterator<>();
        } else {
            iterator = new ExtendableIterator<>(taskInMem.iterator());
        }
        iterator.extend(this.findTasks(taskIdsNotInMem, withResult));
        return iterator;
    }

    @Override
    public <V> Iterator<HugeTask<V>> tasks(TaskStatus status, long limit,
                                           String page) {
        return this.tasks(status, limit, page, true);
    }

    @Override
    public <V> Iterator<HugeTask<V>> tasks(TaskStatus status, long limit,
                                           String page, boolean withResult) {
        if (status == null) {
            return this.findAllTask(limit, page, withResult);
        }
        return this.findTask(status, limit, page, withResult);
    }

    public <V> HugeTask<V> findTask(Id id) {
        return this.findTask(id, true);
    }

    public <V> HugeTask<V> findTask(Id id, boolean withResult) {
        HugeTask<V> result = this.call(() -> {
            Iterator<Vertex> vertices = this.tx().queryTaskInfos(id);
            Vertex vertex = QueryResults.one(vertices);
            if (vertex == null) {
                return null;
            }
            return HugeTask.fromVertex(vertex, withResult);
        });
        if (result == null) {
            throw new NotFoundException("Can't find task with id '%s'", id);
        }
        return result;
    }

    public <V> Iterator<HugeTask<V>> findTasks(List<Id> ids) {
        return this.findTasks(ids, true);
    }

    public <V> Iterator<HugeTask<V>> findTasks(List<Id> ids,
                                               boolean withResult) {
        return this.queryTask(ids, withResult);
    }

    public <V> Iterator<HugeTask<V>> findAllTask(long limit, String page) {
        return this.findAllTask(limit, page, true);
    }

    public <V> Iterator<HugeTask<V>> findAllTask(long limit, String page,
                                                 boolean withResult) {
        return this.queryTask(ImmutableMap.of(), limit, page, withResult);
    }

    public <V> Iterator<HugeTask<V>> findTask(TaskStatus status,
                                              long limit, String page) {
        return this.findTask(status, limit, page, true);
    }

    public <V> Iterator<HugeTask<V>> findTask(TaskStatus status,
                                              long limit, String page,
                                              boolean withResult) {
        return this.queryTask(P.STATUS, status.code(), limit, page,
                              withResult);
    }

    @Override
    public <V> HugeTask<V> delete(Id id, boolean force) {
        this.checkOnMasterNode("delete");

        HugeTask<?> running = this.tasks.get(id);
        HugeTask<?> task = this.task(id, false);
        /*
         * The following is out of date when the task running on worker node:
         * HugeTask<?> task = this.tasks.get(id);
         * Tasks are removed from memory after completed at most time,
         * but there is a tiny gap between tasks is completed and
         * removed from memory.
         * We assume tasks only in memory may be incomplete status,
         * in fact, it is also possible to appear on the backend tasks
         * when the database status is inconsistent.
         */
        if (running != null) {
            E.checkArgument(force || running.completed() ||
                            (running.status() == TaskStatus.DELETING && task.completed()),
                            "Can't delete incomplete task '%s' in status %s" +
                            ", Please try to cancel the task first",
                            id, running.status());
            boolean completed = running.completed();
            if (force) {
                running.overwriteStatus(TaskStatus.DELETING);
                if (!completed) {
                    running.cancel(true);
                }
            }
            this.remove(running, force);
        } else if (task != null) {
            E.checkArgument(force || task.completed(),
                            "Can't delete incomplete task '%s' in status %s" +
                            ", Please try to cancel the task first",
                            id, task.status());
            this.remove(task, force);
        }

        return this.call(() -> {
            Iterator<Vertex> vertices = this.tx().queryTaskInfos(id);
            HugeVertex vertex = (HugeVertex) QueryResults.one(vertices);
            if (vertex == null) {
                return null;
            }
            HugeTask<V> result = HugeTask.fromVertex(vertex, false);
            E.checkState(force || result.completed(),
                         "Can't delete incomplete task '%s' in status %s",
                         id, result.status());
            // A non-force request must pass the persisted completion check
            // before its retained owner can be marked for deletion.
            if (!force && running != null && this.tasks.get(id) == running) {
                running.overwriteStatus(TaskStatus.DELETING);
            }
            this.tx().removeTaskVertex(vertex);
            return result;
        });
    }

    @Override
    public <V> HugeTask<V> waitUntilTaskCompleted(Id id, long seconds)
            throws TimeoutException {
        return this.waitUntilTaskCompleted(id, seconds, QUERY_INTERVAL);
    }

    @Override
    public <V> HugeTask<V> waitUntilTaskCompleted(Id id)
            throws TimeoutException {
        // This method is just used by tests
        long timeout = this.graph.configuration()
                                 .get(CoreOptions.TASK_WAIT_TIMEOUT);
        return this.waitUntilTaskCompleted(id, timeout, 1L);
    }

    private <V> HugeTask<V> waitUntilTaskCompleted(Id id, long seconds,
                                                   long intervalMs)
            throws TimeoutException {
        long passes = seconds * 1000 / intervalMs;
        HugeTask<V> task = null;
        for (long pass = 0; ; pass++) {
            try {
                task = this.task(id);
            } catch (NotFoundException e) {
                if (task != null && task.completed()) {
                    assert task.id().asLong() < 0L : task.id();
                    sleep(intervalMs);
                    return task;
                }
                throw e;
            }
            if (task.completed()) {
                // Wait for the task result being set after the status is completed
                sleep(intervalMs);
                return task;
            }
            if (pass >= passes) {
                break;
            }
            sleep(intervalMs);
        }
        throw new TimeoutException(String.format(
                "Task '%s' was not completed in %s seconds", id, seconds));
    }

    @Override
    public void waitUntilAllTasksCompleted(long seconds)
            throws TimeoutException {
        long passes = seconds * 1000 / QUERY_INTERVAL;
        int taskSize;
        for (long pass = 0; ; pass++) {
            taskSize = this.pendingTasks();
            if (taskSize == 0) {
                sleep(QUERY_INTERVAL);
                return;
            }
            if (pass >= passes) {
                break;
            }
            sleep(QUERY_INTERVAL);
        }
        throw new TimeoutException(String.format(
                "There are still %s incomplete tasks after %s seconds",
                taskSize, seconds));
    }

    @Override
    public void checkRequirement(String op) {
        this.checkOnMasterNode(op);
    }

    private <V> Iterator<HugeTask<V>> queryTask(String key, Object value,
                                                long limit, String page) {
        return this.queryTask(key, value, limit, page, true);
    }

    private <V> Iterator<HugeTask<V>> queryTask(String key, Object value,
                                                long limit, String page,
                                                boolean withResult) {
        return this.queryTask(ImmutableMap.of(key, value), limit, page,
                              withResult);
    }

    private <V> Iterator<HugeTask<V>> queryTask(Map<String, Object> conditions,
                                                long limit, String page) {
        return this.queryTask(conditions, limit, page, true);
    }

    private <V> Iterator<HugeTask<V>> queryTask(Map<String, Object> conditions,
                                                long limit, String page,
                                                boolean withResult) {
        return this.call(() -> {
            ConditionQuery query;
            if (this.tx().storeFeatures().supportsTaskAndServerVertex()) {
                query = new ConditionQuery(HugeType.TASK);
            } else {
                query = new ConditionQuery(HugeType.VERTEX);
            }
            if (page != null) {
                query.page(page);
            }
            VertexLabel vl = this.graph().vertexLabel(P.TASK);
            query.eq(HugeKeys.LABEL, vl.id());
            for (Map.Entry<String, Object> entry : conditions.entrySet()) {
                PropertyKey pk = this.graph().propertyKey(entry.getKey());
                query.query(Condition.eq(pk.id(), entry.getValue()));
            }
            query.showHidden(true);
            if (limit != NO_LIMIT) {
                query.limit(limit);
            }
            Iterator<Vertex> vertices = this.tx().queryVertices(query);
            Iterator<HugeTask<V>> tasks =
                    new MapperIterator<>(vertices, vertex -> {
                        return HugeTask.fromVertex(vertex, withResult);
                    });
            // Convert iterator to list to avoid across thread tx accessed
            return QueryResults.toList(tasks);
        });
    }

    private <V> Iterator<HugeTask<V>> queryTask(List<Id> ids) {
        return this.queryTask(ids, true);
    }

    private <V> Iterator<HugeTask<V>> queryTask(List<Id> ids,
                                                boolean withResult) {
        return this.call(() -> {
            Object[] idArray = ids.toArray(new Id[0]);
            Iterator<Vertex> vertices = this.tx().queryTaskInfos(idArray);
            Iterator<HugeTask<V>> tasks =
                    new MapperIterator<>(vertices, vertex -> {
                        return HugeTask.fromVertex(vertex, withResult);
                    });
            // Convert iterator to list to avoid across thread tx accessed
            return QueryResults.toList(tasks);
        });
    }

    @Override
    public <V> V call(Runnable runnable) {
        return this.call(Executors.callable(runnable, null));
    }

    @Override
    public <V> V call(Callable<V> callable) {
        assert !Thread.currentThread().getName().startsWith(
                "task-db-worker") : "can't call by itself";
        try {
            // Pass task context for db thread
            callable = new ContextCallable<>(callable);
            // Ensure all db operations are executed in dbExecutor thread(s)
            return this.taskDbExecutor.submit(callable).get();
        } catch (Throwable e) {
            throw new HugeException("Failed to update/query TaskStore: %s",
                                    e, e.toString());
        }
    }

    @Deprecated
    private void checkOnMasterNode(String op) {
        // Single-node mode: all operations are allowed, no role check needed
    }

    private boolean supportsPaging() {
        return this.graph.backendStoreFeatures().supportsQueryByPage();
    }
}
