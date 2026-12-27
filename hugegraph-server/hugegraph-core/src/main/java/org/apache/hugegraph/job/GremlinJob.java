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

package org.apache.hugegraph.job;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import javax.script.ScriptException;

import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.exception.LimitExceedException;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.security.script.ScriptBindings;
import org.apache.hugegraph.security.script.ScriptExecutionBudget;
import org.apache.hugegraph.security.script.ScriptJobContext;
import org.apache.hugegraph.security.script.ScriptPolicyRuntime;
import org.apache.hugegraph.traversal.optimize.HugeScriptTraversal;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalInterruptedException;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;

public class GremlinJob extends UserJob<Object> {

    public static final String TASK_TYPE = "gremlin";
    public static final String TASK_BIND_NAME = "gremlinJob";
    public static final int TASK_RESULTS_MAX_SIZE = (int) Query.DEFAULT_CAPACITY;

    @Override
    public String type() {
        return TASK_TYPE;
    }

    @Override
    public Object execute() throws Exception {
        String input = this.task().input();
        E.checkArgumentNotNull(input, "The input can't be null");
        @SuppressWarnings("unchecked")
        Map<String, Object> map = JsonUtil.fromJson(input, Map.class);

        Object value = map.get("gremlin");
        E.checkArgument(value instanceof String,
                        "Invalid gremlin value '%s'", value);
        String gremlin = (String) value;

        value = map.get("bindings");
        E.checkArgument(value instanceof Map,
                        "Invalid bindings value '%s'", value);
        @SuppressWarnings("unchecked")
        Map<String, Object> bindings = (Map<String, Object>) value;

        value = map.get("language");
        E.checkArgument(value instanceof String,
                        "Invalid language value '%s'", value);
        String language = (String) value;

        value = map.get("aliases");
        E.checkArgument(value instanceof Map,
                        "Invalid aliases value '%s'", value);
        @SuppressWarnings("unchecked")
        Map<String, String> aliases = (Map<String, String>) value;

        boolean policy = ScriptPolicyRuntime.enabled();
        long timeout = 0L;
        if (policy) {
            bindings = ScriptBindings.client(bindings);
            timeout = this.graph().option(CoreOptions.TASK_GREMLIN_TIMEOUT);
        }
        bindings.put(TASK_BIND_NAME, new GremlinJobProxy());

        HugeScriptTraversal<?, ?> traversal = new HugeScriptTraversal<>(
                this.graph().traversal(),
                language, gremlin,
                bindings, aliases);
        if (!policy) {
            Object result;
            try {
                result = this.collectResults(traversal);
            } finally {
                traversal.close();
                this.graph().tx().commit();
            }
            checkResultsSize(result);
            return result;
        }

        // The first hasNext() evaluates the script. Its lazy results must
        // share the same deadline, including a tighter enclosing budget.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeout);
        Long previous = ScriptExecutionBudget.enter(deadline);
        boolean succeeded = false;
        try {
            Object result;
            try (traversal) {
                this.checkActive();
                result = this.collectResults(traversal);
                checkResultsSize(result);
            }
            // An empty final hasNext() or close() can itself take time.
            this.checkActive();
            succeeded = true;
            return result;
        } catch (RuntimeException error) {
            // Compilation and budget checks can wrap an interrupt. HugeTask
            // needs an interruption as the root cause while cancel() runs.
            if (this.task().cancelled() && isScriptInterruption(error)) {
                TraversalInterruptedException interrupted = new TraversalInterruptedException();
                interrupted.addSuppressed(error);
                throw interrupted;
            }
            // A shorter enclosing budget or an interrupt can report the same timeout.
            if (!Thread.currentThread().isInterrupted() && ScriptExecutionBudget.deadline() == deadline &&
                System.nanoTime() - deadline >= 0 && isExecutionTimeout(HugeException.rootCause(error))) {
                throw new HugeException("SCRIPT_EXECUTION_TIMEOUT: Gremlin job exceeded its %d-second limit (%s)",
                                        error, timeout, CoreOptions.TASK_GREMLIN_TIMEOUT.name());
            }
            throw error;
        } finally {
            ScriptExecutionBudget.exit(previous);
            if (succeeded) {
                this.graph().tx().commit();
            } else {
                this.graph().tx().rollback();
            }
        }
    }

    private static boolean isScriptInterruption(RuntimeException error) {
        Throwable cause = HugeException.rootCause(error);
        return (cause instanceof ScriptException && "SCRIPT_COMPILE_INTERRUPTED".equals(cause.getMessage())) ||
               isExecutionTimeout(cause);
    }

    private static boolean isExecutionTimeout(Throwable cause) {
        // Lazy results can propagate the budget's IllegalStateException directly.
        return (cause instanceof ScriptException || cause instanceof IllegalStateException) &&
               "SCRIPT_EXECUTION_TIMEOUT".equals(cause.getMessage());
    }

    private void checkActive() throws InterruptedException {
        if (this.task().cancelled() || Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Gremlin job interrupted");
        }
        ScriptExecutionBudget.check(ScriptExecutionBudget.deadline());
    }

    private Object collectResults(HugeScriptTraversal<?, ?> traversal)
            throws InterruptedException {
        List<Object> results = new ArrayList<>();
        long capacity = Query.defaultCapacity(Query.NO_CAPACITY);
        try {
            this.drain(traversal, results);
            Object result = traversal.result();
            if (ScriptPolicyRuntime.enabled() && result instanceof Iterator<?> iterator) {
                try {
                    this.drain(iterator, results);
                    return results;
                } finally {
                    CloseableIterator.closeIterator(iterator);
                }
            }
            return result != null ? result : results;
        } finally {
            Query.defaultCapacity(capacity);
        }
    }

    private void drain(Iterator<?> iterator, List<Object> results)
            throws InterruptedException {
        while (iterator.hasNext()) {
            if (ScriptPolicyRuntime.enabled()) {
                this.checkActive();
            }
            results.add(iterator.next());
            checkResultsSize(results);
            Thread.yield();
        }
    }

    private void checkResultsSize(Object results) {
        int size = 0;
        if (results instanceof Collection<?> collection) {
            size = collection.size();
        }
        if (size > TASK_RESULTS_MAX_SIZE) {
            throw new LimitExceedException(
                    "Job results size %s has exceeded the max limit %s",
                    size, TASK_RESULTS_MAX_SIZE);
        }
    }

    /**
     * Used by gremlin script
     */
    @SuppressWarnings("unused")
    private class GremlinJobProxy implements ScriptJobContext {

        public void setMinSaveInterval(long seconds) {
            GremlinJob.this.setMinSaveInterval(seconds);
        }

        public void updateProgress(int progress) {
            GremlinJob.this.updateProgress(progress);
        }

        public int progress() {
            return GremlinJob.this.progress();
        }
    }
}
