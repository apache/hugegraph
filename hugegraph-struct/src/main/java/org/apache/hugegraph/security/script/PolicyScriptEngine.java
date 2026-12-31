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

package org.apache.hugegraph.security.script;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Iterator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import javax.script.AbstractScriptEngine;
import javax.script.Bindings;
import javax.script.Compilable;
import javax.script.CompiledScript;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptException;
import javax.script.SimpleBindings;

import org.apache.hugegraph.util.Log;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngineFactory;
import org.apache.tinkerpop.gremlin.jsr223.GremlinScriptChecker;
import org.apache.tinkerpop.gremlin.jsr223.GremlinScriptEngine;
import org.apache.tinkerpop.gremlin.jsr223.GremlinScriptEngineFactory;
import org.apache.tinkerpop.gremlin.jsr223.JavaTranslator;
import org.apache.tinkerpop.gremlin.process.traversal.Bytecode;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalInterruptedException;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;
import org.codehaus.groovy.control.CompilerConfiguration;
import org.codehaus.groovy.control.customizers.ASTTransformationCustomizer;
import org.codehaus.groovy.control.customizers.ImportCustomizer;
import org.slf4j.Logger;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import groovy.lang.Binding;
import groovy.lang.GroovyClassLoader;
import groovy.lang.Script;
import groovy.transform.CompileStatic;

/** A bounded compiler cache with fresh bindings and a fresh Script per evaluation. */
public final class PolicyScriptEngine extends AbstractScriptEngine
        implements GremlinScriptEngine, Compilable, AutoCloseable {

    private static final Logger LOG = Log.logger(PolicyScriptEngine.class);

    private static final long COMPILE_SECONDS = 5L;
    private static final long STARTUP_COMPILE_SECONDS = 120L;
    private static final ThreadPoolExecutor COMPILERS = new ThreadPoolExecutor(
            2, 2, 30L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(32), runnable -> {
                Thread thread = new Thread(runnable, "hugegraph-policy-compile");
                thread.setDaemon(true);
                return thread;
            }, new ThreadPoolExecutor.AbortPolicy());
    static {
        COMPILERS.allowCoreThreadTimeOut(true);
    }

    private final ScriptPolicyMetrics metrics = new ScriptPolicyMetrics();
    private final Object lifecycle = new Object();
    private final ScriptExecutionProfile profile;
    private final boolean session;
    private final ScriptMethodPolicy methods;
    private final GremlinQueryFastPath gremlin;
    private final Cache<CompilationKey, CompletableFuture<CompiledUnit>> cache;
    private volatile boolean closed;
    private boolean deferredSession;
    private Bindings persistentSession;
    private final ThreadLocal<PendingSession> pendingSession = new ThreadLocal<>();

    public PolicyScriptEngine(ScriptExecutionProfile profile) {
        this(profile, false);
    }

    public PolicyScriptEngine(ScriptExecutionProfile profile, boolean session) {
        if (session && profile != ScriptExecutionProfile.QUERY) {
            throw new IllegalArgumentException("Sessions require the query profile");
        }
        this.session = session;
        this.profile = profile;
        this.methods = new ScriptMethodPolicy(profile, session);
        this.gremlin = profile == ScriptExecutionProfile.QUERY && !session ? new GremlinQueryFastPath() : null;
        this.cache = Caffeine.newBuilder().maximumSize(256)
                             .expireAfterAccess(30, TimeUnit.MINUTES).executor(Runnable::run).recordStats()
                             .<CompilationKey, CompletableFuture<CompiledUnit>>removalListener(
                                     (key, future, cause) -> {
                                         if (future != null) {
                                             future.thenAccept(CompiledUnit::close);
                                         }
                                     }).build();
        ScriptPolicyMonitor.register(profile, this);
    }

    @Override
    public Object eval(String source, ScriptContext context) throws ScriptException {
        return this.evaluate(source, context, null, null, false);
    }

    private Object evaluate(String source, ScriptContext context, CompiledUnit compiled,
                            Map<String, Class<?>> types, boolean fixedTypes) throws ScriptException {
        this.metrics.evaluated();
        PendingSession pending = null;
        boolean returned = false;
        try {
            Bindings globals = context.getBindings(ScriptContext.GLOBAL_SCOPE);
            Bindings bindings;
            if (globals == null && !this.session) {
                bindings = context.getBindings(ScriptContext.ENGINE_SCOPE);
            } else {
                // Sessions retain a snapshot for publication. With globals, merge before validation
                // so that an engine-scope value still shadows the corresponding global binding.
                bindings = new SimpleBindings();
                if (globals != null) {
                    bindings.putAll(globals);
                }
                bindings.putAll(context.getBindings(ScriptContext.ENGINE_SCOPE));
            }
            // execution() always creates the isolated request copy, even without a merge above.
            Bindings isolated = ScriptBindings.execution(bindings, this.profile);
            if (this.closed) {
                throw new ScriptException("SCRIPT_ENGINE_CLOSED");
            }
            if (types != null) {
                Map<String, Class<?>> actualTypes = ScriptBindings.types(isolated);
                boolean matches = actualTypes.entrySet().containsAll(types.entrySet());
                if (fixedTypes && !matches) {
                    throw new ScriptException("SCRIPT_BINDING_TYPE_CHANGED");
                }
                // Added names can change which session locals need initialization from the binding.
                if (!matches || (this.session && !types.equals(actualTypes))) {
                    compiled = this.prepare(source, isolated);
                }
            }
            if (compiled == null) {
                checkSource(source);
            }
            if (compiled == null && this.gremlin != null) {
                GremlinQueryFastPath.Plan plan = this.gremlin.plan(source, isolated);
                if (plan != GremlinQueryFastPath.UNSUPPORTED) {
                    long deadline = ScriptExecutionBudget.deadline();
                    Traversal.Admin<?, ?> traversal = this.gremlin.bind(plan, isolated, deadline);
                    if (traversal != null) {
                        Object result = this.gremlin.execute(plan, traversal, deadline);
                        returned = true;
                        return result;
                    }
                }
            }
            CompiledUnit unit = compiled == null ? this.prepare(source, isolated) : compiled;
            Script script = (Script) unit.type.getDeclaredConstructor().newInstance();
            script.setBinding(new Binding(isolated));
            long deadline = ScriptExecutionBudget.deadline();
            ScriptExecutionBudget.check(deadline);
            if (this.session) {
                pending = new PendingSession(bindings, isolated, context.getBindings(ScriptContext.ENGINE_SCOPE));
            }
            Long previousDeadline = ScriptExecutionBudget.enter(deadline);
            Object result;
            try {
                result = script.run();
            } finally {
                ScriptExecutionBudget.exit(previousDeadline);
            }
            if (pending != null) {
                pending.result = result;
            }
            if (this.profile == ScriptExecutionProfile.STORE_FILTER && !(result instanceof Boolean)) {
                throw new IllegalArgumentException("SCRIPT_RESULT_DENIED: condition must return Boolean");
            }
            Object prepared = ScriptResults.prepare(result, deadline);
            if (this.session) {
                try {
                    pending.validate();
                } catch (RuntimeException | Error failure) {
                    if (prepared instanceof Iterator) {
                        try {
                            CloseableIterator.closeIterator((Iterator<?>) prepared);
                        } catch (RuntimeException | Error closeFailure) {
                            failure.addSuppressed(closeFailure);
                        }
                    }
                    throw failure;
                }
                if (this.deferredSession) {
                    this.pendingSession.set(pending);
                    if (prepared instanceof Iterator) {
                        returned = true;
                        return new SessionResultIterator((Iterator<?>) prepared, pending);
                    }
                } else {
                    pending.publish();
                }
            }
            returned = true;
            return prepared;
        } catch (ScriptException e) {
            this.metrics.rejected();
            if (this.session && Thread.currentThread().isInterrupted()) {
                throw new ScriptException(new InterruptedException("SCRIPT_EXECUTION_TIMEOUT"));
            }
            throw e;
        } catch (ScriptExecutionBudget.ExecutionTimeoutException e) {
            this.metrics.rejected();
            this.metrics.executionTimeout();
            if (this.session) {
                throw new ScriptException(new InterruptedException("SCRIPT_EXECUTION_TIMEOUT"));
            }
            throw new ScriptException("SCRIPT_EXECUTION_TIMEOUT");
        } catch (TraversalInterruptedException e) {
            this.metrics.rejected();
            this.metrics.executionTimeout();
            throw new ScriptException(e);
        } catch (Exception e) {
            this.metrics.rejected();
            if (interruptedCause(e)) {
                // Backend checks can clear the interrupt flag before wrapping InterruptedException.
                // Preserve TP's timeout lifecycle without exposing backend exception details.
                this.metrics.executionTimeout();
                throw new ScriptException(new InterruptedException("SCRIPT_EXECUTION_TIMEOUT"));
            }
            throw executionFailed(e);
        } catch (AssertionError error) {
            this.metrics.rejected();
            throw executionFailed(error);
        } catch (StackOverflowError error) {
            throw new ScriptException("SCRIPT_EXECUTION_LIMIT");
        } finally {
            if (!returned && pending != null) {
                pending.publishFailure();
            }
        }
    }

    private static boolean interruptedCause(Throwable error) {
        IdentityHashMap<Throwable, Boolean> seen = new IdentityHashMap<>();
        Throwable root = error;
        while (root.getCause() != null && seen.put(root, Boolean.TRUE) == null) {
            root = root.getCause();
        }
        return root instanceof InterruptedException || root instanceof TraversalInterruptedException ||
               root instanceof InterruptedIOException;
    }

    /** Enabled only by the session adapter that owns the GremlinExecutor lifecycle. */
    public void deferSessionPublication() {
        if (!this.session) {
            throw new IllegalStateException("Not a session engine");
        }
        // Load the streaming adapter before entering a SecurityManager-restricted worker.
        new SessionResultIterator(Collections.emptyIterator(),
                new PendingSession(new SimpleBindings(), new SimpleBindings(), new SimpleBindings()));
        this.deferredSession = true;
    }

    /** The protocol adapter supplies the real session map, distinct from GremlinExecutor's request copy. */
    public void deferSessionPublication(Bindings persistentSession) {
        this.deferSessionPublication();
        this.persistentSession = java.util.Objects.requireNonNull(persistentSession);
    }

    /** Called after TP consumes and serializes results; validation happened before each result was delivered. */
    public void publishSession(Bindings bindings) {
        PendingSession pending = this.pendingSession.get();
        if (pending != null) {
            if (pending.target != bindings || !pending.validated) {
                throw new IllegalStateException("SCRIPT_SESSION_LIFECYCLE_MISMATCH");
            }
            pending.publish();
            this.pendingSession.remove();
        }
    }

    /** Always called on the session worker, including failure, cancellation, and timeout. */
    public void abortSession() {
        PendingSession pending = this.pendingSession.get();
        this.pendingSession.remove();
        if (pending != null) {
            pending.publishFailure();
        }
    }

    private final class SessionResultIterator implements Iterator<Object>, AutoCloseable {

        private final Iterator<?> original;
        private final PendingSession pending;

        SessionResultIterator(Iterator<?> original, PendingSession pending) {
            this.original = original;
            this.pending = pending;
        }

        @Override
        public boolean hasNext() {
            try {
                boolean more = this.original.hasNext();
                // hasNext may execute filtering/side-effect closures, including on an empty traversal.
                this.pending.validate();
                return more;
            } catch (ScriptExecutionBudget.ExecutionTimeoutException timeout) {
                throw new TraversalInterruptedException();
            }
        }

        @Override
        public Object next() {
            try {
                Object value = this.original.next();
                this.pending.validate();
                return value;
            } catch (ScriptExecutionBudget.ExecutionTimeoutException timeout) {
                throw new TraversalInterruptedException();
            }
        }

        @Override
        public void close() {
            CloseableIterator.closeIterator(this.original);
        }
    }

    private final class PendingSession {

        private final Bindings original;
        private final Bindings candidate;
        private final Bindings target;
        private final Bindings roots;
        private boolean validated;
        private Object result;

        PendingSession(Bindings original, Bindings candidate, Bindings target) {
            this.original = original;
            this.candidate = candidate;
            this.target = target;
            // Retain the initial objects, so an exception preserves in-place mutations but not reassignments.
            this.roots = new SimpleBindings(new LinkedHashMap<>(candidate));
        }

        void publishFailure() {
            try {
                Bindings retained = ScriptBindings.execution(this.roots, profile);
                this.target.clear();
                this.target.putAll(retained);
                if (persistentSession != null && persistentSession != this.target) {
                    persistentSession.clear();
                    persistentSession.putAll(retained);
                }
            } catch (RuntimeException rejected) {
                // A failing script may have inserted a capability object into a container.
                // Preserve the last validated state and the original request failure.
            } finally {
                ScriptResults.closeDiscarded(this.candidate, this.result);
            }
        }

        void validate() {
            ScriptBindings.validateExecution(this.candidate, profile);
            for (Map.Entry<String, Object> entry : this.candidate.entrySet()) {
                if ((entry.getValue() instanceof GraphTraversalSource ||
                     ScriptHostTypes.isGraph(entry.getValue())) &&
                    this.original.get(entry.getKey()) != entry.getValue()) {
                    throw new IllegalArgumentException("SCRIPT_SESSION_OBJECT_DENIED");
                }
            }
            this.validated = true;
        }

        void publish() {
            // Copy only at publication. Iterator checkpoints still validate all
            // mutable data, including changes made by lazy traversal closures.
            Bindings snapshot = ScriptBindings.execution(this.candidate, profile);
            this.target.clear();
            this.target.putAll(snapshot);
        }
    }

    /** Only this fixed probe gets extra time for cold Groovy class loading. */
    public void warmUp() throws ScriptException {
        long started = System.nanoTime();
        boolean passed = false;
        try {
            this.runStartupProbe();
            passed = true;
        } finally {
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            LOG.info("Script policy warm-up {} for {} in {} ms (compile limit {} s)",
                     passed ? "passed" : "failed", this.profile, elapsed, STARTUP_COMPILE_SECONDS);
        }
    }

    private void runStartupProbe() throws ScriptException {
        boolean store = this.profile == ScriptExecutionProfile.STORE_FILTER;
        String source = store ? "true" : "probe + 1";
        Bindings bindings = new SimpleBindings();
        if (!store) {
            bindings.put("probe", 1);
        }
        CompiledUnit probe = this.prepare(source, bindings, STARTUP_COMPILE_SECONDS);
        Object result = this.evaluate(source, this.getScriptContext(bindings), probe, null, false);
        Object expected = store ? Boolean.TRUE : Integer.valueOf(2);
        if (!expected.equals(result)) {
            throw new IllegalStateException("Script policy startup check failed");
        }
    }

    private CompiledUnit prepare(String source, Bindings bindings) throws ScriptException {
        return this.prepare(source, bindings, COMPILE_SECONDS);
    }

    private CompiledUnit prepare(String source, Bindings bindings, long timeoutSeconds) throws ScriptException {
        if (this.closed) {
            throw new ScriptException("SCRIPT_ENGINE_CLOSED");
        }
        CompilationKey key = new CompilationKey(source, ScriptBindings.types(bindings));
        CompletableFuture<CompiledUnit> future;
        try {
            synchronized (this.lifecycle) {
                if (this.closed) {
                    throw new ScriptException("SCRIPT_ENGINE_CLOSED");
                }
                future = this.cache.get(key, compilation -> {
                    CompletableFuture<CompiledUnit> pending = new CompletableFuture<>();
                    long queued = System.nanoTime();
                    COMPILERS.execute(() -> {
                        this.metrics.queued(System.nanoTime() - queued);
                        if (pending.isDone()) {
                            return;
                        }
                        long started = System.nanoTime();
                        try {
                            CompiledUnit unit = this.compileUnit(compilation);
                            if (!pending.complete(unit)) {
                                unit.close();
                            }
                        } catch (Throwable error) {
                            pending.completeExceptionally(error);
                        } finally {
                            this.metrics.compiled(System.nanoTime() - started);
                        }
                    });
                    return pending;
                });
            }
        } catch (RejectedExecutionException e) {
            throw new ScriptException("SCRIPT_COMPILE_OVERLOADED");
        }
        try {
            return future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            this.metrics.timeout();
            // Keep a running compilation cached and occupying its worker slot.
            throw new ScriptException("SCRIPT_COMPILE_TIMEOUT");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ScriptException("SCRIPT_COMPILE_INTERRUPTED");
        } catch (ExecutionException e) {
            this.cache.invalidate(key);
            throw new ScriptException(compilationFailure(e.getCause()));
        }
    }

    private static void checkSource(String source) throws ScriptException {
        // UTF-8 uses at most three bytes per UTF-16 code unit (a surrogate pair uses four).
        // Short sources therefore need no temporary byte array to enforce the same byte limit.
        if (source == null || source.length() > ScriptBindings.MAX_SOURCE_BYTES ||
            (source.length() > ScriptBindings.MAX_SOURCE_BYTES / 3 &&
             source.getBytes(StandardCharsets.UTF_8).length > ScriptBindings.MAX_SOURCE_BYTES)) {
            throw new ScriptException("SCRIPT_SOURCE_LIMIT");
        }
        // TinkerPop scans source text (including string literals) for timeout overrides
        // before evaluating it. Reject every override it recognizes, even inert text.
        if (GremlinScriptChecker.parse(source).getTimeout().isPresent()) {
            throw new ScriptException("SCRIPT_TIMEOUT_OVERRIDE_DENIED");
        }
    }

    private static ScriptException executionFailed(Throwable failure) {
        ScriptException wrapped = new ScriptException(
                "SCRIPT_EXECUTION_FAILED: " + failure.getClass().getSimpleName());
        wrapped.initCause(failure);
        return wrapped;
    }

    private static String compilationFailure(Throwable failure) {
        String detail = "";
        if (failure instanceof org.codehaus.groovy.control.MultipleCompilationErrorsException) {
            for (Object error : ((org.codehaus.groovy.control.MultipleCompilationErrorsException) failure)
                    .getErrorCollector().getErrors()) {
                if (error instanceof org.codehaus.groovy.control.messages.SyntaxErrorMessage) {
                    detail = ((org.codehaus.groovy.control.messages.SyntaxErrorMessage) error)
                             .getCause().getOriginalMessage();
                    break;
                }
                if (error instanceof org.codehaus.groovy.control.messages.ExceptionMessage) {
                    Exception cause = ((org.codehaus.groovy.control.messages.ExceptionMessage) error).getCause();
                    if (cause instanceof SecurityException && cause.getMessage() != null &&
                        cause.getMessage().startsWith("SCRIPT_")) {
                        detail = cause.getMessage();
                        break;
                    }
                }
            }
        }
        detail = detail.replaceAll("[\\p{Cntrl}]", " ");
        return detail.isEmpty() ? "SCRIPT_COMPILE_DENIED" :
               "SCRIPT_COMPILE_DENIED: " + detail.substring(0, Math.min(detail.length(), 512));
    }

    private CompiledUnit compileUnit(CompilationKey key) throws Exception {
        StringBuilder prelude = new StringBuilder();
        prelude.append("final long __hgDeadline = ")
               .append(ScriptExecutionBudget.class.getName()).append(".deadline();\n");
        key.types.forEach((name, type) -> prelude.append("def ")
                .append(name).append(" = (")
                .append(type.getCanonicalName()).append(") getBinding().getVariable('")
                .append(name).append("');\n"));
        int lines = key.types.size() + 1;
        ClassLoader parent = PolicyScriptEngine.class.getClassLoader();
        CompilerConfiguration configuration = ScriptCompilerConfiguration.create(parent);
        configuration.addCompilationCustomizers(new ScriptSessionCustomizer(lines, key.types.keySet()));
        ImportCustomizer imports = new ImportCustomizer();
        imports.addImports("org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__",
                           "org.apache.tinkerpop.gremlin.process.traversal.Merge",
                           "org.apache.tinkerpop.gremlin.process.traversal.GType",
                           "org.apache.tinkerpop.gremlin.process.traversal.DT",
                           "org.apache.tinkerpop.gremlin.process.traversal.step.util.WithOptions",
                           "org.apache.tinkerpop.gremlin.process.traversal.P",
                           "org.apache.tinkerpop.gremlin.process.traversal.TextP",
                           "org.apache.tinkerpop.gremlin.process.traversal.Order",
                           "org.apache.tinkerpop.gremlin.process.traversal.Scope",
                           "org.apache.tinkerpop.gremlin.process.traversal.Pop",
                           "org.apache.tinkerpop.gremlin.structure.Column",
                           "org.apache.tinkerpop.gremlin.process.traversal.Pick",
                           "org.apache.tinkerpop.gremlin.process.traversal.Traverser",
                           "org.apache.tinkerpop.gremlin.structure.T",
                           "org.apache.tinkerpop.gremlin.structure.Vertex",
                           "org.apache.tinkerpop.gremlin.structure.Edge",
                           "org.apache.tinkerpop.gremlin.structure.VertexProperty",
                           "org.apache.tinkerpop.gremlin.structure.Direction");
        if (this.profile != ScriptExecutionProfile.STORE_FILTER) {
            imports.addImports(ScriptMethodPolicy.HUGEGRAPH_TEXT);
            for (String direction : List.of("OUT", "IN", "BOTH")) {
                imports.addStaticImport("org.apache.tinkerpop.gremlin.structure.Direction", direction);
            }
        }
        imports.addStaticStars("org.apache.tinkerpop.gremlin.process.traversal.P",
                               "org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__",
                               "org.apache.tinkerpop.gremlin.process.traversal.Order",
                               "org.apache.tinkerpop.gremlin.process.traversal.Scope",
                               "org.apache.tinkerpop.gremlin.structure.T");
        configuration.addCompilationCustomizers(imports, new ScriptLoopCustomizer(), new ScriptDataSyntaxCustomizer(),
                new ASTTransformationCustomizer(Map.of("extensions",
                        ScriptTypeCheckingExtension.class.getName()), CompileStatic.class),
                new ScriptExpressionGuard(lines, this.profile));
        ScriptTypeCheckingExtension.POLICY.set(
                new ScriptTypeCheckingExtension.CompilationPolicy(lines, this.methods));
        GroovyClassLoader loader = new GroovyClassLoader(parent, configuration);
        try {
            Class<?> type = loader.parseClass(prelude + key.source, "HugeGraphPolicyScript.groovy");
            return new CompiledUnit(type, loader);
        } catch (Throwable error) {
            loader.close();
            throw error;
        } finally {
            ScriptTypeCheckingExtension.POLICY.remove();
        }
    }

    public CompiledScript compile(String source, Bindings prototype) throws ScriptException {
        return this.compile(source, prototype, true);
    }

    private CompiledScript compile(String source, Bindings prototype, boolean fixedTypes) throws ScriptException {
        Bindings bindings = ScriptBindings.execution(prototype, this.profile);
        checkSource(source);
        CompiledUnit unit = this.prepare(source, bindings);
        Map<String, Class<?>> types = ScriptBindings.types(bindings);
        return new CompiledScript() {
            @Override
            public Object eval(ScriptContext context) throws ScriptException {
                return PolicyScriptEngine.this.evaluate(source, context, unit, types, fixedTypes);
            }

            @Override
            public ScriptEngine getEngine() {
                return PolicyScriptEngine.this;
            }
        };
    }

    @Override
    public CompiledScript compile(String source) throws ScriptException {
        Bindings bindings = new SimpleBindings();
        Bindings globals = this.getBindings(ScriptContext.GLOBAL_SCOPE);
        if (globals != null) {
            bindings.putAll(globals);
        }
        bindings.putAll(this.getBindings(ScriptContext.ENGINE_SCOPE));
        return this.compile(source, bindings, false);
    }

    @Override
    public CompiledScript compile(Reader reader) throws ScriptException {
        return this.compile(read(reader));
    }

    @Override
    public Object eval(Reader reader, ScriptContext context) throws ScriptException {
        return this.eval(read(reader), context);
    }

    @Override
    public Traversal.Admin eval(Bytecode bytecode, Bindings bindings, String traversalSource)
            throws ScriptException {
        if (this.closed) {
            throw new ScriptException("SCRIPT_ENGINE_CLOSED");
        }
        if (this.profile != ScriptExecutionProfile.QUERY) {
            throw new ScriptException("SCRIPT_BYTECODE_PROFILE_DENIED");
        }
        try {
            ScriptBytecodePolicy.validate(bytecode);
            Bindings isolated = ScriptBindings.execution(bindings, this.profile);
            Object source = isolated.get(traversalSource);
            if (!(source instanceof GraphTraversalSource)) {
                throw new IllegalArgumentException("SCRIPT_TRAVERSAL_SOURCE_DENIED");
            }
            Traversal.Admin<?, ?> traversal = JavaTranslator.of((GraphTraversalSource) source)
                    .translate(bytecode);
            return (Traversal.Admin<?, ?>) ScriptResults.prepare(
                    traversal, ScriptExecutionBudget.deadline());
        } catch (IllegalArgumentException error) {
            throw new ScriptException(error.getMessage() == null ?
                                      "SCRIPT_BYTECODE_DENIED" : error.getMessage());
        } catch (Exception error) {
            throw new ScriptException("SCRIPT_BYTECODE_DENIED");
        }
    }

    @Override
    public Bindings createBindings() {
        return new SimpleBindings();
    }

    @Override
    public GremlinScriptEngineFactory getFactory() {
        return new GremlinGroovyScriptEngineFactory();
    }

    public Map<String, Long> metrics() {
        Map<String, Long> result = new LinkedHashMap<>(this.metrics.snapshot());
        if (this.gremlin != null) {
            result.putAll(this.gremlin.metrics());
        }
        result.put("cacheHits", this.cache.stats().hitCount());
        result.put("cacheMisses", this.cache.stats().missCount());
        result.put("cacheEntries", this.cache.estimatedSize());
        return Collections.unmodifiableMap(result);
    }

    public long compilationCount() {
        return this.cache.stats().missCount();
    }

    @Override
    public void close() {
        synchronized (this.lifecycle) {
            this.closed = true;
            if (this.gremlin != null) {
                this.gremlin.close();
            }
            this.cache.asMap().values().forEach(future -> future.completeExceptionally(
                    new IllegalStateException("SCRIPT_ENGINE_CLOSED")));
            this.cache.invalidateAll();
            this.cache.cleanUp();
            ScriptPolicyMonitor.unregister(this.profile, this);
        }
    }

    private static String read(Reader reader) throws ScriptException {
        try {
            StringBuilder source = new StringBuilder();
            char[] buffer = new char[1024];
            int count;
            while ((count = reader.read(buffer)) != -1) {
                source.append(buffer, 0, count);
                if (source.length() > ScriptBindings.MAX_SOURCE_BYTES) {
                    throw new ScriptException("SCRIPT_SOURCE_LIMIT");
                }
            }
            return source.toString();
        } catch (IOException e) {
            throw new ScriptException(e);
        }
    }

    private static final class CompiledUnit {

        private final Class<?> type;
        private final GroovyClassLoader loader;

        CompiledUnit(Class<?> type, GroovyClassLoader loader) {
            this.type = type;
            this.loader = loader;
        }

        void close() {
            try {
                this.loader.close();
            } catch (IOException ignored) {
                // There is no open script input; closing releases classpath resources.
            }
        }
    }

    private static final class CompilationKey {

        private final String source;
        private final Map<String, Class<?>> types;

        CompilationKey(String source, Map<String, Class<?>> types) {
            this.source = source;
            this.types = types;
        }

        @Override
        public int hashCode() {
            return 31 * this.source.hashCode() + this.types.hashCode();
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof CompilationKey)) {
                return false;
            }
            CompilationKey key = (CompilationKey) other;
            return this.source.equals(key.source) && this.types.equals(key.types);
        }
    }
}
