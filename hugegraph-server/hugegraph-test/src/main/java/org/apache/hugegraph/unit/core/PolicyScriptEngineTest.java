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

package org.apache.hugegraph.unit.core;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.script.Bindings;
import javax.script.Compilable;
import javax.script.CompiledScript;
import javax.script.ScriptContext;
import javax.script.ScriptException;
import javax.script.SimpleBindings;
import javax.script.SimpleScriptContext;

import org.apache.hugegraph.security.script.PolicyScriptEngine;
import org.apache.hugegraph.security.script.PolicyScriptEngines;
import org.apache.hugegraph.security.script.ScriptBindings;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.security.script.ScriptElementView;
import org.apache.hugegraph.security.script.ScriptExecutionProfile;
import org.apache.tinkerpop.gremlin.process.traversal.Bytecode;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;
import org.apache.tinkerpop.gremlin.util.function.Lambda;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.mockito.Mockito;
import org.junit.Test;

public class PolicyScriptEngineTest {

    @BeforeClass
    public static void warmUpCompiler() throws ScriptException {
        // Match server startup before measuring a client compilation in a standalone test JVM.
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            engine.warmUp();
        }
    }

    @Test
    public void testStartupProbeRequiresPolicyRejection() throws Exception {
        for (ScriptExecutionProfile profile : ScriptExecutionProfile.values()) {
            try (PolicyScriptEngine engine = new PolicyScriptEngine(profile)) {
                engine.warmUp();
                Assert.assertEquals(1L, engine.compilationCount());
                Assert.assertFalse(engine.getBindings(ScriptContext.ENGINE_SCOPE).containsKey("probe"));
                PolicyScriptEngines.verifyRejection(engine);
            }
        }
        Compilable permissive = Mockito.mock(Compilable.class);
        Assert.assertThrows(IllegalStateException.class, () -> PolicyScriptEngines.verifyRejection(permissive));
        for (String message : List.of("SCRIPT_COMPILE_TIMEOUT", "SCRIPT_COMPILE_OVERLOADED",
                                     "SCRIPT_COMPILE_INTERRUPTED", "SCRIPT_EXECUTION_FAILED",
                                     "SCRIPT_COMPILE_DENIED", "SCRIPT_COMPILE_DENIED: unrelated syntax error",
                                     "SCRIPT_COMPILE_DENIED: SCRIPT_METHOD_DENIED: java.lang.String#intern")) {
            Compilable compiler = Mockito.mock(Compilable.class);
            ScriptException failure = new ScriptException(message);
            Mockito.when(compiler.compile(Mockito.anyString())).thenThrow(failure);
            Assert.assertSame(failure, Assert.assertThrows(ScriptException.class,
                    () -> PolicyScriptEngines.verifyRejection(compiler)));
        }
    }

    @Test
    public void testEngineRejectsAstTestBeforeSideEffect() throws Exception {
        String key = "hugegraph.script.policy.engine-ast-test";
        String old = System.getProperty(key);
        try {
            System.clearProperty(key);
            try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
                Assert.assertThrows(ScriptException.class, () -> engine.eval(
                        "@groovy.transform.ASTTest(value={ System.setProperty('" + key +
                        "', 'executed') }) def value = 1; value",
                        new SimpleBindings()));
            }
            Assert.assertNull(System.getProperty(key));
        } finally {
            if (old == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, old);
            }
        }
    }

    @Test
    public void testStaticCompilationAndParameterTypes() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            Assert.assertEquals(3, engine.eval("x + 1", new SimpleBindings(Map.of("x", 2))));
            Assert.assertEquals(5, engine.eval("x + 1", new SimpleBindings(Map.of("x", 4))));
            Assert.assertEquals(1L, engine.compilationCount());
            Assert.assertEquals("a1", engine.eval("x + 1", new SimpleBindings(Map.of("x", "a"))));
            Assert.assertEquals(2L, engine.compilationCount());
        }
    }

    @Test
    public void testGremlinAndBusinessClosures() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            SimpleBindings bindings = new SimpleBindings(Map.of("g", EmptyGraph.instance().traversal()));
            Assert.assertEquals(0L, engine.eval("g.V().count().next()", bindings));
            Assert.assertEquals(List.of(2, 3, 4), engine.eval(
                    "g.inject(1, 2, 3).map { it.get() + 1 }.toList()", bindings));
            Assert.assertEquals(List.of(3, 2), engine.eval(
                    "g.inject(1, 2, 3).is(gt(1)).order().by(Order.desc).toList()", bindings));
            Assert.assertEquals(6, engine.eval(
                    "List<Integer> values = []; for (int i = 0; i < 3; i++) { values.add(i) }; " +
                    "values.collect { it + 1 }.sum()", new SimpleBindings()));
            Assert.assertEquals(List.of(2, 3), engine.eval(
                    "[1, 2, 3].findAll { it > 1 }", new SimpleBindings()));
            Assert.assertEquals(2, engine.eval(
                    "[1, 2, 3].groupBy { it > 1 }.size()", new SimpleBindings()));
        }
    }

    @Test
    public void testStaticImportsUseTheSameMethodPolicy() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            Assert.assertEquals(2, engine.eval("import static java.lang.Math.abs; abs(-2)", new SimpleBindings()));
            Assert.assertEquals(2, engine.eval("import static java.lang.Math.*; abs(-2)", new SimpleBindings()));
            Assert.assertEquals(2, engine.eval("import static java.lang.Math.abs as magnitude; magnitude(-2)",
                                              new SimpleBindings()));
            Assert.assertThrows(ScriptException.class, () -> engine.eval(
                    "import static java.lang.Math.random; random()", new SimpleBindings()));
            Assert.assertThrows(ScriptException.class, () -> engine.eval(
                    "import static java.lang.System.setProperty; setProperty('hg.policy.unexpected', 'yes')",
                    new SimpleBindings()));
            Assert.assertNull(System.getProperty("hg.policy.unexpected"));
        }
    }

    @Test
    public void testDeniedCallsAndIndirectAccess() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            for (String source : List.of(
                    "@Grab('invalid:blocked:0') def x = 1; x", "System.exit(0)",
                    "System.setProperty('hg.policy.unexpected', 'yes')",
                    "new File('/tmp/hg-policy-must-not-create')",
                    "'id'.execute()", "Class.forName('java.lang.Runtime')",
                    "this.binding", "this", "getBinding()", "'x'.class", "'x'.getClass()",
                    "'x'.metaClass", "def f = { 1 }; f.owner", "def f = { 1 }; f.delegate",
                    "'x'.&toString", "'x'.('get' + 'Class')()", "evaluate('1+1')",
                    "Thread.currentThread()", "System.out", "String", "__hgDeadline = 1",
                    "File f = ['/tmp/hg-policy-must-not-create']; f",
                    "ProcessBuilder p = [['id']]; p", "Runnable r = { 1 }; r",
                    "def f = { File x -> x }; 1", "~'a'",
                    "Class<String> x = null; x",
                    "[1, 2, 3].groupBy('class')",
                    "package hidden; 1", "import static java.lang.System.exit; exit(0)")) {
                Assert.assertThrows(source, ScriptException.class,
                                    () -> engine.eval(source, new SimpleBindings()));
            }
            Assert.assertNull(System.getProperty("hg.policy.unexpected"));
        }
    }

    @Test
    public void testBindingsAreCopiedAndArbitraryObjectsRejected() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            List<Integer> values = new ArrayList<>(List.of(1));
            SimpleBindings bindings = new SimpleBindings(Map.of("values", values));
            Assert.assertEquals(2, engine.eval("values.add(2); values.size()", bindings));
            Assert.assertEquals(List.of(1), values);
            Assert.assertThrows(ScriptException.class, () -> engine.eval("x",
                    new SimpleBindings(Map.of("x", System.class))));
            Map<String, Object> cycle = new HashMap<>();
            cycle.put("self", cycle);
            Assert.assertThrows(IllegalArgumentException.class,
                                () -> ScriptBindings.client(cycle));
        }
    }

    @Test
    public void testScalarBindingsPreserveTypesAcrossContainers() {
        List<Object> values = List.of("value", true, (byte) 1, (short) 2, 3, 4L,
                                     5.0F, 6.0D, new BigDecimal("7.5"),
                                     new BigInteger("8"), 'x', new UUID(0L, 1L));
        for (Object value : values) {
            Object array = Array.newInstance(value.getClass(), 1);
            Array.set(array, 0, value);
            Bindings copied = ScriptBindings.client(Map.of("scalar", value,
                    "items", List.of(value), "mapping", Map.of(value, value), "array", array));
            Assert.assertSame(value, copied.get("scalar"));
            Assert.assertSame(value, ((List<?>) copied.get("items")).get(0));
            Map<?, ?> mapping = (Map<?, ?>) copied.get("mapping");
            Assert.assertSame(value, mapping.keySet().iterator().next());
            Assert.assertSame(value, mapping.get(value));
            Assert.assertNotSame(array, copied.get("array"));
            Assert.assertEquals(array.getClass(), copied.get("array").getClass());
            Assert.assertSame(value, Array.get(copied.get("array"), 0));
        }
        AtomicInteger mutableNumber = new AtomicInteger(1);
        for (Object denied : List.of(mutableNumber, List.of(mutableNumber),
                                     Map.of(mutableNumber, 1), new AtomicInteger[]{mutableNumber},
                                     new Number[]{1})) {
            Assert.assertThrows(IllegalArgumentException.class,
                                () -> ScriptBindings.client(Map.of("value", denied)));
        }
    }

    @Test
    public void testBindingCopiesPreserveAliasesAndLimits() {
        java.util.Date date = new java.util.Date(123L);
        org.apache.hugegraph.util.Blob blob = org.apache.hugegraph.util.Blob.wrap(new byte[]{1, 2});
        List<Object> shared = new ArrayList<>(List.of(date, blob));
        Bindings copy = ScriptBindings.client(Map.of("number", 1, "date", date, "blob", blob,
                                                     "first", shared, "second", shared));
        Assert.assertSame(copy.get("first"), copy.get("second"));
        Assert.assertNotSame(shared, copy.get("first"));
        Assert.assertSame(copy.get("date"), ((List<?>) copy.get("first")).get(0));
        Assert.assertNotSame(date, copy.get("date"));
        Assert.assertSame(copy.get("blob"), ((List<?>) copy.get("first")).get(1));
        Assert.assertNotSame(blob, copy.get("blob"));
        Assert.assertThrows(IllegalArgumentException.class, () -> ScriptBindings.client(
                Map.of("first", "x".repeat(20000), "second", "y".repeat(20000))));
        Assert.assertThrows(IllegalArgumentException.class, () -> ScriptBindings.validateClient(
                Map.of("first", "x".repeat(20000), "second", "y".repeat(20000))));
        shared.add(shared);
        Assert.assertThrows(IllegalArgumentException.class,
                            () -> ScriptBindings.client(Map.of("scalar", 1, "cycle", shared)));
        Assert.assertThrows(IllegalArgumentException.class,
                            () -> ScriptBindings.validateClient(Map.of("scalar", 1, "cycle", shared)));
    }

    @Test
    public void testBindingNamesKeepAsciiGrammarAndReservedWords() throws Exception {
        for (int i = 0; i < 128; i++) {
            char c = (char) i;
            boolean letter = c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '_';
            String first = c + "name";
            String later = "name" + c;
            if (letter) {
                Assert.assertEquals(1, ScriptBindings.client(Map.of(first, 1)).get(first));
            } else {
                Assert.assertThrows(IllegalArgumentException.class, () -> ScriptBindings.client(Map.of(first, 1)));
            }
            if (letter || c >= '0' && c <= '9') {
                Assert.assertEquals(1, ScriptBindings.client(Map.of(later, 1)).get(later));
            } else {
                Assert.assertThrows(IllegalArgumentException.class, () -> ScriptBindings.client(Map.of(later, 1)));
            }
        }
        for (String name : List.of("", "名字", "é", "x\uD83D\uDE00", "x\uD800", "__hgUser", "class",
                                   "return", "def", "metaClass", "g", "graph", "x".repeat(129))) {
            Assert.assertThrows(name, IllegalArgumentException.class, () -> ScriptBindings.client(Map.of(name, 1)));
        }
        String longest = "x".repeat(128);
        Assert.assertEquals(1, ScriptBindings.client(Map.of(longest, 1)).get(longest));
        try (var g = EmptyGraph.instance().traversal()) {
            Bindings input = new SimpleBindings(Map.of("g", g, "non-java-alias", g));
            Bindings copied = ScriptBindings.execution(input, ScriptExecutionProfile.QUERY);
            Assert.assertSame(g, copied.get("g"));
            Assert.assertFalse(copied.containsKey("non-java-alias"));
        }
    }

    @Test
    public void testSourceByteLimitsPreserveMultibyteBoundaries() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            for (String text : List.of("x".repeat(65532), "中".repeat(21844), "\uD83D\uDE00".repeat(16383))) {
                String source = "1 //" + text;
                Assert.assertEquals(65536, source.getBytes(java.nio.charset.StandardCharsets.UTF_8).length);
                Assert.assertEquals(1, engine.eval(source, new SimpleBindings()));
                ScriptException failure = Assert.assertThrows(ScriptException.class,
                        () -> engine.eval(source + "x", new SimpleBindings()));
                Assert.assertEquals("SCRIPT_SOURCE_LIMIT", failure.getMessage());
            }
        }
    }

    @Test
    public void testBindingIsolationWithAndWithoutGlobalScope() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            List<Integer> values = new ArrayList<>(List.of(1));
            Bindings local = new SimpleBindings(Map.of("items", values, "answer", 2));
            SimpleScriptContext context = new SimpleScriptContext();
            context.setBindings(local, ScriptContext.ENGINE_SCOPE);
            String source = "items.add(3); answer + items.size()";
            Assert.assertEquals(4, engine.eval(source, context));
            Assert.assertEquals(List.of(1), values);
            context.setBindings(new SimpleBindings(new HashMap<>(Map.of("answer", System.class, "globalValue", 1))),
                                ScriptContext.GLOBAL_SCOPE);
            Assert.assertEquals(4, engine.eval(source, context));
            Assert.assertEquals(List.of(1), values);
            Assert.assertFalse(local.containsKey("globalValue"));
            context.getBindings(ScriptContext.GLOBAL_SCOPE).put("unshadowed", System.class);
            Assert.assertThrows(ScriptException.class, () -> engine.eval(source, context));
        }
    }

    @Test
    public void testStoreProfileIsReadOnlyAndBoolean() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.STORE_FILTER)) {
            SimpleBindings bindings = new SimpleBindings(Map.of("element",
                    new ScriptElementView("v1", "person", Map.of("age", 20))));
            Assert.assertEquals(true, engine.eval("element.id().equals('v1')", bindings));
            Assert.assertEquals(true, engine.eval("(int) element.property('age') > 18", bindings));
            Assert.assertEquals(true, engine.eval("element.property('missing') == null", bindings));
            Assert.assertEquals(false, engine.eval("element.property('missing') != null", bindings));
            Assert.assertEquals(true, engine.eval("!element.properties().containsKey('missing')", bindings));
            Assert.assertThrows(ScriptException.class, () -> engine.eval(
                    "element.property('missing')", bindings));
            for (String source : List.of("element", "element.properties().put('age', 1)",
                    "element.properties()['age'] = 1; true")) {
                Assert.assertThrows(source, ScriptException.class, () -> engine.eval(source, bindings));
            }
        }
    }

    @Test
    public void testCustomContainersAreRejectedBeforeCallbacks() {
        AtomicBoolean called = new AtomicBoolean();
        Map<String, Object> custom = new HashMap<>() {
            @Override
            public Set<Map.Entry<String, Object>> entrySet() {
                called.set(true);
                return super.entrySet();
            }
        };
        Assert.assertThrows(IllegalArgumentException.class,
                            () -> ScriptBindings.client(Map.of("value", custom)));
        Assert.assertFalse(called.get());
    }

    @Test
    public void testLoopRespondsToInterruption() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            engine.compile("while (true) {}", new SimpleBindings());
            AtomicReference<Throwable> failure =
                    new AtomicReference<>();
            Thread runner = new Thread(() -> {
                try {
                    engine.eval("while (true) {}", new SimpleBindings());
                } catch (Throwable error) {
                    failure.set(error);
                }
            });
            runner.setDaemon(true);
            runner.start();
            boolean executing = false;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (runner.isAlive() && System.nanoTime() < deadline) {
                if (Arrays.stream(runner.getStackTrace()).anyMatch(frame ->
                        frame.getClassName().contains("HugeGraphPolicyScript"))) {
                    executing = true;
                    break;
                }
                Thread.sleep(10);
            }
            runner.interrupt();
            runner.join(2000);
            Assert.assertTrue("loop must actually execute before cancellation", executing);
            Assert.assertFalse("loop must stop after interruption", runner.isAlive());
            Assert.assertTrue(failure.get() instanceof ScriptException);
            Assert.assertEquals("SCRIPT_EXECUTION_TIMEOUT", failure.get().getMessage());
            Assert.assertEquals(1L, engine.metrics().get("executionTimeouts").longValue());
        }
    }

    @Test
    public void testSourceCannotOverrideServerTimeout() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            String source = "\"g.with('evaluationTimeout', 0)\"; 1";
            ScriptException error = Assert.assertThrows(ScriptException.class,
                    () -> engine.eval(source, new SimpleBindings()));
            Assert.assertEquals("SCRIPT_TIMEOUT_OVERRIDE_DENIED", error.getMessage());
            Assert.assertEquals(0L, engine.compilationCount());
        }
    }

    @Test
    public void testIndexSyntaxCannotAccessBeanProperties() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            SimpleBindings bindings = new SimpleBindings(Map.of("g", EmptyGraph.instance().traversal()));
            for (String source : List.of("g['graph']", "g['class']", "[g]['graph']",
                                         "'x'.getAt('class')", "g['graph'] = null; 1")) {
                Assert.assertThrows(source, ScriptException.class, () -> engine.eval(source, bindings));
            }
            Assert.assertEquals(1, engine.eval(
                    "Map<String, Object> out=[:]; out['ok']=1; out['ok']", bindings));
            Assert.assertEquals(1, engine.eval(
                    "Integer v = 1; g.withSideEffect('k', v).inject(2).cap('k').next()", bindings));
            Assert.assertEquals(2, engine.eval(
                    "Map<String, Object> inner=[:]; inner['b']=2; inner['b']", bindings));
            Assert.assertEquals("value", engine.eval("['class': 'value']['class']", new SimpleBindings()));
            Assert.assertEquals(2, engine.eval("[1, 2, 3][1]", new SimpleBindings()));
        }
    }

    @Test
    public void testConcurrentRequestsShareCodeButNotBindings() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                List<Future<Object>> results = new ArrayList<>();
                for (int i = 0; i < 24; i++) {
                    int value = i;
                    results.add(pool.submit(() -> engine.eval("value + 1",
                            new SimpleBindings(Map.of("value", value)))));
                }
                for (int i = 0; i < results.size(); i++) {
                    Assert.assertEquals(i + 1, results.get(i).get());
                }
                Assert.assertEquals(1L, engine.compilationCount());
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    public void testExplicitCompileUsesEngineBindingsAndChecksSourceImmediately() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            engine.put("g", EmptyGraph.instance().traversal());
            Assert.assertEquals(1, engine.compile(new java.io.StringReader("g.inject(1).next()")).eval());
            Assert.assertEquals(1L, engine.compilationCount());
            Assert.assertEquals(0L, engine.metrics().get("gremlinExecutions").longValue());
            ScriptException invalid = Assert.assertThrows(ScriptException.class, () -> engine.compile("def ="));
            Assert.assertTrue(invalid.getMessage().contains("SCRIPT_COMPILE_DENIED"));
        }
    }

    @Test
    public void testCompiledScriptAcceptsUnreferencedBindings() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            engine.put("unused", "default");
            CompiledScript script = engine.compile("1");
            Assert.assertEquals(1, script.eval(new SimpleBindings(Map.of("extra", 2))));
            Assert.assertEquals(1, script.eval(new SimpleBindings(Map.of("unused", 3))));
            Assert.assertEquals(1, script.eval(new SimpleBindings()));
        }
    }

    @Test
    public void testCompiledSessionIgnoresBindingsShadowedByNestedLocals() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY, true)) {
            for (String source : List.of("if (true) { def counter = 1; counter++ }; 1",
                                         "for (int counter = 0; counter < 1; counter++) { }; 1",
                                         "[1].collect { int counter -> counter }.get(0)",
                                         "[1].collect { def counter = it; counter }.get(0)")) {
                for (CompiledScript script : List.of(engine.compile(source),
                                                     engine.compile(source, new SimpleBindings()))) {
                    SimpleBindings state = new SimpleBindings();
                    state.put("counter", 7);
                    Assert.assertEquals(source, 1, script.eval(state));
                    Assert.assertEquals(source, 7, state.get("counter"));
                }
            }
            SimpleBindings state = new SimpleBindings();
            state.put("counter", 7);
            Assert.assertEquals(8, engine.eval("[1].each { counter += 1 }; counter", state));
            Assert.assertEquals(8, state.get("counter"));
        }
    }

    @Test
    public void testMixedSessionAndLocalReferences() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY, true)) {
            SimpleBindings state = new SimpleBindings();
            state.put("counter", 7);
            for (String source : List.of("if (true) { def counter = 1; counter++ }; counter",
                                         "for (int counter = 0; counter < 1; counter++) { }; counter",
                                         "[1].collect { int counter -> counter + 1 }; counter",
                                         "[1].each { def counter = it; counter++ }; counter")) {
                CompiledScript script = engine.compile(source, state);
                Assert.assertEquals(source, 7, script.eval(state));
                Assert.assertEquals(source, 7, state.get("counter"));
            }
            Assert.assertEquals(7, engine.eval("if (true) { def counter = 2 }; counter++", state));
            Assert.assertEquals(8, state.get("counter"));
            Assert.assertEquals(9, engine.eval("[1].each { counter += it }; " +
                                               "[2].each { int counter -> counter + 1 }; counter", state));
            Assert.assertEquals(Map.of("counter", 9), state);
            Assert.assertThrows(ScriptException.class, () -> engine.eval("counter + __hgSession_counter", state));

            SimpleBindings fresh = new SimpleBindings();
            Assert.assertEquals(4, engine.eval("if (true) { def x = 1 }; x = 4; x", fresh));
            Assert.assertEquals(Map.of("x", 4), fresh);
        }
    }

    @Test
    public void testCompiledSessionKeepsAnAddedBindingWhenAssignmentIsSkipped() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY, true)) {
            String source = "if (false) { value = 1 }; 1";
            for (CompiledScript script : List.of(engine.compile(source),
                                                 engine.compile(source, new SimpleBindings()))) {
                SimpleBindings bindings = new SimpleBindings();
                bindings.put("value", 7);
                Assert.assertEquals(1, script.eval(bindings));
                Assert.assertEquals(7, bindings.get("value"));
            }
        }
    }

    @Test
    public void testPreparedScriptsCheckBindingTypesAndClose() throws Exception {
        PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY);
        CompiledScript script = engine.compile("value + 1",
                new SimpleBindings(Map.of("value", 1)));
        Assert.assertEquals(3, script.eval(new SimpleBindings(Map.of("value", 2, "unused", 4))));
        Assert.assertThrows(ScriptException.class,
                            () -> script.eval(new SimpleBindings(Map.of("unused", 4))));
        Assert.assertThrows(ScriptException.class,
                            () -> script.eval(new SimpleBindings(Map.of("value", "different type"))));
        engine.close();
        Assert.assertThrows(ScriptException.class,
                            () -> script.eval(new SimpleBindings(Map.of("value", 2))));
    }

    @Test
    public void testResultsCannotCarryExecutionObjects() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            SimpleBindings bindings = new SimpleBindings(Map.of("g", EmptyGraph.instance().traversal()));
            for (String source : List.of("g", "[g]", "P.eq(g)", "g.inject(g).tryNext()",
                                         "g.inject(g).path().next()")) {
                Assert.assertThrows(source, ScriptException.class, () -> engine.eval(source, bindings));
            }
            Traversal<?, ?> traversal =
                    (Traversal<?, ?>)
                            engine.eval("g.inject(g)", bindings);
            Assert.assertThrows(IllegalArgumentException.class, traversal::next);
            traversal.close();
        }
    }

    @Test
    public void testScalarResultsHonorTimeoutAndInterruption() throws Exception {
        Class<?> results = Class.forName("org.apache.hugegraph.security.script.ScriptResults");
        for (Object value : Arrays.asList(null, 1, "value", true, BigDecimal.ONE)) {
            RuntimeException error = Assert.assertThrows(RuntimeException.class,
                    () -> Whitebox.invoke(results, new Class<?>[]{Object.class, long.class},
                                          "validate", null, value, System.nanoTime() - 1L));
            Assert.assertTrue(error.toString(), error.getMessage().contains("SCRIPT_EXECUTION_TIMEOUT"));
        }
        Thread.currentThread().interrupt();
        try {
            RuntimeException error = Assert.assertThrows(RuntimeException.class,
                    () -> Whitebox.invoke(results, new Class<?>[]{Object.class, long.class},
                                          "validate", null, 1,
                                          System.nanoTime() + TimeUnit.SECONDS.toNanos(30)));
            Assert.assertTrue(error.toString(), error.getMessage().contains("SCRIPT_EXECUTION_TIMEOUT"));
            Assert.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testScalarResultsStillConsumeNodeAndDepthBudgets() throws Exception {
        Class<?> results = Class.forName("org.apache.hugegraph.security.script.ScriptResults");
        Whitebox.invoke(results, new Class<?>[]{Object.class}, "validate", null,
                        Collections.nCopies(99999, 1));
        RuntimeException nodes = Assert.assertThrows(RuntimeException.class,
                () -> Whitebox.invoke(results, new Class<?>[]{Object.class}, "validate", null,
                                      Collections.nCopies(100000, 1)));
        Assert.assertTrue(nodes.toString(), nodes.getMessage().contains("SCRIPT_RESULT_LIMIT"));
        Object nested = 1;
        for (int i = 0; i < 64; i++) {
            nested = List.of(nested);
        }
        Whitebox.invoke(results, new Class<?>[]{Object.class}, "validate", null, nested);
        Object tooDeep = List.of(nested);
        RuntimeException depth = Assert.assertThrows(RuntimeException.class,
                () -> Whitebox.invoke(results, new Class<?>[]{Object.class}, "validate", null, tooDeep));
        assertResultDenied(depth);
    }

    @Test
    public void testScalarSubclassCannotHideAnIterator() throws Exception {
        Class<?> results = Class.forName("org.apache.hugegraph.security.script.ScriptResults");
        BigDecimal executable = Mockito.mock(BigDecimal.class,
                                            Mockito.withSettings().extraInterfaces(Iterator.class));
        RuntimeException error = Assert.assertThrows(RuntimeException.class,
                () -> Whitebox.invoke(results, new Class<?>[]{Object.class}, "validate", null, executable));
        assertResultDenied(error);
        Mockito.verifyNoInteractions(executable);
    }

    @Test
    public void testLazyIteratorHonorsCapturedDeadline() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            Iterator<?> live = (Iterator<?>) engine.eval("[1, 2].iterator()");
            try {
                Assert.assertEquals(1, live.next());
                Assert.assertEquals(2, live.next());
            } finally {
                CloseableIterator.closeIterator(live);
            }
        }
        Class<?> results = Class.forName("org.apache.hugegraph.security.script.ScriptResults");
        RuntimeException expired = Assert.assertThrows(RuntimeException.class,
                () -> Whitebox.invoke(results, new Class<?>[]{Object.class, long.class},
                                      "prepare", null, List.of(1, 2).iterator(),
                                      System.nanoTime() - 1L));
        Assert.assertTrue(expired.toString(),
                          expired.getMessage() != null &&
                          expired.getMessage().contains("SCRIPT_EXECUTION_TIMEOUT"));
        long soon = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50);
        @SuppressWarnings("unchecked")
        Iterator<Object> wrapped = (Iterator<Object>) Whitebox.invoke(
                results, new Class<?>[]{Object.class, long.class},
                "prepare", null, List.of(1, 2).iterator(), soon);
        try {
            Thread.sleep(80L);
            RuntimeException error = Assert.assertThrows(RuntimeException.class, wrapped::next);
            Assert.assertTrue(error.toString(),
                              error.getMessage() != null &&
                              error.getMessage().contains("SCRIPT_EXECUTION_TIMEOUT"));
        } finally {
            CloseableIterator.closeIterator(wrapped);
        }
    }

    @Test
    public void testRegexFindMatcherCannotEscapeAsResult() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            Assert.assertEquals(1, engine.eval("if ('abc' =~ 'a.*') { 1 } else { 0 }"));
            for (String source : List.of("'abc' =~ 'a'", "['abc' =~ 'a']", "[m: ('abc' =~ 'a')]")) {
                CompiledScript compiled = engine.compile(source, new SimpleBindings());
                ScriptException error = Assert.assertThrows(source, ScriptException.class,
                                                            () -> compiled.eval(new SimpleBindings()));
                assertResultDenied(error);
            }
        }
    }

    @Test
    public void testTraversersCannotEscapeAsResults() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            SimpleBindings bindings = new SimpleBindings(Map.of("g", EmptyGraph.instance().traversal()));
            for (String payload : List.of("g", "({ -> 1 })", "1")) {
                String traversal = "g.inject(1).map { x -> " + payload + " }.map { it }";
                for (String source : List.of(traversal + ".next()", "[" + traversal + ".next()]",
                                             "[wrapped: " + traversal + ".next()]", traversal + ".tryNext()")) {
                    // Compilation must succeed so a compilation rejection cannot mask this regression.
                    CompiledScript compiled = engine.compile(source, bindings);
                    ScriptException error = Assert.assertThrows(source, ScriptException.class,
                                                                 () -> compiled.eval(bindings));
                    assertResultDenied(error);
                }
                for (String source : List.of(traversal, "[" + traversal + ".next()].iterator()",
                                             "def t = " + traversal + "; t.hasNext(); t")) {
                    CompiledScript compiled = engine.compile(source, bindings);
                    Iterator<?> result = (Iterator<?>) compiled.eval(bindings);
                    try {
                        RuntimeException error = Assert.assertThrows(source, RuntimeException.class, result::next);
                        assertResultDenied(error);
                    } finally {
                        CloseableIterator.closeIterator(result);
                    }
                }
            }
            Assert.assertEquals(List.of(2, 3), engine.eval(
                    "g.inject(1,2).map { it.get()+1 }.toList()", bindings));
            Assert.assertEquals(List.of(2, 3), engine.eval(
                    "g.inject(1,2).map { it }.map { it.get().get()+1 }.toList()", bindings));
        }
    }

    private static void assertResultDenied(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        Assert.assertTrue(error.toString(), cause.getMessage().contains("SCRIPT_RESULT_DENIED"));
    }

    @Test(timeout = 10000L)
    public void testSharedResultExpansionHasBoundedWork() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            CompiledScript script = engine.compile(
                    "List a = [1]; for (int i = 0; i < 40; i++) { a = [a, a] }; a",
                    new SimpleBindings());
            ScriptException error = Assert.assertThrows(ScriptException.class,
                    () -> script.eval(new SimpleBindings()));
            Assert.assertTrue(error.getMessage().startsWith("SCRIPT_EXECUTION_FAILED"));
            Assert.assertEquals(Arrays.asList(List.of(1), List.of(1)),
                    engine.eval("List a = [1]; [a, a]", new SimpleBindings()));
        }
    }

    @Test
    public void testClosedEngineRejectsCachedScripts() throws Exception {
        PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY);
        Assert.assertEquals(2, engine.eval("1 + 1", new SimpleBindings()));
        engine.close();
        Assert.assertThrows(ScriptException.class, () -> engine.eval("1 + 1", new SimpleBindings()));
    }

    @Test
    public void testForEachDeclaredTypeCannotCreateIoObjects() throws Exception {
        Path marker = Files.createTempFile("hg-policy-foreach-", ".marker");
        Files.deleteIfExists(marker);
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            SimpleBindings bindings = new SimpleBindings(Map.of("path", marker.toString()));
            Assert.assertThrows(ScriptException.class, () -> engine.eval(
                    "List values = [[path]]; for (java.io.FileWriter out : values) { 1 }; 1",
                    bindings));
            Assert.assertFalse(Files.exists(marker));
        } finally {
            Files.deleteIfExists(marker);
        }
    }

    @Test
    public void testIterateAndPartialConsumptionReturnRemainingResults() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            SimpleBindings bindings = new SimpleBindings(
                    Map.of("g", EmptyGraph.instance().traversal()));
            Traversal<?, ?> iterated = (Traversal<?, ?>) engine.eval(
                    "g.inject(1, 2, 3).iterate()", bindings);
            Assert.assertFalse(iterated.hasNext());
            iterated.close();

            Traversal<?, ?> remaining = (Traversal<?, ?>) engine.eval(
                    "def t = g.inject(1, 2, 3); t.next(); t", bindings);
            Assert.assertEquals(2, remaining.next());
            Assert.assertEquals(3, remaining.next());
            Assert.assertFalse(remaining.hasNext());
            remaining.close();
            remaining.close();
        }
    }

    @Test
    public void testOrdinaryIteratorStreamsCheckedValuesAndCloses() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            Iterator<?> values = (Iterator<?>) engine.eval("[1, 2].iterator()", new SimpleBindings());
            Assert.assertEquals(1, values.next());
            Assert.assertEquals(2, values.next());
            Assert.assertFalse(values.hasNext());
            CloseableIterator.closeIterator(values);
            Assert.assertThrows(ScriptException.class, () -> engine.eval(
                    "[[1, 2].iterator()]", new SimpleBindings()));

            Iterator<?> denied = (Iterator<?>) engine.eval("[g].iterator()", new SimpleBindings(
                    Map.of("g", EmptyGraph.instance().traversal())));
            Assert.assertThrows(IllegalArgumentException.class, denied::next);
            Assert.assertFalse(denied.hasNext());
        }
        Class<?> results = Class.forName("org.apache.hugegraph.security.script.ScriptResults");
        java.lang.reflect.Method prepare = results.getDeclaredMethod("prepare", Object.class);
        prepare.setAccessible(true);
        for (boolean invalid : new boolean[]{false, true}) {
            int[] calls = new int[2];
            CloseableIterator<Object> source = new CloseableIterator<>() {
                @Override
                public boolean hasNext() {
                    return true;
                }

                @Override
                public Object next() {
                    calls[0]++;
                    return invalid ? System.class : 1;
                }

                @Override
                public void close() {
                    calls[1]++;
                }
            };
            Iterator<?> checked = (Iterator<?>) prepare.invoke(null, source);
            Assert.assertEquals(0, calls[0]);
            if (invalid) {
                Assert.assertThrows(IllegalArgumentException.class, checked::next);
            } else {
                Assert.assertEquals(1, checked.next());
            }
            CloseableIterator.closeIterator(checked);
            CloseableIterator.closeIterator(checked);
            Assert.assertEquals(1, calls[0]);
            Assert.assertEquals(1, calls[1]);
        }
    }

    @Test
    public void testBytecodeEvalUsesTranslatorAndRejectsLambda() throws Exception {
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY)) {
            SimpleBindings bindings = new SimpleBindings(
                    Map.of("g", EmptyGraph.instance().traversal()));
            Bytecode bytecode = new Bytecode();
            bytecode.addStep("V");
            bytecode.addStep("count");
            Traversal.Admin<?, ?> traversal = engine.eval(bytecode, bindings, "g");
            Assert.assertEquals(0L, traversal.next());
            traversal.close();

            Bytecode lambda = new Bytecode();
            lambda.addStep("map", Lambda.function("it.get()"));
            ScriptException error = Assert.assertThrows(ScriptException.class,
                    () -> engine.eval(lambda, bindings, "g"));
            Assert.assertEquals("SCRIPT_BYTECODE_LAMBDA_DENIED", error.getMessage());
        }
    }
}
