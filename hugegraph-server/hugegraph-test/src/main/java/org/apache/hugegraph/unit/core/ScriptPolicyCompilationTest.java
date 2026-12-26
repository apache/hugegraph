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

import java.io.File;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.script.ScriptException;
import javax.script.SimpleBindings;

import org.apache.hugegraph.security.script.PolicyScriptEngine;
import org.apache.hugegraph.security.script.ScriptCompilerConfiguration;
import org.apache.hugegraph.security.script.ScriptExecutionBudget;
import org.apache.hugegraph.security.script.ScriptExecutionProfile;
import org.apache.hugegraph.security.script.ScriptLoopCustomizer;
import org.apache.hugegraph.security.script.ScriptMethodPolicy;
import org.apache.hugegraph.security.script.ScriptSecurityMode;
import org.apache.hugegraph.security.script.ScriptSyntaxGuard;
import org.codehaus.groovy.ast.ASTNode;
import org.codehaus.groovy.ast.ClassHelper;
import org.codehaus.groovy.ast.ClassNode;
import org.codehaus.groovy.ast.MethodNode;
import org.codehaus.groovy.ast.Parameter;
import org.codehaus.groovy.control.CompilePhase;
import org.codehaus.groovy.control.CompilerConfiguration;
import org.codehaus.groovy.control.SourceUnit;
import org.codehaus.groovy.transform.ASTTransformation;
import org.codehaus.groovy.transform.GroovyASTTransformation;
import org.junit.Assert;
import org.junit.Test;

import groovy.lang.Closure;
import groovy.lang.GroovyClassLoader;
import groovy.lang.Script;

public class ScriptPolicyCompilationTest {

    @Test
    public void testDeferredClosureRestoresItsDeadlineAndTheConsumerBudget() throws Exception {
        CompilerConfiguration configuration = new CompilerConfiguration();
        configuration.addCompilationCustomizers(new ScriptLoopCustomizer());
        try (GroovyClassLoader loader = new GroovyClassLoader(getClass().getClassLoader(), configuration)) {
            Class<?> type = loader.parseClass(
                    "import org.apache.hugegraph.security.script.ScriptExecutionBudget\n" +
                    "final long __hgDeadline = ScriptExecutionBudget.deadline()\n" +
                    "[__hgDeadline, { ScriptExecutionBudget.deadline() }, { throw new IllegalStateException() }]");
            List<?> result = (List<?>) ((Script) type.getDeclaredConstructor().newInstance()).run();
            long deadline = (Long) result.get(0);
            Closure<?> closure = (Closure<?>) result.get(1);
            Closure<?> failing = (Closure<?>) result.get(2);
            Long previous = ScriptExecutionBudget.enter(deadline + 1);
            try {
                Assert.assertEquals(deadline, closure.call());
                Assert.assertEquals(deadline + 1, ScriptExecutionBudget.deadline());
                Assert.assertThrows(IllegalStateException.class, failing::call);
                Assert.assertEquals(deadline + 1, ScriptExecutionBudget.deadline());
            } finally {
                ScriptExecutionBudget.exit(previous);
            }
            long expired = System.nanoTime() - 1;
            previous = ScriptExecutionBudget.enter(expired);
            try {
                Assert.assertThrows(IllegalStateException.class, closure::call);
                Assert.assertEquals(expired, ScriptExecutionBudget.deadline());
            } finally {
                ScriptExecutionBudget.exit(previous);
            }
        }
    }

    @Test
    public void testModeParsingDoesNotFallBack() {
        Assert.assertEquals(ScriptSecurityMode.LEGACY,
                            ScriptSecurityMode.parse("legacy"));
        Assert.assertEquals(ScriptSecurityMode.POLICY, ScriptSecurityMode.parse("policy"));
        Assert.assertFalse(ScriptSecurityMode.LEGACY.policyEnabled());
        Assert.assertTrue(ScriptSecurityMode.POLICY.policyEnabled());
        Assert.assertArrayEquals(new ScriptSecurityMode[]{ScriptSecurityMode.LEGACY, ScriptSecurityMode.POLICY},
                                 ScriptSecurityMode.values());
        for (String invalid : new String[]{null, "", "off", "enforce", "LEGACY", "POLICY",
                                          "combined", "policy-only"}) {
            Assert.assertThrows(IllegalArgumentException.class,
                                () -> ScriptSecurityMode.parse(invalid));
        }
    }

    @Test
    public void testRejectsAstTestBeforeItsSideEffect() throws Exception {
        String key = "hugegraph.script.policy.ast-test";
        String old = System.getProperty(key);
        try {
            System.clearProperty(key);
            assertRejected("@groovy.transform.ASTTest(value={ " +
                           "System.setProperty('" + key + "', 'executed') }) " +
                           "def value = 1; value");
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
    public void testRejectsDeclarationsAndAnnotations() throws Exception {
        assertRejected("class Hidden { static { throw new Error() } }; 1");
        assertRejected("def getBinding() { null }; 1");
        assertRejected("@groovy.transform.Field int value = 1; value");
        assertRejected("@groovy.transform.CompileStatic class Hidden {}; 1");
        assertRejected("package hidden; 1");
        assertRejected("import static java.lang.System.exit; 1");
    }

    @Test
    public void testObjectErasureMatchingOnlyAppliesToGenericParameters() {
        ScriptMethodPolicy policy = new ScriptMethodPolicy(ScriptExecutionProfile.QUERY);
        ClassNode source = ClassHelper.make(
                "org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource");
        MethodNode specialized = new MethodNode("withSideEffect", Modifier.PUBLIC, source,
                new Parameter[]{
                        new Parameter(ClassHelper.STRING_TYPE, "key"),
                        new Parameter(ClassHelper.make(Integer.class), "value")
                }, ClassNode.EMPTY_ARRAY, null);
        specialized.setDeclaringClass(source);
        Assert.assertTrue(policy.allows(specialized));

        ClassNode string = ClassHelper.make(String.class);
        MethodNode concrete = new MethodNode("valueOf", Modifier.PUBLIC | Modifier.STATIC, string,
                new Parameter[]{new Parameter(ClassHelper.make(File.class), "file")},
                ClassNode.EMPTY_ARRAY, null);
        concrete.setDeclaringClass(string);
        Assert.assertFalse(policy.allows(concrete));
    }

    @Test
    public void testRejectsRandomBigIntegerConstructors() throws Exception {
        String twoArgument = "java.math.BigInteger#<init>(int,java.util.Random)";
        String threeArgument =
                "java.math.BigInteger#<init>(int,int,java.util.Random)";
        for (ScriptExecutionProfile profile : ScriptExecutionProfile.values()) {
            ScriptMethodPolicy policy = new ScriptMethodPolicy(profile);
            Assert.assertFalse(profile + ": " + twoArgument,
                               policy.signatures().contains(twoArgument));
            Assert.assertFalse(profile + ": " + threeArgument,
                               policy.signatures().contains(threeArgument));
            try (PolicyScriptEngine engine = new PolicyScriptEngine(profile)) {
                ScriptException twoError = Assert.assertThrows(ScriptException.class, () ->
                        engine.eval("new BigInteger(8, null)", new SimpleBindings()));
                Assert.assertTrue(twoError.getMessage().contains("SCRIPT_COMPILE_DENIED"));
                ScriptException threeError = Assert.assertThrows(ScriptException.class, () ->
                        engine.eval("new BigInteger(8, 0, null)", new SimpleBindings()));
                Assert.assertTrue(threeError.getMessage().contains("SCRIPT_COMPILE_DENIED"));
            }
        }
    }

    @Test
    public void testRetainsLocalControlFlowAndClosures() throws Exception {
        try (GroovyClassLoader loader = loader()) {
            Class<?> compiled = loader.parseClass(
                    "def values = []; for (int i = 0; i < 3; i++) { " +
                    "values.add(i) }; values.collect { it + 1 }.sum()");
            Script script = (Script) compiled.getDeclaredConstructor().newInstance();
            Assert.assertEquals(6, script.run());
        }
    }

    @Test
    public void testDisablesClasspathTransformsBeforeTheyExecute() throws Exception {
        Path directory = Files.createTempDirectory("hg-script-transform-");
        Path services = Files.createDirectories(directory.resolve("META-INF/services"));
        Path registration = services.resolve(
                "org.codehaus.groovy.transform.ASTTransformation");
        try {
            Files.writeString(registration, MarkerTransform.class.getName() +
                              "\n", StandardCharsets.UTF_8);
            try (URLClassLoader parent = new URLClassLoader(
                    new URL[]{directory.toUri().toURL()}, getClass().getClassLoader())) {
                MarkerTransform.EXECUTED.set(false);
                // Establish that this classpath really discovers the transform.
                try (GroovyClassLoader baseline = new GroovyClassLoader(parent)) {
                    baseline.parseClass("1 + 1");
                }
                Assert.assertTrue(MarkerTransform.EXECUTED.get());
                MarkerTransform.EXECUTED.set(false);
                CompilerConfiguration configuration = ScriptCompilerConfiguration.create(parent);
                try (GroovyClassLoader guarded = new GroovyClassLoader(parent, configuration)) {
                    guarded.parseClass("1 + 1");
                }
                Assert.assertFalse(MarkerTransform.EXECUTED.get());
            }
        } finally {
            MarkerTransform.EXECUTED.set(false);
            Files.deleteIfExists(registration);
            Files.deleteIfExists(services);
            Files.deleteIfExists(directory.resolve("META-INF"));
            Files.deleteIfExists(directory);
        }
    }

    @GroovyASTTransformation(phase = CompilePhase.CONVERSION)
    public static class MarkerTransform implements ASTTransformation {

        private static final AtomicBoolean EXECUTED = new AtomicBoolean();

        @Override
        public void visit(ASTNode[] nodes, SourceUnit source) {
            EXECUTED.set(true);
        }
    }

    private static void assertRejected(String source) throws Exception {
        try (GroovyClassLoader loader = loader()) {
            Exception error = Assert.assertThrows(Exception.class,
                                                  () -> loader.parseClass(source));
            Assert.assertTrue(error.toString(),
                              error.toString().contains("SCRIPT_SYNTAX_DENIED"));
        }
    }

    private static GroovyClassLoader loader() {
        CompilerConfiguration configuration = new CompilerConfiguration();
        configuration.addCompilationCustomizers(new ScriptSyntaxGuard());
        return new GroovyClassLoader(ScriptPolicyCompilationTest.class.getClassLoader(),
                                     configuration);
    }
}
