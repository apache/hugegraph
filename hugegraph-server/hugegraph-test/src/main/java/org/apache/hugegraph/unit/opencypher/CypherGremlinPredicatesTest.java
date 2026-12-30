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

package org.apache.hugegraph.unit.opencypher;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.script.Bindings;
import javax.script.ScriptException;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.masterelection.GlobalMasterInfo;
import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.opencypher.CypherGremlinSteps;
import org.apache.hugegraph.opencypher.CypherPlugin;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.traversal.optimize.HugeGraphStep;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngine;
import org.apache.tinkerpop.gremlin.jsr223.Customizer;
import org.apache.tinkerpop.gremlin.process.traversal.Compare;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;
import org.apache.tinkerpop.gremlin.structure.util.reference.ReferenceEdge;
import org.apache.tinkerpop.gremlin.structure.util.reference.ReferenceVertex;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.gremlin.translation.StatementOption;
import org.opencypher.gremlin.translation.groovy.GroovyPredicate;
import org.opencypher.gremlin.translation.ir.TranslationWriter;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.translator.Translator;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinBindings;
import org.opencypher.gremlin.traversal.ProcedureContext;
import org.opencypher.gremlin.traversal.ReturnNormalizer;

import scala.collection.Seq;

public class CypherGremlinPredicatesTest extends BaseUnitTest {

    private static final String DEFINITION =
            "gremlin+cfog_server_extensions+inline_parameters";

    @Test
    public void testRegexUsesWholeStringMatching() {
        CypherGremlinPredicates predicates = new CypherGremlinPredicates();
        Assert.assertTrue(predicates.regexMatch("m.*o").test("marko"));
        Assert.assertFalse(predicates.regexMatch("ark").test("marko"));
        Assert.assertTrue(predicates.regexMatch("marko").test("marko"));
        Assert.assertFalse(predicates.regexMatch("marko").negate().test("marko"));
        Assert.assertTrue(predicates.regexMatch("marko").negate().test("peter"));
    }

    @Test
    public void testNodeRelationshipAndStringPredicates() {
        CypherGremlinPredicates predicates = new CypherGremlinPredicates();
        ReferenceVertex source = new ReferenceVertex("source", "person");
        ReferenceVertex target = new ReferenceVertex("target", "person");
        ReferenceEdge edge = new ReferenceEdge("edge", "knows", source, target);
        Assert.assertTrue(predicates.isNode().test(source));
        Assert.assertFalse(predicates.isNode().test(edge));
        Assert.assertTrue(predicates.isRelationship().test(edge));
        Assert.assertFalse(predicates.isRelationship().test(source));
        Assert.assertTrue(predicates.isString().test("marko"));
        Assert.assertFalse(predicates.isString().test(42));
        Assert.assertFalse(predicates.isString().test(source));
    }

    @Test
    public void testRelationalPredicatesKeepCompareForPushdown() {
        CypherGremlinPredicates predicates = new CypherGremlinPredicates();
        Assert.assertEquals(Compare.eq, predicates.isEq("Beijing").getBiPredicate());
        Assert.assertEquals(Compare.neq, predicates.neq("Beijing").getBiPredicate());
        Assert.assertEquals(Compare.gt, predicates.gt(1).getBiPredicate());
        Assert.assertEquals(Compare.gte, predicates.gte(1).getBiPredicate());
        Assert.assertEquals(Compare.lt, predicates.lt(1).getBiPredicate());
        Assert.assertEquals(Compare.lte, predicates.lte(1).getBiPredicate());
    }

    @Test
    public void testSignedZeroComparisonsViaSteps() {
        TinkerGraph graph = TinkerGraph.open();
        Assert.assertTrue(evalIs(graph, -0.0d, P.eq(0.0d)));
        Assert.assertTrue(evalIs(graph, 0.0d, P.eq(-0.0d)));
        Assert.assertFalse(evalIs(graph, -0.0d, P.neq(0.0d)));
        Assert.assertFalse(evalIs(graph, 0.0d, P.neq(-0.0d)));
        Assert.assertFalse(evalIs(graph, -0.0d, P.lt(0.0d)));
        Assert.assertFalse(evalIs(graph, 0.0d, P.gt(-0.0d)));
        Assert.assertTrue(evalIs(graph, -0.0d, P.lte(0.0d)));
        Assert.assertTrue(evalIs(graph, 0.0d, P.gte(-0.0d)));
        Assert.assertTrue(evalIs(graph, -0.0f, P.eq(0.0f)));
        Assert.assertFalse(evalIs(graph, -0.0f, P.lt(0.0f)));
        Assert.assertFalse(evalIs(graph, Double.NaN, P.eq(0.0d)));
    }

    @Test
    public void testDoubleRemainderNegativeZeroEquality() {
        TinkerGraph graph = TinkerGraph.open();
        Vertex a1 = graph.addVertex("T");
        a1.property("uid", "a1");
        a1.property("f", -3.0d);

        Vertex a3 = graph.addVertex("T");
        a3.property("uid", "a3");
        a3.property("f", 0.0d);

        List<Object> eqPos = runCypher(graph,
                                       "MATCH (b:T) WHERE (b.f % 3) = 0.0 " +
                                       "RETURN b.uid AS u ORDER BY u");
        Assert.assertEquals(Arrays.asList(Collections.singletonMap("u", "a1"),
                                          Collections.singletonMap("u", "a3")),
                            eqPos);

        List<Object> eqNeg = runCypher(graph,
                                       "MATCH (b:T) WHERE (b.f % 3) = -0.0 " +
                                       "RETURN b.uid AS u ORDER BY u");
        Assert.assertEquals(Arrays.asList(Collections.singletonMap("u", "a1"),
                                          Collections.singletonMap("u", "a3")),
                            eqNeg);

        List<Object> projected = runCypher(graph,
                                           "MATCH (b:T) RETURN b.uid AS u, " +
                                           "((b.f % 3) = 0.0) AS eq_pos, " +
                                           "((b.f % 3) = -0.0) AS eq_neg ORDER BY u");
        Map<String, Object> row1 = new HashMap<>();
        row1.put("u", "a1");
        row1.put("eq_pos", true);
        row1.put("eq_neg", true);
        Map<String, Object> row3 = new HashMap<>();
        row3.put("u", "a3");
        row3.put("eq_pos", true);
        row3.put("eq_neg", true);
        Assert.assertEquals(Arrays.asList(row1, row3), projected);
    }

    @Test
    public void testSignedZeroContainsViaSteps() {
        TinkerGraph graph = TinkerGraph.open();
        Assert.assertTrue(evalIs(graph, -0.0d, P.within(0.0d)));
        Assert.assertTrue(evalIs(graph, 0.0d, P.within(-0.0d)));
        Assert.assertTrue(evalIs(graph, -0.0d, P.within(1.0d, 0.0d)));
        Assert.assertFalse(evalIs(graph, -0.0d, P.without(0.0d)));
        Assert.assertFalse(evalIs(graph, 0.0d, P.without(-0.0d)));
        Assert.assertTrue(evalIs(graph, -0.0f, P.within(0.0f)));
        Assert.assertFalse(evalIs(graph, -0.0f, P.without(0.0f)));
        Assert.assertFalse(evalIs(graph, Double.NaN, P.within(0.0d)));
        Assert.assertTrue(evalIs(graph, Double.NaN, P.without(0.0d)));
    }

    @Test
    public void testDoubleRemainderNegativeZeroInList() {
        TinkerGraph graph = TinkerGraph.open();
        Vertex a1 = graph.addVertex("T");
        a1.property("uid", "a1");
        a1.property("f", -3.0d);

        Vertex a3 = graph.addVertex("T");
        a3.property("uid", "a3");
        a3.property("f", 0.0d);

        List<Object> inPos = runCypher(graph,
                                       "MATCH (b:T) WHERE (b.f % 3) IN [0.0] " +
                                       "RETURN b.uid AS u ORDER BY u");
        Assert.assertEquals(Arrays.asList(Collections.singletonMap("u", "a1"),
                                          Collections.singletonMap("u", "a3")),
                            inPos);

        List<Object> inNeg = runCypher(graph,
                                       "MATCH (b:T) WHERE (b.f % 3) IN [-0.0] " +
                                       "RETURN b.uid AS u ORDER BY u");
        Assert.assertEquals(Arrays.asList(Collections.singletonMap("u", "a1"),
                                          Collections.singletonMap("u", "a3")),
                            inNeg);

        List<Object> notInPos = runCypher(graph,
                                          "MATCH (b:T) WHERE NOT (b.f % 3) IN [0.0] " +
                                          "RETURN b.uid AS u ORDER BY u");
        Assert.assertEquals(Collections.emptyList(), notInPos);
    }

    @Test
    public void testIndexedCypherFilterPushedDownOnHugeGraph() throws Exception {
        HugeConfig config = FakeObjects.newConfig();
        config.setProperty(CoreOptions.BACKEND.name(), "memory");
        config.setProperty(CoreOptions.SERIALIZER.name(), "text");
        config.setProperty(CoreOptions.STORE.name(), "cypher_pushdown_test");
        HugeGraph graph = HugeFactory.open(config);
        try {
            graph.initBackend();
            graph.serverStarted(GlobalMasterInfo.master("cypher-pushdown-test"));
            graph.schema().propertyKey("name").asText().create();
            graph.schema().propertyKey("city").asText().create();
            graph.schema().vertexLabel("person").useCustomizeStringId()
                 .properties("name", "city").create();
            graph.schema().indexLabel("personByCity").onV("person").by("city")
                 .secondary().create();

            graph.addVertex(T.label, "person", T.id, "v1",
                            "name", "marko", "city", "Beijing");
            graph.addVertex(T.label, "person", T.id, "v2",
                            "name", "vadas", "city", "Shanghai");
            graph.tx().commit();

            String cypher = "MATCH (n:person) WHERE n.city = 'Beijing' " +
                            "RETURN n.name AS name";
            CypherAst ast = CypherAst.parse(cypher, Collections.emptyMap());
            GraphTraversal<?, ?> traversal = translate(graph.traversal(), ast);
            traversal.asAdmin().applyStrategies();

            boolean pushedCityFilter = false;
            for (Step<?, ?> step : traversal.asAdmin().getSteps()) {
                if (step instanceof HugeGraphStep<?, ?> hugeStep) {
                    for (HasContainer hc : hugeStep.getHasContainers()) {
                        if ("city".equals(hc.getKey()) &&
                            "Beijing".equals(hc.getValue()) &&
                            hc.getPredicate().getBiPredicate() == Compare.eq) {
                            pushedCityFilter = true;
                        }
                    }
                }
            }
            Assert.assertTrue("Expected city='Beijing' to be pushed down as Compare.eq",
                              pushedCityFilter);

            ReturnNormalizer normalizer = ReturnNormalizer.create(ast.getReturnTypes());
            List<Object> results = new ArrayList<>();
            normalizer.normalize(traversal).forEachRemaining(results::add);
            Assert.assertEquals(
                    Collections.singletonList(Collections.singletonMap("name", "marko")),
                    results);
        } finally {
            graph.clearBackend();
            graph.close();
        }
    }

    @Test
    public void testPublicFactoriesThroughPluginImports() throws ScriptException {
        GremlinGroovyScriptEngine engine = pluginEngine();
        Bindings bindings = engine.createBindings();
        ReferenceVertex source = new ReferenceVertex("source", "person");
        ReferenceVertex target = new ReferenceVertex("target", "person");
        bindings.put("vertex", source);
        bindings.put("edge", new ReferenceEdge("edge", "knows", source, target));
        Assert.assertEquals(true, engine.eval("cypherRegex('mar.*').test('marko')", bindings));
        Assert.assertEquals(false, engine.eval("cypherRegex('ark').test('marko')", bindings));
        Assert.assertEquals(true, engine.eval("cypherIsNode().test(vertex)", bindings));
        Assert.assertEquals(false, engine.eval("cypherIsNode().test(edge)", bindings));
        Assert.assertEquals(true, engine.eval("cypherIsRelationship().test(edge)", bindings));
        Assert.assertEquals(false, engine.eval("cypherIsRelationship().test(vertex)", bindings));
        Assert.assertEquals(true, engine.eval("cypherIsString().test('marko')", bindings));
        Assert.assertEquals(false, engine.eval("cypherIsString().test(42)", bindings));
    }

    @Test
    public void testExplainGremlinReplaysUsingPluginImports() throws ScriptException {
        CypherAst ast = CypherAst.parse("EXPLAIN UNWIND ['marko', 'peter'] AS name " +
                                       "WITH name WHERE name =~ 'mar.*' RETURN name");
        Assert.assertTrue(ast.getOptions().contains(StatementOption.EXPLAIN));
        Translator<String, GroovyPredicate> translator = Translator.builder()
                                                                   .gremlinGroovy()
                                                                   .build(DEFINITION);
        String gremlin = ast.buildTranslation(translator);
        Assert.assertTrue(gremlin.contains("cypherRegex("));
        GremlinGroovyScriptEngine engine = pluginEngine();
        Bindings bindings = engine.createBindings();
        bindings.put("g", EmptyGraph.instance().traversal());
        GraphTraversal<?, ?> traversal = (GraphTraversal<?, ?>) engine.eval(gremlin, bindings);
        List<?> result = traversal.toList();
        Assert.assertEquals(Collections.singletonList(Collections.singletonMap("name", "marko")),
                            result);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static boolean evalIs(TinkerGraph graph, Object value, P<?> predicate) {
        DefaultGraphTraversal g = new DefaultGraphTraversal(graph.traversal().clone());
        g.inject(value);
        CypherGremlinSteps steps = new CypherGremlinSteps(g);
        steps.is(predicate);
        return steps.current().hasNext();
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static GraphTraversal<?, ?> translate(GraphTraversalSource gts, CypherAst ast) {
        DefaultGraphTraversal g = new DefaultGraphTraversal(gts.clone());
        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build(DEFINITION);
        Translator<GraphTraversal, P> traversalTranslator =
                Translator.builder()
                          .custom(new CypherGremlinSteps(g),
                                  new CypherGremlinPredicates(),
                                  new TraversalGremlinBindings())
                          .build(DEFINITION);
        Seq<GremlinStep> ir = ast.translate(strTranslator.flavor(),
                                            strTranslator.features(),
                                            ProcedureContext.empty());
        return TranslationWriter.write(ir, traversalTranslator, Collections.emptyMap());
    }

    private static List<Object> runCypher(TinkerGraph graph, String cypher) {
        CypherAst ast = CypherAst.parse(cypher, Collections.emptyMap());
        GraphTraversal<?, ?> traversal = translate(graph.traversal(), ast);
        ReturnNormalizer normalizer = ReturnNormalizer.create(ast.getReturnTypes());
        List<Object> results = new ArrayList<>();
        normalizer.normalize(traversal).forEachRemaining(results::add);
        return results;
    }

    private static GremlinGroovyScriptEngine pluginEngine() {
        Customizer[] customizers = CypherPlugin.instance().getCustomizers("gremlin-groovy").get();
        return new GremlinGroovyScriptEngine(customizers);
    }
}
