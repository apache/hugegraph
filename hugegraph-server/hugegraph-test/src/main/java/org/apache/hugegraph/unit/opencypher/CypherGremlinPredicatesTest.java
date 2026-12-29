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

import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.opencypher.CypherPlugin;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngine;
import org.apache.tinkerpop.gremlin.jsr223.Customizer;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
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
import org.opencypher.gremlin.translation.traversal.TraversalGremlinSteps;
import org.opencypher.gremlin.traversal.ProcedureContext;
import org.opencypher.gremlin.traversal.ReturnNormalizer;

import scala.collection.Seq;

public class CypherGremlinPredicatesTest extends BaseUnitTest {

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
    public void testSignedZeroComparisons() {
        CypherGremlinPredicates predicates = new CypherGremlinPredicates();
        Assert.assertTrue(predicates.isEq(0.0d).test(-0.0d));
        Assert.assertTrue(predicates.isEq(-0.0d).test(0.0d));
        Assert.assertFalse(predicates.neq(0.0d).test(-0.0d));
        Assert.assertFalse(predicates.neq(-0.0d).test(0.0d));
        Assert.assertFalse(predicates.lt(0.0d).test(-0.0d));
        Assert.assertFalse(predicates.gt(-0.0d).test(0.0d));
        Assert.assertTrue(predicates.lte(0.0d).test(-0.0d));
        Assert.assertTrue(predicates.gte(-0.0d).test(0.0d));
        Assert.assertTrue(predicates.isEq(0.0f).test(-0.0f));
        Assert.assertFalse(predicates.lt(0.0f).test(-0.0f));
        Assert.assertFalse(predicates.isEq(0.0d).test(Double.NaN));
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
                                                                   .build("gremlin+cfog_server_extensions+" +
                                                                          "inline_parameters");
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
    private static List<Object> runCypher(TinkerGraph graph, String cypher) {
        String definition = "gremlin+cfog_server_extensions+inline_parameters";
        GraphTraversalSource gts = graph.traversal();
        DefaultGraphTraversal g = new DefaultGraphTraversal(gts.clone());
        CypherAst ast = CypherAst.parse(cypher, Collections.emptyMap());
        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build(definition);
        Translator<GraphTraversal, P> traversalTranslator =
                Translator.builder()
                          .custom(new TraversalGremlinSteps(g),
                                  new CypherGremlinPredicates(),
                                  new TraversalGremlinBindings())
                          .build(definition);
        Seq<GremlinStep> ir = ast.translate(strTranslator.flavor(),
                                            strTranslator.features(),
                                            ProcedureContext.empty());
        GraphTraversal<?, ?> traversal = TranslationWriter.write(ir, traversalTranslator,
                                                                 Collections.emptyMap());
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
