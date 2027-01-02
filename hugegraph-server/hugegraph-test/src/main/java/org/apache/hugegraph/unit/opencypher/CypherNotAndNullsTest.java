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

import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.opencypher.CypherNotAndNulls;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.gremlin.translation.groovy.GroovyPredicate;
import org.opencypher.gremlin.translation.ir.TranslationWriter;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.translator.Translator;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinBindings;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinSteps;
import org.opencypher.gremlin.traversal.ProcedureContext;
import org.opencypher.gremlin.traversal.ReturnNormalizer;

import scala.collection.Seq;

public class CypherNotAndNullsTest extends BaseUnitTest {

    private static final String TRANSLATOR_DEFINITION =
            "gremlin+cfog_server_extensions+inline_parameters";

    @Test
    public void testNotTrueAndComparisonDropsNullRow() {
        TinkerGraph graph = TinkerGraph.open();
        Map<String, Object> expectedRow = new HashMap<>();
        expectedRow.put("k", 1L);
        expectedRow.put("keep", true);

        List<Object> actual = runCypher(graph,
                                        "UNWIND [null, 5, 1] AS k WITH k " +
                                        "WHERE NOT (true AND k > 3) " +
                                        "RETURN k, NOT (true AND k > 3) AS keep");
        Assert.assertEquals(Collections.singletonList(expectedRow), actual);

        List<Object> control = runCypher(graph,
                                         "UNWIND [null, 5, 1] AS k WITH k " +
                                         "WHERE NOT (k > 3) " +
                                         "RETURN k, NOT (k > 3) AS keep");
        Assert.assertEquals(Collections.singletonList(expectedRow), control);
    }

    @Test
    public void testNotAndWithMultipleTermsAndFalseShortCircuit() {
        TinkerGraph graph = TinkerGraph.open();

        List<Object> multiAnd = runCypher(graph,
                                          "UNWIND [null, 5, 1, 12] AS k WITH k " +
                                          "WHERE NOT (k > 3 AND k < 10) " +
                                          "RETURN k ORDER BY k");
        Assert.assertEquals(Arrays.asList(Collections.singletonMap("k", 1L),
                                          Collections.singletonMap("k", 12L)),
                            multiAnd);

        List<Object> falseAnd = runCypher(graph,
                                          "UNWIND [null, 5, 1] AS k WITH k " +
                                          "WHERE NOT (false AND k > 3) " +
                                          "RETURN k");
        Assert.assertEquals(3, falseAnd.size());
    }

    @Test
    public void testNotTrueAndMissingVertexPropertyDropsRow() {
        TinkerGraph graph = TinkerGraph.open();
        Vertex missing = graph.addVertex("T");
        missing.property("uid", "missing");

        Vertex high = graph.addVertex("T");
        high.property("uid", "high");
        high.property("k", 5);

        Vertex low = graph.addVertex("T");
        low.property("uid", "low");
        low.property("k", 1);

        List<Object> actual = runCypher(graph,
                                        "MATCH (a:T) WHERE NOT (true AND a.k > 3) " +
                                        "RETURN a.uid AS uid");
        Assert.assertEquals(Collections.singletonList(Collections.singletonMap("uid", "low")),
                            actual);
    }

    @Test
    public void testNotTrueAndExistsPatternKeepsVerticesWithoutEdges() {
        TinkerGraph graph = TinkerGraph.open();
        Vertex withEdge = graph.addVertex("T");
        withEdge.property("uid", "withEdge");

        Vertex target = graph.addVertex("T");
        target.property("uid", "target");

        withEdge.addEdge("LINK", target);

        List<Object> actual = runCypher(graph,
                                        "MATCH (a:T) WHERE NOT (true AND exists((a)-->())) " +
                                        "RETURN a.uid AS uid");
        Assert.assertEquals(Collections.singletonList(Collections.singletonMap("uid", "target")),
                            actual);
    }

    @Test
    public void testNotAndWithStringPredicateLabelAndInDropsNulls() {
        TinkerGraph graph = TinkerGraph.open();

        Vertex missing = graph.addVertex("T");
        missing.property("uid", "missing");

        Vertex matchAll = graph.addVertex("T");
        matchAll.property("uid", "matchAll");
        matchAll.property("k", 5);
        matchAll.property("name", "alpha");

        Vertex lowNonAlpha = graph.addVertex("T");
        lowNonAlpha.property("uid", "lowNonAlpha");
        lowNonAlpha.property("k", 1);
        lowNonAlpha.property("name", "beta");

        Vertex missingNameHighK = graph.addVertex("T");
        missingNameHighK.property("uid", "missingNameHighK");
        missingNameHighK.property("k", 5);

        Vertex otherLabelHighK = graph.addVertex("Other");
        otherLabelHighK.property("uid", "otherLabelHighK");
        otherLabelHighK.property("k", 5);

        List<Object> startsWith = runCypher(graph,
                                            "MATCH (a:T) WHERE NOT " +
                                            "(a.k > 3 AND a.name STARTS WITH 'a') " +
                                            "RETURN a.uid AS uid ORDER BY uid");
        Assert.assertEquals(Collections.singletonList(
                                    Collections.singletonMap("uid", "lowNonAlpha")),
                            startsWith);

        List<Object> labelAnd = runCypher(graph,
                                          "MATCH (a) WHERE NOT (a.k > 3 AND a:T) " +
                                          "RETURN a.uid AS uid ORDER BY uid");
        Assert.assertEquals(Arrays.asList(Collections.singletonMap("uid", "lowNonAlpha"),
                                          Collections.singletonMap("uid", "otherLabelHighK")),
                            labelAnd);

        List<Object> inList = runCypher(graph,
                                        "MATCH (a:T) WHERE NOT (true AND a.k IN [5, 6]) " +
                                        "RETURN a.uid AS uid ORDER BY uid");
        Assert.assertEquals(Collections.singletonList(
                                    Collections.singletonMap("uid", "lowNonAlpha")),
                            inList);
    }

    @Test
    public void testNotTrueAndWherePBothOperandOrdersDropNull() {
        TinkerGraph graph = TinkerGraph.open();
        List<Object> expected = Collections.singletonList(Collections.singletonMap("k", 1L));

        List<Object> literalLeft = runCypher(graph,
                                             "UNWIND [null, 5, 1] AS k WITH k " +
                                             "WHERE NOT (true AND 5 = k) RETURN k");
        Assert.assertEquals(expected, literalLeft);

        List<Object> varLeft = runCypher(graph,
                                         "UNWIND [null, 5, 1] AS k WITH k " +
                                         "WHERE NOT (true AND k = 5) RETURN k");
        Assert.assertEquals(expected, varLeft);
    }

    @Test
    public void testNotTrueAndComparisonEqualsTrue() {
        TinkerGraph graph = TinkerGraph.open();
        Vertex low = graph.addVertex("T");
        low.property("uid", "low");
        low.property("k", 1);

        Vertex high = graph.addVertex("T");
        high.property("uid", "high");
        high.property("k", 5);

        List<Object> actual = runCypher(graph,
                                        "MATCH (a:T) WHERE NOT (true AND (a.k > 3) = true) " +
                                        "RETURN a.uid AS uid ORDER BY uid");
        List<Object> baseline = runRawCypher(graph,
                                             "MATCH (a:T) WHERE NOT (true AND (a.k > 3) = true) " +
                                             "RETURN a.uid AS uid ORDER BY uid");
        Assert.assertEquals(baseline, actual);
        Assert.assertTrue(actual.contains(Collections.singletonMap("uid", "low")));
    }

    @Test
    public void testNotTrueAndPatternSizeEqualsProperty() {
        TinkerGraph graph = TinkerGraph.open();
        Vertex match = graph.addVertex("T");
        match.property("uid", "match");
        match.property("degree", 1L);

        Vertex mismatch = graph.addVertex("T");
        mismatch.property("uid", "mismatch");
        mismatch.property("degree", 2L);

        Vertex target = graph.addVertex("T");
        target.property("uid", "target");
        target.property("degree", 0L);

        match.addEdge("LINK", target);
        mismatch.addEdge("LINK", target);

        String cypher = "MATCH (a:T) WHERE NOT (true AND size((a)-->()) = a.degree) " +
                        "RETURN a.uid AS uid ORDER BY uid";
        List<Object> actual = runCypher(graph, cypher);
        List<Object> baseline = runRawCypher(graph, cypher);
        Assert.assertEquals(baseline, actual);
        Assert.assertTrue(actual.contains(Collections.singletonMap("uid", "mismatch")));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static List<Object> runRawCypher(TinkerGraph graph, String cypher) {
        GraphTraversalSource gts = graph.traversal();
        DefaultGraphTraversal g = new DefaultGraphTraversal(gts.clone());
        CypherAst ast = CypherAst.parse(cypher, Collections.emptyMap());
        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build(TRANSLATOR_DEFINITION);
        Translator<GraphTraversal, P> traversalTranslator =
                Translator.builder()
                          .custom(new TraversalGremlinSteps(g),
                                  new CypherGremlinPredicates(),
                                  new TraversalGremlinBindings())
                          .build(TRANSLATOR_DEFINITION);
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

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static List<Object> runCypher(TinkerGraph graph, String cypher) {
        GraphTraversalSource gts = graph.traversal();
        DefaultGraphTraversal g = new DefaultGraphTraversal(gts.clone());
        CypherAst ast = CypherAst.parse(cypher, Collections.emptyMap());
        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build(TRANSLATOR_DEFINITION);
        Translator<GraphTraversal, P> traversalTranslator =
                Translator.builder()
                          .custom(new TraversalGremlinSteps(g),
                                  new CypherGremlinPredicates(),
                                  new TraversalGremlinBindings())
                          .build(TRANSLATOR_DEFINITION);

        Seq<GremlinStep> ir = ast.translate(strTranslator.flavor(),
                                            strTranslator.features(),
                                            ProcedureContext.empty());
        ir = CypherNotAndNulls.rewrite(ir);

        GraphTraversal<?, ?> traversal = TranslationWriter.write(ir, traversalTranslator,
                                                                 Collections.emptyMap());
        ReturnNormalizer normalizer = ReturnNormalizer.create(ast.getReturnTypes());
        List<Object> results = new ArrayList<>();
        normalizer.normalize(traversal).forEachRemaining(results::add);
        return results;
    }
}
