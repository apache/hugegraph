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

package org.apache.hugegraph.unit.api.cypher;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.opencypher.CypherSimpleCaseRewrites;
import org.apache.hugegraph.opencypher.CypherTemporalFunctions;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.Assert;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.gremlin.translation.groovy.GroovyPredicate;
import org.opencypher.gremlin.translation.ir.TranslationWriter;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.translator.Translator;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinBindings;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinSteps;
import org.opencypher.gremlin.traversal.ParameterNormalizer;
import org.opencypher.gremlin.traversal.ProcedureContext;
import org.opencypher.gremlin.traversal.ReturnNormalizer;

import scala.collection.Seq;

public class CypherSimpleCaseTest {

    private static final String TRANSLATOR_DEFINITION =
            "gremlin+cfog_server_extensions+inline_parameters";

    @Test
    public void testSimpleCaseInWhereTranslatesWithoutRemovedPick() {
        for (String query : Arrays.asList(
                "MATCH (a:T) WHERE CASE a.k WHEN 5 THEN false ELSE true END RETURN count(*) AS n",
                "MATCH (a:T) WHERE CASE a.uid WHEN 'x:1' THEN false ELSE true END RETURN count(*) AS n",
                "EXPLAIN MATCH (a:T) WHERE CASE a.k WHEN 5 THEN false ELSE true END RETURN count(*) AS n")) {
            String gremlin = translateToString(query, Collections.emptyMap());
            Assert.assertTrue(gremlin, gremlin.contains("choose("));
            Assert.assertFalse(gremlin, gremlin.contains("Pick"));
            Assert.assertFalse(gremlin, gremlin.contains("TraversalOptionParent"));
        }
    }

    @Test
    public void testSimpleCaseReturnMultipleBranchesAndDefault() {
        TinkerGraph graph = sampleGraph();
        try {
            List<Map<String, Object>> rows = execute(graph,
                    "MATCH (a:T) RETURN a.uid AS uid, " +
                    "CASE a.k WHEN 1 THEN 'one' WHEN 5 THEN 'five' ELSE 'other' END AS label " +
                    "ORDER BY uid");
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:1", "label", "one"),
                    row("uid", "x:2", "label", "five"),
                    row("uid", "x:3", "label", "other")
            ), rows);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testSimpleCaseWithoutElseYieldsNull() {
        TinkerGraph graph = sampleGraph();
        try {
            List<Map<String, Object>> rows = execute(graph,
                    "MATCH (a:T) RETURN a.uid AS uid, " +
                    "CASE a.k WHEN 5 THEN 'five' END AS label ORDER BY uid");
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:1", "label", null),
                    row("uid", "x:2", "label", "five"),
                    row("uid", "x:3", "label", null)
            ), rows);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testSimpleCaseNullSemanticsFollowOpenCypher() {
        TinkerGraph graph = sampleGraph();
        try {
            // In OpenCypher, CASE null WHEN null evaluates null = null (not true) and takes ELSE.
            List<Map<String, Object>> rows = execute(graph,
                    "MATCH (a:T) RETURN a.uid AS uid, " +
                    "CASE a.k WHEN null THEN 'matched-null' ELSE 'else' END AS res ORDER BY uid");
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:1", "res", "else"),
                    row("uid", "x:2", "res", "else"),
                    row("uid", "x:3", "res", "else")
            ), rows);

            List<Map<String, Object>> literalNull = execute(graph,
                    "RETURN CASE null WHEN null THEN 'matched' ELSE 'else' END AS res");
            Assert.assertEquals(Collections.singletonList(row("res", "else")), literalNull);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testSimpleCaseFirstMatchingBranchWins() {
        TinkerGraph graph = sampleGraph();
        try {
            List<Map<String, Object>> rows = execute(graph,
                    "MATCH (a:T) WHERE a.uid = 'x:1' " +
                    "RETURN CASE a.k WHEN 1 THEN 'first' WHEN 1 THEN 'second' ELSE 'other' END AS res");
            Assert.assertEquals(Collections.singletonList(row("res", "first")), rows);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testSimpleCaseWithWhereComparisonWithAndOrderBy() {
        TinkerGraph graph = sampleGraph();
        try {
            List<Map<String, Object>> filtered = execute(graph,
                    "MATCH (a:T) WHERE (CASE a.k WHEN 5 THEN false ELSE true END) = true " +
                    "RETURN a.uid AS uid ORDER BY uid");
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:1"),
                    row("uid", "x:3")
            ), filtered);

            List<Map<String, Object>> ordered = execute(graph,
                    "MATCH (a:T) WITH a, CASE a.uid WHEN 'x:2' THEN 1 WHEN 'x:3' THEN 2 ELSE 3 END AS rank " +
                    "RETURN a.uid AS uid, rank ORDER BY rank");
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:2", "rank", 1L),
                    row("uid", "x:3", "rank", 2L),
                    row("uid", "x:1", "rank", 3L)
            ), ordered);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testSimpleCaseWithMismatchedTypesAndParameters() {
        TinkerGraph graph = sampleGraph();
        try {
            List<Map<String, Object>> mismatched = execute(graph,
                    "MATCH (a:T) WHERE a.uid = 'x:2' " +
                    "RETURN CASE a.k WHEN '5' THEN 'str' ELSE 'other' END AS res");
            Assert.assertEquals(Collections.singletonList(row("res", "other")), mismatched);

            List<Map<String, Object>> parameterized = execute(graph,
                    "MATCH (a:T) RETURN a.uid AS uid, " +
                    "CASE a.k WHEN $target THEN 'hit' ELSE 'miss' END AS res ORDER BY uid",
                    Collections.singletonMap("target", 5));
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:1", "res", "miss"),
                    row("uid", "x:2", "res", "hit"),
                    row("uid", "x:3", "res", "miss")
            ), parameterized);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testNestedSimpleCaseExpressions() {
        TinkerGraph graph = sampleGraph();
        try {
            List<Map<String, Object>> nested = execute(graph,
                    "MATCH (a:T) RETURN a.uid AS uid, " +
                    "CASE (CASE a.k WHEN 1 THEN 10 ELSE 20 END) " +
                    "WHEN 10 THEN (CASE a.uid WHEN 'x:1' THEN 'inner-hit' ELSE 'inner-miss' END) " +
                    "ELSE 'outer-else' END AS res ORDER BY uid");
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:1", "res", "inner-hit"),
                    row("uid", "x:2", "res", "outer-else"),
                    row("uid", "x:3", "res", "outer-else")
            ), nested);

            List<Map<String, Object>> insideSearched = execute(graph,
                    "MATCH (a:T) RETURN a.uid AS uid, " +
                    "CASE WHEN a.uid = 'x:1' THEN (CASE a.k WHEN 1 THEN 'ok' ELSE 'no' END) " +
                    "ELSE 'other' END AS res ORDER BY uid");
            Assert.assertEquals(Arrays.asList(
                    row("uid", "x:1", "res", "ok"),
                    row("uid", "x:2", "res", "other"),
                    row("uid", "x:3", "res", "other")
            ), insideSearched);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testSimpleCaseReturningNodePreservesValueMap() {
        String searched = translateToString(
                "MATCH (a:T) RETURN CASE WHEN a.k = 1 THEN a END AS v",
                Collections.emptyMap());
        String simple = translateToString(
                "MATCH (a:T) RETURN CASE a.k WHEN 1 THEN a END AS v",
                Collections.emptyMap());
        Assert.assertTrue(searched, searched.contains("valueMap"));
        Assert.assertTrue(simple, simple.contains("valueMap"));
        Assert.assertEquals(searched, simple);
        Assert.assertFalse(simple, simple.contains("TraversalOptionParent"));
    }

    @Test
    public void testSimpleCaseWithFoldedTemporalConstructor() {
        TinkerGraph graph = TinkerGraph.open();
        try {
            Date expected = Date.from(java.time.LocalDate.parse("2000-01-01")
                                                         .atStartOfDay(java.time.ZoneId.systemDefault())
                                                         .toInstant());
            graph.addVertex("T").property("uid", "x:1");
            graph.traversal().V().has("uid", "x:1").property("birthday", expected).iterate();

            List<Map<String, Object>> rows = execute(graph,
                    "MATCH (a:T) RETURN CASE a.birthday WHEN date('2000-01-01') " +
                    "THEN 'match' ELSE 'miss' END AS res");
            Assert.assertEquals(Collections.singletonList(row("res", "match")), rows);
        } finally {
            graph.close();
        }
    }

    @Test
    public void testQueryWithoutSimpleCaseLeavesStatementUntouched() {
        CypherAst ast = CypherAst.parse(
                "MATCH (a:T) WHERE CASE WHEN a.k = 5 THEN false ELSE true END RETURN count(*) AS n",
                Collections.emptyMap());
        Object before = ast.statement();
        CypherSimpleCaseRewrites.rewrite(ast);
        Assert.assertSame(before, ast.statement());
    }

    private static TinkerGraph sampleGraph() {
        TinkerGraph graph = TinkerGraph.open();
        graph.addVertex("T").property("uid", "x:1");
        graph.traversal().V().has("uid", "x:1").property("k", 1).iterate();
        graph.addVertex("T").property("uid", "x:2");
        graph.traversal().V().has("uid", "x:2").property("k", 5).iterate();
        graph.addVertex("T").property("uid", "x:3");
        return graph;
    }

    private static String translateToString(String query, Map<String, Object> rawParameters) {
        Map<String, Object> parameters = ParameterNormalizer.normalize(rawParameters);
        ProcedureContext procedureContext = ProcedureContext.global();
        CypherAst ast = CypherAst.parse(query, parameters, procedureContext.getSignatures());
        parameters = CypherTemporalFunctions.fold(ast, parameters);
        CypherSimpleCaseRewrites.rewrite(ast);

        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build(TRANSLATOR_DEFINITION);
        Seq<GremlinStep> ir = ast.translate(strTranslator.flavor(),
                                            strTranslator.features(),
                                            procedureContext);
        return TranslationWriter.write(ir, strTranslator,
                                       CypherTemporalFunctions.explainParameters(parameters));
    }

    private static List<Map<String, Object>> execute(TinkerGraph graph, String query) {
        return execute(graph, query, Collections.emptyMap());
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> execute(TinkerGraph graph, String query,
                                                     Map<String, Object> rawParameters) {
        Map<String, Object> parameters = ParameterNormalizer.normalize(rawParameters);
        ProcedureContext procedureContext = ProcedureContext.global();
        CypherAst ast = CypherAst.parse(query, parameters, procedureContext.getSignatures());
        parameters = CypherTemporalFunctions.fold(ast, parameters);
        CypherSimpleCaseRewrites.rewrite(ast);

        GraphTraversalSource gts = graph.traversal();
        DefaultGraphTraversal<?, ?> g = new DefaultGraphTraversal<>(gts.clone());
        Translator<String, GroovyPredicate> strTranslator = Translator.builder()
                                                                      .gremlinGroovy()
                                                                      .build(TRANSLATOR_DEFINITION);
        Translator<GraphTraversal, P> traversalTranslator = Translator.builder()
                                                                      .custom(new TraversalGremlinSteps(g),
                                                                              new CypherGremlinPredicates(),
                                                                              new TraversalGremlinBindings())
                                                                      .build(TRANSLATOR_DEFINITION);
        Seq<GremlinStep> ir = ast.translate(strTranslator.flavor(),
                                            strTranslator.features(),
                                            procedureContext);
        GraphTraversal<?, ?> traversal = TranslationWriter.write(ir, traversalTranslator, parameters);
        ReturnNormalizer normalizer = ReturnNormalizer.create(ast.getReturnTypes());
        Iterator<?> normalized = normalizer.normalize(traversal);
        List<Map<String, Object>> rows = new ArrayList<>();
        while (normalized.hasNext()) {
            rows.add((Map<String, Object>) normalized.next());
        }
        return rows;
    }

    private static Map<String, Object> row(Object... keyValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put((String) keyValues[i], keyValues[i + 1]);
        }
        return map;
    }
}
