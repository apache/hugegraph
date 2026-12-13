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
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.opencypher.CypherTemporalFunctions;
import org.apache.hugegraph.opencypher.CypherWhereRewrites;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.Assert;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.gremlin.translation.translator.Translator;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinBindings;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinSteps;

public class CypherWhereExpressionTest {

    private static final String TRANSLATOR =
            "gremlin+cfog_server_extensions+inline_parameters";

    @Test
    public void testCaseWithConstantFalseBranchesChecksBooleanResult() {
        String gremlin = translate("MATCH (n:P) WHERE CASE WHEN n.x >= 0 THEN false " +
                                   "ELSE false END RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains(".is(eq(true))"));
    }

    @Test
    public void testPropertySelfComparisonIsLeftToTranslator() {
        String gremlin = translate("MATCH (n:P) WHERE n.k = n.k RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("eq('  GENERATED1')"));
        Assert.assertFalse(gremlin, gremlin.contains("has('k')"));
    }

    @Test
    public void testAliasSelfComparisonIsLeftToTranslator() {
        assertUnchangedByRewrite("MATCH (n:P) WITH n.k AS a WHERE a = a " +
                                 "RETURN count(*) AS n");
    }

    @Test
    public void testAliasInsideInListIsLeftToTranslator() {
        assertUnchangedByRewrite("MATCH (n:P) WITH n.k AS a WHERE a IN [a, 3] " +
                                 "RETURN count(*) AS n");
    }

    @Test
    public void testProjectingWithSkipsCaseRewrite() {
        assertUnchangedByRewrite("MATCH (n:P) WITH n.k AS k WHERE CASE WHEN k >= 0 " +
                                 "THEN true ELSE false END RETURN count(*) AS n");
    }

    @Test
    public void testProjectingWithSkipsInRewrite() {
        Assert.assertThrows(UnsupportedOperationException.class, () -> translate(
                "MATCH (n:P) WITH n AS m WHERE m.k IN [m.k, 1] RETURN count(*) AS n"));
    }

    @Test
    public void testAggregatingAliasIsNotInlinedIntoWhere() {
        assertUnchangedByRewrite("MATCH (n) WITH n, count(n) AS deg WHERE deg > 1 " +
                                 "RETURN n");
    }

    @Test
    public void testReboundVariableAliasIsNotInlinedIntoWhere() {
        assertUnchangedByRewrite("MATCH (n) WITH n AS m MATCH (n:P) WHERE n.k = m.k " +
                                 "RETURN count(*) AS n");
    }

    @Test
    public void testPropertyInsideInListIsTranslatable() {
        String gremlin = translate("MATCH (n:P) WHERE n.k IN [n.k, 3] RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains(".or("));
        Assert.assertTrue(gremlin, gremlin.contains("eq('  GENERATED1')"));
        Assert.assertTrue(gremlin, gremlin.contains("is(eq(3))"));
        Assert.assertFalse(gremlin, gremlin.contains("has('k')"));
    }

    @Test
    public void testMembershipWithMultipleRemainingLiterals() {
        String gremlin = translate("MATCH (n:P) WHERE n.k IN [n.k, 3, 4] " +
                                   "RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("is(eq(3))"));
        Assert.assertTrue(gremlin, gremlin.contains("is(eq(4))"));
    }

    @Test
    public void testMembershipWithOnlyTheSelfReferenceUsesSelfEquality() {
        String gremlin = translate("MATCH (n:P) WHERE n.k IN [n.k] RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("eq('  GENERATED1')"));
        Assert.assertFalse(gremlin, gremlin.contains("has('k')"));
        Assert.assertFalse(gremlin, gremlin.contains(".or("));
    }

    @Test
    public void testMembershipWithoutSelfReferenceIsUnchanged() {
        String gremlin = translate("MATCH (n:P) WHERE n.k IN [3, 4] RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("within(3, 4)"));
        Assert.assertFalse(gremlin, gremlin.contains(".or("));
    }

    @Test
    public void testListSelfComparisonIsNotRewritten() {
        // A list can contain null (or NaN), so l = l is null, not just non-null.
        assertUnchangedByRewrite("WITH [1, null] AS l WHERE l IN [l] " +
                                 "RETURN count(*) AS n");
        assertUnchangedByRewrite("MATCH (n:P) WITH collect(n.f) AS fs WHERE fs = fs " +
                                 "RETURN count(*) AS n");
    }

    @Test
    public void testReturnSelfComparisonIsNotRewritten() {
        String gremlin = translate("MATCH (n:P) RETURN n.k = n.k AS same");

        Assert.assertTrue(gremlin, gremlin.contains("eq('  GENERATED1')"));
        Assert.assertFalse(gremlin, gremlin.contains("is(neq('  cypher.null'))"));
    }

    @Test
    public void testSelfComparisonUnderNotIsNotRewritten() {
        assertUnchangedByRewrite("MATCH (n:P) WHERE NOT n.k = n.k RETURN count(*) AS n");
    }

    @Test
    public void testSelfMembershipUnderNotIsNotRewritten() {
        // The base translator rejects a property inside an IN list; a rewrite
        // under NOT would make it translatable, so the exception proves the
        // expression was left alone.
        Assert.assertThrows(UnsupportedOperationException.class, () -> translate(
                "MATCH (n:P) WHERE NOT (n.k IN [n.k, 3]) RETURN count(*) AS n"));
    }

    @Test
    public void testCaseComparedWithFalseIsNotWrapped() {
        assertUnchangedByRewrite("MATCH (n:P) WHERE CASE WHEN n.k > 1 THEN true ELSE false END " +
                                 "= false RETURN count(*) AS n");
    }

    @Test
    public void testNaNPropertySelfComparisonsAreExcluded() {
        // NaN = NaN is false and is not null, so the rewrite must leave the
        // property comparison to the translator instead of using IS NOT NULL.
        assertNaNSelfComparisonExcludesOneRow("MATCH (n:P) WHERE n.f = n.f " +
                                              "RETURN count(*) AS n");
        assertNaNSelfComparisonExcludesOneRow("MATCH (n:P) WHERE n.f IN [n.f, 2.0] " +
                                              "RETURN count(*) AS n");

    }

    private static void assertNaNSelfComparisonExcludesOneRow(String query) {
        Map<String, Object> parameters = Collections.emptyMap();
        CypherAst ast = CypherAst.parse(query, parameters);
        CypherTemporalFunctions.fold(ast, parameters);
        CypherWhereRewrites.rewrite(ast);

        GraphTraversalSource g = TinkerGraph.open().traversal();
        g.addV("P").property("f", 2.0).iterate();
        g.addV("P").property("f", Double.NaN).iterate();
        g.addV("P").iterate();
        Translator<GraphTraversal, P> translator = Translator.builder()
                .custom(new TraversalGremlinSteps(new DefaultGraphTraversal(g)),
                        new CypherGremlinPredicates(),
                        new TraversalGremlinBindings())
                .build(TRANSLATOR);
        GraphTraversal<?, ?> traversal = ast.buildTranslation(translator);
        List<Object> rows = new ArrayList<>();
        Iterator<?> iterator = traversal;
        while (iterator.hasNext()) {
            rows.add(iterator.next());
        }
        Assert.assertEquals(query, 1, rows.size());
        Assert.assertEquals(query, 1L,
                            ((Number) ((Map<?, ?>) rows.get(0)).get("n")).longValue());
    }

    @Test
    public void testCaseUnderNotIsWrapped() {
        String gremlin = translate("MATCH (n:P) WHERE NOT CASE WHEN n.k > 1 THEN true " +
                                   "ELSE false END RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains(".is(eq(true))"));
    }

    private static void assertUnchangedByRewrite(String query) {
        Assert.assertEquals(query, translateBase(query), translate(query));
    }

    private static String translateBase(String query) {
        Map<String, Object> parameters = Collections.emptyMap();
        CypherAst ast = CypherAst.parse(query, parameters);
        CypherTemporalFunctions.fold(ast, parameters);
        return ast.buildTranslation(Translator.builder().gremlinGroovy()
                                              .build(TRANSLATOR));
    }

    private static String translate(String query) {
        Map<String, Object> parameters = Collections.emptyMap();
        CypherAst ast = CypherAst.parse(query, parameters);
        CypherTemporalFunctions.fold(ast, parameters);
        CypherWhereRewrites.rewrite(ast);
        return ast.buildTranslation(Translator.builder().gremlinGroovy()
                                              .build(TRANSLATOR));
    }
}
