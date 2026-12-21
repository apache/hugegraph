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
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.opencypher.CypherPredicateRewrites;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.structure.Graph;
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
import org.opencypher.gremlin.traversal.ParameterNormalizer;
import org.opencypher.gremlin.traversal.ProcedureContext;
import org.opencypher.gremlin.traversal.ReturnNormalizer;

import scala.collection.Seq;

public class CypherPredicateRewriteTest extends BaseUnitTest {

    @Test
    public void testXorIdentityKeepsOnlyTrueRows() throws Exception {
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE a.k > 3 RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE (a.k > 3) XOR false " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE ((a.k > 3) XOR true) XOR true " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:3"),
                            uids("MATCH (a:T) WHERE (a.k > 3) XOR true " +
                                 "RETURN a.uid AS uid"));
    }

    @Test
    public void testDoubleNegationKeepsOnlyTrueRows() throws Exception {
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE NOT (NOT (a.k > 3)) " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE NOT (NOT (a.flag)) " +
                                 "RETURN a.uid AS uid"));
    }

    @Test
    public void testNotXorKeepsOnlyFalseRows() throws Exception {
        Assert.assertEquals(Collections.singletonList("x:3"),
                            uids("MATCH (a:T) WHERE NOT ((a.k > 3) XOR false) " +
                                 "RETURN a.uid AS uid"));
    }

    @Test
    public void testXorUnderAndOr() throws Exception {
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE ((a.k > 3) XOR false) AND a.k < 10 " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE (a.k > 3) XOR false OR a.k > 100 " +
                                 "RETURN a.uid AS uid"));
    }

    @Test
    public void testBareBooleanPropertyKeepsOnlyTrueRows() throws Exception {
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE a.flag RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:3"),
                            uids("MATCH (a:T) WHERE NOT (a.flag) " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Arrays.asList("x:1", "x:2", "x:3"),
                            uids("MATCH (a:T) WITH a, true AS b WHERE b " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.emptyList(),
                            uids("MATCH (a:T) WITH a, true AS b WHERE NOT (b) " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE CASE WHEN a.k > 3 THEN true " +
                                 "WHEN a.k <= 3 THEN false END " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:3"),
                            uids("MATCH (a:T) WHERE NOT (CASE WHEN a.k > 3 " +
                                 "THEN true WHEN a.k <= 3 THEN false END) " +
                                 "RETURN a.uid AS uid"));
    }

    @Test
    public void testBareBooleanPropertyDoesNotBecomeIndexLookup() throws Exception {
        // a.flag = true folds to has('flag', eq(true)), which throws
        // NoIndexException on HugeGraph when flag has no secondary index.
        // The XOR form stays an in-memory where() filter.
        String bare = gremlin("MATCH (a:T) WHERE a.flag RETURN a.uid AS uid");
        Assert.assertFalse(bare, bare.contains("has('flag'"));
        Assert.assertTrue(bare, bare.contains(".where("));
        String negated = gremlin("MATCH (a:T) WHERE NOT (a.flag) " +
                                 "RETURN a.uid AS uid");
        Assert.assertFalse(negated, negated.contains("has('flag'"));
        Assert.assertTrue(negated, negated.contains(".where("));
        // Double negation and AND/OR operands reach the same rewrite
        // through different branches.
        String[] shapes = {
            "MATCH (a:T) WHERE NOT (NOT (a.flag)) RETURN a.uid AS uid",
            "MATCH (a:T) WHERE a.flag AND a.k < 10 RETURN a.uid AS uid",
            "MATCH (a:T) WHERE a.flag OR a.k > 100 RETURN a.uid AS uid",
            "MATCH (a:T) WHERE NOT (a.flag) AND a.k < 10 RETURN a.uid AS uid"
        };
        for (String shape : shapes) {
            String translated = gremlin(shape);
            Assert.assertFalse(translated, translated.contains("has('flag'"));
        }
    }

    @Test
    public void testNotComparisonRejectsNullRows() throws Exception {
        Assert.assertEquals(Collections.singletonList("x:3"),
                            uids("MATCH (a:T) WHERE NOT (a.k > 3) " +
                                 "RETURN a.uid AS uid"));
        Assert.assertEquals(Collections.singletonList("x:2"),
                            uids("MATCH (a:T) WHERE NOT (a.k <= 3) " +
                                 "RETURN a.uid AS uid"));
    }

    @Test
    public void testNotOverJunctionKeepsNullRowsDropped() throws Exception {
        // The outer NOT stays Gremlin not(), so its operands must not be
        // rewritten: flag = false would turn the null for x:1 into no match
        // and not() would then keep the row.
        Assert.assertEquals(Arrays.asList("x:2", "x:3"),
                            uids("MATCH (a:T) WHERE NOT (a.uid = 'x:1' AND NOT a.flag) " +
                                 "RETURN a.uid AS uid"));
        // Same fallback under a rewritten OR: the XOR side is rewritten,
        // the NOT subtree is not.
        Assert.assertEquals(Arrays.asList("x:2", "x:3"),
                            uids("MATCH (a:T) WHERE (a.k > 3) XOR false OR " +
                                 "NOT (a.uid = 'x:1' AND NOT a.flag) " +
                                 "RETURN a.uid AS uid"));
    }

    @Test
    public void testXorInReturnValueUnchanged() throws Exception {
        List<Map<?, ?>> rows = query(
                "MATCH (a:T) RETURN a.uid AS uid, (a.k > 3) XOR false AS flag");
        Assert.assertEquals(3, rows.size());
        Assert.assertEquals(null, flag(rows, "x:1"));
        Assert.assertEquals(true, flag(rows, "x:2"));
        Assert.assertEquals(false, flag(rows, "x:3"));
    }

    private static String gremlin(String cypher) throws Exception {
        Map<String, Object> parameters =
                ParameterNormalizer.normalize(Collections.emptyMap());
        CypherAst ast = CypherAst.parse(cypher, parameters,
                                        ProcedureContext.global().getSignatures());
        CypherPredicateRewrites.rewrite(ast);
        Translator<String, GroovyPredicate> translator = Translator.builder()
                .gremlinGroovy()
                .build("gremlin+cfog_server_extensions+inline_parameters");
        Seq<GremlinStep> ir = ast.translate(translator.flavor(),
                                            translator.features(),
                                            ProcedureContext.global());
        return TranslationWriter.write(ir, translator, parameters);
    }

    private static Object flag(List<Map<?, ?>> rows, String uid) {
        for (Map<?, ?> row : rows) {
            if (uid.equals(row.get("uid"))) {
                return row.get("flag");
            }
        }
        Assert.fail("Missing row " + uid);
        return null;
    }

    private static List<Object> uids(String cypher) throws Exception {
        List<Object> uids = new ArrayList<>();
        for (Map<?, ?> row : query(cypher)) {
            uids.add(row.get("uid"));
        }
        Collections.sort(uids, (left, right) ->
                String.valueOf(left).compareTo(String.valueOf(right)));
        return uids;
    }

    private static List<Map<?, ?>> query(String cypher) throws Exception {
        Graph graph = TinkerGraph.open();
        try {
            graph.addVertex("T").property("uid", "x:1");
            Vertex second = graph.addVertex("T");
            second.property("uid", "x:2");
            second.property("k", 5);
            second.property("flag", true);
            Vertex third = graph.addVertex("T");
            third.property("uid", "x:3");
            third.property("k", 1);
            third.property("flag", false);

            Map<String, Object> parameters =
                    ParameterNormalizer.normalize(Collections.emptyMap());
            CypherAst ast = CypherAst.parse(cypher, parameters,
                                            ProcedureContext.global().getSignatures());
            CypherPredicateRewrites.rewrite(ast);

            String definition = "gremlin+cfog_server_extensions+inline_parameters";
            Translator<String, GroovyPredicate> stringTranslator = Translator.builder()
                    .gremlinGroovy().build(definition);
            Seq<GremlinStep> ir = ast.translate(stringTranslator.flavor(),
                                                stringTranslator.features(),
                                                ProcedureContext.global());
            DefaultGraphTraversal traversalSource =
                    new DefaultGraphTraversal(graph.traversal().clone());
            Translator<GraphTraversal, P> traversalTranslator = Translator.builder()
                    .custom(new TraversalGremlinSteps(traversalSource),
                            new CypherGremlinPredicates(),
                            new TraversalGremlinBindings())
                    .build(definition);
            GraphTraversal<?, ?> traversal =
                    TranslationWriter.write(ir, traversalTranslator, parameters);
            Iterator<?> normalized =
                    ReturnNormalizer.create(ast.getReturnTypes()).normalize(traversal);
            List<Map<?, ?>> rows = new ArrayList<>();
            while (normalized.hasNext()) {
                rows.add((Map<?, ?>) normalized.next());
            }
            return rows;
        } finally {
            graph.close();
        }
    }
}
