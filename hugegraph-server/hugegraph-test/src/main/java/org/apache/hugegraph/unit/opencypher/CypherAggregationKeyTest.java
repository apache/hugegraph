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
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.apache.hugegraph.opencypher.CypherAggregationKeys;
import org.apache.hugegraph.opencypher.CypherGremlinPredicates;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.structure.Graph;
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

public class CypherAggregationKeyTest extends BaseUnitTest {

    @Test
    public void testModuloGroupingKeyWithCollect() throws Exception {
        List<Map<?, ?>> rows = query(
                "MATCH (n:P) RETURN n.k % 3 AS grp, collect(n.k) AS vals");

        Assert.assertEquals(2, rows.size());
        Assert.assertEquals(1.0, rows.get(0).get("grp"));
        Assert.assertEquals(Arrays.asList(1L, 4L), rows.get(0).get("vals"));
        Assert.assertEquals(2.0, rows.get(1).get("grp"));
        Assert.assertEquals(Arrays.asList(2L), rows.get(1).get("vals"));
        Assert.assertEquals(new java.util.HashSet<>(Arrays.asList("grp", "vals")),
                            rows.get(0).keySet());
    }

    @Test
    public void testComputedGroupingKeyOrderBy() throws Exception {
        List<Map<?, ?>> byAlias = queryInOrder(
                "MATCH (n:P) RETURN n.k % 3 AS grp, count(*) AS c ORDER BY grp");
        Assert.assertEquals(Arrays.asList(1.0, 2.0), values(byAlias, "grp"));
        Assert.assertEquals(Arrays.asList(2L, 1L), values(byAlias, "c"));

        List<Map<?, ?>> byExpression = queryInOrder(
                "MATCH (n:P) RETURN n.k % 3 AS grp, count(*) AS c " +
                "ORDER BY n.k % 3 DESC");
        Assert.assertEquals(Arrays.asList(2.0, 1.0), values(byExpression, "grp"));
        Assert.assertEquals(Arrays.asList(1L, 2L), values(byExpression, "c"));

        List<Map<?, ?>> descending = queryInOrder(
                "MATCH (n:P) RETURN n.k % 3 AS grp, count(*) AS c " +
                "ORDER BY grp DESC");
        Assert.assertEquals(Arrays.asList(2.0, 1.0), values(descending, "grp"));
        Assert.assertEquals(Arrays.asList(1L, 2L), values(descending, "c"));
    }

    @Test
    public void testCaseGroupingKeyWithCollect() throws Exception {
        List<Map<?, ?>> rows = query(
                "MATCH (n:P) RETURN CASE WHEN n.k > 2 THEN 'big' " +
                "ELSE 'small' END AS grp, collect(n.k) AS vals");

        Assert.assertEquals(2, rows.size());
        Assert.assertEquals("big", rows.get(0).get("grp"));
        Assert.assertEquals(Arrays.asList(4L), rows.get(0).get("vals"));
        Assert.assertEquals("small", rows.get(1).get("grp"));
        Assert.assertEquals(Arrays.asList(1L, 2L), rows.get(1).get("vals"));
    }

    @Test
    public void testDistinctAndUnionGroupingKey() throws Exception {
        List<Map<?, ?>> distinct = query(
                "MATCH (n:P) RETURN DISTINCT n.k % 3 AS grp, " +
                "collect(n.k) AS vals");
        Assert.assertEquals(2, distinct.size());
        Assert.assertEquals(Arrays.asList(1L, 4L), distinct.get(0).get("vals"));

        List<Map<?, ?>> union = query(
                "MATCH (n:P) RETURN n.k % 3 AS grp, collect(n.k) AS vals " +
                "UNION MATCH (n:P) RETURN n.k % 3 AS grp, collect(n.k) AS vals");
        Assert.assertEquals(2, union.size());
        Assert.assertEquals(Arrays.asList(1L, 4L), union.get(0).get("vals"));
    }

    @Test
    public void testComputedGroupingKeyInWith() throws Exception {
        List<Map<?, ?>> rows = query(
                "MATCH (n:P) WITH n.k % 3 AS grp, collect(n.k) AS vals " +
                "WHERE grp > 1 RETURN grp, vals");

        Assert.assertEquals(1, rows.size());
        Assert.assertEquals(2.0, rows.get(0).get("grp"));
        Assert.assertEquals(Arrays.asList(2L), rows.get(0).get("vals"));
    }

    @Test
    public void testMultipleComputedGroupingKeys() throws Exception {
        List<Map<?, ?>> rows = query(
                "MATCH (n:P) RETURN n.k % 3 AS grp, n.k - 1 AS diff, " +
                "collect(n.k) AS vals");

        Assert.assertEquals(3, rows.size());
        Assert.assertEquals(1.0, rows.get(0).get("grp"));
        Assert.assertEquals(0.0, rows.get(0).get("diff"));
        Assert.assertEquals(Arrays.asList(1L), rows.get(0).get("vals"));
    }

    @Test
    public void testPredicateGroupingKeyKeepsFalseGroup() throws Exception {
        // A bare predicate key in the inserted WITH would act as a filter
        // and drop the false rows instead of aggregating them.
        List<Map<?, ?>> rows = query(
                "MATCH (n:P) RETURN n.k > 1 AS grp, count(*) AS c");

        Assert.assertEquals(2, rows.size());
        Assert.assertEquals(false, rows.get(0).get("grp"));
        Assert.assertEquals(1L, rows.get(0).get("c"));
        Assert.assertEquals(true, rows.get(1).get("grp"));
        Assert.assertEquals(2L, rows.get(1).get("c"));

        List<Map<?, ?>> inRows = query(
                "MATCH (n:P) RETURN n.k IN [2, 4] AS grp, count(*) AS c");
        Assert.assertEquals(2, inRows.size());
        Assert.assertEquals(false, inRows.get(0).get("grp"));
        Assert.assertEquals(1L, inRows.get(0).get("c"));
        Assert.assertEquals(true, inRows.get(1).get("grp"));
        Assert.assertEquals(2L, inRows.get(1).get("c"));

        List<Map<?, ?>> labelRows = query(
                "MATCH (n:P) RETURN n:Q AS grp, count(*) AS c");
        Assert.assertEquals(1, labelRows.size());
        Assert.assertEquals(false, labelRows.get(0).get("grp"));
        Assert.assertEquals(3L, labelRows.get(0).get("c"));

        List<Map<?, ?>> nullRows = query(
                "MATCH (n:P) RETURN n.missing > 1 AS grp, count(*) AS c");
        Assert.assertEquals(1, nullRows.size());
        Assert.assertEquals(null, nullRows.get(0).get("grp"));
        Assert.assertEquals(3L, nullRows.get(0).get("c"));
    }

    @Test
    public void testPropertyGroupingKeyUnchanged() throws Exception {
        List<Map<?, ?>> rows = query(
                "MATCH (n:P) RETURN n.k AS grp, collect(n.k) AS vals");

        Assert.assertEquals(3, rows.size());
        Assert.assertEquals(1L, rows.get(0).get("grp"));
        Assert.assertEquals(Arrays.asList(1L), rows.get(0).get("vals"));
    }

    private static List<Object> values(List<Map<?, ?>> rows, String key) {
        List<Object> values = new ArrayList<>();
        for (Map<?, ?> row : rows) {
            values.add(row.get(key));
        }
        return values;
    }

    private static List<Map<?, ?>> query(String cypher) throws Exception {
        return query(cypher, true);
    }

    private static List<Map<?, ?>> queryInOrder(String cypher) throws Exception {
        return query(cypher, false);
    }

    private static List<Map<?, ?>> query(String cypher, boolean sortRows)
            throws Exception {
        Graph graph = TinkerGraph.open();
        try {
            graph.addVertex("P").property("k", 1);
            graph.addVertex("P").property("k", 4);
            graph.addVertex("P").property("k", 2);

            Map<String, Object> parameters =
                    ParameterNormalizer.normalize(Collections.emptyMap());
            CypherAst ast = CypherAst.parse(cypher, parameters,
                                            ProcedureContext.global().getSignatures());
            CypherAggregationKeys.hoist(ast);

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
            if (sortRows) {
                rows.sort(Comparator.comparing((Map<?, ?> row) -> String.valueOf(row.get("grp")))
                                .thenComparing(row -> String.valueOf(row.get("diff"))));
            }
            return rows;
        } finally {
            graph.close();
        }
    }
}
