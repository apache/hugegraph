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

package org.apache.hugegraph.opencypher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import org.apache.hugegraph.testutil.Assert;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;

import com.fasterxml.jackson.databind.ObjectMapper;

public class CypherModuloNormalizerTest {

    @Test
    public void testIntegerPropertyModuloRendersAsInteger() throws Exception {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
        Assert.assertEquals("[{\"v\":1}]",
                            new ObjectMapper().writeValueAsString(
                                    Collections.singletonList(row)));
    }

    @Test
    public void testDoublePropertyModuloStaysDouble() {
        // Only k is an integral property in this fixture; d is DOUBLE.
        Object row = normalize("MATCH (n:P) RETURN n.d % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testFractionalModuloStaysDouble() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2 AS v", row("v", 1.5D));
        Assert.assertEquals(Collections.singletonMap("v", 1.5D), row);
    }

    @Test
    public void testFloatLiteralModuloStaysDouble() {
        Object row = normalize("RETURN 4.0 % 2 AS v", row("v", 0.0D));
        Assert.assertEquals(Collections.singletonMap("v", 0.0D), row);
    }

    @Test
    public void testNonModuloColumnUnchanged() {
        Object row = normalize("MATCH (n:P) RETURN n.k AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testWithModuloProjectionCovered() {
        Object row = normalize("MATCH (n:P) WITH n.k % 2 AS v RETURN v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
    }

    @Test
    public void testReprojectedColumnUnchanged() {
        Object row = normalize("MATCH (n:P) WITH n.k % 2 AS v RETURN v + 0.5 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testOrderByLimitModuloCovered() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2 AS v ORDER BY v LIMIT 5",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
    }

    @Test
    public void testAliasedModuloCovered() {
        Object row = normalize("MATCH (n:P) WITH n.k % 2 AS v WITH v AS w RETURN w",
                               row("w", 1.0D));
        Assert.assertEquals(Collections.singletonMap("w", 1L), row);
    }

    @Test
    public void testUnaliasedModuloCovered() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2", row("n.k % 2", -1.0D));
        Assert.assertEquals(Collections.singletonMap("n.k % 2", -1L), row);
    }

    @Test
    public void testFloatDivisorModuloStaysDouble() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2.5 AS v", row("v", 0.0D));
        Assert.assertEquals(Collections.singletonMap("v", 0.0D), row);
    }

    @Test
    public void testUnionMixedBranchesUnchanged() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2 AS v UNION ALL " +
                               "MATCH (m:P) RETURN m.d AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
        row = normalize("MATCH (m:P) RETURN m.d AS v UNION ALL " +
                        "MATCH (n:P) RETURN n.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testUnionModuloBranchesCovered() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2 AS v UNION ALL " +
                               "MATCH (m:P) RETURN m.k % 3 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
    }

    @Test
    public void testDroppedNameReboundUnchanged() {
        Object row = normalize("MATCH (n:P) WITH n, n.k % 2 AS v WITH n, 1 AS x " +
                               "UNWIND n.list AS v RETURN v", row("v", 2.0D));
        Assert.assertEquals(Collections.singletonMap("v", 2.0D), row);
    }

    @Test
    public void testMapKeyCollisionStaysDouble() {
        // m is a map, so m.k is the map value 3.0, not the INT graph
        // property k; the schema type must not apply to it.
        Object row = normalize("WITH {k: 3.0} AS m RETURN m.k % 2 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testNodeAndMapKeyCollisionSideBySide() {
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("a", 1.0D);
        input.put("b", 1.0D);
        Object row = normalize("MATCH (n:P) WITH n, {k: 3.0} AS m " +
                               "RETURN n.k % 2 AS a, m.k % 2 AS b", input);
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("a", 1L);
        expected.put("b", 1.0D);
        Assert.assertEquals(expected, row);
    }

    @Test
    public void testRelationshipPropertyModuloCovered() {
        Object row = normalize("MATCH (a:P)-[r]->(b:P) RETURN r.k % 2 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
    }

    @Test
    public void testOptionalMatchPropertyModuloCovered() {
        Object row = normalize("OPTIONAL MATCH (n:P) RETURN n.k % 2 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
    }

    @Test
    public void testCreateAndMergePropertyModuloCovered() {
        Object row = normalize("CREATE (n:P) RETURN n.k % 2 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
        row = normalize("MERGE (n:P) RETURN n.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
    }

    @Test
    public void testAliasedNodePropertyModuloCovered() {
        Object row = normalize("MATCH (n:P) WITH n AS m RETURN m.k % 2 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
        row = normalize("MATCH (n:P) WITH * RETURN n.k % 2 AS v",
                        row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
    }

    @Test
    public void testDroppedNodeNameReboundToMapStaysDouble() {
        Object row = normalize("MATCH (n:P) WITH 1 AS x " +
                               "WITH {k: 3.0} AS n RETURN n.k % 2 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testNestedMapKeyStaysDouble() {
        Object row = normalize("WITH {a: {k: 3.0}} AS m " +
                               "RETURN m.a.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testParameterMapKeyStaysDouble() {
        Object row = normalize("RETURN $m.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testMapSubscriptStaysDouble() {
        Object row = normalize("WITH {k: 3.0} AS m RETURN m['k'] % 2 AS v",
                               row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testLoadCsvRowKeyStaysDouble() {
        Object row = normalize("LOAD CSV WITH HEADERS FROM 'file:///x.csv' AS m " +
                               "RETURN m.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testCallYieldKeyStaysDouble() {
        Object row = normalize("CALL custom.proc() YIELD m " +
                               "RETURN m.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testUnwoundNodeKeyStaysDouble() {
        // Provenance through UNWIND is not tracked, so this stays double
        // rather than risk converting a non-graph value.
        Object row = normalize("MATCH (n:P) UNWIND [n] AS m " +
                               "RETURN m.k % 2 AS v", row("v", 1.0D));
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
    }

    @Test
    public void testNullModuloStaysNull() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2 AS v", row("v", null));
        Assert.assertEquals(Collections.singletonMap("v", null), row);
    }

    @Test
    public void testNoModuloPerformsNoSchemaLookups() {
        List<String> lookups = new ArrayList<>();
        Object row = normalizeCounting("MATCH (n:P) RETURN n.k AS v",
                                       row("v", 1.0D), lookups).next();
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
        Assert.assertEquals(Collections.emptyList(), lookups);
        row = normalizeCounting("MATCH (n:P) WITH n.k AS x RETURN x",
                                row("x", 1.0D), lookups).next();
        Assert.assertEquals(Collections.singletonMap("x", 1.0D), row);
        Assert.assertEquals(Collections.emptyList(), lookups);
    }

    @Test
    public void testSchemaLookupDeferredUntilIteration() {
        List<String> lookups = new ArrayList<>();
        Iterator<?> normalized = normalizeCounting(
                "MATCH (n:P) RETURN n.k % 2 AS v", row("v", 1.0D), lookups);
        // No schema work before iteration, so the caller can run it
        // inside its timed execution.
        Assert.assertEquals(Collections.emptyList(), lookups);
        Assert.assertEquals(Collections.singletonMap("v", 1L),
                            normalized.next());
        Assert.assertEquals(Collections.singletonList("k"), lookups);
    }

    @Test
    public void testModuloOnlyLooksUpNeededKeysOnce() {
        List<String> lookups = new ArrayList<>();
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("a", 1.0D);
        input.put("b", 1.0D);
        input.put("c", 1.0D);
        Object row = normalizeCounting(
                "MATCH (n:P) RETURN n.k % 2 AS a, n.j AS b, n.k AS c",
                input, lookups).next();
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("a", 1L);
        expected.put("b", 1.0D);
        expected.put("c", 1.0D);
        Assert.assertEquals(expected, row);
        Assert.assertEquals(Collections.singletonList("k"), lookups);

        lookups.clear();
        row = normalizeCounting(
                "MATCH (n:P) WITH n.k AS x, n.j AS y RETURN x % 2 AS v",
                row("v", 1.0D), lookups).next();
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
        Assert.assertEquals(Collections.singletonList("k"), lookups);

        lookups.clear();
        row = normalizeCounting(
                "MATCH (n:P) RETURN n.k % 2 AS v UNION ALL " +
                "MATCH (m:P) RETURN m.k % 3 AS v",
                row("v", 1.0D), lookups).next();
        Assert.assertEquals(Collections.singletonMap("v", 1L), row);
        Assert.assertEquals(Collections.singletonList("k"), lookups);
    }

    @Test
    public void testFloatModuloPerformsNoSchemaLookups() {
        List<String> lookups = new ArrayList<>();
        Object row = normalizeCounting("MATCH (n:P) RETURN n.k % 2.0 AS v",
                                       row("v", 1.0D), lookups).next();
        Assert.assertEquals(Collections.singletonMap("v", 1.0D), row);
        Assert.assertEquals(Collections.emptyList(), lookups);
    }

    @Test
    public void testDroppedModuloPerformsNoSchemaLookups() {
        List<String> lookups = new ArrayList<>();
        Object row = normalizeCounting(
                "MATCH (n:P) WITH n.k % 2 AS v RETURN 1 AS w",
                row("w", 1L), lookups).next();
        Assert.assertEquals(Collections.singletonMap("w", 1L), row);
        Assert.assertEquals(Collections.emptyList(), lookups);
    }

    private static Iterator<?> normalizeCounting(String cypher,
                                                 Map<String, Object> row,
                                                 List<String> lookups) {
        Predicate<String> counting = name -> {
            lookups.add(name);
            return "k".equals(name);
        };
        return CypherModuloNormalizer.normalize(
                CypherAst.parse(cypher),
                Collections.singletonList(row).iterator(), counting);
    }

    private static Object normalize(String cypher, Map<String, Object> row) {
        CypherAst ast = CypherAst.parse(cypher);
        Iterator<?> normalized = CypherModuloNormalizer.normalize(
                ast, Collections.singletonList(row).iterator(),
                "k"::equals);
        return normalized.next();
    }

    private static Map<String, Object> row(String key, Object value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(key, value);
        return row;
    }
}
