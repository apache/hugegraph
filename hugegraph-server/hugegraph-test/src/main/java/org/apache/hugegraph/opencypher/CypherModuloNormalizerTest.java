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

import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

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
    public void testNullModuloStaysNull() {
        Object row = normalize("MATCH (n:P) RETURN n.k % 2 AS v", row("v", null));
        Assert.assertEquals(Collections.singletonMap("v", null), row);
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
