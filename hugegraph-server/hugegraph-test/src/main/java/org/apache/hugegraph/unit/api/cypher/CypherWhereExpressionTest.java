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

import java.util.Collections;
import java.util.Map;

import org.apache.hugegraph.opencypher.CypherTemporalFunctions;
import org.apache.hugegraph.opencypher.CypherWhereRewrites;
import org.junit.Assert;
import org.junit.Test;
import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.gremlin.translation.translator.Translator;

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
    public void testSelfComparisonBecomesNullCheck() {
        String gremlin = translate("MATCH (n:P) WITH n.k AS a WHERE a = a " +
                                   "RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("select('a').is(neq('  cypher.null'))"));
        Assert.assertFalse(gremlin, gremlin.contains("where(eq('a'))"));
    }

    @Test
    public void testAliasInsideInListBecomesNullCheck() {
        String gremlin = translate("MATCH (n:P) WITH n.k AS a WHERE a IN [a, 3] " +
                                   "RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains(".or("));
        Assert.assertTrue(gremlin, gremlin.contains("is(eq(3))"));
        Assert.assertFalse(gremlin, gremlin.contains("within('a', 3)"));
    }

    @Test
    public void testPropertyInsideInListIsTranslatable() {
        String gremlin = translate("MATCH (n:P) WHERE n.k IN [n.k, 3] RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains(".or("));
        Assert.assertTrue(gremlin, gremlin.contains("has('k')"));
        Assert.assertTrue(gremlin, gremlin.contains("is(eq(3))"));
    }

    @Test
    public void testMembershipWithMultipleRemainingLiterals() {
        String gremlin = translate("MATCH (n:P) WITH n.k AS a WHERE a IN [a, 3, 4] " +
                                   "RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("is(eq(3))"));
        Assert.assertTrue(gremlin, gremlin.contains("is(eq(4))"));
    }

    @Test
    public void testMembershipWithOnlyTheSelfReferenceKeepsNullCheck() {
        String gremlin = translate("MATCH (n:P) WITH n.k AS a WHERE a IN [a] " +
                                   "RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("is(neq('  cypher.null'))"));
        Assert.assertFalse(gremlin, gremlin.contains(".or("));
    }

    @Test
    public void testMembershipWithoutSelfReferenceIsUnchanged() {
        String gremlin = translate("MATCH (n:P) WHERE n.k IN [3, 4] RETURN count(*) AS n");

        Assert.assertTrue(gremlin, gremlin.contains("within(3, 4)"));
        Assert.assertFalse(gremlin, gremlin.contains(".or("));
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
