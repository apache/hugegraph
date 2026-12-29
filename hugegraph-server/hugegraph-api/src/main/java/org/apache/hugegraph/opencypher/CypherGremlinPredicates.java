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

import org.apache.tinkerpop.gremlin.process.traversal.Compare;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.PBiPredicate;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinPredicates;
import org.opencypher.gremlin.traversal.CustomPredicate;

/**
 * Adapt the extension factories compiled against the pre-3.8 P constructor.
 * The original predicates retain Cypher type checks and whole-string regex matching.
 * Also normalizes IEEE 754 signed zero (-0.0 vs 0.0) in relational comparisons
 * to match Cypher numeric equality and ordering semantics.
 */
public final class CypherGremlinPredicates extends TraversalGremlinPredicates {

    @Override
    public P<Object> isEq(Object value) {
        return compare(Compare.eq, value);
    }

    @Override
    public P<Object> neq(Object value) {
        return compare(Compare.neq, value);
    }

    @Override
    public P<Object> gt(Object value) {
        return compare(Compare.gt, value);
    }

    @Override
    public P<Object> gte(Object value) {
        return compare(Compare.gte, value);
    }

    @Override
    public P<Object> lt(Object value) {
        return compare(Compare.lt, value);
    }

    @Override
    public P<Object> lte(Object value) {
        return compare(Compare.lte, value);
    }

    @Override
    public P<Object> regexMatch(Object value) {
        return cypherRegex(value);
    }

    @Override
    public P<Object> isNode() {
        return cypherIsNode();
    }

    @Override
    public P<Object> isRelationship() {
        return cypherIsRelationship();
    }

    @Override
    public P<Object> isString() {
        return cypherIsString();
    }

    public static P<Object> cypherRegex(Object value) {
        return predicate(CustomPredicate.cypherRegex, value);
    }

    public static P<Object> cypherIsNode() {
        return predicate(CustomPredicate.cypherIsNode, null);
    }

    public static P<Object> cypherIsRelationship() {
        return predicate(CustomPredicate.cypherIsRelationship, null);
    }

    public static P<Object> cypherIsString() {
        return predicate(CustomPredicate.cypherIsString, null);
    }

    private static P<Object> compare(Compare delegate, Object value) {
        PBiPredicate<Object, Object> adapter = (first, second) ->
                delegate.test(normalizeSignedZero(first), normalizeSignedZero(second));
        return new P<>(adapter, value);
    }

    private static Object normalizeSignedZero(Object value) {
        if (value instanceof Double d && d == 0.0d) {
            return 0.0d;
        }
        if (value instanceof Float f && f == 0.0f) {
            return 0.0f;
        }
        return value;
    }

    private static P<Object> predicate(CustomPredicate predicate, Object value) {
        PBiPredicate<Object, Object> adapter = predicate::test;
        return new P<>(adapter, value);
    }
}
