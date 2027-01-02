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
import org.apache.tinkerpop.gremlin.process.traversal.Contains;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.opencypher.gremlin.translation.GremlinSteps;
import org.opencypher.gremlin.translation.traversal.TraversalGremlinSteps;

/**
 * Normalizes IEEE 754 signed zero (-0.0 vs 0.0) in {@code is(P)} and {@code where(P)}
 * steps without replacing {@link Compare} predicates in {@code has(...)} filters,
 * so HugeGraph backend index pushdown remains intact.
 */
public final class CypherGremlinSteps extends TraversalGremlinSteps {

    public CypherGremlinSteps(GraphTraversal g) {
        super(g);
    }

    @Override
    public GremlinSteps<GraphTraversal, P> start() {
        return new CypherGremlinSteps(new DefaultGraphTraversal());
    }

    @Override
    public GremlinSteps<GraphTraversal, P> is(P predicate) {
        return super.is(normalizePredicate(predicate));
    }

    @Override
    public GremlinSteps<GraphTraversal, P> where(P predicate) {
        return super.where(normalizePredicate(predicate));
    }

    private static P normalizePredicate(P predicate) {
        if (predicate == null) {
            return null;
        }
        if (predicate.getBiPredicate() instanceof Compare compare) {
            return CypherGremlinPredicates.normalizedCompare(compare, predicate.getValue());
        }
        if (predicate.getBiPredicate() instanceof Contains contains) {
            return CypherGremlinPredicates.normalizedContains(contains, predicate.getValue());
        }
        return predicate;
    }
}
