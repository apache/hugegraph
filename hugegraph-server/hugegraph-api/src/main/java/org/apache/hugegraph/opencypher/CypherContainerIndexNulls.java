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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.opencypher.gremlin.translation.ir.model.As;
import org.opencypher.gremlin.translation.ir.model.Eq;
import org.opencypher.gremlin.translation.ir.model.GremlinPredicate;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.ir.model.Gt;
import org.opencypher.gremlin.translation.ir.model.Gte;
import org.opencypher.gremlin.translation.ir.model.Is;
import org.opencypher.gremlin.translation.ir.model.Lt;
import org.opencypher.gremlin.translation.ir.model.Lte;
import org.opencypher.gremlin.translation.ir.model.MapF;
import org.opencypher.gremlin.translation.ir.model.Neq;
import org.opencypher.gremlin.translation.ir.model.WhereP;
import org.opencypher.gremlin.translation.ir.model.WhereT;

import scala.collection.JavaConverters;
import scala.collection.Seq;

/**
 * Preserves Cypher three-valued null semantics when {@code opencypher-gremlin}
 * lowers a property lookup on a map-extracted node (for example after
 * {@code collect({a: a, b: b})} and {@code UNWIND}) to
 * {@code map(cypherContainerIndex())}.
 * <p>
 * Unlike {@code values('prop')}, which emits empty on a missing property,
 * {@code cypherContainerIndex()} emits the reserved string
 * {@value #RESERVED_NULL_VALUE}. Subsequent {@code is(...)} / {@code where(...)}
 * predicates treat that sentinel as a plain string unless filtered out first.
 */
public final class CypherContainerIndexNulls {

    // Must match CypherOpProcessor.RESERVED_NULL_VALUE and opencypher-gremlin Tokens.NULL.
    private static final String RESERVED_NULL_VALUE = "  cypher.null";
    private static final String CONTAINER_INDEX_FUNCTION = "cypherContainerIndex";

    private CypherContainerIndexNulls() {
    }

    public static Seq<GremlinStep> guardComparisons(Seq<GremlinStep> steps) {
        return rewrite(steps, false);
    }

    private static Seq<GremlinStep> rewrite(Seq<GremlinStep> steps, boolean insideWhere) {
        List<GremlinStep> original = JavaConverters.seqAsJavaList(steps);
        List<GremlinStep> mapped = new ArrayList<>(original.size());
        Set<String> whereLabels = new HashSet<>();

        for (GremlinStep step : original) {
            boolean childInsideWhere = insideWhere || step instanceof WhereT;
            GremlinStep rewritten = step.mapTraversals(sub -> rewrite(sub, childInsideWhere));
            mapped.add(rewritten);
            if (rewritten instanceof WhereP whereP && !isNullCheck(whereP.predicate())) {
                String label = extractLabel(whereP.predicate());
                if (label != null) {
                    whereLabels.add(label);
                }
            }
        }

        List<GremlinStep> result = new ArrayList<>(mapped.size());
        for (int i = 0; i < mapped.size(); i++) {
            GremlinStep current = mapped.get(i);
            result.add(current);
            if (i + 1 >= mapped.size() || !isContainerIndex(current)) {
                continue;
            }
            GremlinStep next = mapped.get(i + 1);
            if (needsNullGuard(next, insideWhere, whereLabels)) {
                result.add(new Is(new Neq(RESERVED_NULL_VALUE)));
            }
        }
        return JavaConverters.asScalaBuffer(result).toList();
    }

    private static boolean isContainerIndex(GremlinStep step) {
        return step instanceof MapF mapF &&
               mapF.function() != null &&
               CONTAINER_INDEX_FUNCTION.equals(mapF.function().getName());
    }

    private static boolean needsNullGuard(GremlinStep next, boolean insideWhere,
                                          Set<String> whereLabels) {
        if (next instanceof Is isStep) {
            return !isNullCheck(isStep.predicate());
        }
        if (next instanceof WhereP whereP) {
            return !isNullCheck(whereP.predicate());
        }
        if (insideWhere && next instanceof As asStep) {
            return whereLabels.contains(asStep.stepLabel());
        }
        return false;
    }

    private static boolean isNullCheck(GremlinPredicate predicate) {
        if (predicate instanceof Eq eq) {
            return RESERVED_NULL_VALUE.equals(eq.value());
        }
        if (predicate instanceof Neq neq) {
            return RESERVED_NULL_VALUE.equals(neq.value());
        }
        return false;
    }

    private static String extractLabel(GremlinPredicate predicate) {
        Object value = null;
        if (predicate instanceof Eq eq) {
            value = eq.value();
        } else if (predicate instanceof Neq neq) {
            value = neq.value();
        } else if (predicate instanceof Lt lt) {
            value = lt.value();
        } else if (predicate instanceof Lte lte) {
            value = lte.value();
        } else if (predicate instanceof Gt gt) {
            value = gt.value();
        } else if (predicate instanceof Gte gte) {
            value = gte.value();
        }
        return value instanceof String label ? label : null;
    }
}
