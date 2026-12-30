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
import java.util.List;

import org.opencypher.gremlin.translation.ir.model.And;
import org.opencypher.gremlin.translation.ir.model.BothE;
import org.opencypher.gremlin.translation.ir.model.Contains;
import org.opencypher.gremlin.translation.ir.model.EndsWith;
import org.opencypher.gremlin.translation.ir.model.Eq;
import org.opencypher.gremlin.translation.ir.model.GremlinPredicate;
import org.opencypher.gremlin.translation.ir.model.GremlinStep;
import org.opencypher.gremlin.translation.ir.model.Gt;
import org.opencypher.gremlin.translation.ir.model.Gte;
import org.opencypher.gremlin.translation.ir.model.Has;
import org.opencypher.gremlin.translation.ir.model.HasKey;
import org.opencypher.gremlin.translation.ir.model.HasLabel;
import org.opencypher.gremlin.translation.ir.model.HasNot;
import org.opencypher.gremlin.translation.ir.model.HasP;
import org.opencypher.gremlin.translation.ir.model.InE;
import org.opencypher.gremlin.translation.ir.model.Is;
import org.opencypher.gremlin.translation.ir.model.Lt;
import org.opencypher.gremlin.translation.ir.model.Lte;
import org.opencypher.gremlin.translation.ir.model.Neq;
import org.opencypher.gremlin.translation.ir.model.Not;
import org.opencypher.gremlin.translation.ir.model.Or;
import org.opencypher.gremlin.translation.ir.model.OutE;
import org.opencypher.gremlin.translation.ir.model.SelectK;
import org.opencypher.gremlin.translation.ir.model.StartsWith;
import org.opencypher.gremlin.translation.ir.model.WhereP;
import org.opencypher.gremlin.translation.ir.model.WhereT;
import org.opencypher.gremlin.translation.ir.model.Within;

import scala.collection.JavaConverters;
import scala.collection.Seq;

/**
 * Preserves Cypher three-valued null semantics for {@code WHERE NOT (... AND ...)}
 * expressions translated by {@code opencypher-gremlin:1.0.4}.
 * <p>
 * The Cypher 9.0 frontend simplifies {@code true AND expr} into a singleton
 * {@code Ands(Set(expr))}, which prevents {@code opencypher-gremlin} from pushing
 * {@code NOT} down into the comparison. It instead emits
 * {@code where(__.not(__.and(...)))}, which treats {@code null} (no match) as
 * {@code false} and negates it to {@code true}. Applying De Morgan's law with an
 * explicit {@code is(neq("  cypher.null"))} guard restores three-valued behavior
 * inside {@code where(...)}.
 */
public final class CypherNotAndNulls {

    // Must match CypherOpProcessor.RESERVED_NULL_VALUE and opencypher-gremlin Tokens.NULL.
    private static final String RESERVED_NULL_VALUE = "  cypher.null";

    private CypherNotAndNulls() {
    }

    public static Seq<GremlinStep> rewrite(Seq<GremlinStep> steps) {
        return rewrite(steps, false);
    }

    private static Seq<GremlinStep> rewrite(Seq<GremlinStep> steps, boolean insideWhere) {
        List<GremlinStep> original = JavaConverters.seqAsJavaList(steps);
        List<GremlinStep> result = new ArrayList<>(original.size());

        for (GremlinStep step : original) {
            boolean childInsideWhere = insideWhere || step instanceof WhereT;
            GremlinStep mapped = step.mapTraversals(sub -> rewrite(sub, childInsideWhere));
            if (insideWhere && mapped instanceof Not notStep) {
                List<GremlinStep> rewritten = rewriteNotAnd(notStep);
                if (rewritten != null) {
                    result.addAll(rewritten);
                    continue;
                }
            }
            result.add(mapped);
        }
        return JavaConverters.asScalaBuffer(result).toList();
    }

    private static List<GremlinStep> rewriteNotAnd(Not notStep) {
        List<GremlinStep> inner = JavaConverters.seqAsJavaList(notStep.notTraversal());
        if (inner.size() != 1 || !(inner.get(0) instanceof And andStep)) {
            return null;
        }
        return negateAnd(andStep);
    }

    private static List<GremlinStep> negateAnd(And andStep) {
        List<Seq<GremlinStep>> branches = JavaConverters.seqAsJavaList(andStep.andTraversals());
        if (branches.isEmpty()) {
            return null;
        }
        boolean rewrittenAny = false;
        List<Seq<GremlinStep>> negated = new ArrayList<>(branches.size());
        for (Seq<GremlinStep> branch : branches) {
            List<GremlinStep> negatedBranch = negateBranch(branch);
            if (negatedBranch == null) {
                negatedBranch = Collections.singletonList(new Not(branch));
            } else {
                rewrittenAny = true;
            }
            negated.add(JavaConverters.asScalaBuffer(negatedBranch).toList());
        }
        if (!rewrittenAny) {
            return null;
        }
        if (negated.size() == 1) {
            return JavaConverters.seqAsJavaList(negated.get(0));
        }
        List<GremlinStep> orResult = new ArrayList<>(1);
        orResult.add(new Or(JavaConverters.asScalaBuffer(negated).toList()));
        return orResult;
    }

    private static List<GremlinStep> negateOr(Or orStep) {
        List<Seq<GremlinStep>> branches = JavaConverters.seqAsJavaList(orStep.orTraversals());
        if (branches.isEmpty()) {
            return null;
        }
        boolean rewrittenAny = false;
        List<Seq<GremlinStep>> negated = new ArrayList<>(branches.size());
        for (Seq<GremlinStep> branch : branches) {
            List<GremlinStep> negatedBranch = negateBranch(branch);
            if (negatedBranch == null) {
                negatedBranch = Collections.singletonList(new Not(branch));
            } else {
                rewrittenAny = true;
            }
            negated.add(JavaConverters.asScalaBuffer(negatedBranch).toList());
        }
        if (!rewrittenAny) {
            return null;
        }
        if (negated.size() == 1) {
            return JavaConverters.seqAsJavaList(negated.get(0));
        }
        List<GremlinStep> andResult = new ArrayList<>(1);
        andResult.add(new And(JavaConverters.asScalaBuffer(negated).toList()));
        return andResult;
    }

    private static List<GremlinStep> negateBranch(Seq<GremlinStep> branch) {
        List<GremlinStep> steps = JavaConverters.seqAsJavaList(branch);
        if (steps.isEmpty()) {
            return null;
        }
        if (steps.size() == 1) {
            GremlinStep only = steps.get(0);
            if (only instanceof And nestedAnd) {
                return negateAnd(nestedAnd);
            }
            if (only instanceof Or nestedOr) {
                return negateOr(nestedOr);
            }
        }
        GremlinStep last = steps.get(steps.size() - 1);
        if (last instanceof Is isStep) {
            return negateIs(steps, isStep);
        }
        if (last instanceof WhereP whereP) {
            return negateWhereP(steps, whereP);
        }
        return null;
    }

    private static List<GremlinStep> negateIs(List<GremlinStep> steps, Is isStep) {
        List<GremlinStep> prefix = steps.subList(0, steps.size() - 1);
        if (containsExistenceOrFilterStep(prefix)) {
            return null;
        }
        GremlinPredicate predicate = isStep.predicate();
        GremlinPredicate inverted = invertPredicate(predicate);
        if (inverted != null) {
            List<GremlinStep> out = new ArrayList<>(steps.size() + 1);
            out.addAll(prefix);
            out.add(new Is(new Neq(RESERVED_NULL_VALUE)));
            out.add(new Is(inverted));
            return out;
        }
        if (isGuardedNegatablePredicate(predicate)) {
            List<GremlinStep> out = new ArrayList<>(steps.size() + 1);
            out.addAll(prefix);
            out.add(new Is(new Neq(RESERVED_NULL_VALUE)));
            Seq<GremlinStep> inner = JavaConverters.asScalaBuffer(
                    Collections.singletonList((GremlinStep) new Is(predicate))).toList();
            out.add(new Not(inner));
            return out;
        }
        return null;
    }

    private static List<GremlinStep> negateWhereP(List<GremlinStep> steps, WhereP whereP) {
        List<GremlinStep> prefix = steps.subList(0, steps.size() - 1);
        if (containsExistenceOrFilterStep(prefix)) {
            return null;
        }
        GremlinPredicate inverted = invertPredicate(whereP.predicate());
        if (inverted == null) {
            return null;
        }
        List<GremlinStep> out = new ArrayList<>(steps.size() + 2);
        out.addAll(prefix);
        out.add(new Is(new Neq(RESERVED_NULL_VALUE)));
        Object rhs = predicateValue(whereP.predicate());
        if (rhs instanceof String label) {
            List<GremlinStep> guard = new ArrayList<>(2);
            guard.add(new SelectK(JavaConverters.asScalaBuffer(
                    Collections.singletonList(label)).toList()));
            guard.add(new Is(new Neq(RESERVED_NULL_VALUE)));
            out.add(new WhereT(JavaConverters.asScalaBuffer(guard).toList()));
        }
        out.add(new WhereP(inverted));
        return out;
    }

    private static boolean containsExistenceOrFilterStep(List<GremlinStep> steps) {
        for (GremlinStep step : steps) {
            if (isExistenceOrFilterStep(step)) {
                return true;
            }
            boolean foundInChild = step.foldTraversals(
                    false,
                    (acc, sub) -> acc || containsExistenceOrFilterStep(
                            JavaConverters.seqAsJavaList(sub)));
            if (foundInChild) {
                return true;
            }
        }
        return false;
    }

    private static boolean isExistenceOrFilterStep(GremlinStep step) {
        return step instanceof OutE || step instanceof InE || step instanceof BothE ||
               step instanceof WhereT || step instanceof WhereP ||
               step instanceof Has || step instanceof HasLabel ||
               step instanceof HasNot || step instanceof HasP || step instanceof HasKey ||
               step instanceof And || step instanceof Or || step instanceof Not ||
               (step instanceof Is && !isNullGuard(step));
    }

    private static boolean isNullGuard(GremlinStep step) {
        return step instanceof Is isStep &&
               isStep.predicate() instanceof Neq neq &&
               RESERVED_NULL_VALUE.equals(neq.value());
    }

    private static boolean isGuardedNegatablePredicate(GremlinPredicate predicate) {
        return predicate instanceof Within || predicate instanceof StartsWith ||
               predicate instanceof EndsWith || predicate instanceof Contains;
    }

    private static Object predicateValue(GremlinPredicate predicate) {
        if (predicate instanceof Gt gt) {
            return gt.value();
        }
        if (predicate instanceof Gte gte) {
            return gte.value();
        }
        if (predicate instanceof Lt lt) {
            return lt.value();
        }
        if (predicate instanceof Lte lte) {
            return lte.value();
        }
        if (predicate instanceof Eq eq) {
            return eq.value();
        }
        if (predicate instanceof Neq neq) {
            return neq.value();
        }
        return null;
    }

    private static GremlinPredicate invertPredicate(GremlinPredicate predicate) {
        if (predicate instanceof Gt gt) {
            return new Lte(gt.value());
        }
        if (predicate instanceof Gte gte) {
            return new Lt(gte.value());
        }
        if (predicate instanceof Lt lt) {
            return new Gte(lt.value());
        }
        if (predicate instanceof Lte lte) {
            return new Gt(lte.value());
        }
        if (predicate instanceof Eq eq) {
            if (RESERVED_NULL_VALUE.equals(eq.value())) {
                return null;
            }
            return new Neq(eq.value());
        }
        if (predicate instanceof Neq neq) {
            if (RESERVED_NULL_VALUE.equals(neq.value())) {
                return null;
            }
            return new Eq(neq.value());
        }
        return null;
    }
}
