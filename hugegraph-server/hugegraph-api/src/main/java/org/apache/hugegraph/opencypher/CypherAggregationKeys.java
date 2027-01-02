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

import static org.slf4j.LoggerFactory.getLogger;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.v9_0.ast.AliasedReturnItem;
import org.opencypher.v9_0.ast.Clause;
import org.opencypher.v9_0.ast.ProjectionClause;
import org.opencypher.v9_0.ast.Query;
import org.opencypher.v9_0.ast.QueryPart;
import org.opencypher.v9_0.ast.ReturnItem;
import org.opencypher.v9_0.ast.ReturnItems;
import org.opencypher.v9_0.ast.SingleQuery;
import org.opencypher.v9_0.ast.UnionAll;
import org.opencypher.v9_0.ast.UnionDistinct;
import org.opencypher.v9_0.ast.With;
import org.opencypher.v9_0.expressions.And;
import org.opencypher.v9_0.expressions.Ands;
import org.opencypher.v9_0.expressions.CaseExpression;
import org.opencypher.v9_0.expressions.Contains;
import org.opencypher.v9_0.expressions.EndsWith;
import org.opencypher.v9_0.expressions.Equals;
import org.opencypher.v9_0.expressions.Expression;
import org.opencypher.v9_0.expressions.False;
import org.opencypher.v9_0.expressions.GreaterThan;
import org.opencypher.v9_0.expressions.GreaterThanOrEqual;
import org.opencypher.v9_0.expressions.HasLabels;
import org.opencypher.v9_0.expressions.In;
import org.opencypher.v9_0.expressions.IsNotNull;
import org.opencypher.v9_0.expressions.IsNull;
import org.opencypher.v9_0.expressions.LessThan;
import org.opencypher.v9_0.expressions.LessThanOrEqual;
import org.opencypher.v9_0.expressions.Literal;
import org.opencypher.v9_0.expressions.LogicalVariable;
import org.opencypher.v9_0.expressions.Not;
import org.opencypher.v9_0.expressions.NotEquals;
import org.opencypher.v9_0.expressions.Null;
import org.opencypher.v9_0.expressions.Or;
import org.opencypher.v9_0.expressions.Ors;
import org.opencypher.v9_0.expressions.Parameter;
import org.opencypher.v9_0.expressions.Property;
import org.opencypher.v9_0.expressions.RegexMatch;
import org.opencypher.v9_0.expressions.StartsWith;
import org.opencypher.v9_0.expressions.True;
import org.opencypher.v9_0.expressions.Variable;
import org.opencypher.v9_0.expressions.Xor;
import org.opencypher.v9_0.util.symbols.BooleanType;
import org.opencypher.v9_0.util.symbols.CypherType;
import org.slf4j.Logger;

import scala.Option;
import scala.Tuple2;
import scala.collection.JavaConverters;
import scala.collection.Seq;

/**
 * Hoists computed grouping keys out of aggregating projections.
 * <p>
 * The cypher-for-gremlin translator evaluates a grouping expression inside
 * the {@code group().by(...)} key traversal and again inside the aggregation
 * projection. Expressions whose translation labels an intermediate value and
 * reads it back, such as {@code n.k % 3} (a {@code math} step over a labelled
 * operand), lose that label in those sub-traversals: the grouping value goes
 * missing and the traversal fails with "The provided traverser does not map
 * to a value". Evaluating the key in an inserted {@code WITH} clause first,
 * per input row, is exactly Cypher's grouping semantics and leaves a plain
 * variable as the grouping key, which the translator handles.
 */
public final class CypherAggregationKeys {

    private static final Logger logger = getLogger(CypherAggregationKeys.class);

    // Two leading spaces keep the prefix away from ordinary variable names;
    // generated names also skip the names used in the projection.
    private static final String SYNTHETIC_PREFIX = "  cypher.group.";

    private CypherAggregationKeys() {
    }

    /**
     * Rewrites the parsed statement in place when a projection mixes an
     * aggregate with a computed grouping key. The statement is only replaced
     * when the rewrite completed without errors, so a failure leaves the
     * query exactly as it was parsed.
     */
    public static void hoist(CypherAst ast) {
        try {
            Field statementField = CypherAst.class.getDeclaredField("statement");
            Field typesField = CypherAst.class.getDeclaredField("expressionTypes");
            statementField.setAccessible(true);
            typesField.setAccessible(true);

            Object expressionTypes = typesField.get(ast);
            Hoist hoist = new Hoist(expressionTypes);
            Object rewritten = hoist.statement(ast.statement());
            if (rewritten == ast.statement()) {
                return;
            }
            Object types = carryTypes(expressionTypes, hoist.syntheticTypes);
            statementField.set(ast, rewritten);
            typesField.set(ast, types);
        } catch (Exception | LinkageError e) {
            logger.warn("Failed to hoist aggregation grouping keys, " +
                        "keeping the parsed statement", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Object carryTypes(Object types, Map<Expression, Expression> syntheticTypes) {
        scala.collection.immutable.Map<Expression, CypherType> expressionTypes =
                (scala.collection.immutable.Map<Expression, CypherType>) types;
        scala.collection.immutable.Map<Expression, CypherType> carried = expressionTypes;
        for (Map.Entry<Expression, Expression> pair : syntheticTypes.entrySet()) {
            Option<CypherType> type = expressionTypes.get(pair.getValue());
            if (type.isDefined()) {
                carried = carried.$plus(new Tuple2<>(pair.getKey(), type.get()));
            }
        }
        return carried;
    }

    private static final class Hoist {

        // Synthetic variable -> grouping expression whose type it carries.
        private final Map<Expression, Expression> syntheticTypes = new LinkedHashMap<>();
        private final scala.collection.immutable.Map<Expression, CypherType> expressionTypes;
        private int counter = 0;

        @SuppressWarnings("unchecked")
        private Hoist(Object expressionTypes) {
            this.expressionTypes =
                    (scala.collection.immutable.Map<Expression, CypherType>) expressionTypes;
        }

        private Object statement(Object statement) {
            if (!(statement instanceof Query query)) {
                return statement;
            }
            QueryPart part = part(query.part());
            if (part == query.part()) {
                return statement;
            }
            return new Query(query.periodicCommitHint(), part, query.position());
        }

        private QueryPart part(QueryPart part) {
            if (part instanceof SingleQuery single) {
                List<Clause> clauses = clauses(single.clauses());
                return clauses == null ? part :
                       new SingleQuery(scalaSeq(clauses), single.position());
            }
            if (part instanceof UnionAll union) {
                QueryPart left = part(union.part());
                QueryPart right = part(union.query());
                return left == union.part() && right == union.query() ? part :
                       new UnionAll(left, (SingleQuery) right, union.position());
            }
            if (part instanceof UnionDistinct union) {
                QueryPart left = part(union.part());
                QueryPart right = part(union.query());
                return left == union.part() && right == union.query() ? part :
                       new UnionDistinct(left, (SingleQuery) right, union.position());
            }
            return part;
        }

        // Returns the rewritten clause list, or null when nothing changed.
        private List<Clause> clauses(Seq<Clause> clauses) {
            List<Clause> rewritten = new ArrayList<>();
            boolean changed = false;
            scala.collection.Iterator<Clause> iterator = clauses.iterator();
            while (iterator.hasNext()) {
                Clause clause = iterator.next();
                if (clause instanceof ProjectionClause projection) {
                    List<Clause> hoisted = projection(projection);
                    if (hoisted != null) {
                        rewritten.addAll(hoisted);
                        changed = true;
                        continue;
                    }
                }
                rewritten.add(clause);
            }
            return changed ? rewritten : null;
        }

        // Returns [inserted WITH, rewritten projection], or null to keep as is.
        private List<Clause> projection(ProjectionClause projection) {
            if (projection.returnItems().includeExisting()) {
                return null;
            }
            List<AliasedReturnItem> items = new ArrayList<>();
            scala.collection.Iterator<ReturnItem> iterator =
                    projection.returnItems().items().iterator();
            while (iterator.hasNext()) {
                if (!(iterator.next() instanceof AliasedReturnItem item)) {
                    return null;
                }
                items.add(item);
            }

            boolean hasAggregate = items.stream()
                                        .anyMatch(item -> item.expression().containsAggregate());
            if (!hasAggregate) {
                return null;
            }
            List<AliasedReturnItem> grouping = items.stream()
                    .filter(item -> !item.expression().containsAggregate())
                    .filter(item -> isComputed(item.expression()))
                    .toList();
            if (grouping.isEmpty()) {
                return null;
            }

            Set<String> aliases = new HashSet<>();
            for (AliasedReturnItem item : items) {
                aliases.add(item.variable().name());
            }
            if (referencesOutsideAliases(projection.orderBy(), aliases) ||
                referencesOutsideAliases(projection.where(), aliases)) {
                return null;
            }

            Set<String> usedNames = new HashSet<>();
            Map<String, LogicalVariable> carried = new LinkedHashMap<>();
            for (AliasedReturnItem item : items) {
                usedNames.add(item.variable().name());
                if (!grouping.contains(item)) {
                    for (LogicalVariable dependency : dependencies(item.expression())) {
                        carried.putIfAbsent(dependency.name(), dependency);
                        usedNames.add(dependency.name());
                    }
                }
            }

            Map<AliasedReturnItem, Variable> synthetic = new LinkedHashMap<>();
            List<ReturnItem> withItems = new ArrayList<>();
            for (LogicalVariable variable : carried.values()) {
                withItems.add(AliasedReturnItem.apply(variable));
            }
            for (AliasedReturnItem item : grouping) {
                Variable variable = new Variable(nextName(usedNames),
                                                 item.expression().position());
                synthetic.put(item, variable);
                this.syntheticTypes.put(variable, item.expression());
                withItems.add(new AliasedReturnItem(hoisted(item.expression()),
                                                    variable, item.position()));
            }

            List<ReturnItem> rewrittenItems = new ArrayList<>();
            for (AliasedReturnItem item : items) {
                Variable variable = synthetic.get(item);
                rewrittenItems.add(variable == null ? item :
                                   new AliasedReturnItem(variable, item.variable(),
                                                         item.position()));
            }

            With with = new With(false,
                                 new ReturnItems(false, scalaSeq(withItems),
                                                 projection.position()),
                                 Option.empty(), Option.empty(), Option.empty(),
                                 Option.empty(), projection.position());
            ProjectionClause rewritten = projection.copyProjection(
                    projection.distinct(),
                    new ReturnItems(false, scalaSeq(rewrittenItems), projection.position()),
                    projection.orderBy(), projection.skip(), projection.limit(),
                    projection.where());
            return List.of(with, rewritten);
        }

        // ORDER BY and WHERE run after the projection, so they may only
        // reference its aliases. Anything else is left unrewritten rather
        // than risk dropping a variable the inserted WITH does not carry.
        private static boolean referencesOutsideAliases(Option<?> clausePart,
                                                        Set<String> aliases) {
            if (clausePart.isEmpty()) {
                return false;
            }
            java.util.Deque<Object> pending = new java.util.ArrayDeque<>();
            pending.push(clausePart.get());
            while (!pending.isEmpty()) {
                Object node = pending.pop();
                if (node instanceof Expression expression) {
                    // dependencies() already covers sub-expressions and
                    // excludes variables the expression binds itself, such
                    // as comprehension loop variables.
                    for (LogicalVariable dependency : dependencies(expression)) {
                        if (!aliases.contains(dependency.name())) {
                            return true;
                        }
                    }
                    continue;
                }
                scala.collection.Iterator<?> children;
                if (node instanceof scala.collection.Iterable<?> iterable) {
                    children = iterable.iterator();
                } else if (node instanceof scala.Product product) {
                    children = product.productIterator();
                } else {
                    continue;
                }
                while (children.hasNext()) {
                    Object child = children.next();
                    if (child != null) {
                        pending.push(child);
                    }
                }
            }
            return false;
        }

        private String nextName(Set<String> usedNames) {
            String name = SYNTHETIC_PREFIX + this.counter++;
            while (usedNames.contains(name)) {
                name = SYNTHETIC_PREFIX + this.counter++;
            }
            usedNames.add(name);
            return name;
        }

        // Plain variables, properties, literals and parameters translate to
        // traversals that keep no intermediate label, so they group fine.
        private static boolean isComputed(Expression expression) {
            return !(expression instanceof LogicalVariable) &&
                   !(expression instanceof Property) &&
                   !(expression instanceof Literal) &&
                   !(expression instanceof Parameter);
        }

        // A bare predicate in the inserted WITH acts as a filter: grouping
        // by n.k > 1 would drop the false rows instead of aggregating them.
        // Wrapping it in a CASE evaluates it as a value, keeping the false
        // group and, via the NOT arm, a null group for null predicates.
        // The predicate is evaluated once per arm, so a non-deterministic
        // key could land in the null group; grouping keys are expected to
        // be deterministic.
        private Expression hoisted(Expression expression) {
            if (!isBoolean(expression)) {
                return expression;
            }
            List<Tuple2<Expression, Expression>> alternatives = List.of(
                    new Tuple2<>(expression,
                                 new True(expression.position())),
                    new Tuple2<>(new Not(expression, expression.position()),
                                 new False(expression.position())));
            return new CaseExpression(
                    Option.empty(),
                    JavaConverters.asScalaBuffer(alternatives).toVector(),
                    Option.apply(new Null(expression.position())),
                    expression.position());
        }

        // Any boolean-valued key can act as a filter in the WITH, not just
        // the comparison forms, so the AST type decides; the class list
        // covers expressions the type map has no entry for.
        private boolean isBoolean(Expression expression) {
            Option<CypherType> type = this.expressionTypes.get(expression);
            if (type.isDefined() && type.get() instanceof BooleanType) {
                return true;
            }
            return isPredicate(expression);
        }

        private static boolean isPredicate(Expression expression) {
            return expression instanceof And ||
                   expression instanceof Ands ||
                   expression instanceof Or ||
                   expression instanceof Ors ||
                   expression instanceof HasLabels ||
                   expression instanceof Xor ||
                   expression instanceof Not ||
                   expression instanceof Equals ||
                   expression instanceof NotEquals ||
                   expression instanceof LessThan ||
                   expression instanceof LessThanOrEqual ||
                   expression instanceof GreaterThan ||
                   expression instanceof GreaterThanOrEqual ||
                   expression instanceof In ||
                   expression instanceof IsNull ||
                   expression instanceof IsNotNull ||
                   expression instanceof StartsWith ||
                   expression instanceof EndsWith ||
                   expression instanceof Contains ||
                   expression instanceof RegexMatch;
        }

        private static Set<LogicalVariable> dependencies(Expression expression) {
            Set<LogicalVariable> dependencies = new LinkedHashSet<>();
            scala.collection.Iterator<LogicalVariable> iterator =
                    expression.dependencies().iterator();
            while (iterator.hasNext()) {
                dependencies.add(iterator.next());
            }
            return dependencies;
        }

        private static <T> Seq<T> scalaSeq(List<T> list) {
            return JavaConverters.asScalaBuffer(list).toList();
        }
    }
}
