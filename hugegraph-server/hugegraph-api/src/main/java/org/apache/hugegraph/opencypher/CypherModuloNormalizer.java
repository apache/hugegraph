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
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.v9_0.ast.Clause;
import org.opencypher.v9_0.ast.Create;
import org.opencypher.v9_0.ast.LoadCSV;
import org.opencypher.v9_0.ast.Match;
import org.opencypher.v9_0.ast.Merge;
import org.opencypher.v9_0.ast.ProcedureResultItem;
import org.opencypher.v9_0.ast.ProjectionClause;
import org.opencypher.v9_0.ast.Query;
import org.opencypher.v9_0.ast.QueryPart;
import org.opencypher.v9_0.ast.ReturnItem;
import org.opencypher.v9_0.ast.SingleQuery;
import org.opencypher.v9_0.ast.Union;
import org.opencypher.v9_0.ast.UnresolvedCall;
import org.opencypher.v9_0.ast.Unwind;
import org.opencypher.v9_0.expressions.Add;
import org.opencypher.v9_0.expressions.Expression;
import org.opencypher.v9_0.expressions.IntegerLiteral;
import org.opencypher.v9_0.expressions.LogicalVariable;
import org.opencypher.v9_0.expressions.Modulo;
import org.opencypher.v9_0.expressions.Multiply;
import org.opencypher.v9_0.expressions.NodePattern;
import org.opencypher.v9_0.expressions.Pattern;
import org.opencypher.v9_0.expressions.PatternElement;
import org.opencypher.v9_0.expressions.PatternPart;
import org.opencypher.v9_0.expressions.Property;
import org.opencypher.v9_0.expressions.RelationshipChain;
import org.opencypher.v9_0.expressions.Subtract;
import org.opencypher.v9_0.expressions.UnaryAdd;
import org.opencypher.v9_0.expressions.UnarySubtract;
import org.opencypher.v9_0.expressions.Variable;
import org.opencypher.v9_0.util.symbols.CypherType;
import org.opencypher.v9_0.util.symbols.FloatType;

import scala.Option;
import scala.collection.JavaConverters;

/**
 * Restores the integer form of modulo results over integral properties.
 * The translator evaluates {@code %} through Gremlin {@code math()}, which
 * always yields a {@code Double}, and its return normalizer only converts
 * that back to a long when the inferred return type is integer, as for
 * {@code 1 % 2}. The front-end cannot infer property types, so an INT
 * property rendered as {@code 1.0} where the literal rendered as {@code 1}.
 * For return columns holding a top-level modulo whose operands are
 * provably integral (integer literals, integral schema properties of a
 * variable known to be bound to a graph element, or arithmetic over
 * those), an integral double is converted to a long here. A map lookup
 * is also a {@code Property}, but its value is unrelated to the graph
 * property key with the same name, so schema types are only applied
 * when the receiver is provably a node or relationship. Everything
 * else, including modulo over a DOUBLE property, passes through
 * unchanged, as does modulo nested inside a larger expression or a
 * collection. Classification is lazy and memoized per property key:
 * the schema is only consulted, once iteration starts, for keys a
 * returned modulo column actually depends on. This restores the
 * integer form of the translator's double result; it does not make
 * the arithmetic exact, so a LONG value beyond 2^53 is already
 * rounded by {@code math()} before it reaches here.
 */
public final class CypherModuloNormalizer {

    private CypherModuloNormalizer() {
    }

    public static Iterator<?> normalize(CypherAst ast, Iterator<?> rows,
                                        Predicate<String> integralProperty) {
        // Defer column analysis, and its schema lookups, to the first
        // row so they run inside the caller's timed execution rather
        // than before it is scheduled.
        return new Iterator<Object>() {
            private Set<String> columns;

            @Override
            public boolean hasNext() {
                return rows.hasNext();
            }

            @Override
            public Object next() {
                if (this.columns == null) {
                    this.columns = moduloColumns(ast, integralProperty);
                }
                Object row = rows.next();
                return this.columns.isEmpty() ? row
                                              : normalizeRow(row,
                                                             this.columns);
            }
        };
    }

    static Set<String> moduloColumns(CypherAst ast,
                                     Predicate<String> integralProperty) {
        if (!(ast.statement() instanceof Query query)) {
            return Collections.emptySet();
        }
        QueryPart part = query.part();
        // One schema lookup per property key, however often it is used.
        Map<String, Boolean> cache = new HashMap<>();
        Predicate<String> memoized = name -> cache.computeIfAbsent(
                name, integralProperty::test);
        // Only returned, non-float columns can be converted, so only
        // those are worth classifying against the schema.
        Set<String> wanted = new HashSet<>();
        for (Map.Entry<String, CypherType> entry :
             ast.getReturnTypes().entrySet()) {
            if (!(entry.getValue() instanceof FloatType)) {
                wanted.add(entry.getKey());
            }
        }
        Set<String> columns = null;
        if (part instanceof Union union) {
            // Rows do not say which branch produced them, so only columns
            // that hold an integral modulo in every branch are converted.
            for (SingleQuery branch : JavaConverters.seqAsJavaList(
                    union.unionedQueries())) {
                Set<String> branchColumns = moduloColumns(branch, memoized,
                                                          wanted);
                if (columns == null) {
                    columns = branchColumns;
                } else {
                    columns.retainAll(branchColumns);
                }
                if (columns.isEmpty()) {
                    break;
                }
            }
        } else if (part instanceof SingleQuery singleQuery) {
            columns = moduloColumns(singleQuery, memoized, wanted);
        }
        return columns == null ? Collections.emptySet() : columns;
    }

    private static Set<String> moduloColumns(
            SingleQuery query, Predicate<String> integralProperty,
            Set<String> wanted) {
        // Track which names currently hold an integral modulo result,
        // which hold any integral value and which are bound to a graph
        // element, clause by clause, so aliasing carries them and
        // dropping or rebinding a name clears them. Modulo and
        // integral status are lazy: they are only evaluated for names
        // a returned modulo column depends on, so projections
        // unrelated to modulo never reach the schema.
        Map<String, BooleanSupplier> moduloNames = new HashMap<>();
        Map<String, BooleanSupplier> integralNames = new HashMap<>();
        Set<String> graphNames = new HashSet<>();
        for (Clause clause : JavaConverters.seqAsJavaList(query.clauses())) {
            if (clause instanceof ProjectionClause projection) {
                boolean includeExisting = projection.returnItems()
                                                    .includeExisting();
                Map<String, BooleanSupplier> projectedModulo = includeExisting
                                              ? new HashMap<>(moduloNames)
                                              : new HashMap<>();
                Map<String, BooleanSupplier> projectedIntegral =
                        includeExisting ? new HashMap<>(integralNames)
                                        : new HashMap<>();
                Set<String> projectedGraph = includeExisting
                                             ? new HashSet<>(graphNames)
                                             : new HashSet<>();
                Map<String, BooleanSupplier> scopeModulo =
                        new HashMap<>(moduloNames);
                Map<String, BooleanSupplier> scopeIntegral =
                        new HashMap<>(integralNames);
                Set<String> scopeGraph = new HashSet<>(graphNames);
                for (ReturnItem item : JavaConverters.seqAsJavaList(
                        projection.returnItems().items())) {
                    Expression expression = item.expression();
                    if (expression instanceof Modulo) {
                        projectedModulo.put(item.name(), lazy(() ->
                                isIntegralModulo(expression, scopeIntegral,
                                                 scopeGraph,
                                                 integralProperty)));
                    } else if (expression instanceof Variable variable &&
                               scopeModulo.containsKey(variable.name())) {
                        projectedModulo.put(item.name(),
                                            scopeModulo.get(variable.name()));
                    } else {
                        projectedModulo.remove(item.name());
                    }
                    projectedIntegral.put(item.name(), lazy(() ->
                            isIntegral(expression, scopeIntegral, scopeGraph,
                                       integralProperty)));
                    if (expression instanceof Variable variable &&
                        graphNames.contains(variable.name())) {
                        projectedGraph.add(item.name());
                    } else {
                        projectedGraph.remove(item.name());
                    }
                }
                moduloNames = projectedModulo;
                integralNames = projectedIntegral;
                graphNames = projectedGraph;
            } else if (clause instanceof Match match) {
                bindPattern(match.pattern(), moduloNames, integralNames,
                            graphNames);
            } else if (clause instanceof Create create) {
                bindPattern(create.pattern(), moduloNames, integralNames,
                            graphNames);
            } else if (clause instanceof Merge merge) {
                bindPattern(merge.pattern(), moduloNames, integralNames,
                            graphNames);
            } else if (clause instanceof Unwind unwind) {
                String name = unwind.variable().name();
                moduloNames.remove(name);
                integralNames.remove(name);
                graphNames.remove(name);
            } else if (clause instanceof LoadCSV loadCsv) {
                String name = loadCsv.variable().name();
                moduloNames.remove(name);
                integralNames.remove(name);
                graphNames.remove(name);
            } else if (clause instanceof UnresolvedCall call &&
                       call.declaredResult().isDefined()) {
                for (ProcedureResultItem item : JavaConverters.seqAsJavaList(
                        call.declaredResult().get().items())) {
                    String name = item.variable().name();
                    moduloNames.remove(name);
                    integralNames.remove(name);
                    graphNames.remove(name);
                }
            }
        }
        Set<String> columns = new HashSet<>();
        for (Map.Entry<String, BooleanSupplier> entry :
             moduloNames.entrySet()) {
            if (wanted.contains(entry.getKey()) &&
                entry.getValue().getAsBoolean()) {
                columns.add(entry.getKey());
            }
        }
        return columns;
    }

    private static BooleanSupplier lazy(BooleanSupplier supplier) {
        return new BooleanSupplier() {
            private Boolean value;

            @Override
            public boolean getAsBoolean() {
                if (this.value == null) {
                    this.value = supplier.getAsBoolean();
                }
                return this.value;
            }
        };
    }

    private static void bindPattern(Pattern pattern,
                                    Map<String, BooleanSupplier> moduloNames,
                                    Map<String, BooleanSupplier> integralNames,
                                    Set<String> graphNames) {
        Set<String> bound = new HashSet<>();
        for (PatternPart part : JavaConverters.seqAsJavaList(
                pattern.patternParts())) {
            collectGraphNames(part.element(), bound);
        }
        moduloNames.keySet().removeAll(bound);
        integralNames.keySet().removeAll(bound);
        graphNames.addAll(bound);
    }

    private static void collectGraphNames(PatternElement element,
                                          Set<String> graphNames) {
        if (element instanceof NodePattern node) {
            addVariable(node.variable(), graphNames);
        } else if (element instanceof RelationshipChain chain) {
            collectGraphNames(chain.element(), graphNames);
            // A variable-length relationship binds a list, not an element.
            if (chain.relationship().isSingleLength()) {
                addVariable(chain.relationship().variable(), graphNames);
            }
            addVariable(chain.rightNode().variable(), graphNames);
        }
    }

    private static void addVariable(Option<LogicalVariable> variable,
                                    Set<String> graphNames) {
        if (variable.isDefined()) {
            graphNames.add(variable.get().name());
        }
    }

    private static boolean isIntegralModulo(
            Expression expression, Map<String, BooleanSupplier> integralNames,
            Set<String> graphNames, Predicate<String> integralProperty) {
        return expression instanceof Modulo modulo &&
               isIntegral(modulo.lhs(), integralNames, graphNames,
                          integralProperty) &&
               isIntegral(modulo.rhs(), integralNames, graphNames,
                          integralProperty);
    }

    private static boolean isIntegral(Expression expression,
                                      Map<String, BooleanSupplier> integralNames,
                                      Set<String> graphNames,
                                      Predicate<String> integralProperty) {
        if (expression instanceof IntegerLiteral) {
            return true;
        }
        if (expression instanceof Property property) {
            // Only a receiver known to be a graph element carries the
            // schema type; a map, parameter or unknown receiver does not.
            return property.map() instanceof Variable variable &&
                   graphNames.contains(variable.name()) &&
                   integralProperty.test(property.propertyKey().name());
        }
        if (expression instanceof Variable variable) {
            BooleanSupplier integral = integralNames.get(variable.name());
            return integral != null && integral.getAsBoolean();
        }
        if (expression instanceof UnaryAdd unary) {
            return isIntegral(unary.rhs(), integralNames, graphNames,
                              integralProperty);
        }
        if (expression instanceof UnarySubtract unary) {
            return isIntegral(unary.rhs(), integralNames, graphNames,
                              integralProperty);
        }
        if (expression instanceof Add add) {
            return isIntegral(add.lhs(), integralNames, graphNames,
                              integralProperty) &&
                   isIntegral(add.rhs(), integralNames, graphNames,
                              integralProperty);
        }
        if (expression instanceof Subtract subtract) {
            return isIntegral(subtract.lhs(), integralNames, graphNames,
                              integralProperty) &&
                   isIntegral(subtract.rhs(), integralNames, graphNames,
                              integralProperty);
        }
        if (expression instanceof Multiply multiply) {
            return isIntegral(multiply.lhs(), integralNames, graphNames,
                              integralProperty) &&
                   isIntegral(multiply.rhs(), integralNames, graphNames,
                              integralProperty);
        }
        if (expression instanceof Modulo modulo) {
            return isIntegral(modulo.lhs(), integralNames, graphNames,
                              integralProperty) &&
                   isIntegral(modulo.rhs(), integralNames, graphNames,
                              integralProperty);
        }
        return false;
    }

    private static Object normalizeRow(Object row, Set<String> columns) {
        if (!(row instanceof Map<?, ?> map)) {
            return row;
        }
        Map<Object, Object> normalized = null;
        for (String column : columns) {
            Object value = map.get(column);
            if (value instanceof Double number && isIntegral(number)) {
                if (normalized == null) {
                    normalized = new LinkedHashMap<>(map);
                }
                normalized.put(column, number.longValue());
            }
        }
        return normalized == null ? row : normalized;
    }

    private static boolean isIntegral(double number) {
        // The upper bound is exclusive: 2^63 is not a valid long.
        return Double.isFinite(number) && number == Math.rint(number) &&
               number >= Long.MIN_VALUE && number < 0x1.0p63;
    }
}
