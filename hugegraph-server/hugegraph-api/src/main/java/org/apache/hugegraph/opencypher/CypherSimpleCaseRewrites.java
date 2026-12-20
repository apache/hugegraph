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

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.v9_0.expressions.CaseExpression;
import org.opencypher.v9_0.expressions.Equals;
import org.opencypher.v9_0.expressions.Expression;
import org.opencypher.v9_0.util.InputPosition;
import org.opencypher.v9_0.util.symbols.BooleanType;
import org.opencypher.v9_0.util.symbols.CypherType;

import scala.Option;
import scala.Product;
import scala.Some;
import scala.Tuple2;
import scala.collection.JavaConverters;
import scala.collection.Seq;

/**
 * Rewrites simple CASE expressions ({@code CASE expr WHEN v THEN r ... END}) into
 * equivalent searched CASE expressions ({@code CASE WHEN expr = v THEN r ... END})
 * before translation.
 * <p>
 * {@code cypher-for-gremlin} 1.0.4 translates simple CASE expressions whose THEN
 * branches are constant values via {@code choose(...).option(TraversalOptionParent.Pick.none, ...)},
 * referencing the {@code TraversalOptionParent$Pick} enum removed in TinkerPop 3.8.
 * Rewriting simple CASE to searched CASE avoids that removed class entirely while
 * preserving OpenCypher equality and null semantics across all clauses.
 */
public final class CypherSimpleCaseRewrites {

    private CypherSimpleCaseRewrites() {
    }

    /**
     * Rewrites all simple CASE expressions in the parsed statement in place,
     * preserving inferred expression types on rebuilt nodes and registering
     * {@link BooleanType} for synthesized equality predicates.
     */
    public static void rewrite(CypherAst ast) {
        if (ast == null) {
            return;
        }
        SimpleCaseRewriter rewriter = new SimpleCaseRewriter();
        try {
            Field statementField = CypherAst.class.getDeclaredField("statement");
            Field typesField = CypherAst.class.getDeclaredField("expressionTypes");
            statementField.setAccessible(true);
            typesField.setAccessible(true);

            Object rewritten = rewriter.copy(ast.statement());
            if (!rewriter.rewrote) {
                return;
            }
            Object types = carryTypes(typesField.get(ast), rewriter.copies,
                                      rewriter.booleanExpressions);
            statementField.set(ast, rewritten);
            typesField.set(ast, types);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                    "Failed to rewrite simple CASE expressions in Cypher AST", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Object carryTypes(Object types, Map<Object, Object> copies,
                                     List<Expression> booleanExpressions) {
        scala.collection.immutable.Map<Expression, CypherType> expressionTypes =
                (scala.collection.immutable.Map<Expression, CypherType>) types;
        scala.collection.immutable.Map<Expression, CypherType> carried = expressionTypes;
        for (Map.Entry<Object, Object> pair : copies.entrySet()) {
            if (pair.getKey() == pair.getValue()) {
                continue;
            }
            Option<CypherType> type = expressionTypes.get((Expression) pair.getKey());
            if (type.isDefined()) {
                carried = carried.$plus(new Tuple2<>((Expression) pair.getValue(), type.get()));
            }
        }
        for (Expression expr : booleanExpressions) {
            carried = carried.$plus(new Tuple2<>(expr, BooleanType.instance()));
        }
        return carried;
    }

    private static final class SimpleCaseRewriter {

        private final Map<Object, Object> copies = new IdentityHashMap<>();
        private final List<Expression> booleanExpressions = new ArrayList<>();
        private boolean rewrote = false;

        private Object copy(Object node) throws ReflectiveOperationException {
            Object copied = copyNode(node);
            if (node instanceof Expression) {
                this.copies.put(node, copied);
            }
            return copied;
        }

        private Object copyNode(Object node) throws ReflectiveOperationException {
            if (node == null || node instanceof String || node instanceof Number ||
                node instanceof Boolean || node instanceof Character) {
                return node;
            }
            if (node instanceof CaseExpression caseExpression) {
                return rewriteCase(caseExpression);
            }
            if (node instanceof Option<?> option) {
                if (!option.isEmpty()) {
                    Object value = option.get();
                    Object copied = copy(value);
                    if (copied != value) {
                        return new Some<>(copied);
                    }
                }
                return node;
            }
            if (node instanceof scala.collection.IndexedSeq<?> indexedSeq) {
                return copyIndexedSeq(indexedSeq);
            }
            if (node instanceof Seq<?> matchedSeq) {
                return copySeq(matchedSeq);
            }
            if (node instanceof scala.collection.immutable.Set<?> matchedSet) {
                return copySet(matchedSet);
            }
            if (node instanceof Tuple2<?, ?> tuple) {
                Object first = copy(tuple._1());
                Object second = copy(tuple._2());
                return first == tuple._1() && second == tuple._2() ?
                       node : new Tuple2<>(first, second);
            }
            if (node instanceof Product matchedProduct) {
                return rebuild(matchedProduct);
            }
            return node;
        }

        @SuppressWarnings("unchecked")
        private Object rewriteCase(CaseExpression caseExpression)
                throws ReflectiveOperationException {
            Option<Expression> expressionOpt = caseExpression.expression();
            if (expressionOpt.isEmpty()) {
                return rebuild(caseExpression);
            }
            this.rewrote = true;
            Expression target = (Expression) copy(expressionOpt.get());

            scala.collection.IndexedSeq<Tuple2<Expression, Expression>> alternatives =
                    caseExpression.alternatives();
            List<Tuple2<Expression, Expression>> rewrittenAlternatives =
                    new ArrayList<>(alternatives.size());
            scala.collection.Iterator<Tuple2<Expression, Expression>> iterator =
                    alternatives.iterator();
            while (iterator.hasNext()) {
                Tuple2<Expression, Expression> alternative = iterator.next();
                Expression whenExpr = (Expression) copy(alternative._1());
                Expression thenExpr = (Expression) copy(alternative._2());
                Equals condition = new Equals(target, whenExpr, whenExpr.position());
                this.booleanExpressions.add(condition);
                rewrittenAlternatives.add(new Tuple2<>(condition, thenExpr));
            }

            // CaseExpression's third field is named "default" in Scala, which is a Java keyword.
            Option<Expression> rewrittenDefault =
                    (Option<Expression>) copy(caseExpression.productElement(2));
            scala.collection.IndexedSeq<Tuple2<Expression, Expression>> newAlternatives =
                    scala.collection.immutable.IndexedSeq$.MODULE$.apply(
                            JavaConverters.asScalaBuffer(rewrittenAlternatives));
            return new CaseExpression(Option.empty(), newAlternatives,
                                      rewrittenDefault, caseExpression.position());
        }

        private Object copyIndexedSeq(scala.collection.IndexedSeq<?> seq)
                throws ReflectiveOperationException {
            List<Object> items = new ArrayList<>(seq.size());
            boolean changed = false;
            scala.collection.Iterator<?> iterator = seq.iterator();
            while (iterator.hasNext()) {
                Object element = iterator.next();
                Object copied = copy(element);
                changed |= copied != element;
                items.add(copied);
            }
            if (!changed) {
                return seq;
            }
            return scala.collection.immutable.IndexedSeq$.MODULE$.apply(
                    JavaConverters.asScalaBuffer(items));
        }

        private Object copySeq(Seq<?> seq) throws ReflectiveOperationException {
            List<Object> items = new ArrayList<>(seq.size());
            boolean changed = false;
            scala.collection.Iterator<?> iterator = seq.iterator();
            while (iterator.hasNext()) {
                Object element = iterator.next();
                Object copied = copy(element);
                changed |= copied != element;
                items.add(copied);
            }
            if (!changed) {
                return seq;
            }
            return JavaConverters.asScalaBuffer(items).toList();
        }

        private Object copySet(scala.collection.immutable.Set<?> set)
                throws ReflectiveOperationException {
            List<Object> items = new ArrayList<>(set.size());
            boolean changed = false;
            scala.collection.Iterator<?> iterator = set.iterator();
            while (iterator.hasNext()) {
                Object element = iterator.next();
                Object copied = copy(element);
                changed |= copied != element;
                items.add(copied);
            }
            if (!changed) {
                return set;
            }
            return JavaConverters.asScalaBuffer(items).toSet();
        }

        private Object rebuild(Product product) throws ReflectiveOperationException {
            int arity = product.productArity();
            Object[] elements = new Object[arity];
            boolean changed = false;
            for (int i = 0; i < arity; i++) {
                Object element = product.productElement(i);
                Object copied = copy(element);
                changed |= copied != element;
                elements[i] = copied;
            }
            if (!changed) {
                return product;
            }
            Constructor<?> constructor = constructorOf(product.getClass(), arity);
            constructor.setAccessible(true);
            Object[] arguments = new Object[constructor.getParameterCount()];
            System.arraycopy(elements, 0, arguments, 0, arity);
            if (constructor.getParameterCount() == arity + 1) {
                arguments[arity] = product.getClass().getMethod("position").invoke(product);
            }
            return constructor.newInstance(arguments);
        }

        private static Constructor<?> constructorOf(Class<?> clazz, int arity) {
            for (Constructor<?> constructor : clazz.getDeclaredConstructors()) {
                if (constructor.getParameterCount() == arity + 1) {
                    Class<?>[] types = constructor.getParameterTypes();
                    if (InputPosition.class.isAssignableFrom(types[arity])) {
                        return constructor;
                    }
                }
            }
            for (Constructor<?> constructor : clazz.getDeclaredConstructors()) {
                if (constructor.getParameterCount() == arity) {
                    return constructor;
                }
            }
            throw new IllegalStateException("No matching constructor in " + clazz.getName());
        }
    }
}
