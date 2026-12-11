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

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.v9_0.ast.AliasedReturnItem;
import org.opencypher.v9_0.ast.ReturnItem;
import org.opencypher.v9_0.ast.Where;
import org.opencypher.v9_0.ast.With;
import org.opencypher.v9_0.expressions.Ands;
import org.opencypher.v9_0.expressions.CaseExpression;
import org.opencypher.v9_0.expressions.Equals;
import org.opencypher.v9_0.expressions.Expression;
import org.opencypher.v9_0.expressions.In;
import org.opencypher.v9_0.expressions.IsNotNull;
import org.opencypher.v9_0.expressions.ListLiteral;
import org.opencypher.v9_0.expressions.Literal;
import org.opencypher.v9_0.expressions.Not;
import org.opencypher.v9_0.expressions.Ors;
import org.opencypher.v9_0.expressions.Parameter;
import org.opencypher.v9_0.expressions.Property;
import org.opencypher.v9_0.expressions.True;
import org.opencypher.v9_0.expressions.Variable;
import org.opencypher.v9_0.util.InputPosition;
import org.opencypher.v9_0.util.symbols.AnyType;
import org.opencypher.v9_0.util.symbols.BooleanType$;
import org.opencypher.v9_0.util.symbols.CypherType;
import org.opencypher.v9_0.util.symbols.FloatType;
import org.slf4j.Logger;

import scala.Option;
import scala.Product;
import scala.Some;
import scala.Tuple2;
import scala.collection.JavaConverters;
import scala.collection.Seq;

/**
 * Rewrites WHERE predicates that the cypher-for-gremlin translator evaluates
 * as a truthiness check instead of a boolean check.
 * <p>
 * The translator turns a boolean CASE expression into a traversal that emits
 * {@code false}, and its WHERE wrapper only rejects the translator's null
 * marker, so a row is kept for {@code false} as well. It also turns a
 * variable that refers to itself, or to itself inside an IN list, into a
 * string literal, which either silently matches nothing or fails with
 * "Unsupported value expression".
 * <p>
 * The rewrites below are limited to WHERE predicates, where null and false are
 * equivalent (both reject the row): a boolean CASE becomes {@code CASE = true},
 * and a self-containing IN list becomes an OR of self equality and the
 * remaining literal comparisons. Aliases from the preceding WITH are inlined
 * first, so a property self comparison, which the translator already renders
 * (and which is false for NaN), is left untouched. A remaining variable self
 * comparison becomes {@code IS NOT NULL} only when its type cannot hold NaN
 * or an unknown value. Every other expression is left for the translator.
 */
public final class CypherWhereRewrites {

    private static final Logger logger = getLogger(CypherWhereRewrites.class);

    private CypherWhereRewrites() {
    }

    /**
     * Rewrites the parsed statement in place. A failure leaves the statement
     * exactly as it was parsed, so the translator's original behavior wins.
     */
    public static void rewrite(CypherAst ast) {
        try {
            Field statementField = CypherAst.class.getDeclaredField("statement");
            Field typesField = CypherAst.class.getDeclaredField("expressionTypes");
            statementField.setAccessible(true);
            typesField.setAccessible(true);

            @SuppressWarnings("unchecked")
            scala.collection.immutable.Map<Expression, CypherType> types =
                    (scala.collection.immutable.Map<Expression, CypherType>) typesField.get(ast);
            Rewrite rewrite = new Rewrite(types);
            Object statement = rewrite.copy(ast.statement());
            if (!rewrite.changed) {
                return;
            }
            Object updated = types;
            for (Expression expression : rewrite.synthetic) {
                updated = ((scala.collection.immutable.Map<Expression, CypherType>) updated).$plus(
                        new Tuple2<>(expression, BooleanType$.MODULE$.instance()));
            }
            statementField.set(ast, statement);
            typesField.set(ast, updated);
        } catch (Exception | LinkageError e) {
            logger.warn("Failed to rewrite WHERE predicates, keeping the parsed statement", e);
        }
    }

    private static final class Rewrite {

        private final scala.collection.immutable.Map<Expression, CypherType> types;
        // Nodes created by this rewrite get a BOOLEAN type entry; the
        // translator looks the predicate type up while building the traversal.
        private final List<Expression> synthetic = new ArrayList<>();
        // Alias name to projected expression for every WITH seen so far; a
        // WHERE predicate can be inlined before deciding on a self rewrite.
        private final Map<String, Expression> aliases = new HashMap<>();
        // True while inside a WHERE clause.  predicatePosition marks boolean
        // contexts where wrapping a CASE in "= true" keeps the value; it
        // propagates through AND/OR and NOT operands.  rejectPosition marks
        // contexts where null and false both reject the row (the WHERE root
        // and AND/OR operands, but not a NOT operand or a comparison operand);
        // only there may a self reference become IS NOT NULL.
        private boolean inWhere;
        private boolean predicatePosition;
        private boolean rejectPosition;
        private boolean changed;

        private Rewrite(scala.collection.immutable.Map<Expression, CypherType> types) {
            this.types = types;
        }

        private Object copy(Object node) throws Exception {
            Object copied = copyNode(node);
            if (node instanceof Expression) {
                this.changed |= copied != node;
            }
            return copied;
        }

        private Object copyNode(Object node) throws Exception {
            if (node == null || node instanceof String || node instanceof Number ||
                node instanceof Boolean || node instanceof Character) {
                return node;
            }
            if (node instanceof With with) {
                registerAliases(with);
                return copyValue(with);
            }
            if (this.inWhere && node instanceof Variable variable &&
                this.aliases.containsKey(variable.name())) {
                return inline(variable);
            }
            if (node instanceof Where where) {
                boolean previousWhere = this.inWhere;
                boolean previousPredicate = this.predicatePosition;
                boolean previousReject = this.rejectPosition;
                this.inWhere = true;
                this.predicatePosition = true;
                this.rejectPosition = true;
                try {
                    return rebuild(where);
                } finally {
                    this.inWhere = previousWhere;
                    this.predicatePosition = previousPredicate;
                    this.rejectPosition = previousReject;
                }
            }
            if (this.inWhere && this.predicatePosition &&
                node instanceof CaseExpression caseExpression && isBoolean(caseExpression)) {
                Expression expression = (Expression) rebuildValue(caseExpression);
                Expression wrapped = new Equals(expression,
                                                new True(caseExpression.position()),
                                                caseExpression.position());
                this.synthetic.add(wrapped);
                return wrapped;
            }
            if (this.inWhere && this.rejectPosition && node instanceof Equals equals) {
                Expression lhs = inline(equals.lhs());
                Expression rhs = inline(equals.rhs());
                if (same(lhs, rhs)) {
                    // A property comparison is already rendered correctly by
                    // the translator (and stays false for NaN); only a plain
                    // variable whose type cannot hold NaN needs the null check.
                    if (lhs instanceof Variable variable && !mayBeFloating(variable)) {
                        Expression wrapped = new IsNotNull(variable, equals.position());
                        this.synthetic.add(wrapped);
                        return wrapped;
                    }
                }
                return inlinedEquals(equals, lhs, rhs);
            }
            if (this.inWhere && this.rejectPosition &&
                node instanceof In in && in.rhs() instanceof ListLiteral list) {
                Expression rewritten = rewriteMembership(in, list);
                if (rewritten != null) {
                    return rewritten;
                }
            }
            if (node instanceof Ands || node instanceof Ors) {
                return rebuildJunction(node);
            }
            if (node instanceof Not) {
                return rebuildNot(node);
            }
            // Collections keep the current position because a junction's
            // operand set carries its operands; value nodes reset it below.
            if (node instanceof scala.collection.immutable.Set<?> set) {
                return copySet(set);
            }
            if (node instanceof scala.collection.IndexedSeq<?> indexedSeq) {
                return copyIndexedSeq(indexedSeq);
            }
            if (node instanceof Seq<?> seq) {
                return copySeq(seq);
            }
            return copyValue(node);
        }

        private Object rebuildJunction(Object node) throws Exception {
            boolean previousPredicate = this.predicatePosition;
            boolean previousReject = this.rejectPosition;
            this.predicatePosition = this.inWhere && previousPredicate;
            this.rejectPosition = this.inWhere && previousReject;
            try {
                return rebuild((Product) node);
            } finally {
                this.predicatePosition = previousPredicate;
                this.rejectPosition = previousReject;
            }
        }

        private Object rebuildNot(Object node) throws Exception {
            boolean previousPredicate = this.predicatePosition;
            boolean previousReject = this.rejectPosition;
            // NOT null is null, so a self rewrite is not safe here; a CASE
            // wrapped in "= true" keeps its value through NOT.
            this.predicatePosition = this.inWhere && previousPredicate;
            this.rejectPosition = false;
            try {
                return rebuild((Product) node);
            } finally {
                this.predicatePosition = previousPredicate;
                this.rejectPosition = previousReject;
            }
        }

        private Object rebuildValue(Object node) throws Exception {
            boolean previousPredicate = this.predicatePosition;
            boolean previousReject = this.rejectPosition;
            this.predicatePosition = false;
            this.rejectPosition = false;
            try {
                return rebuild((Product) node);
            } finally {
                this.predicatePosition = previousPredicate;
                this.rejectPosition = previousReject;
            }
        }

        private Object copyValue(Object node) throws Exception {
            boolean previousPredicate = this.predicatePosition;
            boolean previousReject = this.rejectPosition;
            this.predicatePosition = false;
            this.rejectPosition = false;
            try {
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
                if (node instanceof Product product) {
                    return rebuild(product);
                }
                return node;
            } finally {
                this.predicatePosition = previousPredicate;
                this.rejectPosition = previousReject;
            }
        }

        private Expression rewriteMembership(In in, ListLiteral list) {
            Expression lhs = inline(in.lhs());
            List<Expression> remaining = new ArrayList<>();
            boolean self = false;
            scala.collection.Iterator<?> iterator = list.expressions().iterator();
            while (iterator.hasNext()) {
                Expression element = inline((Expression) iterator.next());
                if (same(lhs, element)) {
                    self = true;
                } else if (element instanceof Literal || element instanceof Parameter) {
                    remaining.add(element);
                } else {
                    // Another variable or property in the list is still
                    // unsupported by the translator, so leave the list alone.
                    return null;
                }
            }
            if (!self) {
                return null;
            }
            List<Expression> alternatives = new ArrayList<>();
            Expression first;
            if (lhs instanceof Property) {
                // The translator renders a property self equality itself, and
                // it stays false for NaN.
                first = new Equals(lhs, lhs, in.position());
            } else if (lhs instanceof Variable variable && !mayBeFloating(variable)) {
                first = new IsNotNull(variable, in.position());
            } else {
                // A variable that may hold NaN, or an unknown expression,
                // cannot use IS NOT NULL here.
                return null;
            }
            alternatives.add(first);
            this.synthetic.add(first);
            for (Expression element : remaining) {
                Equals equality = new Equals(lhs, element, in.position());
                alternatives.add(equality);
                this.synthetic.add(equality);
            }
            if (alternatives.size() == 1) {
                return first;
            }
            // The parser normalizes OR chains to Ors; the translator does not
            // handle the binary Or node.
            Ors ors = new Ors(JavaConverters.asScalaBuffer(alternatives).toSet(), in.position());
            this.synthetic.add(ors);
            return ors;
        }

        private void registerAliases(With with) {
            scala.collection.Iterator<ReturnItem> iterator = with.returnItems().items().iterator();
            while (iterator.hasNext()) {
                ReturnItem item = iterator.next();
                if (item instanceof AliasedReturnItem aliased) {
                    this.aliases.put(aliased.variable().name(), inline(aliased.expression()));
                }
            }
        }

        private Expression inline(Expression expression) {
            Expression result = expression;
            Set<String> seen = new HashSet<>();
            while (result instanceof Variable variable && this.aliases.containsKey(variable.name()) &&
                   seen.add(variable.name())) {
                result = this.aliases.get(variable.name());
            }
            return result;
        }

        private Expression inlinedEquals(Equals equals, Expression lhs,
                                        Expression rhs) throws Exception {
            if (lhs != equals.lhs() || rhs != equals.rhs()) {
                return new Equals(lhs, rhs, equals.position());
            }
            return (Expression) rebuildValue(equals);
        }

        private boolean mayBeFloating(Expression expression) {
            Option<CypherType> type = this.types.get(expression);
            if (type.isEmpty()) {
                return true;
            }
            CypherType actual = type.get();
            return actual instanceof AnyType || actual instanceof FloatType;
        }

        private Object copySet(scala.collection.immutable.Set<?> set) throws Exception {
            List<Object> copies = new ArrayList<>(set.size());
            boolean changed = false;
            scala.collection.Iterator<?> iterator = set.iterator();
            while (iterator.hasNext()) {
                Object element = iterator.next();
                Object copied = copy(element);
                changed |= copied != element;
                copies.add(copied);
            }
            if (!changed) {
                return set;
            }
            return JavaConverters.asScalaBuffer(copies).toSet();
        }

        private Object copyIndexedSeq(scala.collection.IndexedSeq<?> seq) throws Exception {
            List<Object> copies = new ArrayList<>(seq.size());
            boolean changed = false;
            scala.collection.Iterator<?> iterator = seq.iterator();
            while (iterator.hasNext()) {
                Object element = iterator.next();
                Object copied = copy(element);
                changed |= copied != element;
                copies.add(copied);
            }
            if (!changed) {
                return seq;
            }
            return scala.collection.immutable.IndexedSeq$.MODULE$.apply(
                    JavaConverters.asScalaBuffer(copies));
        }

        private Object copySeq(Seq<?> seq) throws Exception {
            List<Object> copies = new ArrayList<>(seq.size());
            boolean changed = false;
            scala.collection.Iterator<?> iterator = seq.iterator();
            while (iterator.hasNext()) {
                Object element = iterator.next();
                Object copied = copy(element);
                changed |= copied != element;
                copies.add(copied);
            }
            if (!changed) {
                return seq;
            }
            return JavaConverters.asScalaBuffer(copies).toList();
        }

        private Object rebuild(Product product) throws Exception {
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

        private boolean isBoolean(Expression expression) {
            Option<CypherType> type = this.types.get(expression);
            return type.isDefined() && BooleanType$.MODULE$.instance().equals(type.get());
        }

        private static boolean same(Expression left, Expression right) {
            return left.getClass() == right.getClass() &&
                   left.asCanonicalStringVal().equals(right.asCanonicalStringVal());
        }
    }
}
