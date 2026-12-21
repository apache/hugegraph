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
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.v9_0.ast.Where;
import org.opencypher.v9_0.expressions.Ands;
import org.opencypher.v9_0.expressions.CaseExpression;
import org.opencypher.v9_0.expressions.Equals;
import org.opencypher.v9_0.expressions.Expression;
import org.opencypher.v9_0.expressions.False;
import org.opencypher.v9_0.expressions.GreaterThan;
import org.opencypher.v9_0.expressions.GreaterThanOrEqual;
import org.opencypher.v9_0.expressions.LessThan;
import org.opencypher.v9_0.expressions.LessThanOrEqual;
import org.opencypher.v9_0.expressions.Not;
import org.opencypher.v9_0.expressions.Ors;
import org.opencypher.v9_0.expressions.Property;
import org.opencypher.v9_0.expressions.True;
import org.opencypher.v9_0.expressions.Variable;
import org.opencypher.v9_0.expressions.Xor;
import org.opencypher.v9_0.util.InputPosition;
import org.opencypher.v9_0.util.symbols.BooleanType$;
import org.opencypher.v9_0.util.symbols.CypherType;
import org.slf4j.Logger;

import scala.Option;
import scala.Product;
import scala.Some;
import scala.Tuple2;
import scala.collection.JavaConverters;
import scala.collection.Seq;

/**
 * Rewrites WHERE predicates that the cypher-for-gremlin translator evaluates
 * without three-valued logic.
 * <p>
 * The translator evaluates XOR correctly as a value, including null, but its
 * WHERE walker has no XOR case and falls back to checking that the value is
 * not null, so a computed {@code false} keeps the row. It also lowers NOT to
 * Gremlin {@code not()}, which cannot tell {@code false} from {@code null}.
 * Identity rewrites such as {@code (a.k > 3) XOR false} and
 * {@code NOT (NOT (a.k > 3))} therefore keep rows the base predicate rejects.
 * <p>
 * The rewrites below only touch predicate position (the WHERE root and
 * AND/OR/NOT operands), where a row is kept exactly when the predicate is
 * {@code true}: XOR becomes {@code XOR = true}, NOT over XOR becomes
 * {@code XOR = false}, and double negation is eliminated. A bare boolean
 * variable or CASE in predicate position has the same non-null fallback,
 * so it becomes {@code = true}, and NOT over it becomes {@code = false}.
 * A bare boolean property takes the XOR flip instead,
 * {@code (a.flag XOR false) = true} and {@code (a.flag XOR true) = true}
 * under NOT, because {@code a.flag = true} folds into a
 * {@code has('flag', eq(true))} index lookup that throws when the property
 * has no secondary index. The parser normalizes double negation over an ordering
 * comparison to NOT over the inverse comparison, so that form is flipped
 * as a value with XOR instead of using Gremlin {@code not()}.
 * Value position is left alone, because the translator already evaluates
 * boolean values with three-valued logic there. Other NOT forms are also
 * left alone, including their operands: rewriting inside a NOT that stays
 * Gremlin {@code not()} would turn a null operand into no match, and
 * {@code not()} would then keep the row.
 */
public final class CypherPredicateRewrites {

    private static final Logger logger = getLogger(CypherPredicateRewrites.class);

    private CypherPredicateRewrites() {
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

            Rewrite rewrite = new Rewrite();
            Object statement = rewrite.copy(ast.statement(), false);
            if (!rewrite.changed) {
                return;
            }
            @SuppressWarnings("unchecked")
            scala.collection.immutable.Map<Expression, CypherType> types =
                    (scala.collection.immutable.Map<Expression, CypherType>) typesField.get(ast);
            Object updated = carryTypes(types, rewrite.copies);
            for (Expression expression : rewrite.synthetic) {
                updated = ((scala.collection.immutable.Map<Expression, CypherType>) updated).$plus(
                        new Tuple2<>(expression, BooleanType$.MODULE$.instance()));
            }
            typesField.set(ast, updated);
            statementField.set(ast, statement);
        } catch (Exception | LinkageError e) {
            logger.warn("Failed to rewrite WHERE predicates, keeping the parsed statement", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Object carryTypes(
            scala.collection.immutable.Map<Expression, CypherType> types,
            Map<Object, Object> copies) {
        scala.collection.immutable.Map<Expression, CypherType> carried = types;
        for (Map.Entry<Object, Object> pair : copies.entrySet()) {
            if (pair.getKey() == pair.getValue()) {
                continue;
            }
            Option<CypherType> type = types.get((Expression) pair.getKey());
            if (type.isDefined()) {
                carried = carried.$plus(new Tuple2<>((Expression) pair.getValue(), type.get()));
            }
        }
        return carried;
    }

    private static final class Rewrite {

        // Nodes created by this rewrite get a BOOLEAN type entry; the
        // translator looks the predicate type up while building the traversal.
        private final List<Expression> synthetic = new ArrayList<>();
        private final Map<Object, Object> copies = new IdentityHashMap<>();
        private boolean changed;

        private Object copy(Object node, boolean predicate) throws Exception {
            Object copied = copyNode(node, predicate);
            if (node instanceof Expression) {
                this.copies.put(node, copied);
                this.changed |= copied != node;
            }
            return copied;
        }

        private Object copyNode(Object node, boolean predicate) throws Exception {
            if (node == null || node instanceof String || node instanceof Number ||
                node instanceof Boolean || node instanceof Character) {
                return node;
            }
            if (node instanceof Where where) {
                Expression expression = (Expression) copy(where.expression(), true);
                if (expression == where.expression()) {
                    return where;
                }
                return new Where(expression, where.position());
            }
            if (predicate && node instanceof Xor xor) {
                return equalsValue((Expression) copy(xor, false), true, xor.position());
            }
            if (predicate && node instanceof Property property) {
                return xorFlip((Expression) copy(property, false), false,
                               property.position());
            }
            if (predicate && (node instanceof Variable ||
                              node instanceof CaseExpression)) {
                return equalsValue((Expression) copy(node, false), true,
                                   ((Expression) node).position());
            }
            if (predicate && node instanceof Not not) {
                return rewriteNot(not);
            }
            if (predicate && (node instanceof Ands || node instanceof Ors)) {
                return rebuildJunction((Product) node);
            }
            if (node instanceof Option<?> option) {
                if (!option.isEmpty()) {
                    Object value = option.get();
                    Object copied = copy(value, false);
                    if (copied != value) {
                        return new Some<>(copied);
                    }
                }
                return node;
            }
            if (node instanceof scala.collection.immutable.Set<?> set) {
                return copySet(set, predicate);
            }
            if (node instanceof scala.collection.IndexedSeq<?> indexedSeq) {
                return copyIndexedSeq(indexedSeq);
            }
            if (node instanceof Seq<?> seq) {
                return copySeq(seq);
            }
            if (node instanceof Tuple2<?, ?> tuple) {
                Object first = copy(tuple._1(), false);
                Object second = copy(tuple._2(), false);
                return first == tuple._1() && second == tuple._2() ? node :
                       new Tuple2<>(first, second);
            }
            if (node instanceof Product product) {
                return rebuild(product);
            }
            return node;
        }

        private Expression rewriteNot(Not not) throws Exception {
            Expression child = not.rhs();
            if (child instanceof Not inner) {
                // NOT (NOT (P)) is P, including when P is null.
                return (Expression) copy(inner.rhs(), true);
            }
            if (child instanceof Xor xor) {
                return equalsValue((Expression) copy(xor, false), false, not.position());
            }
            if (child instanceof GreaterThan || child instanceof GreaterThanOrEqual ||
                child instanceof LessThan || child instanceof LessThanOrEqual) {
                // Flip the evaluated comparison with XOR: true becomes false,
                // false becomes true, and null stays null. Comparing the
                // comparison to false directly does not evaluate it as a
                // value in the translator, and an inverse comparison would
                // change the NaN case, where Cypher comparisons are false
                // rather than null.
                return xorFlip((Expression) copy(child, false), true, not.position());
            }
            if (child instanceof Property) {
                return xorFlip((Expression) copy(child, false), true, not.position());
            }
            if (child instanceof Variable || child instanceof CaseExpression) {
                return equalsValue((Expression) copy(child, false), false, not.position());
            }
            // Other NOT forms keep the translator's not() lowering, so the
            // child is copied as a value: rewriting its operands with
            // = true / = false would turn null into no match, which not()
            // then inverts into keeping the row.
            Expression copied = (Expression) copy(child, false);
            return copied == child ? not : new Not(copied, not.position());
        }

        // (value XOR flip) = true keeps a row exactly when value is true
        // (flip=false) or false (flip=true), and drops it when value is
        // null, without folding a bare property into an index lookup.
        private Expression xorFlip(Expression value, boolean flip,
                                   InputPosition position) {
            Expression literal = flip ? new True(position) : new False(position);
            Xor xor = new Xor(value, literal, position);
            this.synthetic.add(xor);
            this.synthetic.add(literal);
            return equalsValue(xor, true, position);
        }

        private Expression equalsValue(Expression value, boolean expected,
                                       InputPosition position) {
            Expression literal = expected ? new True(position) : new False(position);
            Equals equals = new Equals(value, literal, position);
            this.synthetic.add(equals);
            this.synthetic.add(literal);
            return equals;
        }

        private Object rebuildJunction(Product node) throws Exception {
            int arity = node.productArity();
            Object[] elements = new Object[arity];
            boolean changed = false;
            for (int i = 0; i < arity; i++) {
                Object element = node.productElement(i);
                Object copied = copy(element, true);
                changed |= copied != element;
                elements[i] = copied;
            }
            if (!changed) {
                return node;
            }
            return construct(node, elements);
        }

        private Object rebuild(Product product) throws Exception {
            int arity = product.productArity();
            Object[] elements = new Object[arity];
            boolean changed = false;
            for (int i = 0; i < arity; i++) {
                Object element = product.productElement(i);
                Object copied = copy(element, false);
                changed |= copied != element;
                elements[i] = copied;
            }
            if (!changed) {
                return product;
            }
            return construct(product, elements);
        }

        private static Object construct(Product product, Object[] elements) throws Exception {
            int arity = product.productArity();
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

        private Object copySet(scala.collection.immutable.Set<?> set, boolean predicate)
                throws Exception {
            List<Object> copies = new ArrayList<>(set.size());
            boolean changed = false;
            scala.collection.Iterator<?> iterator = set.iterator();
            while (iterator.hasNext()) {
                Object element = iterator.next();
                Object copied = copy(element, predicate);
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
                Object copied = copy(element, false);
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
                Object copied = copy(element, false);
                changed |= copied != element;
                copies.add(copied);
            }
            if (!changed) {
                return seq;
            }
            return JavaConverters.asScalaBuffer(copies).toList();
        }
    }
}
