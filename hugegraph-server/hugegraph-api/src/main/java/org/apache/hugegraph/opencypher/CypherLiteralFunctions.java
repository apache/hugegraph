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
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import org.opencypher.gremlin.translation.CypherAst;
import org.opencypher.v9_0.ast.Return;
import org.opencypher.v9_0.expressions.CaseExpression;
import org.opencypher.v9_0.expressions.DoubleLiteral;
import org.opencypher.v9_0.expressions.Equals;
import org.opencypher.v9_0.expressions.Expression;
import org.opencypher.v9_0.expressions.False;
import org.opencypher.v9_0.expressions.FilterExpression;
import org.opencypher.v9_0.expressions.FunctionInvocation;
import org.opencypher.v9_0.expressions.ListComprehension;
import org.opencypher.v9_0.expressions.PatternComprehension;
import org.opencypher.v9_0.expressions.IntegerLiteral;
import org.opencypher.v9_0.expressions.ListLiteral;
import org.opencypher.v9_0.expressions.Null;
import org.opencypher.v9_0.expressions.Parameter;
import org.opencypher.v9_0.expressions.StringLiteral;
import org.opencypher.v9_0.expressions.True;
import org.opencypher.v9_0.util.InputPosition;
import org.opencypher.v9_0.util.symbols.AnyType;
import org.opencypher.v9_0.util.symbols.CypherType;
import org.slf4j.Logger;

import scala.Option;
import scala.Product;
import scala.Some;
import scala.Tuple2;
import scala.collection.JavaConverters;
import scala.collection.Seq;

/**
 * Rewrites Cypher literal functions that the cypher-for-gremlin translator
 * implements incorrectly or does not implement.
 * <p>
 * The translator's function list is fixed inside its own dependency, so the
 * supported calls are folded into the parsed statement right before
 * translation. Temporal constructors, {@code size}, {@code split} and
 * {@code substring} results become synthetic bound parameters; {@code size}
 * of null and list equality become {@code Null}, {@code True} or {@code False}
 * literals. Calls that cannot be folded are left in place and keep the
 * translator's original behavior.
 */
public final class CypherLiteralFunctions {

    private static final Logger logger = getLogger(CypherLiteralFunctions.class);

    private static final String DATE = "date";
    private static final String DATETIME = "datetime";
    private static final String LOCALDATETIME = "localdatetime";
    private static final String SIZE = "size";
    private static final String SPLIT = "split";
    private static final String SUBSTRING = "substring";
    private static final Object NOT_LITERAL = new Object();

    // Two leading spaces keep the prefix away from ordinary parameter names;
    // backtick-escaped Cypher parameters can still carry it, so generated
    // names skip every one the request already occupies.
    private static final String SYNTHETIC_PREFIX = "  cypher.fold.";

    private CypherLiteralFunctions() {
    }

    /**
     * Folds the supported literal function calls in the parsed statement and
     * returns the effective request parameters for translation: the same
     * instance when nothing was folded, a copy carrying the synthetic
     * bindings otherwise. The parsed statement is only replaced when the
     * rewrite completed without errors, so a fold failure leaves the query
     * exactly as it was parsed. The inferred types of the rebuilt expressions
     * are carried over with the statement.
     */
    public static Map<String, Object> fold(CypherAst ast, Map<String, Object> parameters) {
        return fold(ast, parameters, Collections.emptySet());
    }

    /**
     * Folds the supported literal function calls and keeps the original
     * nullness of request parameters, which normalization replaces with the
     * translator's sentinel string.
     */
    public static Map<String, Object> fold(CypherAst ast, Map<String, Object> parameters,
                                           Set<String> nullParameters) {
        LiteralFold fold = new LiteralFold(parameters, nullParameters);
        try {
            Field statementField = CypherAst.class.getDeclaredField("statement");
            Field parametersField = CypherAst.class.getDeclaredField("parameters");
            Field typesField = CypherAst.class.getDeclaredField("expressionTypes");
            statementField.setAccessible(true);
            parametersField.setAccessible(true);
            typesField.setAccessible(true);

            Object folded = fold.copy(ast.statement());
            if (!fold.changed) {
                return parameters;
            }
            Object merged = mergeParameters(parametersField.get(ast), fold.bindings);
            Object types = carryTypes(typesField.get(ast), fold.copies);
            statementField.set(ast, folded);
            parametersField.set(ast, merged);
            typesField.set(ast, types);
        } catch (Exception | LinkageError e) {
            logger.warn("Failed to fold literal functions, keeping the parsed statement", e);
            return parameters;
        }
        Map<String, Object> effective = new LinkedHashMap<>(parameters);
        effective.putAll(fold.bindings);
        return effective;
    }

    @SuppressWarnings("unchecked")
    private static Object mergeParameters(Object parameters, Map<String, Object> bindings) {
        scala.collection.immutable.Map<String, Object> merged =
                (scala.collection.immutable.Map<String, Object>) parameters;
        for (Map.Entry<String, Object> binding : bindings.entrySet()) {
            merged = merged.$plus(new Tuple2<>(binding.getKey(), binding.getValue()));
        }
        return merged;
    }

    /**
     * Returns the expression type map extended with the types of the rebuilt
     * expressions, so a statement the fold touched still finds the type of
     * every expression, for example the valueMap() decision for a RETURN
     * item that holds a node or relationship.
     */
    @SuppressWarnings("unchecked")
    private static Object carryTypes(Object types, Map<Object, Object> copies) {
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
        return carried;
    }

    /**
     * Returns a copy of the given parameters in which folded values
     * are replaced by a printable constructor form, so the string translation
     * stays executable Groovy instead of rendering a date through toString.
     */
    public static Map<String, Object> explainParameters(Map<String, Object> parameters) {
        boolean folded = false;
        for (String name : parameters.keySet()) {
            if (name.startsWith(SYNTHETIC_PREFIX)) {
                folded = true;
                break;
            }
        }
        if (!folded) {
            return parameters;
        }
        Map<String, Object> explainable = new LinkedHashMap<>(parameters);
        for (Map.Entry<String, Object> entry : explainable.entrySet()) {
            if (entry.getKey().startsWith(SYNTHETIC_PREFIX) &&
                entry.getValue() instanceof Date date) {
                entry.setValue(new GroovyDate(date));
            }
        }
        return explainable;
    }

    /**
     * Renders a folded date value as an explicit constructor so that the EXPLAIN
     * translation of the string writer stays valid Groovy.
     */
    private static final class GroovyDate {

        private final Date date;

        private GroovyDate(Date date) {
            this.date = date;
        }

        @Override
        public String toString() {
            return "new Date(" + this.date.getTime() + "L)";
        }
    }

    private static final class LiteralFold {

        private final Map<String, Object> parameters;
        private final Set<String> nullParameters;
        private final Map<String, Object> bindings = new LinkedHashMap<>();
        // Identity pairs of every visited expression and its rebuilt copy;
        // the inferred types travel to the copies after the fold.
        private final Map<Object, Object> copies = new IdentityHashMap<>();
        // One clock read per statement: the bare constructors of a query
        // derive from a single instant.
        private final Instant now = Instant.now();
        private boolean changed = false;
        private boolean inReturnClause = false;
        private boolean inListComprehension = false;
        private boolean inSubjectCaseExpression = false;
        private int counter = 0;

        private LiteralFold(Map<String, Object> parameters, Set<String> nullParameters) {
            this.parameters = parameters;
            this.nullParameters = nullParameters;
        }

        /**
         * Returns a copy of the node with literal function calls folded in, or
         * the same instance when the subtree does not change. Subtrees that
         * cannot be rebuilt are shared with the original statement, so the
         * copy stays minimal.
         */
        private Object copy(Object node) throws Exception {
            Object copied = copyNode(node);
            if (node instanceof Expression) {
                this.copies.put(node, copied);
                this.changed |= copied != node;
            }
            return copied;
        }

        private Object copyNode(Object node) throws Exception {
            if (node == null || node instanceof String || node instanceof Number ||
                node instanceof Boolean || node instanceof Character) {
                return node;
            }
            if (node instanceof Return returnClause) {
                // A folded literal projected by WITH can make the translator
                // drop a later WHERE filter on that alias, so list equality is
                // folded only in RETURN items.
                boolean previous = this.inReturnClause;
                this.inReturnClause = true;
                try {
                    return rebuild(returnClause);
                } finally {
                    this.inReturnClause = previous;
                }
            }
            if (node instanceof PatternComprehension) {
                // Its constructor takes an additional outerScope argument, so
                // rebuilding it is not supported; leave the subtree untouched.
                return node;
            }
            if (node instanceof ListComprehension || node instanceof FilterExpression) {
                // A comprehension or filter predicate is not a RETURN item;
                // a folded list equality there can turn into a pass-through
                // filter in the translator.
                boolean previous = this.inReturnClause;
                boolean previousInListComprehension = this.inListComprehension;
                this.inReturnClause = false;
                if (node instanceof ListComprehension) {
                    // Folding split() as the list of a comprehension turns it
                    // into a parameter list whose WHERE the translator drops;
                    // keep split() unfolded inside list comprehensions.
                    this.inListComprehension = true;
                }
                try {
                    return copyGeneric(node);
                } finally {
                    this.inReturnClause = previous;
                    this.inListComprehension = previousInListComprehension;
                }
            }
            if (node instanceof CaseExpression caseExpression &&
                caseExpression.expression().isDefined()) {
                // Folding a literal inside a simple CASE moves the translator
                // onto a choose/option path that needs TraversalOptionParent.Pick,
                // which TinkerPop 3.8 does not provide. Leave the subtree as parsed.
                boolean previous = this.inSubjectCaseExpression;
                this.inSubjectCaseExpression = true;
                try {
                    return copyGeneric(node);
                } finally {
                    this.inSubjectCaseExpression = previous;
                }
            }
            if (node instanceof Equals equals) {
                Object folded = foldListEquality(equals);
                if (folded != null) {
                    return folded;
                }
            }
            if (node instanceof FunctionInvocation functionInvocation) {
                Object folded = foldCall(functionInvocation);
                if (folded != null) {
                    return folded;
                }
            }
            return copyGeneric(node);
        }

        private Object copyGeneric(Object node) throws Exception {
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
                return first == tuple._1() && second == tuple._2() ? node : new Tuple2<>(first, second);
            }
            if (node instanceof Product matchedProduct) {
                return rebuild(matchedProduct);
            }
            return node;
        }

        private Object foldCall(FunctionInvocation call) {
            // Function names resolve case-insensitively, like the parser and
            // the translator do, so match the lower-case spelling.
            String name = call.name().toLowerCase(Locale.ROOT);
            if (call.distinct() || !call.namespace().parts().isEmpty()) {
                return null;
            }
            if (DATE.equals(name) || DATETIME.equals(name) || LOCALDATETIME.equals(name)) {
                return foldTemporal(call, name);
            }
            if (SIZE.equals(name)) {
                return this.inSubjectCaseExpression ? null : foldSize(call);
            }
            if (SPLIT.equals(name)) {
                if (this.inListComprehension || this.inSubjectCaseExpression) {
                    return null;
                }
                return foldSplit(call);
            }
            if (SUBSTRING.equals(name)) {
                return this.inSubjectCaseExpression ? null : foldSubstring(call);
            }
            return null;
        }

        private Object foldTemporal(FunctionInvocation call, String name) {
            Seq<?> arguments = call.args();
            Date value;
            if (arguments.isEmpty()) {
                value = currentValue(name);
            } else if (arguments.size() == 1) {
                String literal = literalOf(arguments.head());
                if (literal == null) {
                    return null;
                }
                value = parse(name, literal);
                if (value == null) {
                    return null;
                }
            } else {
                return null;
            }
            return binding(name, value, call.position());
        }

        private Object foldSize(FunctionInvocation call) {
            Seq<?> arguments = call.args();
            if (arguments.size() != 1) {
                return null;
            }
            Object value = literalValue(arguments.head());
            if (value == NOT_LITERAL) {
                return null;
            }
            if (value == null) {
                // A Null literal in WHERE/WITH is compared as a constant and
                // can pass every row; only fold size(null) in RETURN items.
                return this.inReturnClause ? new Null(call.position()) : null;
            }
            if (value instanceof String string) {
                return binding(SIZE, (long) string.codePointCount(0, string.length()), call.position());
            }
            if (value instanceof List<?> list) {
                return binding(SIZE, (long) list.size(), call.position());
            }
            return null;
        }

        private Object foldSplit(FunctionInvocation call) {
            Seq<?> arguments = call.args();
            if (arguments.size() != 2) {
                return null;
            }
            Object source = literalValue(arguments.apply(0));
            Object delimiter = literalValue(arguments.apply(1));
            if (!(source instanceof String sourceString) ||
                !(delimiter instanceof String delimiterString) ||
                delimiterString.isEmpty()) {
                return null;
            }
            List<String> parts = Arrays.asList(
                    sourceString.split(Pattern.quote(delimiterString), -1));
            return binding(SPLIT, parts, call.position());
        }

        private Object foldSubstring(FunctionInvocation call) {
            Seq<?> arguments = call.args();
            if (arguments.size() != 2 && arguments.size() != 3) {
                return null;
            }
            Object source = literalValue(arguments.apply(0));
            Object startValue = literalValue(arguments.apply(1));
            Object lengthValue = arguments.size() == 3 ? literalValue(arguments.apply(2)) : null;
            if (!(source instanceof String string) ||
                !(startValue instanceof Integer || startValue instanceof Long) ||
                (arguments.size() == 3 &&
                 !(lengthValue instanceof Integer || lengthValue instanceof Long))) {
                return null;
            }
            long startValueLong = ((Number) startValue).longValue();
            if (startValueLong < 0 || startValueLong > Integer.MAX_VALUE) {
                return null;
            }
            int codePoints = string.codePointCount(0, string.length());
            int start = (int) startValueLong;
            int end = codePoints;
            if (lengthValue instanceof Integer || lengthValue instanceof Long) {
                long length = ((Number) lengthValue).longValue();
                if (length < 0 || length > Integer.MAX_VALUE) {
                    return null;
                }
                end = (int) Math.min((long) codePoints, (long) start + length);
            }
            if (start >= codePoints || end <= start) {
                return binding(SUBSTRING, "", call.position());
            }
            int startOffset = string.offsetByCodePoints(0, start);
            int endOffset = string.offsetByCodePoints(0, end);
            return binding(SUBSTRING, string.substring(startOffset, endOffset), call.position());
        }

        private Object foldListEquality(Equals equals) {
            if (!this.inReturnClause || this.inSubjectCaseExpression) {
                return null;
            }
            if (!(equals.lhs() instanceof ListLiteral left) ||
                !(equals.rhs() instanceof ListLiteral right)) {
                return null;
            }
            List<Object> leftValues = literalValues(left.expressions());
            List<Object> rightValues = literalValues(right.expressions());
            if (leftValues == null || rightValues == null) {
                return null;
            }
            if (leftValues.size() != rightValues.size()) {
                return new False(equals.position());
            }
            boolean unknown = false;
            for (int index = 0; index < leftValues.size(); index++) {
                Object leftValue = leftValues.get(index);
                Object rightValue = rightValues.get(index);
                if (leftValue == null || rightValue == null) {
                    unknown = true;
                    continue;
                }
                if ((leftValue instanceof Number && !isSupportedNumber(leftValue)) ||
                    (rightValue instanceof Number && !isSupportedNumber(rightValue))) {
                    // longValue() would truncate BigInteger-like parameters;
                    // leave those comparisons to the translator.
                    return null;
                }
                if (!valueEquals(leftValue, rightValue)) {
                    return new False(equals.position());
                }
            }
            return unknown ? new Null(equals.position()) : new True(equals.position());
        }

        private List<Object> literalValues(Seq<?> expressions) {
            List<Object> values = new ArrayList<>(expressions.size());
            for (int index = 0; index < expressions.size(); index++) {
                Object value = literalValue(expressions.apply(index));
                // Only simple values can be compared here.  Map and list
                // values have Cypher numeric/structural equality that
                // Objects.equals does not model, so leave them to the
                // translator.
                if (value != null && !(value instanceof String) &&
                    !(value instanceof Boolean) && !(value instanceof Number)) {
                    return null;
                }
                values.add(value);
            }
            return values;
        }

        private static boolean isSupportedNumber(Object value) {
            if (value instanceof Integer || value instanceof Long) {
                return true;
            }
            if (value instanceof Float floatValue) {
                return Float.isFinite(floatValue);
            }
            if (value instanceof Double doubleValue) {
                return Double.isFinite(doubleValue);
            }
            return false;
        }

        private boolean valueEquals(Object left, Object right) {
            if (left instanceof Number leftNumber && right instanceof Number rightNumber) {
                // Integer values above 2^53 round to the same double, so compare
                // them exactly unless one side is a floating-point value.
                if (leftNumber instanceof Float || leftNumber instanceof Double ||
                    rightNumber instanceof Float || rightNumber instanceof Double) {
                    // Compare the exact decimal values instead of rounding the
                    // integer side to double (9007199254740993 would otherwise
                    // equal 9007199254740992.0).
                    return toBigDecimal(leftNumber).compareTo(toBigDecimal(rightNumber)) == 0;
                }
                return leftNumber.longValue() == rightNumber.longValue();
            }
            return Objects.equals(left, right);
        }

        private static BigDecimal toBigDecimal(Number number) {
            if (number instanceof Float || number instanceof Double) {
                // new BigDecimal(double) keeps the exact binary value; valueOf
                // uses the shortest decimal spelling and can compare equal to
                // a different integer for large values.
                return new BigDecimal(number.doubleValue());
            }
            return BigDecimal.valueOf(number.longValue());
        }

        private Object literalValue(Object argument) {
            if (argument instanceof StringLiteral stringLiteral) {
                return stringLiteral.value();
            }
            if (argument instanceof IntegerLiteral integerLiteral) {
                return integerLiteral.value();
            }
            if (argument instanceof DoubleLiteral doubleLiteral) {
                return doubleLiteral.value();
            }
            if (argument instanceof True) {
                return Boolean.TRUE;
            }
            if (argument instanceof False) {
                return Boolean.FALSE;
            }
            if (argument instanceof Null) {
                return null;
            }
            if (argument instanceof ListLiteral listLiteral) {
                List<Object> values = new ArrayList<>();
                scala.collection.Iterator<?> iterator = listLiteral.expressions().iterator();
                while (iterator.hasNext()) {
                    Object value = literalValue(iterator.next());
                    if (value == NOT_LITERAL) {
                        return NOT_LITERAL;
                    }
                    values.add(value);
                }
                return values;
            }
            if (argument instanceof Parameter matchedParameter) {
                String name = matchedParameter.name();
                if (this.parameters.containsKey(name)) {
                    return this.nullParameters.contains(name) ? null : this.parameters.get(name);
                }
            }
            return NOT_LITERAL;
        }

        private Parameter binding(String name, Object value, InputPosition position) {
            String binding = nextBindingName(name);
            this.bindings.put(binding, value);
            return new Parameter(binding, AnyType.instance(), position);
        }

        private String nextBindingName(String name) {
            String binding = SYNTHETIC_PREFIX + name + '.' + this.counter++;
            while (this.parameters.containsKey(binding) ||
                   this.bindings.containsKey(binding)) {
                binding = SYNTHETIC_PREFIX + name + '.' + this.counter++;
            }
            return binding;
        }

        private String literalOf(Object argument) {
            if (argument instanceof StringLiteral stringLiteral) {
                return stringLiteral.value();
            }
            if (argument instanceof Parameter matchedParameter) {
                Object bound = this.parameters.get(matchedParameter.name());
                if (bound instanceof String matchedString) {
                    return matchedString;
                }
            }
            return null;
        }

        private Date currentValue(String name) {
            if (DATE.equals(name)) {
                return Date.from(LocalDate.ofInstant(this.now, ZoneId.systemDefault())
                                         .atStartOfDay(ZoneId.systemDefault())
                                         .toInstant());
            }
            return Date.from(this.now);
        }

        private static Date parse(String name, String literal) {
            // ISO parsing reads the fractional part as a fraction of a
            // second, like Cypher and the server's own date parsing do.
            try {
                if (DATE.equals(name)) {
                    return Date.from(LocalDate.parse(literal)
                                         .atStartOfDay(ZoneId.systemDefault())
                                         .toInstant());
                }
                return Date.from(LocalDateTime.parse(literal)
                                     .atZone(ZoneId.systemDefault())
                                     .toInstant());
            } catch (DateTimeParseException e) {
                return null;
            }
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
            return scala.collection.immutable.IndexedSeq$.MODULE$.apply(JavaConverters.asScalaBuffer(copies));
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
    }
}
