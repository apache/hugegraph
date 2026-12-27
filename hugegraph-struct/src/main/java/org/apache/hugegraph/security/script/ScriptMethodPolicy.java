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

package org.apache.hugegraph.security.script;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.codehaus.groovy.ast.ClassNode;
import org.codehaus.groovy.ast.MethodNode;
import org.codehaus.groovy.transform.stc.ExtensionMethodNode;

/** Exact declaring type, method name and parameter types for this dependency version. */
public final class ScriptMethodPolicy {

    static final String HUGEGRAPH_TEXT = "org.apache.hugegraph.traversal.optimize.Text";

    public static final Set<String> TRAVERSAL_STEPS = Set.of(
            "V", "E", "addV", "addE", "has", "hasId", "hasLabel", "hasKey", "hasValue",
            "hasNot", "is", "not", "and", "or", "filter", "map", "flatMap", "constant",
            "out", "in", "both", "outE", "inE", "bothE", "outV", "inV", "bothV", "otherV", "toE", "toV",
            "values", "valueMap", "propertyMap", "elementMap", "properties", "id", "label", "key", "value",
            "count", "sum", "min", "max", "mean", "fold", "unfold", "dedup", "order", "by",
            "limit", "range", "skip", "tail", "sample", "coin", "simplePath", "cyclicPath",
            "path", "tree", "index", "select", "project", "as", "where", "match", "optional", "coalesce",
            "choose", "branch", "option", "union", "local", "repeat", "until", "emit",
            "times", "loops", "group", "groupCount", "aggregate", "store", "cap", "sack",
            "barrier", "identity", "inject", "property", "drop", "from", "to", "sideEffect",
            "math", "timeLimit", "profile", "discard", "mergeV", "mergeE", "element",
            "concat", "asString", "asNumber", "asBool", "any", "all", "none", "asDate",
            "dateAdd", "dateDiff", "length", "toLower", "toUpper", "trim", "lTrim", "rTrim",
            "replace", "split", "substring", "format", "reverse", "combine", "merge",
            "intersect", "difference", "disjunct", "product", "conjoin");

    private final boolean verify;
    private final Set<String> signatures = new HashSet<>();
    private final Map<String, boolean[]> genericParameters = new HashMap<>();

    public ScriptMethodPolicy(ScriptExecutionProfile profile) {
        this(profile, false);
    }

    private void initialize(ScriptExecutionProfile profile) {
        this.allow("java.lang.String", "length", "isEmpty", "equals", "equalsIgnoreCase",
                   "compareTo", "contains", "startsWith", "endsWith", "substring", "trim",
                   "toLowerCase", "toUpperCase", "charAt", "indexOf", "lastIndexOf",
                   "toString", "valueOf", "toCharArray",
                   "strip", "stripLeading", "stripTrailing", "isBlank");
        for (String name : new String[]{"Integer", "Long", "Double", "Float", "Short", "Byte",
                                        "Number", "Boolean", "Character"}) {
            this.allow("java.lang." + name, "intValue", "longValue", "doubleValue", "floatValue",
                       "shortValue", "byteValue", "booleanValue", "charValue", "compareTo",
                       "equals", "toString", "valueOf", "parseInt", "parseLong", "parseDouble");
        }
        this.allow("java.lang.Math", "abs", "min", "max", "floor", "ceil", "round", "sqrt");
        this.allow("java.util.UUID", "toString", "equals", "fromString", "randomUUID");
        for (String type : new String[]{"java.math.BigDecimal", "java.math.BigInteger"}) {
            this.allow(type, "add", "subtract", "multiply", "divide", "remainder",
                       "abs", "negate", "compareTo", "equals", "intValue", "longValue",
                       "doubleValue", "floatValue", "toString", "valueOf",
                       "scale", "precision", "stripTrailingZeros", "toPlainString",
                       "intValueExact", "longValueExact", "toBigInteger");
        }
        this.allow("org.apache.hugegraph.util.Blob", "wrap", "bytes", "equals", "toString", "compareTo");
        this.allow("java.util.Date", "getTime", "setTime", "before", "after", "compareTo", "equals", "toString");
        this.allow("groovy.json.JsonSlurper", "parseText");
        this.allow("groovy.json.JsonOutput", "prettyPrint");
        this.allow("groovy.lang.GString", "toString", "length", "charAt", "subSequence", "plus");
        this.allow("org.codehaus.groovy.runtime.GStringImpl", "toString", "length", "charAt", "subSequence", "plus");
        this.allow("groovy.lang.IntRange", "get", "size", "isEmpty", "contains", "iterator");
        for (String type : ScriptExpressionGuard.CONSTRUCTIBLE_TYPES) {
            try {
                for (Constructor<?> constructor : Class.forName(type).getConstructors()) {
                    List<Class<?>> parameters =
                            Arrays.asList(constructor.getParameterTypes());
                    if (parameters.contains(float.class)) {
                        // Custom load factors can amplify a small initial capacity on each insertion.
                        continue;
                    }
                    if (parameters.contains(java.util.Random.class)) {
                        // BigInteger allocates numBits before post-construction checks.
                        continue;
                    }
                    String parameterNames = Arrays.stream(constructor.getParameterTypes())
                                                  .map(Class::getTypeName)
                                                  .collect(Collectors.joining(","));
                    this.signatures.add(type + "#<init>(" + parameterNames + ")");
                }
            } catch (ClassNotFoundException error) {
                throw new IllegalStateException("Missing data constructor type", error);
            }
        }
        for (String type : new String[]{"java.util.List", "java.util.Collection", "java.util.Map",
                                       "java.util.ArrayList", "java.util.LinkedHashMap",
                                       "java.util.Set", "java.util.Map$Entry"}) {
            this.allow(type, "get", "getOrDefault", "contains", "containsKey", "containsValue",
                       "size", "isEmpty", "indexOf", "lastIndexOf", "keySet", "values",
                       "entrySet", "getKey", "getValue", "iterator", "subList");
            this.allow(type, "add", "put", "putAll", "remove", "set", "clear");
        }
        this.allow("java.util.Iterator", "hasNext", "next");
        this.allow(ScriptDataOperations.class.getName(), "plus", "plusWithTypes", "minus", "multiply", "div", "mod",
                   "power", "integerPower", "compareTo", "equal", "propertyMap", "collect", "getAt", "getAtSafe",
                   "project",
                   "elementProperties",
                   "regexMatches", "regexFind", "regexReplaceAll", "regexReplaceFirst", "regexSplit",
                   "regexText", "regexTexts", "regexArrayTexts", "toJson", "convertReturn", "discard",
                   "checkedData", "checkedMap", "capacity", "constructorArgument",
                   "checkedNumber", "range", "intRange",
                   "bounded", "boundedPlus", "boundedValues", "boundedText", "boundedTexts",
                   "valueOf", "format", "emptyRange", "emptyRangeReceiver");
        this.allow(ScriptDataOperations.BoundedValue.class.getName(),
                   "repeat", "pow", "setScale", "padLeft", "padRight", "center", "multiply", "divide", "plus",
                   "concat", "replace", "addAll");
        this.allowExact(ScriptDataOperations.class.getName(), "toString", Object.class, boolean.class);
        this.allow(ScriptDataOperations.RegexText.class.getName(), "matches", "replaceAll", "replaceFirst", "split");
        this.allow(ScriptExecutionBudget.class.getName(), "check", "deadline");
        this.allow("org.codehaus.groovy.runtime.DefaultGroovyMethods",
                   "getAt", "size", "contains", "isEmpty", "sum", "min", "max");
        this.allow("org.codehaus.groovy.runtime.StringGroovyMethods",
                   "getAt", "size", "contains", "isInteger", "isLong", "isNumber",
                   "toInteger", "toLong", "toDouble", "take", "drop", "plus", "minus",
                   "tokenize", "capitalize", "uncapitalize", "reverse");
        this.allowExact("org.codehaus.groovy.runtime.DefaultGroovyMethods", "next", Number.class);
        this.allowExact("org.codehaus.groovy.runtime.DefaultGroovyMethods", "previous", Number.class);
        this.allow("groovy.lang.Closure", "call");
        this.allow("org.codehaus.groovy.runtime.DefaultGroovyMethods",
                   "collect", "findAll", "find", "any", "every", "each", "eachWithIndex",
                   "inject", "groupBy", "sort", "unique", "reverse", "flatten", "plus", "minus",
                   "putAt", "leftShift", "toList", "toSet", "take", "drop", "collectEntries",
                   "collectMany", "findResults", "count", "collate", "join", "times", "upto", "downto", "step");
        if (profile == ScriptExecutionProfile.STORE_FILTER) {
            this.allow(ScriptElementView.class.getName(), "id", "label", "property", "properties",
                       "getPropertyValue", "getProperty", "hasProperty");
            this.allow(ScriptElementView.PropertyValue.class.getName(), "value");
            this.verifyManifest(profile);
            return;
        }
        Set<String> methods = new HashSet<>(TRAVERSAL_STEPS);
        methods.addAll(Set.of("next", "hasNext", "tryNext", "toList", "toSet", "toBulkSet", "iterate"));
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal",
                   methods.toArray(new String[0]));
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__",
                   TRAVERSAL_STEPS.toArray(new String[0]));
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.Traversal",
                   "next", "hasNext", "tryNext", "toList", "toSet", "toBulkSet", "iterate");
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource",
                   "V", "E", "addV", "addE", "mergeV", "mergeE", "union", "inject",
                   "withBulk", "withPath", "withSideEffect", "withSack");
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.TraversalSource",
                   "withSideEffect");
        this.allowExact("org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal",
                        "with", String.class);
        this.allowExact("org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal",
                        "with", String.class, Object.class);
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.Traverser", "get", "path",
                   "loops", "sack", "bulk");
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.Path", "get", "objects", "labels",
                   "size", "isSimple");
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.P",
                   "eq", "neq", "lt", "lte", "gt", "gte", "inside", "outside", "between",
                   "within", "without", "and", "or", "not", "negate");
        this.allow("org.apache.tinkerpop.gremlin.process.traversal.TextP",
                   "startingWith", "notStartingWith", "endingWith", "notEndingWith",
                   "containing", "notContaining", "regex", "notRegex");
        this.allow("org.apache.tinkerpop.gremlin.structure.Element", "id", "label", "value",
                   "property", "properties", "keys", "remove");
        this.allow("org.apache.tinkerpop.gremlin.structure.Vertex", "property", "properties",
                   "edges", "vertices", "addEdge");
        this.allow("org.apache.tinkerpop.gremlin.structure.Edge", "outVertex", "inVertex",
                   "vertices", "properties");
        this.allow("org.apache.tinkerpop.gremlin.structure.Property", "key", "value", "isPresent",
                   "remove", "orElse");
        this.allow("org.apache.tinkerpop.gremlin.structure.VertexProperty", "value", "properties");
        this.allow("java.util.Optional", "isPresent", "isEmpty", "get", "orElse");
        this.allow(ScriptJobContext.class.getName(),
                   "setMinSaveInterval", "updateProgress", "progress");
        if (profile != ScriptExecutionProfile.STORE_FILTER) {
            this.allowExact(HUGEGRAPH_TEXT, "contains", String.class);
            this.allow("org.apache.hugegraph.HugeGraph", "schema");
            this.allowExact("org.apache.hugegraph.schema.SchemaManager", "checkAttachedIndexesReady");
            this.allow("org.apache.hugegraph.schema.SchemaManager", "propertyKey", "vertexLabel",
                       "edgeLabel", "indexLabel");
            for (String type : new String[]{"PropertyKey", "VertexLabel", "EdgeLabel", "IndexLabel"}) {
                this.allow("org.apache.hugegraph.struct.schema." + type + "$Builder",
                           "asText", "asInt", "asLong", "asDouble", "asFloat", "asBoolean",
                           "asByte", "asDate", "asBlob", "asUUID", "valueSingle", "valueList",
                           "valueSet", "properties", "primaryKeys", "nullableKeys", "id",
                           "useAutomaticId", "useCustomizeStringId", "useCustomizeNumberId",
                           "usePrimaryKeyId", "enableLabelIndex", "sourceLabel", "targetLabel",
                           "link", "singleTime", "multiTimes", "sortKeys", "onV", "onE", "by",
                           "secondary", "range", "search", "shard", "unique", "ifNotExist", "create",
                           "append", "eliminate", "remove", "userdata", "ttl", "ttlStartTime");
            }
            this.allow("org.apache.hugegraph.struct.schema.PropertyKey$Builder",
                       "calcMax", "calcMin", "calcSum", "calcOld", "calcSet", "calcList");
            this.allow("org.apache.hugegraph.struct.schema.EdgeLabel$Builder", "asBase", "withBase", "asGeneral");
            this.allowExact("org.apache.hugegraph.struct.schema.IndexLabel$Builder", "rebuild", boolean.class);
        }
        this.verifyManifest(profile);
    }

    public ScriptMethodPolicy(ScriptExecutionProfile profile, boolean session) {
        this(profile, session, true);
    }

    // Package-private for the offline manifest generator; runtime constructors always verify.
    ScriptMethodPolicy(ScriptExecutionProfile profile, boolean session, boolean verify) {
        this.verify = verify;
        this.initialize(profile);
        if (session) {
            if (profile != ScriptExecutionProfile.QUERY) {
                throw new IllegalArgumentException("Session methods require the query profile");
            }
            Set<String> baseline = new HashSet<>(this.signatures);
            this.allowExact("org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource", "tx");
            this.allowExact("org.apache.tinkerpop.gremlin.structure.Graph", "tx");
            this.allowExact("org.apache.tinkerpop.gremlin.structure.Transaction", "commit");
            this.allowExact("org.apache.tinkerpop.gremlin.structure.Transaction", "rollback");
            Set<String> overlay = new HashSet<>(this.signatures);
            overlay.removeAll(baseline);
            this.verifyManifest(overlay, "session-methods.txt");
        }
    }

    private void verifyManifest(ScriptExecutionProfile profile) {
        // QUERY and SCHEMA share method signatures; their binding permissions remain distinct.
        String resource = profile == ScriptExecutionProfile.SCHEMA ? "query" :
                          profile.name().toLowerCase(Locale.ROOT);
        this.verifyManifest(this.signatures, "common-methods.txt", resource + "-methods.txt");
    }

    private void verifyManifest(Set<String> actual, String... resources) {
        if (!this.verify) {
            return;
        }
        Set<String> approved = new HashSet<>();
        for (String resource : resources) {
            try (InputStream stream = ScriptMethodPolicy.class.getResourceAsStream(resource)) {
                if (stream == null) {
                    throw new IllegalStateException("Missing script policy manifest " + resource);
                }
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(stream, StandardCharsets.UTF_8))) {
                    reader.lines().map(String::trim).filter(line -> !line.isEmpty() && !line.startsWith("#"))
                          .forEach(approved::add);
                }
            } catch (IOException error) {
                throw new IllegalStateException("Cannot load script policy manifest", error);
            }
        }
        if (!actual.equals(approved)) {
            throw new IllegalStateException("Script policy dependency signatures changed for " +
                                            String.join(", ", resources));
        }
    }

    public boolean allows(MethodNode target) {
        if (target instanceof ExtensionMethodNode) {
            target = ((ExtensionMethodNode) target).getExtensionMethodNode();
        }
        String[] actual = Arrays.stream(target.getParameters())
                                .map(p -> typeName(p.getType()))
                                .toArray(String[]::new);
        String prefix = target.getDeclaringClass().getName() + "#" + target.getName() + "(";
        if (this.signatures.contains(prefix + String.join(",", actual) + ")")) {
            return true;
        }
        // CompileStatic may specialize a type variable such as <A> withSideEffect(String, A).
        // The allow-list stores Java erasure, where an unbounded A becomes Object.
        // Object is not a wildcard for concrete overloads of the same arity.
        for (String signature : this.signatures) {
            if (!signature.startsWith(prefix) || !signature.endsWith(")")) {
                continue;
            }
            String inside = signature.substring(prefix.length(), signature.length() - 1);
            String[] allowed = inside.isEmpty() ? new String[0] : inside.split(",", -1);
            if (allowed.length != actual.length) {
                continue;
            }
            boolean[] generic = this.genericParameters.get(signature);
            boolean compatible = true;
            for (int i = 0; i < allowed.length; i++) {
                if (allowed[i].equals(actual[i])) {
                    continue;
                }
                if (generic != null && i < generic.length && generic[i] &&
                    allowed[i].equals("java.lang.Object")) {
                    continue;
                }
                compatible = false;
                break;
            }
            if (compatible) {
                return true;
            }
        }
        return false;
    }

    private static String typeName(ClassNode type) {
        if (type.isArray()) {
            return typeName(type.getComponentType()) + "[]";
        }
        ClassNode redirected = type.redirect();
        if (redirected.isGenericsPlaceHolder()) {
            return "java.lang.Object";
        }
        return redirected.getName();
    }

    public Set<String> signatures() {
        return Collections.unmodifiableSet(this.signatures);
    }

    private void addSignature(Method method) {
        String parameters = Arrays.stream(method.getParameterTypes())
                                  .map(Class::getTypeName).collect(Collectors.joining(","));
        String signature = method.getDeclaringClass().getName() + "#" +
                           method.getName() + "(" + parameters + ")";
        this.signatures.add(signature);
        Type[] generic = method.getGenericParameterTypes();
        boolean[] slots = new boolean[generic.length];
        for (int i = 0; i < generic.length; i++) {
            slots[i] = generic[i] instanceof TypeVariable;
        }
        // Covariant bridges share the erased signature with the generic method.
        // Keep a slot generic if any recorded overload has a type variable there.
        boolean[] existing = this.genericParameters.get(signature);
        if (existing != null && existing.length == slots.length) {
            for (int i = 0; i < slots.length; i++) {
                slots[i] |= existing[i];
            }
        }
        this.genericParameters.put(signature, slots);
    }

    private void allowExact(String className, String name, Class<?>... parameterTypes) {
        try {
            Class<?> type = Class.forName(className, false, ScriptMethodPolicy.class.getClassLoader());
            this.addSignature(type.getMethod(name, parameterTypes));
        } catch (ReflectiveOperationException error) {
            throw new IllegalStateException("Missing exact script policy method " + className + "#" + name, error);
        }
    }

    private void allow(String className, String... names) {
        Set<String> allowedNames = new HashSet<>(Arrays.asList(names));
        try {
            Class<?> type = Class.forName(className, false, ScriptMethodPolicy.class.getClassLoader());
            for (Method method : type.getMethods()) {
                if (!Modifier.isPublic(method.getModifiers()) ||
                    !allowedNames.contains(method.getName())) {
                    continue;
                }
                if (className.equals("java.math.BigDecimal") && method.getName().equals("valueOf") &&
                    method.getParameterCount() == 2) {
                    continue;
                }
                if (className.equals("org.codehaus.groovy.runtime.DefaultGroovyMethods")) {
                    Class<?>[] parameters = method.getParameterTypes();
                    if (parameters.length > 0 && parameters[0] == Object.class ||
                        (method.getName().equals("getAt") && parameters.length == 2 &&
                         parameters[0] == Collection.class &&
                         parameters[1] == String.class) ||
                        (method.getName().equals("groupBy") && parameters.length >= 2 &&
                         (parameters[1] == Object[].class || parameters[1] == List.class))) {
                        // Generic helpers can read arbitrary bean properties.
                        continue;
                    }
                }
                this.addSignature(method);
            }
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("Missing script policy type: " + className, e);
        }
    }
}
