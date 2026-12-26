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

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.codehaus.groovy.ast.ClassNode;
import org.codehaus.groovy.ast.ClassCodeExpressionTransformer;
import org.codehaus.groovy.ast.ClassHelper;
import org.codehaus.groovy.ast.CodeVisitorSupport;
import org.codehaus.groovy.ast.DynamicVariable;
import org.codehaus.groovy.ast.MethodNode;
import org.codehaus.groovy.ast.VariableScope;
import org.codehaus.groovy.ast.expr.ArgumentListExpression;
import org.codehaus.groovy.ast.expr.BinaryExpression;
import org.codehaus.groovy.ast.expr.ConstantExpression;
import org.codehaus.groovy.ast.expr.ClosureExpression;
import org.codehaus.groovy.ast.expr.ClassExpression;
import org.codehaus.groovy.ast.expr.BooleanExpression;
import org.codehaus.groovy.ast.expr.DeclarationExpression;
import org.codehaus.groovy.ast.expr.EmptyExpression;
import org.codehaus.groovy.ast.expr.Expression;
import org.codehaus.groovy.ast.expr.MethodCallExpression;
import org.codehaus.groovy.ast.expr.VariableExpression;
import org.codehaus.groovy.ast.expr.PrefixExpression;
import org.codehaus.groovy.ast.expr.PostfixExpression;
import org.codehaus.groovy.ast.stmt.BlockStatement;
import org.codehaus.groovy.ast.stmt.ExpressionStatement;
import org.codehaus.groovy.ast.stmt.IfStatement;
import org.codehaus.groovy.ast.stmt.EmptyStatement;
import org.codehaus.groovy.ast.stmt.Statement;
import org.codehaus.groovy.ast.stmt.TryCatchStatement;
import org.codehaus.groovy.classgen.GeneratorContext;
import org.codehaus.groovy.classgen.VariableScopeVisitor;
import org.codehaus.groovy.control.CompilePhase;
import org.codehaus.groovy.control.SourceUnit;
import org.codehaus.groovy.control.customizers.CompilationCustomizer;
import org.codehaus.groovy.syntax.Token;
import org.codehaus.groovy.syntax.Types;

/** Exports checked top-level data variables without enabling dynamic property access. */
final class ScriptSessionCustomizer extends CompilationCustomizer {

    private final int preludeLines;
    private final Set<String> inputNames;

    ScriptSessionCustomizer(int preludeLines, Set<String> inputNames) {
        super(CompilePhase.CONVERSION);
        this.preludeLines = preludeLines;
        this.inputNames = inputNames;
    }

    @Override
    public void call(SourceUnit source, GeneratorContext context, ClassNode node) {
        if (!node.isScript()) {
            return;
        }
        MethodNode run = node.getDeclaredMethod("run", org.codehaus.groovy.ast.Parameter.EMPTY_ARRAY);
        if (run == null || !(run.getCode() instanceof BlockStatement)) {
            throw new SecurityException("SCRIPT_SESSION_SYNTAX_DENIED");
        }
        BlockStatement original = (BlockStatement) run.getCode();
        List<Statement> prefix = new ArrayList<>();
        List<Statement> body = new ArrayList<>();
        Set<String> exported = new LinkedHashSet<>(this.inputNames);
        for (Statement statement : original.getStatements()) {
            if (statement.getLineNumber() > 0 && statement.getLineNumber() <= this.preludeLines) {
                prefix.add(statement);
            } else {
                body.add(statement);
            }
        }
        // Resolve the original script first. A name can refer to a session input in
        // one scope and to a local or closure parameter in another.
        BlockStatement scriptBody = new BlockStatement(body, new VariableScope());
        run.setCode(scriptBody);
        new VariableScopeVisitor(source).visitClass(node);
        exported.retainAll(scriptBody.getVariableScope().getReferencedClassVariables().keySet());
        prefix.removeIf(statement -> {
            if (statement instanceof ExpressionStatement &&
                ((ExpressionStatement) statement).getExpression() instanceof DeclarationExpression declaration) {
                String name = declaration.getVariableExpression().getName();
                if (this.inputNames.contains(name)) {
                    if (!exported.contains(name)) {
                        return true;
                    }
                    declaration.setLeftExpression(sessionLocal(name));
                }
            }
            return false;
        });
        scriptBody.visit(new CodeVisitorSupport() {
            @Override
            public void visitClosureExpression(ClosureExpression closure) {
                // A closure can still mutate an already declared/session variable.
            }

            @Override
            public void visitBinaryExpression(BinaryExpression expression) {
                if (!(expression instanceof DeclarationExpression) &&
                    expression.getOperation().getType() == Types.ASSIGN &&
                    expression.getLeftExpression() instanceof VariableExpression variable &&
                    variable.getAccessedVariable() instanceof DynamicVariable) {
                    String name = variable.getName();
                    if (name.startsWith("__hg")) {
                        throw new SecurityException("SCRIPT_SESSION_VARIABLE_DENIED");
                    }
                    if (exported.add(name)) {
                        DeclarationExpression declaration = new DeclarationExpression(sessionLocal(name),
                                Token.newSymbol(Types.ASSIGN, -1, -1), EmptyExpression.INSTANCE);
                        prefix.add(new ExpressionStatement(declaration));
                    }
                }
                super.visitBinaryExpression(expression);
            }
        });
        BlockStatement cleanup = new BlockStatement();
        for (String name : exported) {
            MethodCallExpression binding = binding();
            MethodCallExpression save = new MethodCallExpression(binding, "setVariable",
                    new ArgumentListExpression(new ConstantExpression(name), sessionLocal(name)));
            // Only compiler-generated calls receive this trusted source position.
            save.setLineNumber(1);
            MethodCallExpression assigned = new MethodCallExpression(binding(), "hasVariable",
                    new ArgumentListExpression(new ConstantExpression(name)));
            assigned.setLineNumber(1);
            cleanup.addStatement(new IfStatement(new BooleanExpression(assigned),
                    new ExpressionStatement(save), EmptyStatement.INSTANCE));
        }
        scriptBody.visit(new ClassCodeExpressionTransformer() {
            @Override
            protected SourceUnit getSourceUnit() {
                return source;
            }

            private boolean sessionVariable(Expression expression) {
                return expression instanceof VariableExpression variable &&
                       variable.getAccessedVariable() instanceof DynamicVariable &&
                       exported.contains(variable.getName());
            }

            @Override
            public Expression transform(Expression expression) {
                if (expression instanceof ClosureExpression) {
                    // Resolve by accessed-variable identity, so closure parameters and lexical shadows stay local.
                    ((ClosureExpression) expression).getCode().visit(this);
                    return expression;
                }
                if (this.sessionVariable(expression)) {
                    return sessionLocal(((VariableExpression) expression).getName());
                }
                // Capture the public name before replacing free references with generated locals.
                VariableExpression assigned = null;
                boolean postfix = false;
                if (expression instanceof BinaryExpression binary && !(expression instanceof DeclarationExpression)) {
                    if (Set.of("=", "+=", "-=", "*=", "/=", "%=", "**=", "<<=", ">>=", ">>>=", "&=", "|=", "^=")
                            .contains(binary.getOperation().getText()) &&
                        this.sessionVariable(binary.getLeftExpression())) {
                        assigned = (VariableExpression) binary.getLeftExpression();
                    }
                } else if (expression instanceof PrefixExpression unary &&
                           this.sessionVariable(unary.getExpression())) {
                    assigned = (VariableExpression) unary.getExpression();
                } else if (expression instanceof PostfixExpression unary &&
                           this.sessionVariable(unary.getExpression())) {
                    assigned = (VariableExpression) unary.getExpression();
                    postfix = true;
                }
                Expression transformed = super.transform(expression);
                if (assigned == null) {
                    return transformed;
                }
                ArgumentListExpression arguments = new ArgumentListExpression(binding(),
                        new ConstantExpression(assigned.getName()), transformed);
                if (postfix) {
                    arguments.addExpression(sessionLocal(assigned.getName()));
                }
                MethodCallExpression record = new MethodCallExpression(
                        new ClassExpression(ClassHelper.make(ScriptSessionState.class)),
                        postfix ? "recordPostfix" : "record", arguments);
                record.setLineNumber(1);
                return record;
            }
        });
        prefix.add(new TryCatchStatement(scriptBody, cleanup));
        run.setCode(new BlockStatement(prefix, original.getVariableScope()));
        new VariableScopeVisitor(source).visitClass(node);
    }

    // Only these compiler-created references use the reserved prefix. User nodes
    // retain their source locations and remain subject to ScriptExpressionGuard.
    private static VariableExpression sessionLocal(String name) {
        return new VariableExpression("__hgSession_" + name);
    }

    private static MethodCallExpression binding() {
        MethodCallExpression binding = new MethodCallExpression(VariableExpression.THIS_EXPRESSION,
                "getBinding", ArgumentListExpression.EMPTY_ARGUMENTS);
        binding.setLineNumber(1);
        return binding;
    }
}
