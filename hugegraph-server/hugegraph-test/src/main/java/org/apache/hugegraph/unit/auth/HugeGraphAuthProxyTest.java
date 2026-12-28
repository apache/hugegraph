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

package org.apache.hugegraph.unit.auth;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import javax.script.SimpleBindings;

import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.auth.HugeAuthenticator;
import org.apache.hugegraph.auth.HugeDefaultRole;
import org.apache.hugegraph.auth.HugeGraphAuthProxy;
import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.auth.HugeUser;
import org.apache.hugegraph.auth.ResourceObject;
import org.apache.hugegraph.auth.RolePermission;
import org.apache.hugegraph.auth.UserWithRole;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.tx.ISchemaTransaction;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.config.AuthOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.security.script.PolicyScriptEngine;
import org.apache.hugegraph.security.script.ScriptExecutionProfile;
import org.apache.hugegraph.struct.schema.EdgeLabel;
import org.apache.hugegraph.struct.schema.IndexLabel;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.task.TaskManager;
import org.apache.hugegraph.task.TaskScheduler;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.type.define.SchemaStatus;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.util.Reflection;
import org.apache.hugegraph.util.RateLimiter;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Filter;
import org.apache.logging.log4j.core.Layout;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.junit.After;
import org.junit.Test;
import org.mockito.Mockito;

import jakarta.ws.rs.ForbiddenException;

public class HugeGraphAuthProxyTest extends BaseUnitTest {

    @Test
    public void testAttachedIndexReadinessUsesVisibleLabelsAndCachedIds() throws Exception {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        Mockito.when(graph.name()).thenReturn("indexes");
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(graph.spaceGraphName()).thenReturn("DEFAULT-indexes");
        Mockito.when(graph.configuration()).thenReturn(new HugeConfig(Map.of()));
        Mockito.when(graph.authManager()).thenReturn(Mockito.mock(AuthManager.class));
        Mockito.when(graph.taskScheduler()).thenReturn(Mockito.mock(TaskScheduler.class));
        SchemaManager schema = new SchemaManager(Mockito.mock(ISchemaTransaction.class), graph);
        Mockito.when(graph.schema()).thenReturn(schema);
        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        setContext(HugeGraphAuthProxy.Context.admin());
        proxy.schema().checkAttachedIndexesReady();

        VertexLabel vertex = new VertexLabel(graph, IdGenerator.of(1L), "person");
        EdgeLabel edge = new EdgeLabel(graph, IdGenerator.of(2L), "knows");
        IndexLabel first = new IndexLabel(graph, IdGenerator.of(11L), "by_age");
        IndexLabel second = new IndexLabel(graph, IdGenerator.of(22L), "by_date");
        vertex.addIndexLabel(first.id());
        edge.addIndexLabel(second.id());
        Mockito.when(graph.vertexLabels()).thenReturn(List.of(vertex));
        Mockito.when(graph.edgeLabels()).thenReturn(List.of(edge));
        Mockito.when(graph.indexLabel(first.id())).thenReturn(first);
        Mockito.when(graph.indexLabel(second.id())).thenReturn(second);
        Mockito.when(graph.vertices(Mockito.any(Query.class))).thenReturn(Collections.emptyIterator());
        Mockito.when(graph.vertices(Mockito.any(Object[].class))).thenReturn(Collections.emptyIterator());

        // Run the chart's smoke query with authenticated graph and g aliases.
        String script = "graph.schema().checkAttachedIndexesReady();\ng.V().limit(1).count()";
        try (PolicyScriptEngine engine = new PolicyScriptEngine(ScriptExecutionProfile.QUERY);
             GraphTraversalSource g = proxy.traversal()) {
            SimpleBindings bindings = new SimpleBindings(Map.of("graph", proxy, "g", g));
            try (Traversal<?, ?> result = (Traversal<?, ?>) engine.eval(script, bindings)) {
                Assert.assertEquals(0L, result.next());
            }
        }
        Mockito.verify(graph).indexLabel(first.id());
        Mockito.verify(graph).indexLabel(second.id());

        for (IndexLabel index : List.of(first, second)) {
            for (SchemaStatus status : SchemaStatus.values()) {
                if (status == SchemaStatus.CREATED) {
                    continue;
                }
                index.status(status);
                Throwable failure = Assert.assertThrows(IllegalStateException.class,
                                                        schema::checkAttachedIndexesReady);
                Assert.assertEquals("Index " + index.name() + " is " + status.name() +
                                    " (CREATED expected)", failure.getMessage());
            }
            index.status(SchemaStatus.CREATED);
        }
        Mockito.when(graph.indexLabel(first.id())).thenThrow(
                new jakarta.ws.rs.ForbiddenException("Read denied for " + first.name() + " " + first.id()));
        Throwable denied = Assert.assertThrows(jakarta.ws.rs.ForbiddenException.class,
                                               schema::checkAttachedIndexesReady);
        Assert.assertEquals("Permission denied while checking attached indexes", denied.getMessage());
        Assert.assertNull(denied.getCause());

        Mockito.verify(graph, Mockito.never()).indexLabels();
        Mockito.verify(graph, Mockito.never()).indexLabel(Mockito.anyString());
    }

    @Test
    public void testLoadingOwnershipRequiresStatusWriteAndUsesAuthenticatedPrincipal() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        Mockito.when(graph.name()).thenReturn("tc13_mode_auth");
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(graph.spaceGraphName()).thenReturn("tc13_mode_auth");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(Mockito.mock(AuthManager.class));
        Mockito.when(graph.taskScheduler()).thenReturn(Mockito.mock(TaskScheduler.class));
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE)).thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY)).thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE)).thenReturn(1000D);
        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        setContext(new HugeGraphAuthProxy.Context(new HugeAuthenticator.User(
                "reader", RolePermission.role("DEFAULT", "tc13_mode_auth", HugePermission.READ))));
        Assert.assertThrows(jakarta.ws.rs.ForbiddenException.class, (Assert.ThrowableRunnable) proxy::loadingMode);
        Assert.assertThrows(jakarta.ws.rs.ForbiddenException.class,
                            () -> proxy.loadingMode("acquire", "instance", 0, "token", "forged"));
        Mockito.verify(graph, Mockito.never()).loadingMode();
        Mockito.verify(graph, Mockito.never()).loadingMode(Mockito.anyString(), Mockito.anyString(),
                                                         Mockito.anyLong(), Mockito.anyString(), Mockito.anyString());
        setContext(new HugeGraphAuthProxy.Context(new HugeAuthenticator.User(
                "writer", RolePermission.role("DEFAULT", "tc13_mode_auth", HugePermission.WRITE))));
        proxy.loadingMode();
        proxy.loadingMode("acquire", "instance", 0, "token", "forged");
        Mockito.verify(graph).loadingMode();
        Mockito.verify(graph).loadingMode("acquire", "instance", 0, "token", "writer");
        Assert.assertThrows(jakarta.ws.rs.ForbiddenException.class,
                            () -> proxy.recoverLoadingMode("instance", 0, 0));
        Mockito.verify(graph, Mockito.never()).recoverLoadingMode("instance", 0, 0);
        setContext(new HugeGraphAuthProxy.Context(new HugeAuthenticator.User("admin", RolePermission.admin())));
        proxy.recoverLoadingMode("instance", 0, 0);
        Mockito.verify(graph).recoverLoadingMode("instance", 0, 0);
    }

    @Test
    public void testJdk17ReflectionFilters() {
        Reflection.registerFieldsToFilter(ReflectionFilterTarget.class, "field");
        Reflection.registerMethodsToFilter(ReflectionFilterTarget.class, "method");

        Assert.assertThrows(NoSuchFieldException.class,
                            () -> ReflectionFilterTarget.class.getDeclaredField("field"));
        Assert.assertThrows(NoSuchMethodException.class,
                            () -> ReflectionFilterTarget.class.getDeclaredMethod("method"));
        Assert.assertThrows(IllegalArgumentException.class,
                            () -> Reflection.registerFieldsToFilter(
                                    ReflectionFilterTarget.class, "field"));
    }

    @Test
    public void testJdk17ReflectionFilterFailureCause() {
        Throwable exception = Assert.assertThrows(
                HugeException.class,
                () -> Reflection.registerFieldsToFilter(
                        ReflectionFailureTarget.class, (String) null));

        Assert.assertInstanceOf(NullPointerException.class, exception.getCause());
    }

    private static class ReflectionFailureTarget {
    }

    private static class ReflectionFilterTarget {

        @SuppressWarnings("unused")
        private String field;

        @SuppressWarnings("unused")
        private void method() {
        }
    }

    private static HugeGraphAuthProxy.Context setContext(
            HugeGraphAuthProxy.Context context) {
        try {
            Method method = HugeGraphAuthProxy.class.getDeclaredMethod(
                    "setContext",
                    HugeGraphAuthProxy.Context.class);
            method.setAccessible(true);
            return (HugeGraphAuthProxy.Context) method.invoke(null, context);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @After
    public void tearDown() {
        // Clean up contexts after each test
        HugeGraphAuthProxy.resetContext();
        TaskManager.resetContext();
    }

    @Test
    public void testUsernameWithNullContext() {
        // Ensure no context is set
        HugeGraphAuthProxy.resetContext();
        TaskManager.resetContext();

        // When context is null, username() should return "anonymous"
        String username = HugeGraphAuthProxy.username();
        Assert.assertEquals("anonymous", username);
    }

    @Test
    public void testSearchPredicateDoesNotRequireAdminConfigAccess() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        Mockito.when(graph.name()).thenReturn("hugegraph");
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(graph.spaceGraphName()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(Mockito.mock(AuthManager.class));
        Mockito.when(graph.taskScheduler()).thenReturn(Mockito.mock(TaskScheduler.class));
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE)).thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY)).thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE)).thenReturn(1000D);
        Predicate<Object> matcher = "alpha"::equals;
        Mockito.when(graph.searchPredicate("(alpha)")).thenReturn(matcher);
        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        setContext(new HugeGraphAuthProxy.Context(new HugeAuthenticator.User(
                "reader", RolePermission.all("hugegraph"))));
        Mockito.clearInvocations(graph);

        Assert.assertSame(matcher, proxy.searchPredicate("(alpha)"));
        Mockito.verify(graph, Mockito.never()).configuration();
    }

    @Test
    public void testUsernameWithValidContext() {
        // Create a user with a specific username
        HugeAuthenticator.User user = new HugeAuthenticator.User(
                "test_user",
                RolePermission.admin()
        );

        // Set context with this user
        HugeGraphAuthProxy.Context context = new HugeGraphAuthProxy.Context(user);
        setContext(context);

        // username() should return the user's username
        String username = HugeGraphAuthProxy.username();
        Assert.assertEquals("test_user", username);
    }

    @Test
    public void testUsernameWithAdminUser() {
        // Test with ADMIN user
        HugeAuthenticator.User adminUser = HugeAuthenticator.User.ADMIN;
        HugeGraphAuthProxy.Context context = new HugeGraphAuthProxy.Context(
                adminUser);
        setContext(context);

        String username = HugeGraphAuthProxy.username();
        Assert.assertEquals("admin", username);
    }

    @Test
    public void testRunAsAdminRestoresContext() {
        HugeAuthenticator.User user = new HugeAuthenticator.User(
                "test_user",
                RolePermission.admin()
        );
        setContext(new HugeGraphAuthProxy.Context(user));

        HugeGraphAuthProxy.runAsAdmin(() -> {
            Assert.assertEquals(HugeAuthenticator.USER_ADMIN,
                                HugeGraphAuthProxy.username());
        });

        Assert.assertEquals("test_user", HugeGraphAuthProxy.username());
    }

    @Test
    public void testRunAsAdminOverridesTaskContext() {
        HugeAuthenticator.User taskUser = new HugeAuthenticator.User(
                "task_user",
                RolePermission.admin()
        );
        TaskManager.setContext(taskUser.toJson());

        HugeGraphAuthProxy.runAsAdmin(() -> {
            Assert.assertEquals(HugeAuthenticator.USER_ADMIN,
                                HugeGraphAuthProxy.username());
        });

        Assert.assertEquals("task_user", HugeGraphAuthProxy.username());
    }

    @Test
    public void testRunAsAdminRestoresContextAfterException() {
        HugeAuthenticator.User taskUser = new HugeAuthenticator.User(
                "task_user",
                RolePermission.admin()
        );
        TaskManager.setContext(taskUser.toJson());

        Assert.assertThrows(RuntimeException.class, () -> {
            HugeGraphAuthProxy.runAsAdmin(() -> {
                throw new RuntimeException("expected");
            });
        });

        Assert.assertEquals("task_user", HugeGraphAuthProxy.username());
    }

    @Test
    public void testRunAsAdminClearsAndRestoresAllContexts() {
        HugeAuthenticator.User requestUser = new HugeAuthenticator.User(
                "request_user", RolePermission.admin());
        HugeAuthenticator.User taskUser = new HugeAuthenticator.User(
                "task_user", RolePermission.admin());
        setContext(new HugeGraphAuthProxy.Context(requestUser));
        HugeGraphAuthProxy.setRequestGraphSpace("request_space");
        TaskManager.setContext(taskUser.toJson());

        HugeGraphAuthProxy.runAsAdmin(() -> {
            Assert.assertEquals(HugeAuthenticator.USER_ADMIN,
                                HugeGraphAuthProxy.username());
            Assert.assertNull(HugeGraphAuthProxy.getRequestGraphSpace());
            Assert.assertNull(TaskManager.getContext());
        });

        Assert.assertEquals("task_user", HugeGraphAuthProxy.username());
        Assert.assertEquals("request_space",
                            HugeGraphAuthProxy.getRequestGraphSpace());
        Assert.assertEquals(taskUser.toJson(), TaskManager.getContext());
        TaskManager.resetContext();
        Assert.assertEquals("request_user", HugeGraphAuthProxy.username());
    }

    @Test
    public void testRunAsAdminDoesNotPropagateToChildThread()
            throws InterruptedException {
        AtomicReference<String> username = new AtomicReference<>();

        HugeGraphAuthProxy.runAsAdmin(() -> {
            Thread child = new Thread(() -> {
                username.set(HugeGraphAuthProxy.username());
            });
            child.start();
            try {
                child.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        });

        Assert.assertEquals("anonymous", username.get());
    }

    @Test
    public void testTraversalStrategyListKeepsAuthProxyAndIsImmutable() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        AuthManager authManager = Mockito.mock(AuthManager.class);
        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);

        Mockito.when(graph.spaceGraphName()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(authManager);
        Mockito.when(graph.taskScheduler()).thenReturn(scheduler);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE))
               .thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY))
               .thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE))
               .thenReturn(1000D);

        GraphTraversalSource traversal =
                new HugeGraphAuthProxy(graph).traversal();
        List<?> strategies = traversal.getStrategies().toList();
        Assert.assertFalse(strategies.isEmpty());
        strategies.forEach(strategy -> {
            Assert.assertEquals("TraversalStrategyProxy",
                                strategy.getClass().getSimpleName());
        });
        Assert.assertThrows(UnsupportedOperationException.class,
                            strategies::clear);
    }

    @Test
    public void testGetContextReturnsNull() {
        // Ensure both TaskManager context and CONTEXTS are null
        HugeGraphAuthProxy.resetContext();
        TaskManager.resetContext();

        HugeGraphAuthProxy.Context context = HugeGraphAuthProxy.getContext();
        Assert.assertNull(context);
    }

    @Test
    public void testGetContextFromThreadLocal() {
        // Set context via setContext (which sets CONTEXTS ThreadLocal)
        HugeAuthenticator.User user = new HugeAuthenticator.User(
                "thread_local_user",
                RolePermission.admin()
        );
        HugeGraphAuthProxy.Context expectedContext = new HugeGraphAuthProxy.Context(
                user);
        setContext(expectedContext);

        // Ensure TaskManager context is null
        TaskManager.resetContext();

        // getContext() should return the context from CONTEXTS ThreadLocal
        HugeGraphAuthProxy.Context context = HugeGraphAuthProxy.getContext();
        Assert.assertNotNull(context);
        Assert.assertEquals("thread_local_user", context.user().username());
    }

    @Test
    public void testGetContextFromTaskManager() {
        // Clear CONTEXTS ThreadLocal
        HugeGraphAuthProxy.resetContext();

        // Create a user and set it in TaskManager context
        HugeAuthenticator.User user = new HugeAuthenticator.User(
                "task_user",
                RolePermission.admin()
        );
        String userJson = user.toJson();
        TaskManager.setContext(userJson);

        // getContext() should return context from TaskManager
        HugeGraphAuthProxy.Context context = HugeGraphAuthProxy.getContext();
        Assert.assertNotNull(context);
        Assert.assertEquals("task_user", context.user().username());
    }

    @Test
    public void testGetContextPrioritizesTaskManager() {
        // Set both TaskManager context and CONTEXTS ThreadLocal
        HugeAuthenticator.User taskUser = new HugeAuthenticator.User(
                "task_user",
                RolePermission.admin()
        );
        String taskUserJson = taskUser.toJson();
        TaskManager.setContext(taskUserJson);

        HugeAuthenticator.User threadUser = new HugeAuthenticator.User(
                "thread_user",
                RolePermission.admin()
        );
        HugeGraphAuthProxy.Context threadContext = new HugeGraphAuthProxy.Context(
                threadUser);
        setContext(threadContext);

        // getContext() should prioritize TaskManager context
        HugeGraphAuthProxy.Context context = HugeGraphAuthProxy.getContext();
        Assert.assertNotNull(context);
        Assert.assertEquals("task_user", context.user().username());
    }

    @Test
    public void testGetContextWithNullTaskManagerJson() {
        // Clear CONTEXTS ThreadLocal
        HugeGraphAuthProxy.resetContext();

        // Set null in TaskManager
        TaskManager.setContext(null);

        // getContext() should return null
        HugeGraphAuthProxy.Context context = HugeGraphAuthProxy.getContext();
        Assert.assertNull(context);
    }

    @Test
    public void testUsernameAfterResetContext() {
        // Set a context first
        HugeAuthenticator.User user = new HugeAuthenticator.User(
                "temp_user",
                RolePermission.admin()
        );
        HugeGraphAuthProxy.Context context = new HugeGraphAuthProxy.Context(user);
        setContext(context);

        // Verify it's set
        Assert.assertEquals("temp_user", HugeGraphAuthProxy.username());

        // Reset context
        HugeGraphAuthProxy.resetContext();

        // username() should now return "anonymous"
        Assert.assertEquals("anonymous", HugeGraphAuthProxy.username());
    }

    @Test
    public void testDefaultRoleMutationInvalidatesUserRoleCache()
            throws Exception {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        AuthManager authManager = Mockito.mock(AuthManager.class);
        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);
        Id storedUserId = IdGenerator.of("stored-user-id");

        Mockito.when(graph.spaceGraphName()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(authManager);
        Mockito.when(graph.taskScheduler()).thenReturn(scheduler);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE))
               .thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY))
               .thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE))
               .thenReturn(1000D);
        Mockito.when(authManager.validateUser("cache_user", "pass"))
               .thenReturn(new UserWithRole(
                           storedUserId, "cache_user",
                           RolePermission.all("hugegraph")));
        Mockito.when(authManager.validateUser("invalid", "wrong"))
               .thenReturn(new UserWithRole("invalid"));
        Mockito.when(authManager.createDefaultRole("DEFAULT", "cache_user",
                                                  HugeDefaultRole.ANALYST,
                                                  "hugegraph"))
               .thenReturn(IdGenerator.of("default-role"));

        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        AuthManager proxyAuthManager = proxy.authManager();

        proxyAuthManager.validateUser("invalid", "wrong");
        proxyAuthManager.validateUser("cache_user", "pass");
        Cache<Id, RateLimiter> auditLimiters =
                Whitebox.getInternalState(proxy, "auditLimiters");
        Assert.assertFalse(auditLimiters.containsKey(
                IdGenerator.of("invalid")));
        Assert.assertTrue(auditLimiters.containsKey(
                IdGenerator.of("cache_user")));
        Assert.assertFalse(auditLimiters.containsKey(storedUserId));
        proxyAuthManager.validateUser("cache_user", "pass");
        Mockito.verify(authManager, Mockito.times(1))
               .validateUser("cache_user", "pass");

        proxyAuthManager.createDefaultRole("DEFAULT", "cache_user",
                                           HugeDefaultRole.ANALYST, "hugegraph");
        proxyAuthManager.validateUser("cache_user", "pass");
        Mockito.verify(authManager, Mockito.times(2))
               .validateUser("cache_user", "pass");
    }

    @Test
    public void testLogoutInvalidatesTokenRoleCache() throws Exception {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        AuthManager authManager = Mockito.mock(AuthManager.class);
        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);
        String token = "cached-token";
        Id storedUserId = IdGenerator.of("stored-user-id");

        Mockito.when(graph.spaceGraphName()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(authManager);
        Mockito.when(graph.taskScheduler()).thenReturn(scheduler);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE))
               .thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY))
               .thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE))
               .thenReturn(1000D);
        Mockito.when(authManager.validateUser(token))
               .thenReturn(new UserWithRole(
                           storedUserId, "cache_user",
                           RolePermission.all("hugegraph")));
        Mockito.when(authManager.validateUser("invalid-token"))
               .thenReturn(new UserWithRole(""));

        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        AuthManager proxyAuthManager = proxy.authManager();
        proxyAuthManager.validateUser("invalid-token");
        proxyAuthManager.validateUser(token);
        Cache<Id, RateLimiter> auditLimiters =
                Whitebox.getInternalState(proxy, "auditLimiters");
        Assert.assertEquals(1L, auditLimiters.size());
        Assert.assertTrue(auditLimiters.containsKey(
                IdGenerator.of("cache_user")));
        Assert.assertFalse(auditLimiters.containsKey(storedUserId));
        proxyAuthManager.validateUser(token);
        Mockito.verify(authManager, Mockito.times(1)).validateUser(token);

        proxyAuthManager.logoutUser(token);
        proxyAuthManager.validateUser(token);

        Mockito.verify(authManager).logoutUser(token);
        Mockito.verify(authManager, Mockito.times(2)).validateUser(token);
    }

    @Test
    public void testCreateUserRequiresAdminOrSpaceManager() {
        AuthManager origin = Mockito.mock(AuthManager.class);
        Mockito.when(origin.isAdminManager("custom_admin")).thenReturn(true);
        Mockito.when(origin.isSpaceManager("space1", "space_manager"))
               .thenReturn(true);
        AuthManager proxy = mockAuthManagerProxy(origin);
        HugeUser user = new HugeUser("new_user");

        for (String space : new String[]{null, "space1", "space2"}) {
            HugeGraphAuthProxy.setRequestGraphSpace(space);
            setUserContext("reader", RolePermission.all("hugegraph"));
            Assert.assertThrows(ForbiddenException.class,
                                () -> proxy.createUser(user));
            if (!"space1".equals(space)) {
                setUserContext("space_manager", RolePermission.all("hugegraph"));
                Assert.assertThrows(ForbiddenException.class,
                                    () -> proxy.createUser(user));
            }
        }
        Mockito.verify(origin, Mockito.never()).createUser(Mockito.any());
        // The auth manager may cache the user passed to rolePermission()
        Mockito.verify(origin, Mockito.never()).rolePermission(Mockito.any());

        HugeGraphAuthProxy.setRequestGraphSpace("space1");
        setUserContext("space_manager", RolePermission.all("hugegraph"));
        proxy.createUser(user);
        HugeGraphAuthProxy.setRequestGraphSpace(null);

        setUserContext("custom_admin", RolePermission.all("hugegraph"));
        proxy.createUser(user);
        setUserContext("admin", RolePermission.admin());
        proxy.createUser(user);
        Mockito.verify(origin, Mockito.times(3)).createUser(user);
    }

    @Test
    public void testFindUserRequiresReadPermission() {
        AuthManager origin = Mockito.mock(AuthManager.class);
        HugeUser target = new HugeUser("target");
        Mockito.when(origin.findUser("target")).thenReturn(target);
        Mockito.when(origin.rolePermission(target))
               .thenReturn(RolePermission.none());
        Mockito.when(origin.isSpaceManager("space1", "space_manager"))
               .thenReturn(true);
        Mockito.when(origin.isAdminManager("custom_admin")).thenReturn(true);
        AuthManager proxy = mockAuthManagerProxy(origin);

        setUserContext("reader", RolePermission.none());
        Assert.assertThrows(ForbiddenException.class,
                            () -> proxy.findUser("target"));
        Assert.assertNull(proxy.findUser("missing"));

        setUserContext("target", RolePermission.none());
        Assert.assertSame(target, proxy.findUser("target"));

        // Space managers look up any user before granting a role
        setUserContext("space_manager", RolePermission.none());
        Assert.assertThrows(ForbiddenException.class,
                            () -> proxy.findUser("target"));
        HugeGraphAuthProxy.setRequestGraphSpace("space1");
        Assert.assertSame(target, proxy.findUser("target"));
        HugeGraphAuthProxy.setRequestGraphSpace(null);

        // The cached role of a user who was just made admin manager is outdated
        setUserContext("custom_admin", RolePermission.none());
        Assert.assertSame(target, proxy.findUser("target"));

        setUserContext("admin", RolePermission.admin());
        Assert.assertSame(target, proxy.findUser("target"));
    }

    private static void setUserContext(String name, RolePermission role) {
        setContext(new HugeGraphAuthProxy.Context(
                new HugeAuthenticator.User(name, role)));
    }

    private static AuthManager mockAuthManagerProxy(AuthManager origin) {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        // Caches are shared by graph name, don't mix with the other tests
        Mockito.when(graph.spaceGraphName()).thenReturn("user_auth_graph");
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(graph.name()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(origin);
        Mockito.when(graph.taskScheduler())
               .thenReturn(Mockito.mock(TaskScheduler.class));
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE))
               .thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY))
               .thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE))
               .thenReturn(1000D);
        return new HugeGraphAuthProxy(graph).authManager();
    }

    @Test
    public void testAuditLimiterUsesUsernameAndDeleteInvalidatesIt() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        AuthManager authManager = Mockito.mock(AuthManager.class);
        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);
        Id storedUserId = IdGenerator.of("stored-user-id");
        HugeUser storedUser = new HugeUser(storedUserId, "cache_user");

        Mockito.when(graph.spaceGraphName()).thenReturn("hugegraph");
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(graph.name()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(authManager);
        Mockito.when(graph.taskScheduler()).thenReturn(scheduler);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE))
               .thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY))
               .thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE))
               .thenReturn(1000D);
        Mockito.when(authManager.validateUser("cache_user", "pass"))
               .thenReturn(new UserWithRole(
                           storedUserId, "cache_user",
                           RolePermission.all("hugegraph")));
        Mockito.when(authManager.getUser(storedUserId)).thenReturn(storedUser);
        Mockito.when(authManager.isAdminManager("custom_admin"))
               .thenReturn(true);

        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        AuthManager proxyAuthManager = proxy.authManager();
        proxyAuthManager.validateUser("cache_user", "pass");
        Cache<Id, RateLimiter> auditLimiters =
                Whitebox.getInternalState(proxy, "auditLimiters");
        Id usernameKey = IdGenerator.of("cache_user");
        Assert.assertNotEquals(usernameKey, storedUserId);
        Assert.assertTrue(auditLimiters.containsKey(
                usernameKey));

        HugeAuthenticator.User cacheUser = new HugeAuthenticator.User(
                "cache_user", RolePermission.all("hugegraph"));
        Whitebox.setInternalState(cacheUser, "userId", storedUserId);
        Assert.assertEquals(storedUserId, cacheUser.userId());
        setContext(new HugeGraphAuthProxy.Context(cacheUser));
        proxy.name();

        Assert.assertEquals(1L, auditLimiters.size());
        Assert.assertTrue(auditLimiters.containsKey(usernameKey));
        Assert.assertFalse(auditLimiters.containsKey(storedUserId));

        setContext(new HugeGraphAuthProxy.Context(
                new HugeAuthenticator.User(
                        HugeAuthenticator.USER_ADMIN,
                        RolePermission.admin())));
        proxyAuthManager.updateUser(storedUser);

        setContext(new HugeGraphAuthProxy.Context(
                new HugeAuthenticator.User(
                        "custom_admin",
                        RolePermission.admin())));
        proxyAuthManager.updateUser(storedUser);
        proxyAuthManager.deleteUser(storedUserId);

        Assert.assertEquals(0L, auditLimiters.size());
        Assert.assertFalse(auditLimiters.containsKey(usernameKey));
        Assert.assertFalse(auditLimiters.containsKey(storedUserId));
        Mockito.verify(authManager, Mockito.times(2)).updateUser(storedUser);
        Mockito.verify(authManager).deleteUser(storedUserId);
    }

    @Test
    public void testProxyOverridesEveryScopedDefaultMethod() throws Exception {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        AuthManager origin = Mockito.mock(AuthManager.class);
        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);

        Mockito.when(graph.spaceGraphName()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(origin);
        Mockito.when(graph.taskScheduler()).thenReturn(scheduler);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE))
               .thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY))
               .thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE))
               .thenReturn(1000D);
        Mockito.when(origin.supportsGraphSpaceAuth()).thenReturn(true);

        AuthManager proxy = new HugeGraphAuthProxy(graph).authManager();
        Assert.assertTrue(proxy.supportsGraphSpaceAuth());
        for (Method method : AuthManager.class.getMethods()) {
            Class<?>[] parameters = method.getParameterTypes();
            if (!method.isDefault() || parameters.length == 0 ||
                parameters[0] != String.class) {
                continue;
            }
            Assert.assertNotNull(proxy.getClass().getDeclaredMethod(
                                 method.getName(), parameters));
        }
    }

    @Test
    public void testValidateUserDoesNotLogBearerToken() {
        String token = "secret-proxy-bearer-token";
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        AuthManager authManager = Mockito.mock(AuthManager.class);
        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);

        Mockito.when(graph.spaceGraphName()).thenReturn("hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(authManager);
        Mockito.when(graph.taskScheduler()).thenReturn(scheduler);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE)).thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY)).thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE)).thenReturn(1000D);
        Mockito.when(authManager.validateUser(token))
               .thenThrow(new IllegalArgumentException("invalid token"));

        TestAppender appender = new TestAppender();
        appender.start();
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        org.apache.logging.log4j.core.config.Configuration configuration =
                context.getConfiguration();
        String loggerName = HugeGraphAuthProxy.class.getName();
        LoggerConfig logger = new LoggerConfig(loggerName, Level.ERROR, false);
        logger.addAppender(appender, Level.ERROR, null);
        configuration.addLogger(loggerName, logger);
        context.updateLoggers();
        try {
            AuthManager proxy = new HugeGraphAuthProxy(graph).authManager();
            Assert.assertThrows(IllegalArgumentException.class,
                                () -> proxy.validateUser(token));
            Assert.assertFalse(appender.events().isEmpty());
            for (LogEvent event : appender.events()) {
                Assert.assertFalse(event.getMessage().getFormattedMessage()
                                        .contains(token));
            }
        } finally {
            configuration.removeLogger(loggerName);
            context.updateLoggers();
            appender.stop();
        }
    }

    @Test
    public void testSpaceMemberDoesNotGrantMutationPermissions() {
        RolePermission role = RolePermission.fromJson(
                "{\"roles\":{\"DEFAULT\":{\"*\":{" +
                "\"READ\":{\"ALL\":[{\"type\":\"ALL\"}]}," +
                "\"SPACE_MEMBER\":{\"ALL\":[{\"type\":\"ALL\"}]}" +
                "}}}}");
        HugeAuthenticator.RequiredPerm read =
                new HugeAuthenticator.RequiredPerm()
                        .graphSpace("DEFAULT")
                        .owner("hugegraph")
                        .action("read");
        HugeAuthenticator.RequiredPerm write =
                new HugeAuthenticator.RequiredPerm()
                        .graphSpace("DEFAULT")
                        .owner("hugegraph")
                        .action("write");
        HugeAuthenticator.RequiredPerm delete =
                new HugeAuthenticator.RequiredPerm()
                        .graphSpace("DEFAULT")
                        .owner("hugegraph")
                        .action("delete");

        Assert.assertTrue(HugeAuthenticator.RolePerm.matchApiRequiredPerm(
                role, read));
        Assert.assertFalse(HugeAuthenticator.RolePerm.matchApiRequiredPerm(
                role, write));
        Assert.assertFalse(HugeAuthenticator.RolePerm.matchApiRequiredPerm(
                role, delete));
    }

    @Test
    public void testSpaceManagerCanManageUserGrantInOwnSpace() {
        RolePermission managerRole = RolePermission.fromJson(
                "{\"roles\":{\"space-a\":{\"*\":{" +
                "\"SPACE\":{\"ALL\":[{\"type\":\"ALL\"}]}" +
                "}}}}");
        RolePermission memberGrant = RolePermission.fromJson(
                "{\"roles\":{\"space-a\":{\"*\":{" +
                "\"READ\":{\"ALL\":[{\"type\":\"ALL\"}]}," +
                "\"WRITE\":{\"ALL\":[{\"type\":\"ALL\"}]}" +
                "}}}}");
        RolePermission otherSpaceGrant = RolePermission.fromJson(
                "{\"roles\":{\"space-b\":{\"*\":{" +
                "\"READ\":{\"ALL\":[{\"type\":\"ALL\"}]}," +
                "\"WRITE\":{\"ALL\":[{\"type\":\"ALL\"}]}" +
                "}}}}");
        RolePermission multiSpaceGrant = RolePermission.fromJson(
                "{\"roles\":{" +
                "\"space-a\":{\"*\":{" +
                "\"READ\":{\"ALL\":[{\"type\":\"ALL\"}]}}}," +
                "\"space-b\":{\"*\":{" +
                "\"READ\":{\"ALL\":[{\"type\":\"ALL\"}]}}}" +
                "}}");
        HugeUser member = new HugeUser("member");
        ResourceObject<?> ownSpace =
                ResourceObject.of("space-a", "hugegraph", member);
        ResourceObject<?> otherSpace =
                ResourceObject.of("space-b", "hugegraph", member);
        ResourceObject<?> admin =
                ResourceObject.of("space-a", "hugegraph",
                                  new HugeUser(HugeAuthenticator.USER_ADMIN));

        Assert.assertTrue(HugeAuthenticator.RolePerm.match(
                managerRole, memberGrant, ownSpace));
        Assert.assertFalse(HugeAuthenticator.RolePerm.match(
                managerRole, memberGrant, otherSpace));
        Assert.assertFalse(HugeAuthenticator.RolePerm.match(
                managerRole, otherSpaceGrant, ownSpace));
        Assert.assertFalse(HugeAuthenticator.RolePerm.match(
                managerRole, multiSpaceGrant, ownSpace));
        Assert.assertFalse(HugeAuthenticator.RolePerm.match(
                managerRole, memberGrant, admin));
        Assert.assertFalse(HugeAuthenticator.RolePerm.match(
                managerRole, RolePermission.admin(), ownSpace));
    }

    private static class TestAppender extends AbstractAppender {

        private final List<LogEvent> events;

        TestAppender() {
            super("HugeGraphAuthProxyTestAppender", (Filter) null,
                  (Layout<?>) null, true, Property.EMPTY_ARRAY);
            this.events = new ArrayList<>();
        }

        @Override
        public void append(LogEvent event) {
            this.events.add(event.toImmutable());
        }

        List<LogEvent> events() {
            return this.events;
        }
    }
}
