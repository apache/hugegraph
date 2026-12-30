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
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import javax.script.SimpleBindings;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.api.auth.UserAPI;
import org.apache.hugegraph.api.profile.WhiteIpListAPI;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.auth.HugeAccess;
import org.apache.hugegraph.auth.HugeAuthenticator;
import org.apache.hugegraph.auth.HugeBelong;
import org.apache.hugegraph.auth.HugeDefaultRole;
import org.apache.hugegraph.auth.HugeGraphAuthProxy;
import org.apache.hugegraph.auth.HugeGroup;
import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.auth.HugeProject;
import org.apache.hugegraph.auth.HugeResource;
import org.apache.hugegraph.auth.HugeTarget;
import org.apache.hugegraph.auth.HugeUser;
import org.apache.hugegraph.auth.ResourceObject;
import org.apache.hugegraph.auth.RolePermission;
import org.apache.hugegraph.auth.StandardAuthManager;
import org.apache.hugegraph.auth.StandardAuthManagerV2;
import org.apache.hugegraph.auth.UserWithRole;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.cache.RamCache;
import org.apache.hugegraph.backend.tx.ISchemaTransaction;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.config.AuthOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.meta.MetaManager;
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
import org.mockito.ArgumentCaptor;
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
    public void testRoleCallsNeedManagerOfTheSpace() throws Throwable {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        HugeDefaultRole analyst = HugeDefaultRole.ANALYST;

        for (String space : new String[]{"space-a", "space-b"}) {
            List<Assert.ThrowableRunnable> calls = List.of(
                    () -> auth.createSpaceManager(space, "user"),
                    () -> auth.deleteSpaceManager(space, "user"),
                    () -> auth.createSpaceMember(space, "user"),
                    () -> auth.deleteSpaceMember(space, "user"),
                    () -> auth.createSpaceDefaultRole(space, "user", analyst),
                    () -> auth.createDefaultRole(space, "user", analyst, "g"),
                    () -> auth.deleteDefaultRole(space, "user", analyst),
                    () -> auth.deleteDefaultRole(space, "user", analyst, "g"),
                    () -> auth.createGroup(scopedGroup(space)),
                    () -> auth.updateGroup(scopedGroup(space)),
                    () -> auth.deleteGroup(scopedGroup(space).id()),
                    () -> auth.deleteGroup(space, scopedGroup(space).id()));

            assertAllowed(HugeAuthenticator.User.ADMIN, calls);
            assertForbidden(member("space-a"), calls);
            if ("space-a".equals(space)) {
                assertAllowed(manager(origin, "space-a"), calls);
            } else {
                assertForbidden(manager(origin, "space-a"), calls);
            }
        }
    }

    @Test
    public void testAdminCallsRefuseSpaceManager() throws Throwable {
        AuthManager origin = Mockito.mock(AuthManager.class);
        HugeGraphAuthProxy graph = authProxy(origin);
        AuthManager auth = graph.authManager();
        HugeDefaultRole space = HugeDefaultRole.SPACE;
        List<Assert.ThrowableRunnable> calls = List.of(
                () -> auth.createAdminManager("user"),
                () -> auth.deleteAdminManager("user"),
                () -> auth.setWhiteIPs(Collections.emptySet()),
                () -> auth.enabledWhiteIpList(true),
                () -> auth.createGroup(new HugeGroup("group")),
                () -> auth.updateGroup(new HugeGroup("group")),
                () -> auth.deleteGroup(IdGenerator.of("group")),
                () -> auth.createSpaceDefaultRole("space-a", "user", space),
                () -> auth.deleteDefaultRole("space-a", "user", space),
                () -> graph.hugegraph(),
                () -> graph.graphSpace("space-b"),
                () -> graph.switchAuthManager(origin));

        // The graph is in the space that the user manages
        assertForbidden(manager(origin, "space-a"), calls);
        assertForbidden(member("space-a"), calls);
        Mockito.verify(origin, Mockito.never()).createAdminManager("user");
        graph.graphSpace("space-a");

        assertAllowed(HugeAuthenticator.User.ADMIN, calls);
        HugeAuthenticator.User promoted = member("space-a");
        Mockito.when(origin.isAdminManager(promoted.username())).thenReturn(true);
        assertAllowed(promoted, calls);
    }

    @Test
    public void testScopedCallsCheckTheNamedSpace() throws Throwable {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        Mockito.when(origin.rolePermission(Mockito.any()))
               .thenReturn(new RolePermission());
        Id id = IdGenerator.of("id");

        for (String space : new String[]{"space-a", "space-b"}) {
            HugeTarget target = new HugeTarget("target", "g", "");
            HugeBelong belong = new HugeBelong(space, id, id);
            HugeAccess access = new HugeAccess(space, id, id, HugePermission.READ);
            Mockito.when(origin.getTarget(space, id)).thenReturn(target);
            Mockito.when(origin.getBelong(space, id)).thenReturn(belong);
            Mockito.when(origin.getAccess(space, id)).thenReturn(access);
            Mockito.when(origin.listAllBelong(space, -1L)).thenReturn(List.of(belong));
            List<Assert.ThrowableRunnable> calls = List.of(
                    () -> auth.createTarget(space, target),
                    () -> auth.updateTarget(space, target),
                    () -> auth.deleteTarget(space, id),
                    () -> auth.getTarget(space, id),
                    () -> auth.createBelong(space, belong),
                    () -> auth.updateBelong(space, belong),
                    () -> auth.deleteBelong(space, id),
                    () -> auth.getBelong(space, id),
                    () -> auth.createAccess(space, access),
                    () -> auth.updateAccess(space, access),
                    () -> auth.deleteAccess(space, id),
                    () -> auth.getAccess(space, id));

            HugeAuthenticator.User manager = manager(origin, "space-a");
            if ("space-a".equals(space)) {
                assertAllowed(manager, calls);
                Assert.assertEquals(1, auth.listAllBelong(space, -1L).size());
            } else {
                assertForbidden(manager, calls);
                Assert.assertEquals(0, auth.listAllBelong(space, -1L).size());
            }
            assertAllowed(HugeAuthenticator.User.ADMIN, calls);
        }
    }

    @Test
    public void testGroupReadsAreLimitedToManagedSpaces() throws Throwable {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        HugeGroup own = scopedGroup("space-a");
        HugeGroup other = scopedGroup("space-b");
        HugeGroup plain = new HugeGroup("group");
        plain.id(IdGenerator.of("group"));
        List<HugeGroup> all = List.of(own, other, plain);
        List<Id> ids = List.of(own.id(), other.id(), plain.id());
        Mockito.when(origin.listAllGroups(-1L)).thenReturn(all);
        Mockito.when(origin.listGroups(ids)).thenReturn(all);
        for (HugeGroup group : all) {
            Mockito.when(origin.getGroup(group.id())).thenReturn(group);
            Mockito.when(origin.findGroup(group.name())).thenReturn(group);
        }

        setUser(HugeAuthenticator.User.ADMIN);
        Assert.assertEquals(all, auth.listAllGroups(-1L));
        Assert.assertEquals(all, auth.listGroups(ids));

        HugeAuthenticator.User manager = manager(origin, "space-a");
        setUser(manager);
        Assert.assertEquals(List.of(own), auth.listAllGroups(-1L));
        Assert.assertEquals(List.of(own), auth.listGroups(ids));
        Assert.assertSame(own, auth.getGroup(own.id()));
        // Needed to give a group a role in the own space
        Assert.assertSame(plain, auth.findGroup("group"));
        assertForbidden(manager, List.of(() -> auth.getGroup(other.id()),
                                         () -> auth.getGroup(plain.id())));

        setUser(member("space-a"));
        Assert.assertEquals(List.of(), auth.listAllGroups(-1L));
        Assert.assertNull(auth.findGroup("missing"));
        assertForbidden(member("space-a"),
                        List.of(() -> auth.getGroup(own.id()),
                                () -> auth.findGroup("group")));
    }

    @Test
    public void testGroupLimitCountsVisibleGroups() {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        HugeGroup groupA = scopedGroup("space-a");
        HugeGroup groupB = scopedGroup("space-b");
        HugeGroup groupC = scopedGroup("space-c");
        List<HugeGroup> all = List.of(groupB, groupA, new HugeGroup("group"), groupC);
        Mockito.when(origin.listAllGroups(Mockito.anyLong())).thenAnswer(call -> {
            long limit = call.getArgument(0);
            return limit < 0L ? all : all.subList(0, (int) limit);
        });

        HugeAuthenticator.User manager = manager(origin, "space-a");
        manager(origin, "space-c");
        setUser(manager);
        Assert.assertEquals(List.of(), auth.listAllGroups(0L));
        Assert.assertEquals(List.of(groupA), auth.listAllGroups(1L));
        Assert.assertEquals(List.of(groupA, groupC), auth.listAllGroups(2L));
        Assert.assertEquals(List.of(groupA, groupC), auth.listAllGroups(100L));
        Assert.assertEquals(List.of(groupA, groupC), auth.listAllGroups(-1L));

        setUser(HugeAuthenticator.User.ADMIN);
        Assert.assertEquals(List.of(groupB), auth.listAllGroups(1L));
    }

    @Test
    public void testGraphWithoutProxyKeepsItsGraphSpace() throws Throwable {
        MetaManager meta = Mockito.mock(MetaManager.class);
        HugeGraphAuthProxy server = authProxy(authManagerV2(meta, "space-a"));
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        Mockito.when(graph.name()).thenReturn("graph");
        Mockito.when(graph.graphSpace()).thenReturn("space-b");
        AuthManager auth = publishGraph(server, graph);

        HugeTarget target = new HugeTarget(Collections.emptyMap(), "target", "graph", "space-b");
        HugeBelong belong = new HugeBelong("space-b", target.id(), target.id());
        List<Assert.ThrowableRunnable> calls = List.of(() -> auth.createTarget(target),
                                                       () -> auth.createBelong(belong));
        assertForbidden(managerOf("space-a"), calls);
        // Scripts can change the graph, but not where its auth manager works
        Mockito.when(graph.graphSpace()).thenReturn("space-a");
        assertForbidden(managerOf("space-a"), calls);
        assertAllowed(managerOf("space-b"), calls);
        Mockito.verify(meta).createTarget("space-b", target);
        Mockito.verify(meta).createBelong("space-b", belong);

        setUser(HugeAuthenticator.User.ADMIN);
        auth.listAllTargets(-1L);
        Mockito.verify(meta).listAllTargets("space-b", -1L);
        server.authManager().listAllTargets(-1L);
        Mockito.verify(meta).listAllTargets("space-a", -1L);
    }

    @Test
    public void testJobKeepsItsUserAfterRoleCalls() {
        AuthManager auth = authProxy(Mockito.mock(AuthManager.class)).authManager();
        String user = HugeAuthenticator.User.ADMIN.toJson();
        TaskManager.setContext(user);
        try {
            auth.createSpaceManager("space-a", "user");
            Assert.assertEquals(user, TaskManager.getContext());
            auth.createSpaceMember("space-a", "user");
            Assert.assertEquals(user, TaskManager.getContext());
            auth.createAdminManager("user");
            Assert.assertEquals(user, TaskManager.getContext());
        } finally {
            TaskManager.resetContext();
        }
    }

    @Test
    public void testGraphsShareWhiteIpListOfServer() {
        AuthManager origin = authManagerV2(Mockito.mock(MetaManager.class), "space-a");
        AtomicReference<Set<String>> ips = new AtomicReference<>();
        AtomicReference<Boolean> enabled = new AtomicReference<>();
        Mockito.doAnswer(call -> ips.get()).when(origin).listWhiteIPs();
        Mockito.doAnswer(call -> enabled.get()).when(origin).getWhiteIpStatus();
        Mockito.doAnswer(call -> {
            ips.set(call.getArgument(0));
            return null;
        }).when(origin).setWhiteIPs(Mockito.any());
        Mockito.doAnswer(call -> {
            enabled.set(call.getArgument(0));
            return null;
        }).when(origin).enabledWhiteIpList(Mockito.anyBoolean());

        HugeGraphAuthProxy server = authProxy(origin);
        List<AuthManager> managers = new ArrayList<>(List.of(server.authManager()));
        for (String space : List.of("space-b", "space-c")) {
            HugeGraph graph = Mockito.mock(HugeGraph.class);
            Mockito.when(graph.graphSpace()).thenReturn(space);
            managers.add(publishGraph(server, graph));
        }
        HugeGraphAuthProxy proxy = authProxy(authManagerV2(Mockito.mock(MetaManager.class),
                                                           "space-d"));
        publish(server, proxy);
        managers.add(proxy.authManager());

        setUser(HugeAuthenticator.User.ADMIN);
        for (int i = 0; i < managers.size(); i++) {
            Set<String> expected = Set.of("10.0.0." + i);
            for (boolean status : new boolean[]{true, false}) {
                managers.get(i).setWhiteIPs(expected);
                managers.get(i).enabledWhiteIpList(status);
                for (AuthManager manager : managers) {
                    Assert.assertEquals(expected, manager.listWhiteIPs());
                    Assert.assertEquals(status, manager.getWhiteIpStatus());
                }
            }
        }
    }

    @Test
    public void testGraphWithoutProxyUsesRemoteAuthOfServer() {
        HugeGraphAuthProxy server = authProxy(Mockito.mock(AuthManager.class));
        Assert.assertSame(server.authManager(),
                          publishGraph(server, Mockito.mock(HugeGraph.class)));
    }

    @Test
    public void testGrantedRoleIsCheckedInTheNamedSpace() throws Throwable {
        Id user = IdGenerator.of("user");
        Id role = IdGenerator.of("role");
        MetaManager meta = Mockito.mock(MetaManager.class);
        HugeAccess access = new HugeAccess("space-b", role, user, HugePermission.DELETE);
        Mockito.when(meta.listAccessByGroup("space-b", role, -1L)).thenReturn(List.of(access));
        Mockito.when(meta.getTarget("space-b", user)).thenReturn(
                new HugeTarget(HugeResource.ALL_RES, "target", "*", "space-b"));
        AuthManager auth = authProxy(authManagerV2(meta, "space-a")).authManager();
        HugeAuthenticator.User granter = new HugeAuthenticator.User(
                "granter", RolePermission.fromJson(
                "{\"roles\":{\"space-b\":{\"*\":{\"WRITE\":" +
                "{\"GRANT\":[{\"type\":\"GRANT\"}]}}}}}"));

        assertForbidden(granter, List.of(() -> auth.createBelong(
                "space-b", new HugeBelong("space-b", user, role))));
        assertAllowed(granter, List.of(() -> auth.createBelong(
                "space-b", new HugeBelong("space-b", user, IdGenerator.of("empty")))));
    }

    private static AuthManager publishGraph(HugeGraphAuthProxy server, HugeGraph graph) {
        publish(server, graph);
        ArgumentCaptor<AuthManager> switched = ArgumentCaptor.forClass(AuthManager.class);
        Mockito.verify(graph).switchAuthManager(switched.capture());
        return switched.getValue();
    }

    private static void publish(HugeGraphAuthProxy server, HugeGraph graph) {
        HugeAuthenticator authenticator = Mockito.mock(HugeAuthenticator.class);
        Mockito.when(authenticator.graph()).thenReturn(server);
        Mockito.when(authenticator.requireAuthentication()).thenReturn(true);
        GraphManager graphs = Mockito.mock(GraphManager.class, Mockito.CALLS_REAL_METHODS);
        Whitebox.setInternalState(graphs, "graphs", new ConcurrentHashMap<>());
        Whitebox.setInternalState(graphs, "authenticator", authenticator);
        Whitebox.setInternalState(graphs, "authManager", server.authManager());
        Whitebox.setInternalState(graphs, "PDExist", true);

        Whitebox.invoke(GraphManager.class, new Class<?>[]{String.class, HugeGraph.class},
                        "publishGraph", graphs, "space-b-graph", graph);
    }

    @Test
    public void testDefaultGraphIsOwnAndInOwnSpace() throws Throwable {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        HugeAuthenticator.User member = member("space-a");
        String name = member.username();

        assertAllowed(member, List.of(
                () -> auth.setDefaultGraph("space-a", "g", name),
                () -> auth.unsetDefaultGraph("space-a", "g", name),
                () -> auth.setDefaultGraph("DEFAULT", "g", name)));
        List<Assert.ThrowableRunnable> others = List.of(
                () -> auth.setDefaultGraph("space-a", "g", "user"),
                () -> auth.unsetDefaultGraph("space-a", "g", "user"),
                () -> auth.setDefaultGraph("space-b", "g", "user"));
        assertForbidden(member, others);
        assertAllowed(HugeAuthenticator.User.ADMIN, others);

        List<Assert.ThrowableRunnable> otherSpace = List.of(
                () -> auth.setDefaultGraph("space-b", "g", name),
                () -> auth.unsetDefaultGraph("space-b", "g", name));
        assertForbidden(member, otherSpace);
        // The space of a REST request
        HugeGraphAuthProxy.setRequestGraphSpace("space-b");
        try {
            assertAllowed(member, otherSpace);
        } finally {
            HugeGraphAuthProxy.setRequestGraphSpace(null);
        }
    }

    @Test
    public void testUserKeepsItsName() {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        HugeUser stored = new HugeUser(IdGenerator.of("member"), "member");
        Mockito.when(origin.getUser(stored.id())).thenReturn(stored);

        setUser(member("space-a"));
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            auth.updateUser(new HugeUser(stored.id(), "other"));
        });
        Mockito.verify(origin, Mockito.never()).updateUser(Mockito.any());

        auth.updateUser(stored);
        Mockito.verify(origin).updateUser(stored);
    }

    @Test
    public void testFoundUserIsACopy() {
        HugeUser user = new HugeUser(IdGenerator.of("member"), "member");
        user.password("password");
        user.role(RolePermission.admin());
        Cache<Id, Object> cache = new RamCache(10);
        cache.update(user.id(), user);

        for (Class<? extends AuthManager> type : List.of(StandardAuthManager.class,
                                                         StandardAuthManagerV2.class)) {
            AuthManager auth = Mockito.mock(type, Mockito.CALLS_REAL_METHODS);
            Whitebox.setInternalState(auth, "usersCache", cache);
            HugeUser found = auth.findUser("member");
            Assert.assertEquals("password", found.password());
            Assert.assertNull(found.role());

            found.password("other");
            Assert.assertEquals("password", auth.findUser("member").password());
        }
    }

    @Test
    public void testRoleIsCachedUntilAChange() throws Exception {
        Id id = IdGenerator.of("member");
        Id role = IdGenerator.of("role");
        MetaManager meta = Mockito.mock(MetaManager.class);
        Mockito.when(meta.findUser("member")).thenAnswer(call -> new HugeUser("member"));
        Mockito.when(meta.belongId(Mockito.any(), Mockito.any())).thenReturn("belong");
        Mockito.when(meta.listGraphSpace()).thenReturn(List.of("space-a"));
        Mockito.when(meta.listBelongBySource("space-a", id, HugeBelong.ALL, -1L))
               .thenAnswer(call -> new ArrayList<>(List.of(new HugeBelong("space-a", id, role))));
        Mockito.when(meta.listAccessByRole("space-a", role, -1L)).thenReturn(
                List.of(new HugeAccess("space-a", role, id, HugePermission.READ)));
        Mockito.when(meta.getTarget("space-a", id)).thenReturn(
                new HugeTarget(Collections.emptyMap(), "target", "graph", "space-a"));
        AuthManager auth = authManagerV2(meta, "DEFAULT");

        RolePermission first = auth.rolePermission(auth.getUser(id));
        String expected = first.toJson();
        Assert.assertContains("space-a", expected);
        // The caller has a copy
        first.roles().clear();
        Assert.assertEquals(expected, auth.rolePermission(auth.getUser(id)).toJson());
        Mockito.verify(meta, Mockito.times(1)).listGraphSpace();
        // Only for the user with this id and name
        auth.rolePermission(new HugeUser(IdGenerator.of("other"), "member"));
        Mockito.verify(meta, Mockito.times(2)).listGraphSpace();

        Mockito.when(meta.listAccessByRole("space-a", role, -1L)).thenReturn(List.of());
        auth.deleteAccess("space-a", id);
        Assert.assertEquals(new RolePermission(), auth.rolePermission(auth.getUser(id)));
        Mockito.verify(meta, Mockito.times(3)).listGraphSpace();
    }

    @Test
    public void testRoleOfLoginIsCachedUntilAChange() {
        HugeUser user = new HugeUser("member");
        Cache<Id, Object> users = new RamCache(10);
        users.update(user.id(), user);
        Cache<Id, Object> passwords = new RamCache(10);
        passwords.update(user.id(), "password");
        StandardAuthManager auth = Mockito.mock(StandardAuthManager.class,
                                                Mockito.CALLS_REAL_METHODS);
        Whitebox.setInternalState(auth, "usersCache", users);
        Whitebox.setInternalState(auth, "pwdCache", passwords);
        Mockito.doReturn(List.of()).when(auth).listBelongByUser(user.id(), -1L);

        RolePermission first = auth.validateUser("member", "password").role();
        first.roles().put("space-a", Collections.emptyMap());
        Assert.assertEquals(new RolePermission(),
                            auth.validateUser("member", "password").role());
        Mockito.verify(auth, Mockito.times(1)).listBelongByUser(user.id(), -1L);
    }

    @Test
    public void testValidatedUserIsACopy() {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        RolePermission role = RolePermission.fromJson(
                "{\"roles\":{\"space-a\":{\"graph\":{\"READ\":{\"VERTEX#person\":" +
                "[{\"type\":\"VERTEX\",\"label\":\"person\"," +
                "\"properties\":{\"city\":\"Beijing\"}}]}}}}}");
        String expected = role.toJson();
        UserWithRole stored = new UserWithRole(IdGenerator.of("member"), "member", role);
        Mockito.when(origin.validateUser("member", "password")).thenReturn(stored);
        Mockito.when(origin.validateUser("token")).thenReturn(stored);

        for (UserWithRole user : List.of(auth.validateUser("member", "password"),
                                         auth.validateUser("token"))) {
            Assert.assertEquals(expected, user.role().toJson());
            user.role().roles().get("space-a").get("graph").get(HugePermission.READ)
                .get("VERTEX#person").get(0).getProperties().clear();
            user.role().roles().get("space-a").clear();
            Assert.assertEquals(expected, stored.role().toJson());
        }
    }

    @Test
    public void testListedWhiteIpsAreACopy() {
        AuthManager origin = Mockito.mock(AuthManager.class);
        Set<String> ips = new HashSet<>();
        Mockito.when(origin.listWhiteIPs()).thenReturn(ips);

        authProxy(origin).authManager().listWhiteIPs().add("127.0.0.1");
        Assert.assertEquals(0, ips.size());
    }

    @Test
    public void testOverlappingWhiteIpUpdatesAreKept() throws InterruptedException {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        // Run the real method if the manager is the one that changes the list
        GraphManager manager = Mockito.mock(GraphManager.class, call -> {
            return "updateWhiteIPs".equals(call.getMethod().getName()) ?
                   call.callRealMethod() : Mockito.RETURNS_DEEP_STUBS.answer(call);
        });
        Whitebox.setInternalState(manager, "conf", new HugeConfig(Map.of()));
        Mockito.when(manager.authManager()).thenReturn(auth);
        WhiteIpListAPI api = new WhiteIpListAPI();
        Thread other = new Thread(() -> {
            setUser(HugeAuthenticator.User.ADMIN);
            api.updateWhiteIPs(manager, Map.of("action", "remove",
                                               "ips", List.of("10.0.0.1")));
        });
        AtomicReference<Set<String>> stored = new AtomicReference<>(Set.of("10.0.0.1"));
        Mockito.when(origin.listWhiteIPs()).thenAnswer(call -> {
            Set<String> ips = stored.get();
            startOverlapping(other);
            return ips;
        });
        Mockito.doAnswer(call -> {
            stored.set(call.getArgument(0));
            return null;
        }).when(origin).setWhiteIPs(Mockito.any());

        setUser(HugeAuthenticator.User.ADMIN);
        api.updateWhiteIPs(manager, Map.of("action", "load", "ips", List.of("10.0.0.2")));
        other.join();
        Assert.assertEquals(Set.of("10.0.0.2"), stored.get());
    }

    @Test
    public void testOverlappingUserUpdatesAreKept() throws Exception {
        AuthManager auth = Mockito.mock(AuthManager.class);
        GraphManager manager = Mockito.mock(GraphManager.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(manager.authManager()).thenReturn(auth);
        UserAPI api = new UserAPI();
        Class<?> type = Class.forName(UserAPI.class.getName() + "$JsonUser");
        Method update = UserAPI.class.getMethod("update", GraphManager.class, String.class,
                                                String.class, type);
        Object email = new ObjectMapper().readValue("{\"user_email\":\"m@test.com\"}", type);
        Object phone = new ObjectMapper().readValue("{\"user_phone\":\"123\"}", type);
        Thread other = new Thread(() -> {
            try {
                update.invoke(api, manager, "DEFAULT", "member", email);
            } catch (ReflectiveOperationException e) {
                throw new AssertionError(e);
            }
        });
        HugeUser member = new HugeUser("member");
        member.password("password");
        member.creator("admin");
        member.create(new Date());
        member.update(member.create());
        AtomicReference<HugeUser> stored = new AtomicReference<>(member);
        Mockito.when(auth.getUser(Mockito.any())).thenAnswer(call -> {
            HugeUser user = stored.get().copy();
            startOverlapping(other);
            return user;
        });
        Mockito.when(auth.updateUser(Mockito.any())).thenAnswer(call -> {
            stored.set(call.getArgument(0));
            return null;
        });

        update.invoke(api, manager, "DEFAULT", "member", phone);
        other.join();
        Assert.assertEquals("123", stored.get().phone());
        Assert.assertEquals("m@test.com", stored.get().email());
    }

    /** Starts the other request once and lets it run until it is done or has to wait */
    private static void startOverlapping(Thread other) throws InterruptedException {
        if (other.getState() != Thread.State.NEW) {
            return;
        }
        other.start();
        for (int i = 0; i < 1000 && other.getState() != Thread.State.TERMINATED &&
                        other.getState() != Thread.State.BLOCKED; i++) {
            Thread.sleep(10L);
        }
    }

    @Test
    public void testProjectKeepsItsGroups() throws Throwable {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();
        Mockito.when(origin.rolePermission(Mockito.any()))
               .thenReturn(new RolePermission());
        Id id = IdGenerator.of("project");
        HugeProject stored = new HugeProject(id, "project", null, id, id, null, id);
        HugeProject changed = new HugeProject(id, "project", null, id, id, null,
                                              IdGenerator.of("other"));
        Mockito.when(origin.getProject(id)).thenReturn(stored);

        List<Assert.ThrowableRunnable> calls = List.of(() -> auth.createProject(changed),
                                                       () -> auth.updateProject(changed));
        HugeAuthenticator.User manager = manager(origin, "space-a");
        assertForbidden(manager, calls);
        assertAllowed(manager, List.of(() -> auth.createProject(new HugeProject("project")),
                                       () -> auth.updateProject(stored)));
        assertAllowed(HugeAuthenticator.User.ADMIN, calls);
    }

    @Test
    public void testInitNeedsAdminUnlessAuthDataIsInPd() throws Throwable {
        AuthManager origin = Mockito.mock(AuthManager.class);
        AuthManager auth = authProxy(origin).authManager();

        assertForbidden(member("space-a"), List.of(auth::init));
        Mockito.when(origin.supportsGraphSpaceAuth()).thenReturn(true);
        assertAllowed(member("space-a"), List.of(auth::init));
    }

    @Test
    public void testScopedGroupSpace() {
        String prefix = StandardAuthManagerV2.scopedGroupPrefix("space-a");
        String id = "0123456789abcdef0123456789abcdef";

        Assert.assertEquals("space-a",
                            StandardAuthManagerV2.scopedGroupSpace(prefix + id));
        for (String name : new String[]{"group", "", prefix, prefix + "id",
                                        "x" + prefix + id,
                                        "~hubble_role:v1:",
                                        "~hubble_role:v1:%%:" + id}) {
            Assert.assertNull(name, StandardAuthManagerV2.scopedGroupSpace(name));
        }
    }

    private static HugeGraphAuthProxy authProxy(AuthManager origin) {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        Mockito.when(graph.name()).thenReturn("hugegraph");
        Mockito.when(graph.graphSpace()).thenReturn("space-a");
        Mockito.when(graph.spaceGraphName()).thenReturn("space-a-hugegraph");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(origin);
        Mockito.when(graph.taskScheduler()).thenReturn(Mockito.mock(TaskScheduler.class));
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE)).thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY)).thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE)).thenReturn(1000D);
        return new HugeGraphAuthProxy(graph);
    }

    private static AuthManager authManagerV2(MetaManager meta, String space) {
        AuthManager auth = Mockito.mock(StandardAuthManagerV2.class,
                                        Mockito.CALLS_REAL_METHODS);
        Whitebox.setInternalState(auth, "metaManager", meta);
        Whitebox.setInternalState(auth, "usersCache", new RamCache(10));
        Whitebox.setInternalState(auth, "graphSpace", space);
        return auth;
    }

    private static HugeGroup scopedGroup(String space) {
        HugeGroup group = new HugeGroup(StandardAuthManagerV2.scopedGroupPrefix(space) +
                                        "0123456789abcdef0123456789abcdef");
        group.id(IdGenerator.of(group.name()));
        return group;
    }

    private static HugeAuthenticator.User manager(AuthManager origin, String space) {
        Mockito.when(origin.isSpaceManager("manager")).thenReturn(true);
        Mockito.when(origin.isSpaceManager(space, "manager")).thenReturn(true);
        return managerOf(space);
    }

    private static HugeAuthenticator.User managerOf(String space) {
        return new HugeAuthenticator.User("manager", RolePermission.role(
                space, "*", HugePermission.SPACE));
    }

    private static HugeAuthenticator.User member(String space) {
        return new HugeAuthenticator.User("member", RolePermission.fromJson(
                "{\"roles\":{\"" + space + "\":{\"*\":{" +
                "\"SPACE_MEMBER\":{\"ALL\":[{\"type\":\"ALL\"}]}}}}}"));
    }

    private static void setUser(HugeAuthenticator.User user) {
        setContext(new HugeGraphAuthProxy.Context(user));
    }

    private static void assertAllowed(HugeAuthenticator.User user,
                                      List<Assert.ThrowableRunnable> calls)
                                      throws Throwable {
        setUser(user);
        for (Assert.ThrowableRunnable call : calls) {
            call.run();
        }
    }

    private static void assertForbidden(HugeAuthenticator.User user,
                                        List<Assert.ThrowableRunnable> calls) {
        setUser(user);
        for (Assert.ThrowableRunnable call : calls) {
            Assert.assertThrows(jakarta.ws.rs.ForbiddenException.class, call);
        }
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

        setContext(new HugeGraphAuthProxy.Context(HugeAuthenticator.User.ADMIN));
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
        Mockito.when(authManager.isTokenValid(token)).thenReturn(true);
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

        // An ordinary user can log out, although only an admin can write the storage
        HugeGraphAuthProxy.Context userContext = new HugeGraphAuthProxy.Context(
                new HugeAuthenticator.User("cache_user", RolePermission.none()));
        Mockito.doAnswer(call -> {
            Assert.assertEquals(HugeAuthenticator.USER_ADMIN,
                                HugeGraphAuthProxy.getContext().user().username());
            return null;
        }).when(authManager).logoutUser(token);
        setContext(userContext);
        proxyAuthManager.logoutUser(token);
        Assert.assertSame(userContext, HugeGraphAuthProxy.getContext());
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
    public void testCurrentRoleCombinesOnlySelfLookups() {
        AuthManager origin = Mockito.mock(AuthManager.class);
        HugeUser target = new HugeUser("target");
        Mockito.when(origin.findUser("target")).thenReturn(target);
        Mockito.when(origin.rolePermission(target)).thenReturn(RolePermission.none());
        long created = target.create().getTime();
        long updated = target.update().getTime();
        RolePermission grant = RolePermission.role("g", HugePermission.READ);
        Mockito.when(origin.currentRole("target", created, updated)).thenAnswer(call -> {
            Assert.assertSame(HugeGraphAuthProxy.Context.admin(), HugeGraphAuthProxy.getContext());
            return grant;
        }).thenThrow(new IllegalStateException("unavailable"));
        AuthManager proxy = mockAuthManagerProxy(origin);

        setUserContext("reader", RolePermission.none());
        Assert.assertThrows(ForbiddenException.class, () -> proxy.currentRole("target", created, updated));
        Mockito.verify(origin, Mockito.never()).currentRole("target", created, updated);

        Mockito.clearInvocations(origin);
        setUserContext("target", RolePermission.none());
        HugeGraphAuthProxy.Context caller = HugeGraphAuthProxy.getContext();
        Assert.assertEquals(grant, proxy.currentRole("target", created, updated));
        Assert.assertSame(caller, HugeGraphAuthProxy.getContext());
        Assert.assertThrows(IllegalStateException.class, () -> proxy.currentRole("target", created, updated));
        Assert.assertSame(caller, HugeGraphAuthProxy.getContext());
        Mockito.verify(origin, Mockito.times(2)).currentRole("target", created, updated);
        Mockito.verify(origin, Mockito.never()).findUser(Mockito.anyString());
        Mockito.verify(origin, Mockito.never()).rolePermission(Mockito.any());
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
    public void testCachedTokenIsCheckedOnEveryRequest() {
        String token = "token-checked-on-every-request";
        String token2 = "token-checked-while-storage-is-down";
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
        UserWithRole user = new UserWithRole(IdGenerator.of("id"), "cache_user",
                                             RolePermission.all("hugegraph"));
        Mockito.when(authManager.validateUser(token)).thenReturn(user);
        Mockito.when(authManager.validateUser(token2)).thenReturn(user);
        Mockito.when(authManager.isTokenValid(Mockito.anyString())).thenReturn(true);

        AuthManager proxy = new HugeGraphAuthProxy(graph).authManager();
        proxy.validateUser(token);
        proxy.validateUser(token2);
        Assert.assertEquals("cache_user", proxy.validateUser(token).username());
        // The role comes from the cache
        Mockito.verify(authManager, Mockito.times(1)).validateUser(token);

        // Another Server logs the token out, this one only sees the storage change
        Mockito.when(authManager.isTokenValid(token)).thenReturn(false);
        Mockito.when(authManager.validateUser(token)).thenReturn(new UserWithRole(""));
        UserWithRole rejected = proxy.validateUser(token);
        Assert.assertEquals("", rejected.username());
        Assert.assertNull(rejected.role());

        // Don't fall back to the cached role if the check fails
        Mockito.when(authManager.isTokenValid(token2))
               .thenThrow(new HugeException("The storage is down"));
        Assert.assertThrows(HugeException.class, () -> proxy.validateUser(token2));
    }

    @Test
    public void testRoleCachedByConcurrentRequestIsNotUsed() {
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
        // Both tokens have been logged out
        Mockito.when(authManager.isTokenValid(Mockito.anyString())).thenReturn(false);
        Mockito.when(authManager.validateUser(Mockito.anyString()))
               .thenReturn(new UserWithRole(""));

        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        Cache<Id, UserWithRole> origin = Whitebox.getInternalState(proxy, "usersRoleCache");
        Cache<Id, UserWithRole> cache = Mockito.spy(origin);
        Whitebox.setInternalState(proxy, "usersRoleCache", cache);
        UserWithRole outdated = new UserWithRole(IdGenerator.of("id"), "cache_user",
                                                 RolePermission.all("hugegraph"));

        // A validation that began before the logout ends right after the cache is invalidated
        Id cached = IdGenerator.of("token-cached-again-after-invalidate");
        cache.update(cached, outdated);
        Mockito.doAnswer(call -> {
            call.callRealMethod();
            cache.update(cached, outdated);
            return null;
        }).when(cache).invalidate(cached);
        UserWithRole rejected = proxy.authManager().validateUser(cached.asString());
        Assert.assertEquals("", rejected.username());
        Assert.assertNull(rejected.role());

        // The same right after a cache miss
        Id missed = IdGenerator.of("token-cached-after-miss");
        Mockito.doAnswer(call -> {
            Object value = call.callRealMethod();
            cache.update(missed, outdated);
            return value;
        }).when(cache).getOrFetch(Mockito.eq(missed), Mockito.any());
        rejected = proxy.authManager().validateUser(missed.asString());
        Assert.assertEquals("", rejected.username());
        Assert.assertNull(rejected.role());
    }

    @Test
    public void testAuthEventDuringTokenLookupDiscardsRoleRefill() {
        String token = "role-cleared-while-loading";
        AuthManager auth = Mockito.mock(AuthManager.class);
        HugeGraphAuthProxy graph = proxyGraph(auth);
        Cache<Id, UserWithRole> roles = Whitebox.getInternalState(graph, "usersRoleCache");
        Mockito.when(auth.validateUser(token)).thenAnswer(call -> {
            roles.clear();
            return cachedUser("cache_user");
        }).thenReturn(new UserWithRole(""));
        Mockito.when(auth.isTokenValid(token)).thenReturn(true);

        Assert.assertNotNull(graph.authManager().validateUser(token).role());
        Assert.assertNull(graph.authManager().validateUser(token).role());
        Mockito.verify(auth, Mockito.times(2)).validateUser(token);
        Mockito.verify(auth, Mockito.never()).isTokenValid(token);
    }

    @Test
    public void testPasswordLoginDoesNotUseCachedTokenRole() {
        String token = "header.payload.signature";
        AuthManager authManager = Mockito.mock(AuthManager.class);
        Mockito.when(authManager.validateUser(token)).thenReturn(cachedUser("cache_user"));
        Mockito.when(authManager.validateUser("header", ".payload.signature"))
               .thenReturn(new UserWithRole("header"));

        AuthManager proxy = proxyAuthManager(authManager);
        Assert.assertNotNull(proxy.validateUser(token).role());

        // The username and password together spell the token
        UserWithRole rejected = proxy.validateUser("header", ".payload.signature");
        Assert.assertEquals("header", rejected.username());
        Assert.assertNull(rejected.role());

        // The rejected login doesn't replace the role of the token
        Mockito.when(authManager.isTokenValid(token)).thenReturn(true);
        Assert.assertNotNull(proxy.validateUser(token).role());
        Mockito.verify(authManager, Mockito.times(1)).validateUser(token);
    }

    @Test
    public void testPasswordLoginsDoNotShareCachedRole() {
        AuthManager authManager = Mockito.mock(AuthManager.class);
        Mockito.when(authManager.validateUser("ab", "c")).thenReturn(cachedUser("ab"));
        Mockito.when(authManager.validateUser("a", "bc")).thenReturn(new UserWithRole("a"));

        AuthManager proxy = proxyAuthManager(authManager);
        Assert.assertNotNull(proxy.validateUser("ab", "c").role());
        UserWithRole rejected = proxy.validateUser("a", "bc");
        Assert.assertEquals("a", rejected.username());
        Assert.assertNull(rejected.role());
    }

    @Test
    public void testTokenDoesNotUseCachedPasswordRole() {
        AuthManager authManager = Mockito.mock(AuthManager.class);
        Mockito.when(authManager.validateUser("basic_user", "pass"))
               .thenReturn(cachedUser("basic_user"));
        Mockito.when(authManager.validateUser(Mockito.anyString()))
               .thenReturn(new UserWithRole(""));
        // Accept any cached token, so that only the key keeps the entries apart
        Mockito.when(authManager.isTokenValid(Mockito.anyString())).thenReturn(true);

        AuthManager proxy = proxyAuthManager(authManager);
        proxy.validateUser("basic_user", "pass");
        for (String token : List.of("basic_userpass", "[basic_user, pass]")) {
            Assert.assertNull(proxy.validateUser(token).role());
            proxy.logoutUser(token);
        }

        // Neither the tokens nor their logout touch the entry of the password login
        Assert.assertNotNull(proxy.validateUser("basic_user", "pass").role());
        Mockito.verify(authManager, Mockito.times(1)).validateUser("basic_user", "pass");
    }

    @Test
    public void testClearGraphDropsCachedRoles() {
        String token = "token-used-while-the-graph-is-cleared";
        AuthManager authManager = Mockito.mock(AuthManager.class);
        // The user is missing until it is restored after the clear
        Mockito.when(authManager.validateUser(token))
               .thenReturn(new UserWithRole("cache_user"), cachedUser("cache_user"));

        HugeGraphAuthProxy proxy = proxyGraph(authManager);
        Assert.assertNull(proxy.authManager().validateUser(token).role());
        setContext(HugeGraphAuthProxy.Context.admin());
        proxy.truncateBackend();
        Assert.assertNotNull(proxy.authManager().validateUser(token).role());
    }

    @Test
    public void testFractionalAuditRateRoundsUp() {
        this.assertAuditEvents(0.5, 2, 1L);
    }

    @Test
    public void testZeroAuditRateDisablesPermissionCheckLogging() {
        this.assertAuditEvents(0.0, 1, 0L);
    }

    @Test
    public void testFractionalAuditRateAboveOneRoundsUp() {
        this.assertAuditEvents(10.5, 11, 11L);
    }

    private void assertAuditEvents(double rate, int requestCount, long expectedEvents) {
        String graphName = ("audit_rate_" + rate + "_" + requestCount).replace('.', '_');
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        Mockito.when(graph.name()).thenReturn(graphName);
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(graph.spaceGraphName()).thenReturn(graphName);
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(Mockito.mock(AuthManager.class));
        Mockito.when(graph.taskScheduler()).thenReturn(Mockito.mock(TaskScheduler.class));
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE)).thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY)).thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE)).thenReturn(rate);

        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(graph);
        HugeGraphAuthProxy.Context userContext = new HugeGraphAuthProxy.Context(
                new HugeAuthenticator.User("audit-user",
                        RolePermission.role("DEFAULT", graphName, HugePermission.WRITE)));
        Runnable request = () -> {
            setContext(userContext);
            try {
                proxy.loadingMode();
            } finally {
                HugeGraphAuthProxy.resetContext();
            }
        };

        TestAppender appender = new TestAppender();
        appender.start();
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        org.apache.logging.log4j.core.config.Configuration configuration =
                context.getConfiguration();
        String loggerName = HugeGraphAuthProxy.class.getName();
        LoggerConfig previous = configuration.getLoggers().get(loggerName);
        LoggerConfig logger = new LoggerConfig(loggerName, Level.INFO, false);
        logger.addAppender(appender, Level.INFO, null);
        configuration.addLogger(loggerName, logger);
        context.updateLoggers();
        try {
            for (int i = 0; i < requestCount; i++) {
                request.run();
            }

            Mockito.verify(graph, Mockito.times(requestCount)).loadingMode();
            long auditEvents = appender.events().stream()
                    .map(event -> event.getMessage().getFormattedMessage())
                    .filter(message -> message.startsWith("User 'audit-user' is allowed"))
                    .count();
            Assert.assertEquals(expectedEvents, auditEvents);
        } finally {
            configuration.removeLogger(loggerName);
            if (previous != null) {
                configuration.addLogger(loggerName, previous);
            }
            context.updateLoggers();
            appender.stop();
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

    private static UserWithRole cachedUser(String username) {
        return new UserWithRole(IdGenerator.of("id"), username,
                                RolePermission.all("hugegraph"));
    }

    private static AuthManager proxyAuthManager(AuthManager authManager) {
        return proxyGraph(authManager).authManager();
    }

    private static HugeGraphAuthProxy proxyGraph(AuthManager authManager) {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        HugeConfig config = Mockito.mock(HugeConfig.class);
        TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);

        // Caches are shared by graph name, use one that no other test uses
        Mockito.when(graph.spaceGraphName()).thenReturn("role_cache_key");
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        Mockito.when(graph.name()).thenReturn("role_cache_key");
        Mockito.when(graph.configuration()).thenReturn(config);
        Mockito.when(graph.authManager()).thenReturn(authManager);
        Mockito.when(graph.taskScheduler()).thenReturn(scheduler);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE)).thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY)).thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE)).thenReturn(1000D);
        return new HugeGraphAuthProxy(graph);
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
