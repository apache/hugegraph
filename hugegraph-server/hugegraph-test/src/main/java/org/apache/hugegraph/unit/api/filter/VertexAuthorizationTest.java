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

package org.apache.hugegraph.unit.api.filter;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.api.filter.AuthenticationFilter;
import org.apache.hugegraph.api.filter.AuthenticationFilter.Authorizer;
import org.apache.hugegraph.api.filter.StatusFilter;
import org.apache.hugegraph.api.graph.EdgeAPI;
import org.apache.hugegraph.api.graph.VertexAPI;
import org.apache.hugegraph.api.job.GremlinAPI;
import org.apache.hugegraph.api.profile.GraphsAPI;
import org.apache.hugegraph.api.raft.RaftAPI;
import org.apache.hugegraph.api.schema.EdgeLabelAPI;
import org.apache.hugegraph.api.schema.IndexLabelAPI;
import org.apache.hugegraph.api.schema.PropertyKeyAPI;
import org.apache.hugegraph.api.schema.SchemaAPI;
import org.apache.hugegraph.api.schema.VertexLabelAPI;
import org.apache.hugegraph.auth.HugeAuthenticator;
import org.apache.hugegraph.auth.HugeAuthenticator.User;
import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.auth.RolePermission;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.space.GraphSpace;
import org.glassfish.hk2.utilities.binding.AbstractBinder;
import org.glassfish.jersey.internal.MapPropertiesDelegate;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ApplicationHandler;
import org.glassfish.jersey.server.ContainerRequest;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import jakarta.annotation.security.RolesAllowed;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HttpMethod;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.ResourceInfo;
import jakarta.ws.rs.core.FeatureContext;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.SecurityContext;
import jakarta.ws.rs.core.UriInfo;

public class VertexAuthorizationTest {

    private static final String SPACE = "vertex_scope_space";
    private static final String GRAPH = "shared_graph_name";

    @Test
    public void testScopedVertexPermissions() throws IOException {
        List<String> denied = new ArrayList<>();
        for (Method method : endpoints(VertexAPI.class)) {
            RolePermission role = RolePermission.role(SPACE, GRAPH, action(method));
            try {
                authorize(method, role, SPACE, GRAPH);
            } catch (ForbiddenException failure) {
                denied.add(method.toGenericString());
            }
        }
        Assert.assertTrue("Scoped vertex permissions denied: " + denied, denied.isEmpty());
    }

    @Test
    public void testSameGraphNameInAnotherSpaceIsDenied() {
        for (Method method : endpoints(VertexAPI.class)) {
            RolePermission role = RolePermission.role(SPACE, GRAPH, action(method));
            Assert.assertThrows(ForbiddenException.class,
                                () -> authorize(method, role, "another_space", GRAPH));
        }
    }

    @Test
    public void testAnotherGraphIsDenied() {
        for (Method method : endpoints(VertexAPI.class)) {
            RolePermission role = RolePermission.role(SPACE, GRAPH, action(method));
            Assert.assertThrows(ForbiddenException.class,
                                () -> authorize(method, role, SPACE, "another_graph"));
        }
    }

    @Test
    public void testReadPermissionCannotWriteOrDelete() throws IOException {
        RolePermission role = RolePermission.role(SPACE, GRAPH, HugePermission.READ);
        for (Method method : endpoints(VertexAPI.class)) {
            if (action(method) == HugePermission.READ) {
                authorize(method, role, SPACE, GRAPH);
            } else {
                Assert.assertThrows(ForbiddenException.class,
                                    () -> authorize(method, role, SPACE, GRAPH));
            }
        }
    }

    @Test
    public void testDefaultSpaceWithoutPathParameter() throws IOException {
        for (Method method : endpoints(VertexAPI.class)) {
            RolePermission role = RolePermission.role("DEFAULT", GRAPH, action(method));
            authorize(method, role, null, GRAPH);
        }
    }

    @Test
    public void testMemberRequiresScopedAction() throws IOException {
        for (Class<?> api : List.of(VertexAPI.class, EdgeAPI.class, SchemaAPI.class,
                                    VertexLabelAPI.class, EdgeLabelAPI.class, PropertyKeyAPI.class,
                                    IndexLabelAPI.class, GremlinAPI.class)) {
            for (Method method : routes(api)) {
                Assert.assertNotNull(method.toString(), method.getAnnotation(RolesAllowed.class));
                authorize(method, RolePermission.admin(), SPACE, GRAPH);
                authorize(method, RolePermission.role(SPACE, "*", HugePermission.SPACE), SPACE, GRAPH);
                authorize(method, member(SPACE, action(method)), SPACE, GRAPH);
                if (method.isAnnotationPresent(GET.class) && api.getPackage().equals(SchemaAPI.class.getPackage())) {
                    // Space members can inspect schema only in their own space.
                    authorize(method, member(SPACE), SPACE, GRAPH);
                    Assert.assertThrows(ForbiddenException.class,
                                        () -> authorize(method, member(SPACE), "another_space", GRAPH));
                    continue;
                }
                Assert.assertThrows(ForbiddenException.class,
                                    () -> authorize(method, member(SPACE), SPACE, GRAPH));
                if (action(method) != HugePermission.READ) {
                    RolePermission reader = member(SPACE, HugePermission.READ);
                    Assert.assertThrows(ForbiddenException.class,
                                        () -> authorize(method, reader, SPACE, GRAPH));
                    Assert.assertThrows(ForbiddenException.class,
                                        () -> authorize(method, reader, SPACE, "space_member"));
                }
            }
        }
    }

    @Test
    public void testManagementActionsRequireMoreThanMembership() throws IOException {
        RolePermission reader = member(SPACE, HugePermission.READ);
        for (Method method : routes(RaftAPI.class)) {
            if (action(method) != HugePermission.READ) {
                Assert.assertThrows(ForbiddenException.class, () -> authorize(method, reader, SPACE, GRAPH));
                authorize(method, RolePermission.role(SPACE, "*", HugePermission.SPACE), SPACE, GRAPH);
            }
        }
        Method loading = routes(GraphsAPI.class).stream()
                                                .filter(m -> m.getName().equals("loadingMode") &&
                                                             m.isAnnotationPresent(PUT.class))
                                                .findFirst().orElseThrow();
        Assert.assertThrows(ForbiddenException.class, () -> authorize(loading, reader, SPACE, GRAPH));
        authorize(loading, member(SPACE, HugePermission.WRITE), SPACE, GRAPH);
    }

    private static RolePermission member(String space, HugePermission... grants) {
        RolePermission role = new RolePermission();
        var permissions = role.roles().computeIfAbsent(space, key -> new HashMap<>())
                              .computeIfAbsent(GRAPH, key -> new HashMap<>());
        permissions.put(HugePermission.SPACE_MEMBER, Map.of());
        for (HugePermission grant : grants) {
            permissions.putAll(
                    RolePermission.role(space, GRAPH, grant).roles().get(space).get(GRAPH));
        }
        return role;
    }

    @Test
    public void testBasicAndBearerMemberRequests() throws Exception {
        GraphManager manager = Mockito.mock(GraphManager.class);
        GraphSpace space = new GraphSpace("DEFAULT");
        space.auth(false);
        Mockito.when(manager.graphSpace("DEFAULT")).thenReturn(space);
        Mockito.when(manager.requireAuthentication()).thenReturn(true);
        Mockito.when(manager.authenticate(Mockito.anyMap())).thenAnswer(call -> {
            Map<String, String> credentials = call.getArgument(0);
            String user = credentials.getOrDefault(HugeAuthenticator.KEY_TOKEN,
                                                    credentials.get(HugeAuthenticator.KEY_USERNAME));
            RolePermission role = switch (user) {
                case "readOnly" -> RolePermission.role("DEFAULT", GRAPH, HugePermission.READ);
                case "reader" -> member("DEFAULT", HugePermission.READ);
                case "writer" -> member("DEFAULT", HugePermission.READ, HugePermission.WRITE);
                default -> throw new AssertionError("Unexpected test user");
            };
            return new User(user, role);
        });
        ResourceConfig config = new ResourceConfig(AuthenticationFilter.class, StatusFilter.class,
                                                   RolesAllowedDynamicFeature.class, JacksonFeature.class);
        config.register(new AbstractBinder() {
            @Override
            protected void configure() {
                bind(manager).to(GraphManager.class);
                bind(Mockito.mock(HugeConfig.class)).to(HugeConfig.class);
            }
        });
        // Keep Jersey routing, authentication, role checks and response status handling real.
        for (Class<?> api : List.of(VertexAPI.class, EdgeAPI.class, PropertyKeyAPI.class)) {
            config.registerInstances(Mockito.mock(api, call -> call.getMethod().getReturnType() == String.class ?
                                                               "{}" : Mockito.RETURNS_DEFAULTS.answer(call)));
        }
        ApplicationHandler app = new ApplicationHandler(config);
        for (String user : List.of("readOnly", "reader", "writer")) {
            String basic = Base64.getEncoder().encodeToString((user + ":password").getBytes(StandardCharsets.UTF_8));
            for (String auth : List.of("Basic " + basic, "Bearer " + user)) {
                boolean writer = user.equals("writer");
                checkRequest(app, auth, "POST", "../schema/propertykeys", writer ? 202 : 403);
                for (String path : List.of("vertices", "edges")) {
                    checkRequest(app, auth, "GET", path, 200);
                    checkRequest(app, auth, "GET", path + "/1", 200);
                    checkRequest(app, auth, "POST", path, writer ? 201 : 403);
                    checkRequest(app, auth, "POST", path + "/batch", writer ? 201 : 403);
                    checkRequest(app, auth, "PUT", path + "/1", writer ? 200 : 403);
                    checkRequest(app, auth, "PUT", path + "/batch", writer ? 200 : 403);
                    checkRequest(app, auth, "DELETE", path + "/1", 403);
                }
            }
        }
    }

    private static void checkRequest(ApplicationHandler app, String auth, String method,
                                     String path, int expected) throws Exception {
        URI base = URI.create("http://localhost/graphspaces/DEFAULT/graphs/" + GRAPH + "/graph/");
        ContainerRequest request = new ContainerRequest(URI.create("http://localhost/"), base.resolve(path),
                                                        method, Mockito.mock(SecurityContext.class),
                                                        new MapPropertiesDelegate(), app.getConfiguration());
        request.header(HttpHeaders.AUTHORIZATION, auth);
        if (method.equals("POST") || method.equals("PUT")) {
            String body = method.equals("POST") && path.endsWith("/batch") ? "[]" : "{}";
            request.header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON);
            request.setEntityStream(new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8)));
        }
        Assert.assertEquals(method + " " + path, expected, app.apply(request).get(10, TimeUnit.SECONDS).getStatus());
    }

    @Test
    public void testEdgeEndpointsUseTheSameScopedPermissions() throws IOException {
        for (Method method : endpoints(EdgeAPI.class)) {
            authorize(method, RolePermission.role(SPACE, GRAPH, action(method)), SPACE, GRAPH);
        }
    }

    private static List<Method> endpoints(Class<?> api) {
        List<Method> methods = routes(api);
        Assert.assertEquals(7, methods.size());
        return methods;
    }

    private static List<Method> routes(Class<?> api) {
        return Arrays.stream(api.getDeclaredMethods())
                     .filter(method -> Arrays.stream(method.getAnnotations())
                                             .anyMatch(a -> a.annotationType().isAnnotationPresent(HttpMethod.class)))
                     .toList();
    }

    private static HugePermission action(Method method) {
        if (method.getDeclaringClass() == GremlinAPI.class) {
            return HugePermission.EXECUTE;
        }
        if (method.isAnnotationPresent(GET.class)) {
            return HugePermission.READ;
        }
        return method.isAnnotationPresent(DELETE.class) ? HugePermission.DELETE : HugePermission.WRITE;
    }

    private static void authorize(Method method, RolePermission role,
                                  String space, String graph) throws IOException {
        GraphSpace graphSpace = new GraphSpace(SPACE);
        graphSpace.auth(true);
        GraphManager manager = Mockito.mock(GraphManager.class);
        Mockito.when(manager.graphSpace(Mockito.anyString())).thenReturn(graphSpace);
        MultivaluedMap<String, String> parameters = new MultivaluedHashMap<>();
        parameters.putSingle("graph", graph);
        parameters.putSingle("name", graph);
        if (space != null) {
            parameters.putSingle("graphspace", space);
        }
        UriInfo uri = Mockito.mock(UriInfo.class);
        Mockito.when(uri.getPathParameters()).thenReturn(parameters);
        Authorizer authorizer = new Authorizer(manager, new User("scoped_user", role), uri);
        ContainerRequestContext request = Mockito.mock(ContainerRequestContext.class);
        Mockito.when(request.getSecurityContext()).thenReturn(authorizer);
        ResourceInfo resource = Mockito.mock(ResourceInfo.class);
        Mockito.when(resource.getResourceMethod()).thenReturn(method);
        Mockito.doReturn(method.getDeclaringClass()).when(resource).getResourceClass();
        FeatureContext feature = Mockito.mock(FeatureContext.class);
        new RolesAllowedDynamicFeature().configure(resource, feature);
        ArgumentCaptor<Object> registered = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(feature).register(registered.capture());
        ((ContainerRequestFilter) registered.getValue()).filter(request);
    }
}
