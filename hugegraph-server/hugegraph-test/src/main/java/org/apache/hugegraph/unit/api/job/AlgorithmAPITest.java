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

package org.apache.hugegraph.unit.api.job;

import java.util.List;
import java.util.Map;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.api.job.AlgorithmAPI;
import org.apache.hugegraph.auth.AuthContext;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.auth.HugeAuthenticator.User;
import org.apache.hugegraph.auth.HugeGraphAuthProxy;
import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.auth.HugeResource;
import org.apache.hugegraph.auth.ResourceType;
import org.apache.hugegraph.auth.RolePermission;
import org.apache.hugegraph.config.AuthOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.space.GraphSpace;
import org.apache.hugegraph.task.HugeTask;
import org.apache.hugegraph.task.TaskScheduler;
import org.apache.hugegraph.type.HugeType;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import jakarta.ws.rs.ForbiddenException;

public class AlgorithmAPITest {

    private static final String SPACE = "analyses";
    private static final String GRAPH = "counts";
    private final GraphManager manager = Mockito.mock(GraphManager.class);
    private final HugeGraph graph = Mockito.mock(HugeGraph.class);
    private final TaskScheduler scheduler = Mockito.mock(TaskScheduler.class);
    private final AlgorithmAPI api = new AlgorithmAPI();
    private String previous;

    @Before
    public void setup() {
        this.previous = AuthContext.getContext();
        AuthContext.resetContext();
        Mockito.when(this.manager.requireAuthentication()).thenReturn(true);
        Mockito.when(this.manager.graph(SPACE, GRAPH)).thenReturn(this.graph);
        Mockito.when(this.graph.name()).thenReturn(GRAPH);
        Mockito.when(this.graph.graphSpace()).thenReturn(SPACE);
        Mockito.when(this.graph.spaceGraphName()).thenReturn(SPACE + "-" + GRAPH);
        Mockito.when(this.graph.getNextId(HugeType.TASK)).thenReturn(IdGenerator.of(42L));
        Mockito.when(this.graph.taskScheduler()).thenReturn(this.scheduler);
    }

    @After
    public void restore() {
        AuthContext.setContext(this.previous);
    }

    private void useProxy() {
        HugeConfig config = Mockito.mock(HugeConfig.class);
        Mockito.when(this.graph.configuration()).thenReturn(config);
        Mockito.when(this.graph.authManager()).thenReturn(Mockito.mock(AuthManager.class));
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_EXPIRE)).thenReturn(3600L);
        Mockito.when(config.get(AuthOptions.AUTH_CACHE_CAPACITY)).thenReturn(100L);
        Mockito.when(config.get(AuthOptions.AUTH_AUDIT_LOG_RATE)).thenReturn(1000D);
        HugeGraphAuthProxy proxy = new HugeGraphAuthProxy(this.graph);
        Mockito.when(this.manager.graph(SPACE, GRAPH)).thenReturn(proxy);
    }

    private Map<String, Id> submit() {
        return this.api.post(this.manager, SPACE, GRAPH, "count_vertex", Map.of());
    }

    private void deny(RolePermission role) {
        AuthContext.setContext(new User("reader", role).toJson());
        Assert.assertThrows(ForbiddenException.class, this::submit);
        Mockito.verify(this.graph, Mockito.never()).getNextId(HugeType.TASK);
        Mockito.verifyNoInteractions(this.scheduler);
    }

    @Test
    public void testRejectBeforeAllocation() {
        Assert.assertThrows(ForbiddenException.class, this::submit);
        AuthContext.setContext(User.ANONYMOUS.toJson());
        Assert.assertThrows(ForbiddenException.class, this::submit);
        this.deny(RolePermission.NONE);
        this.deny(RolePermission.role(SPACE, GRAPH, HugePermission.READ));
        this.deny(new Grants("other", GRAPH, ResourceType.TASK));
        this.deny(new Grants(SPACE, "other", ResourceType.TASK));
        this.deny(new Grants(SPACE, GRAPH, ResourceType.GREMLIN));
        this.deny(new Grants(SPACE, GRAPH, null));
    }

    @Test
    public void testProxyUsesTaskGrantsAndSubmitter() {
        this.useProxy();
        this.deny(RolePermission.role(SPACE, GRAPH, HugePermission.READ));
        this.deny(new Grants(SPACE, GRAPH, ResourceType.GREMLIN));
        this.checkSubmitter();
    }

    @Test
    public void testRawSchedulerUsesSubmitter() {
        this.checkSubmitter();
    }

    private void checkSubmitter() {
        User caller = new User("analyst", new Grants(SPACE, GRAPH, ResourceType.TASK));
        AuthContext.setContext(caller.toJson());
        Assert.assertEquals(Map.of("task_id", IdGenerator.of(42L)), this.submit());
        Assert.assertEquals(caller, User.fromJson(this.task().context()));
    }

    @Test
    public void testPdSpaceFlagDoesNotGrantTaskExecution() {
        GraphSpace target = new GraphSpace(SPACE);
        Mockito.when(this.manager.isPDEnabled()).thenReturn(true);
        Mockito.when(this.manager.graphSpace(SPACE)).thenReturn(target);
        this.deny(RolePermission.NONE);
        target.auth(true);
        this.deny(RolePermission.NONE);
        target.auth(false);
        this.deny(RolePermission.NONE);
        AuthContext.setContext(User.ANONYMOUS.toJson());
        Assert.assertThrows(ForbiddenException.class, this::submit);
        Mockito.verifyNoInteractions(this.scheduler);
        this.checkSubmitter();
    }

    @Test
    public void testDefaultSpaceRequiresTaskGrants() {
        Mockito.when(this.manager.isPDEnabled()).thenReturn(true);
        Mockito.when(this.manager.graphSpace("DEFAULT")).thenReturn(new GraphSpace("DEFAULT"));
        AuthContext.setContext(new User("reader", RolePermission.NONE).toJson());
        Assert.assertThrows(ForbiddenException.class, () ->
                this.api.post(this.manager, "DEFAULT", GRAPH, "count_vertex", Map.of()));
        Mockito.verify(this.manager, Mockito.never()).graph("DEFAULT", GRAPH);
    }

    @Test
    public void testAuthenticationDisabledKeepsExistingScheduling() {
        Mockito.when(this.manager.requireAuthentication()).thenReturn(false);
        Assert.assertEquals(Map.of("task_id", IdGenerator.of(42L)), this.submit());
        Assert.assertNull(this.task().context());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private HugeTask<?> task() {
        ArgumentCaptor<HugeTask> capture = ArgumentCaptor.forClass(HugeTask.class);
        Mockito.verify(this.scheduler).schedule(capture.capture());
        return capture.getValue();
    }

    private static final class Grants extends RolePermission {

        Grants(String space, String graph, ResourceType execute) {
            this.add(space, graph, HugePermission.READ, HugeResource.ALL_RES);
            this.add(space, graph, HugePermission.WRITE, resources(ResourceType.TASK));
            if (execute != null) {
                this.add(space, graph, HugePermission.EXECUTE, resources(execute));
            }
        }

        private static Map<String, List<HugeResource>> resources(ResourceType type) {
            return Map.of(type.name() + "#*", List.of(new HugeResource(type, "*", null)));
        }
    }
}
