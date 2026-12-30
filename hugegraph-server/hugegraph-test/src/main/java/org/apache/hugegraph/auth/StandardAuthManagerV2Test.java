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

package org.apache.hugegraph.auth;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.meta.MetaDriver;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.meta.managers.AuthMetaManager;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.Test;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableSet;

public class StandardAuthManagerV2Test {

    @Test
    public void testScopedWriteRejectsMismatchedEntityGraphSpace() {
        StandardAuthManagerV2.checkGraphSpace("SPACE_A", "SPACE_A");
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            StandardAuthManagerV2.checkGraphSpace("SPACE_A", "SPACE_B");
        });
    }

    @Test
    public void testScopedGroupValidationRejectsForeignOrMissingGroup() {
        HugeGroup own = group("SPACE_A", 'a');
        HugeGroup foreign = group("SPACE_B", 'b');

        StandardAuthManagerV2.checkScopedGroup("SPACE_A", own);
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            StandardAuthManagerV2.checkScopedGroup("SPACE_A", foreign);
        });
        try {
            StandardAuthManagerV2.checkScopedGroup("SPACE_A", null);
            Assert.fail("Expected a missing-group error");
        } catch (IllegalArgumentException e) {
            Assert.assertContains("does not exist", e.getMessage());
        }
    }

    @Test
    public void testDeleteGroupRelationsCascadesWithinGraphSpace() {
        AuthManager auth = Mockito.mock(AuthManager.class);
        Id group = IdGenerator.of("group");
        HugeBelong groupRole = groupRole("group-role", group);
        HugeBelong userGroup = userGroup("user-group", group);
        HugeBelong sourceCollision = userGroup(
                "source-collision", group, IdGenerator.of("other-group"));
        HugeBelong targetCollision = userRole("target-collision", group);
        HugeAccess access = access("access", group);

        Mockito.when(auth.listBelongByUser("SPACE_A", group, -1L))
               .thenReturn(Arrays.asList(groupRole, sourceCollision));
        Mockito.when(auth.listBelongByGroup("SPACE_A", group, -1L))
               .thenReturn(Arrays.asList(userGroup, targetCollision));
        Mockito.when(auth.listAccessByGroup("SPACE_A", group, -1L))
               .thenReturn(Collections.singletonList(access));

        StandardAuthManagerV2.deleteGroupRelations(auth, "SPACE_A", group);

        Mockito.verify(auth).listBelongByUser("SPACE_A", group, -1L);
        Mockito.verify(auth).listBelongByGroup("SPACE_A", group, -1L);
        Mockito.verify(auth).listAccessByGroup("SPACE_A", group, -1L);
        Mockito.verify(auth).deleteBelong("SPACE_A", groupRole.id());
        Mockito.verify(auth).deleteBelong("SPACE_A", userGroup.id());
        Mockito.verify(auth, Mockito.never())
               .deleteBelong("SPACE_A", sourceCollision.id());
        Mockito.verify(auth, Mockito.never())
               .deleteBelong("SPACE_A", targetCollision.id());
        Mockito.verify(auth).deleteAccess("SPACE_A", access.id());
        Mockito.verifyNoMoreInteractions(auth);
    }

    @Test
    public void testWhiteIpListIsSharedThroughPD() {
        Map<String, String> store = new HashMap<>();
        MetaDriver driver = Mockito.mock(MetaDriver.class);
        Mockito.when(driver.get(Mockito.anyString())).thenAnswer(
                call -> store.getOrDefault(call.<String>getArgument(0), ""));
        Mockito.doAnswer(call -> store.put(call.getArgument(0), call.getArgument(1)))
               .when(driver).put(Mockito.anyString(), Mockito.anyString());
        Object origin = Whitebox.getInternalState(MetaManager.instance(), "metaDriver");
        Object originAuth = Whitebox.getInternalState(MetaManager.instance(), "authMetaManager");
        Whitebox.setInternalState(MetaManager.instance(), "metaDriver", driver);
        Whitebox.setInternalState(MetaManager.instance(), "authMetaManager",
                                  new AuthMetaManager(driver, "cluster"));
        try {
            AuthManager server1 = authManager();
            // Another server, or the same one after a restart
            AuthManager server2 = authManager();
            Assert.assertEquals(ImmutableSet.of(), server2.listWhiteIPs());
            Assert.assertFalse(server2.getWhiteIpStatus());

            server1.setWhiteIPs(ImmutableSet.of("10.0.0.1", "10.0.0.2"));
            server1.enabledWhiteIpList(true);
            Assert.assertEquals(ImmutableSet.of("10.0.0.1", "10.0.0.2"), server2.listWhiteIPs());
            Assert.assertTrue(server2.getWhiteIpStatus());
        } finally {
            Whitebox.setInternalState(MetaManager.instance(), "metaDriver", origin);
            Whitebox.setInternalState(MetaManager.instance(), "authMetaManager", originAuth);
        }
    }

    private static AuthManager authManager() {
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        Mockito.when(graph.graphSpace()).thenReturn("DEFAULT");
        HugeGraphParams params = Mockito.mock(HugeGraphParams.class);
        Mockito.when(params.graph()).thenReturn(graph);
        Mockito.when(params.configuration())
               .thenReturn(new HugeConfig(new PropertiesConfiguration()));
        return new StandardAuthManagerV2(params);
    }

    private static HugeBelong groupRole(String id, Id group) {
        HugeBelong belong = new HugeBelong(
                "SPACE_A", null, group, IdGenerator.of("role"),
                HugeBelong.GR);
        belong.id(IdGenerator.of(id));
        return belong;
    }

    private static HugeBelong userGroup(String id, Id group) {
        return userGroup(id, IdGenerator.of("user"), group);
    }

    private static HugeBelong userGroup(String id, Id user, Id group) {
        HugeBelong belong = new HugeBelong(
                "SPACE_A", user, group, null, HugeBelong.UG);
        belong.id(IdGenerator.of(id));
        return belong;
    }

    private static HugeBelong userRole(String id, Id role) {
        HugeBelong belong = new HugeBelong(
                "SPACE_A", IdGenerator.of("user"), null, role,
                HugeBelong.UR);
        belong.id(IdGenerator.of(id));
        return belong;
    }

    private static HugeAccess access(String id, Id group) {
        HugeAccess access = new HugeAccess("SPACE_A", group,
                                           IdGenerator.of("target"));
        access.id(IdGenerator.of(id));
        return access;
    }

    private static HugeGroup group(String graphSpace, char suffix) {
        String name = StandardAuthManagerV2.scopedGroupPrefix(graphSpace) +
                      repeat(suffix, 32);
        return new HugeGroup(name);
    }

    private static String repeat(char value, int count) {
        StringBuilder builder = new StringBuilder(count);
        for (int i = 0; i < count; i++) {
            builder.append(value);
        }
        return builder.toString();
    }
}
