/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.unit.api.space;

import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.hugegraph.api.space.SchemaTemplateAPI;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.junit.Test;
import org.mockito.Mockito;

import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.core.SecurityContext;

public class SchemaTemplateAPITest {

    private static final String GRAPHSPACE = "space";
    private static final String CREATOR = "creator";

    @Test
    public void testMemberListsTemplatesInSelectedSpace() {
        SecurityContext member = Mockito.mock(SecurityContext.class);
        Mockito.when(member.isUserInRole("space_member")).thenReturn(true);
        GraphManager manager = Mockito.mock(GraphManager.class);
        Mockito.when(manager.isPDEnabled()).thenReturn(true);
        Mockito.when(manager.schemaTemplates("DEFAULT"))
               .thenReturn(Set.of("default-template"));
        Mockito.when(manager.schemaTemplates(GRAPHSPACE))
               .thenReturn(Set.of("space-template"));

        SchemaTemplateAPI api = new SchemaTemplateAPI();
        Assert.assertEquals(Map.of("schema_templates", Set.of("default-template")),
                            api.list(manager, "DEFAULT", member));
        Assert.assertEquals(Map.of("schema_templates", Set.of("space-template")),
                            api.list(manager, GRAPHSPACE, member));
    }

    @Test
    public void testCreatorCanManageTemplate() {
        Supplier<AuthManager> authManager =
                Mockito.mock(Supplier.class);

        Assert.assertTrue(canManage(authManager, CREATOR));
        Mockito.verifyNoInteractions(authManager);
    }

    @Test
    public void testGlobalAdminCanManageAnotherUsersTemplate() {
        Assert.assertTrue(canManage(authManager(true, false), "admin"));
    }

    @Test
    public void testSpaceManagerCanManageAnotherUsersTemplate() {
        Assert.assertTrue(canManage(authManager(false, true),
                                    "space-admin"));
    }

    @Test
    public void testUnrelatedUserCannotManageTemplate() {
        Assert.assertFalse(canManage(authManager(false, false), "member"));
    }

    @Test
    public void testUserWithoutRoleInSpaceIsRefused() {
        SecurityContext user = Mockito.mock(SecurityContext.class);
        Assert.assertThrows(ForbiddenException.class, () -> checkSpaceRole(user));

        // A member, or any user when the space has no role check
        Mockito.when(user.isUserInRole("space_member")).thenReturn(true);
        checkSpaceRole(user);
    }

    private static void checkSpaceRole(SecurityContext user) {
        Whitebox.invokeStatic(SchemaTemplateAPI.class,
                              new Class<?>[]{SecurityContext.class, String.class},
                              "checkSpaceRole", user, GRAPHSPACE);
    }

    private static Supplier<AuthManager> authManager(boolean admin,
                                                     boolean spaceManager) {
        AuthManager auth = Mockito.mock(AuthManager.class);
        Mockito.when(auth.isAdminManager(Mockito.anyString()))
               .thenReturn(admin);
        Mockito.when(auth.isSpaceManager(GRAPHSPACE, "space-admin"))
               .thenReturn(spaceManager);
        return () -> auth;
    }

    private static boolean canManage(
            Supplier<AuthManager> authManager,
            String username) {
        return Whitebox.invokeStatic(
                SchemaTemplateAPI.class,
                new Class<?>[]{Supplier.class, String.class,
                               String.class, String.class},
                "canManage",
                authManager, GRAPHSPACE, CREATOR, username);
    }
}
