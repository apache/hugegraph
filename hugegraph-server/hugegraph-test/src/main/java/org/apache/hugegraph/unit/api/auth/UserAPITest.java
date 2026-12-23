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


package org.apache.hugegraph.unit.api.auth;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Date;
import java.util.List;

import org.apache.hugegraph.api.auth.UserAPI;
import org.apache.hugegraph.auth.AuthManager;
import org.apache.hugegraph.auth.HugeGraphAuthProxy;
import org.apache.hugegraph.auth.HugeUser;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.serializer.JsonSerializer;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import com.fasterxml.jackson.databind.ObjectMapper;

import jakarta.ws.rs.ForbiddenException;

public class UserAPITest extends BaseUnitTest {

    private static final String SPACE = "DEFAULT";
    private static final String HASH = "stored-password-hash";

    private final UserAPI api = new UserAPI();
    private GraphManager manager;
    private AuthManager authManager;
    private HugeUser user;

    @Before
    public void setup() {
        this.manager = Mockito.mock(GraphManager.class);
        this.authManager = Mockito.mock(AuthManager.class);
        this.user = new HugeUser("user1");
        this.user.password(HASH);
        fillAuditFields(this.user);

        Mockito.when(this.manager.authManager()).thenReturn(this.authManager);
        Mockito.when(this.manager.serializer())
               .thenReturn(JsonSerializer.instance());
        Id id = this.user.id();
        Mockito.when(this.authManager.createUser(Mockito.any()))
               .thenAnswer(call -> {
                   fillAuditFields(call.getArgument(0));
                   return id;
               });
        Mockito.when(this.authManager.getUser(id)).thenReturn(this.user);
        Mockito.when(this.authManager.findUser("user1")).thenReturn(this.user);
        Mockito.when(this.authManager.listAllUsers(100L))
               .thenReturn(List.of(this.user));
    }

    @Test
    public void testResponsesOmitPassword() throws Exception {
        assertNoPassword(this.api.get(this.manager, SPACE, "user1"));
        assertNoPassword(this.api.list(this.manager, SPACE, "user1", 100L));
        String users = this.api.list(this.manager, SPACE, null, 100L);
        Assert.assertTrue(users.startsWith("{\"users\": ["));
        assertNoPassword(users);
        assertNoPassword(this.invoke("create",
                                     "{\"user_name\":\"user1\"," +
                                     "\"user_password\":\"p1\"}"));
        assertNoPassword(this.invoke("update", "{\"user_phone\":\"123\"}"));

        // The stored form still needs the password
        Assert.assertEquals(HASH, this.user.asMap().get("user_password"));
    }

    @Test
    public void testFindByNameChecksSpaceManagerLikeGetById() {
        // Others are already checked by findUser(), don't check them twice
        this.api.list(this.manager, SPACE, "user1", 100L);
        Mockito.verify(this.authManager, Mockito.never()).getUser(Mockito.any());

        Mockito.when(this.authManager.isSpaceManager("space1", "anonymous"))
               .thenReturn(true);
        Mockito.when(this.authManager.getUser(this.user.id()))
               .thenThrow(new ForbiddenException("Permission denied"));
        HugeGraphAuthProxy.setRequestGraphSpace("space1");
        try {
            Assert.assertThrows(ForbiddenException.class, () -> {
                this.api.list(this.manager, "space1", "user1", 100L);
            });
        } finally {
            HugeGraphAuthProxy.resetContext();
        }
    }

    private static void fillAuditFields(HugeUser user) {
        user.creator("admin");
        user.create(new Date());
        user.update(new Date());
    }

    private static void assertNoPassword(String response) {
        Assert.assertTrue(response.contains("\"user_name\":\"user1\""));
        Assert.assertFalse(response.contains("user_password"));
    }

    // The request body type is private, so call the endpoint by reflection
    private String invoke(String name, String body) throws Exception {
        Method method = Arrays.stream(UserAPI.class.getDeclaredMethods())
                              .filter(m -> m.getName().equals(name))
                              .findFirst().orElseThrow();
        Class<?>[] types = method.getParameterTypes();
        Object jsonUser = new ObjectMapper().readValue(body,
                                                       types[types.length - 1]);
        try {
            if (types.length == 3) {
                return (String) method.invoke(this.api, this.manager, SPACE,
                                              jsonUser);
            }
            return (String) method.invoke(this.api, this.manager, SPACE,
                                          "user1", jsonUser);
        } catch (InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }
}
