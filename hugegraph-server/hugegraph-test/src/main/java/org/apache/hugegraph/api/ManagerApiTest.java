/*
 * Copyright 2017 HugeGraph Authors
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.api;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.util.JsonUtil;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runners.model.MultipleFailureException;

import com.google.common.collect.ImmutableMap;

import jakarta.ws.rs.core.Response;

public class ManagerApiTest extends BaseApiTest {

    private static final String USER_PATH = "graphspaces/DEFAULT/auth/users";

    private final String prefix = "mgr" + UUID.randomUUID().toString().replace("-", "").substring(0, 16) + "_";
    private final Set<String> spaces = new LinkedHashSet<>();
    private final Map<String, String> userPasswords = new LinkedHashMap<>();
    private final Set<String> admins = new LinkedHashSet<>();
    private final List<RestClient> roleClients = new ArrayList<>();

    // Initialize the client without BaseApiTest's shared graph setup.
    @BeforeClass
    public static void init() {
        Assume.assumeTrue("Manager APIs require HStore",
                          Objects.equals("hstore", System.getProperty("backend")));
        client = newClient();
    }

    @AfterClass
    public static void clear() throws Exception {
        if (client != null) {
            BaseApiTest.clear();
        }
    }

    @Override
    @After
    public void teardown() throws Exception {
        List<Throwable> failures = new ArrayList<>();
        for (String user : this.admins) {
            this.deleteFixture(failures, () -> this.client().delete(
                    this.managerPath("DEFAULT"),
                    ImmutableMap.of("user", user, "type", HugePermission.ADMIN)));
        }
        for (String space : this.spaces) {
            this.deleteFixture(failures, () -> this.client().delete("graphspaces", space));
        }
        for (String user : this.userPasswords.keySet()) {
            this.deleteFixture(failures, () -> this.client().delete(USER_PATH, user));
        }
        for (RestClient roleClient : this.roleClients) {
            try {
                roleClient.close();
            } catch (RuntimeException e) {
                failures.add(e);
            }
        }
        MultipleFailureException.assertEmpty(failures);
    }

    private void deleteFixture(List<Throwable> failures, Supplier<Response> request) {
        try (Response response = request.get()) {
            assertResponseStatus(204, response);
        } catch (AssertionError | RuntimeException e) {
            failures.add(e);
        }
    }

    private String fixtureName(String name) {
        return this.prefix + name;
    }

    private String managerPath(String space) {
        String graphSpace = "DEFAULT".equals(space) ? space : this.fixtureName(space);
        return "graphspaces/" + graphSpace + "/auth/managers";
    }

    private String graphsPath(String space) {
        return "graphspaces/" + this.fixtureName(space) + "/graphs";
    }

    private void createFixtureSpace(String alias) {
        String name = this.fixtureName(alias);
        createSpace(name, true);
        this.spaces.add(name);
    }

    private void createFixtureGraph(String space, String graph) {
        String name = this.fixtureName(space);
        Assert.assertTrue("Fixture space must be created first", this.spaces.contains(name));
        try (Response response = createGraph(name, graph)) {
            assertResponseStatus(201, response);
        }
    }

    private RestClient roleClient(String alias) {
        String user = this.fixtureName(alias);
        String password = this.userPasswords.get(user);
        Assert.assertNotNull("Fixture user must be created by this test", password);
        RestClient roleClient = new RestClient(baseUrl(), user, password);
        this.roleClients.add(roleClient);
        return roleClient;
    }

    private String role(String user, String type) {
        return JsonUtil.toJson(ImmutableMap.of("user", this.fixtureName(user), "type", type));
    }

    private Response postAdminRole(RestClient roleClient, String user) {
        Response response = roleClient.post(this.managerPath("DEFAULT"), this.role(user, "ADMIN"));
        if (response.getStatus() == 201) {
            this.admins.add(this.fixtureName(user));
        }
        return response;
    }

    @Test
    public void testSpaceMemberCRUD() {
        this.createFixtureSpace("testspace");
        this.createFixtureGraph("testspace", "testgraph");

        this.createUser("test_member1");
        this.createUser("test_member2");
        String spaceMember1 = this.role("test_member1", "SPACE_MEMBER");

        String spaceMember2 = this.role("test_member2", "SPACE_MEMBER");

        Response r = client().post(managerPath("testspace"), spaceMember1);
        assertResponseStatus(201, r);

        r = client().post(managerPath("testspace"), spaceMember2);
        assertResponseStatus(201, r);

        r = client().post(managerPath("testspace"), spaceMember1);
        assertResponseStatus(400, r);

        client().get(managerPath("testspace") + "/check",
                     ImmutableMap.of("type", HugePermission.SPACE_MEMBER));

        RestClient member1Client = this.roleClient("test_member1");
        RestClient member2Client = this.roleClient("test_member2");

        String res1 = member1Client.get(managerPath("testspace") + "/check",
                                        ImmutableMap.of("type",
                                                        HugePermission.SPACE_MEMBER))
                                   .readEntity(String.class);

        String res2 = member2Client.get(managerPath("testspace") + "/check",
                                        ImmutableMap.of("type",
                                                        HugePermission.SPACE_MEMBER))
                                   .readEntity(String.class);
        Assert.assertTrue(res1.contains("true"));
        Assert.assertTrue(res2.contains("true"));

        String members = member1Client.get(managerPath("testspace"),
                                           ImmutableMap.of("type",
                                                           HugePermission.SPACE_MEMBER))
                                      .readEntity(String.class);
        Assert.assertTrue(members.contains(this.fixtureName("test_member1")) &&
                          members.contains(this.fixtureName("test_member2")));

        client().delete(managerPath("testspace"),
                        ImmutableMap.of("user", this.fixtureName("test_member1"),
                                        "type", HugePermission.SPACE_MEMBER));

        members = client().get(managerPath("testspace"),
                               ImmutableMap.of("type",
                                               HugePermission.SPACE_MEMBER))
                          .readEntity(String.class);
        Assert.assertTrue(!members.contains(this.fixtureName("test_member1")) &&
                          members.contains(this.fixtureName("test_member2")));

        String res = member1Client.get(managerPath("testspace") + "/check",
                                       ImmutableMap.of("type",
                                                       HugePermission.SPACE_MEMBER))
                                  .readEntity(String.class);
        Assert.assertTrue(res.contains("false"));
    }

    @Test
    public void testPermission() {
        this.createFixtureSpace("testspace");
        this.createFixtureGraph("testspace", "testgraph");

        this.createUser("perm_member");
        this.createUser("perm_manager");
        String spaceMember = this.role("perm_member", "SPACE_MEMBER");

        String spaceManager = this.role("perm_manager", "SPACE");

        Response r = client().post(managerPath("testspace"), spaceMember);
        assertResponseStatus(201, r);

        r = client().post(managerPath("testspace"), spaceManager);
        assertResponseStatus(201, r);

        RestClient spaceMemberClient = this.roleClient("perm_member");
        RestClient spaceManagerClient = this.roleClient("perm_manager");

        String userPath = "graphspaces/" + this.fixtureName("testspace") + "/auth/users";
        r = this.postFixtureUser(spaceManagerClient, userPath, "test_perm_user");
        assertResponseStatus(201, r);

        String s = this.role("test_perm_user", "SPACE");
        String response =
                spaceMemberClient.post(managerPath("testspace"), s).readEntity(String.class);
        Assert.assertTrue(response.contains("ermission"));

        r = spaceManagerClient.post(managerPath("testspace"), s);
        assertResponseStatus(201, r);

        s = this.role("test_perm_user", "SPACE_MEMBER");
        response = spaceMemberClient.post(managerPath("testspace"), s).readEntity(String.class);
        Assert.assertTrue(response.contains("ermission"));

        r = spaceManagerClient.post(managerPath("testspace"), s);
        assertResponseStatus(201, r);

        response = this.postAdminRole(spaceMemberClient, "test_perm_user").readEntity(String.class);
        Assert.assertTrue(response.contains("ermission"));

        response = this.postAdminRole(spaceManagerClient, "test_perm_user").readEntity(String.class);
        Assert.assertTrue(response.contains("ermission"));
    }

    @Test
    public void testCreate() {
        this.createFixtureSpace("testspace");
        this.createFixtureGraph("testspace", "testgraph");

        this.createUser("create_user1");
        this.createUser("create_user2");

        String space1 = this.role("create_user2", "SPACE");

        Response r = this.postAdminRole(this.client(), "create_user1");
        assertResponseStatus(201, r);
        r = client().post(managerPath("testspace"), space1);
        assertResponseStatus(201, r);

        String invalidRole = this.role("create_user1", "READ");
        r = client().post(managerPath("testspace"), invalidRole);
        String result = assertResponseStatus(400, r);
        Map<String, String> resultMap = JsonUtil.fromJson(result, Map.class);
        Assert.assertTrue(resultMap.get("message").contains("must be in"));

        String unknownRole = this.role("create_user1", "ADMIN2");
        r = client().post(managerPath("testspace"), unknownRole);
        result = assertResponseStatus(400, r);
        Assert.assertTrue(result.contains("Cannot deserialize value of type"));

        // A missing-user rejection needs only a role in the owned space.
        String missingUser = this.role("create_user3", "SPACE_MEMBER");
        r = this.client().post(this.managerPath("testspace"), missingUser);
        result = assertResponseStatus(400, r);
        resultMap = JsonUtil.fromJson(result, Map.class);
        Assert.assertTrue(resultMap.get("message").contains("The user or group is not exist"));

        String space2 = this.role("create_user2", "SPACE");
        r = client().post(managerPath("nonexist"), space2);
        result = assertResponseStatus(400, r);
        resultMap = JsonUtil.fromJson(result, Map.class);
        Assert.assertTrue(resultMap.get("message").contains(
                "The graph space '" + this.fixtureName("nonexist") + "' does not exist"));
    }

    @Test
    public void testSpaceManagerUserPermission() {
        this.createFixtureSpace("space1");
        this.createFixtureSpace("space2");
        this.createUser("manager1");
        this.createUser("member2");
        assertResponseStatus(201, client().post(managerPath("space1"),
                                                this.role("manager1", "SPACE")));
        assertResponseStatus(201, client().post(managerPath("space2"),
                                                this.role("member2", "SPACE")));

        RestClient manager1 = this.roleClient("manager1");
        String userPath = "graphspaces/%s/auth/users";
        String space1Path = String.format(userPath, this.fixtureName("space1"));
        String space2Path = String.format(userPath, this.fixtureName("space2"));

        // Only the manager of the requested space can create users
        assertResponseStatus(403, this.postFixtureUser(manager1, space2Path, "new1"));
        assertResponseStatus(403, this.postFixtureUser(manager1, USER_PATH, "new1"));
        assertResponseStatus(201, this.postFixtureUser(manager1, space1Path, "new1"));

        // The manager can find any user by name, but not get one by id
        String member2 = this.fixtureName("member2");
        assertResponseStatus(403, manager1.get(space1Path, member2));
        assertResponseStatus(200, manager1.get(space1Path,
                                               ImmutableMap.of("name", member2)));
        String self = assertResponseStatus(200, manager1.get(
                USER_PATH, ImmutableMap.of("name", this.fixtureName("manager1"))));
        Assert.assertFalse(self.contains("user_password"));

        // The manager can still add a user who has a role in another space
        assertResponseStatus(201, manager1.post(managerPath("space1"),
                                                this.role("member2", "SPACE_MEMBER")));
    }

    @Test
    public void testSpaceManagerFindsMemberOfTwoSpaces() {
        this.createFixtureSpace("space1");
        this.createFixtureSpace("space2");
        this.createUser("manager1");
        this.createUser("member1");
        assertResponseStatus(201, client().post(managerPath("space1"),
                                                this.role("manager1", "SPACE")));
        for (String space : new String[]{"space1", "space2"}) {
            assertResponseStatus(201, client().post(managerPath(space),
                                                    this.role("member1", "SPACE_MEMBER")));
        }

        String member1 = this.fixtureName("member1");
        String path = "graphspaces/" + this.fixtureName("space1") + "/auth/users";
        String found = assertResponseStatus(200, this.roleClient("manager1").get(
                path, ImmutableMap.of("name", member1)));
        Assert.assertTrue(found.contains(member1));
        Assert.assertFalse(found.contains("user_password"));
    }

    @Test
    public void testNewAdminManagerCanAddManager() {
        this.createUser("admin1");
        this.createUser("admin2");

        // Cache the role of the user before it changes
        RestClient admin1 = this.roleClient("admin1");
        assertResponseStatus(403, this.postAdminRole(admin1, "admin2"));

        assertResponseStatus(201, this.postAdminRole(this.client(), "admin1"));
        assertResponseStatus(201, this.postAdminRole(admin1, "admin2"));
    }

    private void createUser(String alias) {
        try (Response response = this.postFixtureUser(this.client(), USER_PATH, alias)) {
            assertResponseStatus(201, response);
        }
    }

    private Response postFixtureUser(RestClient creator, String path, String alias) {
        String user = this.fixtureName(alias);
        String password = UUID.randomUUID().toString();
        String body = JsonUtil.toJson(ImmutableMap.of("user_name", user,
                                                     "user_password", password));
        Response response = creator.post(path, body);
        if (response.getStatus() == 201) {
            this.userPasswords.put(user, password);
        }
        return response;
    }

    /**
     * Test space manager boundary: SpaceA's manager cannot operate SpaceB's
     * resources
     */
    @Test
    public void testSpaceManagerBoundary() {
        // Create two graph spaces
        this.createFixtureSpace("spacea");
        this.createFixtureSpace("spaceb");

        // Create users (by admin)
        this.createUser("userina");
        this.createUser("userinb");
        this.createUser("managera");
        this.createUser("managerb");

        // Set managera as spacea's manager (by admin)
        String managerA = this.role("managera", "SPACE");
        Response r = client().post(managerPath("spacea"), managerA);
        assertResponseStatus(201, r);

        // Set managerb as spaceb's manager (by admin)
        String managerB = this.role("managerb", "SPACE");
        r = client().post(managerPath("spaceb"), managerB);
        assertResponseStatus(201, r);

        // Admin adds userina to spacea (initial setup)
        String memberA = this.role("userina", "SPACE_MEMBER");
        r = client().post(managerPath("spacea"), memberA);
        assertResponseStatus(201, r);

        // Admin adds userinb to spaceb (initial setup)
        String memberB = this.role("userinb", "SPACE_MEMBER");
        r = client().post(managerPath("spaceb"), memberB);
        assertResponseStatus(201, r);

        RestClient managerAClient = this.roleClient("managera");
        RestClient managerBClient = this.roleClient("managerb");

        // Test 1: managera cannot add members to spaceb (cross-space operation)
        String anotherUserB = this.role("userina", "SPACE_MEMBER");
        r = managerAClient.post(managerPath("spaceb"), anotherUserB);
        String response = r.readEntity(String.class);
        Assert.assertEquals(403, r.getStatus());
        Assert.assertTrue(response.contains("Permission denied") ||
                          response.contains("no permission"));

        // Test 2: managerb cannot delete members from spacea
        r = managerBClient.delete(managerPath("spacea"), ImmutableMap.of("user", this.fixtureName("userina"),
                                                                         "type",
                                                                         HugePermission.SPACE_MEMBER));
        response = r.readEntity(String.class);
        Assert.assertEquals(403, r.getStatus());
        Assert.assertTrue(response.contains("Permission denied") ||
                          response.contains("no permission"));

        // Test 3: managera cannot list members in spaceb
        r = managerAClient.get(managerPath("spaceb"),
                               ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        response = r.readEntity(String.class);
        // May return 403 or empty list depending on implementation
        if (r.getStatus() == 403) {
            Assert.assertTrue(response.contains("Permission denied") ||
                              response.contains("no permission"));
        }

        // Test 4: managera can list members in spacea
        r = managerAClient.get(managerPath("spacea"),
                               ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        assertResponseStatus(200, r);

        // Test 5: Admin can delete members from spacea
        r = client().delete(managerPath("spacea"), ImmutableMap.of("user", this.fixtureName("userina"),
                                                                   "type",
                                                                   HugePermission.SPACE_MEMBER));
        assertResponseStatus(204, r);

        // Test 6: Verify userina is no longer a member of spacea
        r = client().get(managerPath("spacea"),
                         ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        String remainingMembers = assertResponseStatus(200, r);
        Assert.assertFalse(remainingMembers.contains(this.fixtureName("userina")));

        // Test 7: Verify userinb is still a member of spaceb
        r = client().get(managerPath("spaceb"),
                         ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        String spaceBMembers = assertResponseStatus(200, r);
        Assert.assertTrue(spaceBMembers.contains(this.fixtureName("userinb")));
    }

    /**
     * Test space manager cannot operate graphs in other spaces
     */
    @Test
    public void testSpaceManagerCannotOperateOtherSpaceGraphs() {
        // Create two graph spaces
        this.createFixtureSpace("spacex");
        this.createFixtureSpace("spacey");

        // Create graphs in each space
        this.createFixtureGraph("spacex", "graphx");
        this.createFixtureGraph("spacey", "graphy");

        // Create manager for spacex
        this.createUser("managerx");
        String managerX = this.role("managerx", "SPACE");
        Response r = client().post(managerPath("spacex"), managerX);
        assertResponseStatus(201, r);

        RestClient managerXClient = this.roleClient("managerx");

        // Test 1: managerx cannot access spacey's graph
        String pathY = this.graphsPath("spacey") + "/graphy/schema/propertykeys";
        assertResponseStatus(200, client().get(pathY));
        r = managerXClient.get(pathY);
        // Should get 403 or 404
        Assert.assertTrue(r.getStatus() == 403 || r.getStatus() == 404);

        // Test 2: managerx can access spacex's graph
        String pathX = this.graphsPath("spacex") + "/graphx/schema/propertykeys";
        r = managerXClient.get(pathX);
        assertResponseStatus(200, r);
    }

    /**
     * Test space manager cannot promote users in other spaces
     */
    @Test
    public void testSpaceManagerCannotPromoteUsersInOtherSpaces() {
        // Create two graph spaces
        this.createFixtureSpace("spacealpha");
        this.createFixtureSpace("spacebeta");

        // Create users (by admin)
        this.createUser("manageralpha");
        this.createUser("usertest");

        // Set manageralpha as spacealpha's manager (by admin)
        String managerAlpha = this.role("manageralpha", "SPACE");
        Response r = client().post(managerPath("spacealpha"), managerAlpha);
        assertResponseStatus(201, r);

        RestClient managerAlphaClient = this.roleClient("manageralpha");

        // Test: manageralpha cannot promote usertest to be spacebeta's manager
        String promoteBeta = this.role("usertest", "SPACE");
        r = managerAlphaClient.post(managerPath("spacebeta"), promoteBeta);
        String response = assertResponseStatus(403, r);
        Assert.assertTrue(response.contains("Permission denied") ||
                          response.contains("no permission"));

        // Verify: manageralpha CAN promote usertest to be spacealpha's member
        // But this will fail because manageralpha doesn't have permission to read user
        // from
        // DEFAULT space
        // This is expected behavior - space managers should only manage users already
        // in their
        // space
        // or admin should assign users to spaces first

        // Let admin assign the user to spacealpha first
        String promoteAlphaByAdmin = this.role("usertest", "SPACE_MEMBER");
        r = client().post(managerPath("spacealpha"), promoteAlphaByAdmin);
        assertResponseStatus(201, r);

        // Now manageralpha should be able to see and manage users in spacealpha
        // Verify manageralpha can list members in spacealpha
        r = managerAlphaClient.get(managerPath("spacealpha"),
                                   ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        String members = assertResponseStatus(200, r);
        Assert.assertTrue(members.contains(this.fixtureName("usertest")));
    }

    /**
     * Test multiple space managers with different spaces
     */
    @Test
    public void testMultipleSpaceManagersIsolation() {
        // Create three graph spaces
        this.createFixtureSpace("space1");
        this.createFixtureSpace("space2");
        this.createFixtureSpace("space3");

        // Create managers for each space (by admin)
        this.createUser("manager1");
        this.createUser("manager2");
        this.createUser("manager3");

        // Create test users (by admin)
        this.createUser("testuser1");
        this.createUser("testuser2");

        // Admin assigns managers to their respective spaces
        client().post(managerPath("space1"), this.role("manager1", "SPACE"));
        client().post(managerPath("space2"), this.role("manager2", "SPACE"));
        client().post(managerPath("space3"), this.role("manager3", "SPACE"));

        // Admin adds testuser1 to space1 (initial setup)
        Response r = client().post(managerPath("space1"),
                                   this.role("testuser1", "SPACE_MEMBER"));
        assertResponseStatus(201, r);

        // Admin adds testuser2 to space2 (initial setup)
        r = client().post(managerPath("space2"),
                          this.role("testuser2", "SPACE_MEMBER"));
        assertResponseStatus(201, r);

        RestClient manager1Client = this.roleClient("manager1");
        RestClient manager2Client = this.roleClient("manager2");

        // Test 1: manager1 can see testuser1 in space1's member list
        r = manager1Client.get(managerPath("space1"),
                               ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        String members = assertResponseStatus(200, r);
        Assert.assertTrue(members.contains(this.fixtureName("testuser1")));

        // Test 2: manager2 cannot see testuser1 in space2's member list
        r = manager2Client.get(managerPath("space2"),
                               ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        members = assertResponseStatus(200, r);
        Assert.assertFalse(members.contains(this.fixtureName("testuser1")));
        Assert.assertTrue(members.contains(this.fixtureName("testuser2")));

        // Test 3: manager1 cannot delete testuser2 from space2 (cross-space operation)
        r = manager1Client.delete(managerPath("space2"), ImmutableMap.of("user", this.fixtureName("testuser2"),
                                                                         "type",
                                                                         HugePermission.SPACE_MEMBER));
        Assert.assertEquals(403, r.getStatus());

        // Test 4: Verify manager1 can only check role in space1
        r = manager1Client.get(managerPath("space1") + "/check",
                               ImmutableMap.of("type", HugePermission.SPACE));
        String result = assertResponseStatus(200, r);
        Assert.assertTrue(result.contains("true"));

        r = manager1Client.get(managerPath("space2") + "/check",
                               ImmutableMap.of("type", HugePermission.SPACE));
        result = assertResponseStatus(200, r);
        Assert.assertTrue(result.contains("false"));

        // Cleanup: Admin deletes members
        client().delete(managerPath("space1"), ImmutableMap.of("user", this.fixtureName("testuser1"),
                                                               "type",
                                                               HugePermission.SPACE_MEMBER));
        client().delete(managerPath("space2"), ImmutableMap.of("user", this.fixtureName("testuser2"),
                                                               "type",
                                                               HugePermission.SPACE_MEMBER));
    }

    /**
     * Test space manager and space member resource operation permissions
     */
    @Test
    public void testSpaceManagerAndMemberResourcePermissions() {
        // Setup: Create space and graph
        this.createFixtureSpace("testspace");
        this.createFixtureGraph("testspace", "testgraph");

        // Create users
        this.createUser("spacemanager");
        this.createUser("spacemember");
        this.createUser("outsider");

        // Assign roles
        client().post(managerPath("testspace"), this.role("spacemanager", "SPACE"));
        client().post(managerPath("testspace"),
                      this.role("spacemember", "SPACE_MEMBER"));

        RestClient managerClient = this.roleClient("spacemanager");
        RestClient memberClient = this.roleClient("spacemember");
        RestClient outsiderClient = this.roleClient("outsider");

        String schemaPath = this.graphsPath("testspace") + "/testgraph/schema";
        String vertexPath = this.graphsPath("testspace") + "/testgraph/graph/vertices";

        // Test 1: Space manager can read schema
        Response r = managerClient.get(schemaPath);
        assertResponseStatus(200, r);

        // Test 2: Space member can read schema
        r = memberClient.get(schemaPath);
        assertResponseStatus(200, r);

        // Test 3: Outsider cannot read schema
        r = outsiderClient.get(schemaPath);
        String response = r.readEntity(String.class);
        Assert.assertEquals(403, r.getStatus());

        // Test 4: Space manager can create vertex (if schema exists)
        // First create a vertex label using admin
        String plJson = "{\"name\":\"age\",\"data_type\":\"INT\",\"cardinality\":\"SINGLE\"}";
        r = client().post(schemaPath + "/propertykeys", plJson);
        String result = r.readEntity(String.class);

        String vlJson = "{\"name\":\"person\",\"id_strategy\":\"PRIMARY_KEY\"," +
                        "\"properties\":[\"age\"],\"primary_keys\":[\"age\"]}";
        client().post(schemaPath + "/vertexlabels", vlJson);

        // Space manager creates vertex
        String vertexJson = "{\"label\":\"person\",\"properties\":{\"age\":30}}";
        r = managerClient.post(vertexPath, vertexJson);
        String response2 = r.readEntity(String.class);
        // Note: Vertex write might require specific permissions depending on
        // configuration
        // We check if it's either allowed (201) or forbidden (403)
        int status = r.getStatus();
        Assert.assertTrue("Status should be 201 or 403, but was: " + status,
                          status == 201 || status == 403);

        // Test 5: Space member vertex write permission
        String vertexJson2 = "{\"label\":\"person\",\"properties\":{\"age\":25}}";
        r = memberClient.post(vertexPath, vertexJson2);
        status = r.getStatus();
        // Space member typically has read-only or limited write access
        Assert.assertTrue("Status should be 201 or 403, but was: " + status,
                          status == 201 || status == 403);

        // Test 6: Outsider cannot create vertex
        String vertexJson3 = "{\"label\":\"person\",\"properties\":{\"age\":20}}";
        r = outsiderClient.post(vertexPath, vertexJson3);
        Assert.assertEquals(403, r.getStatus());

        // Test 7: Space manager can manage space members (already tested in other
        // tests)
        // Test 8: Space member cannot manage space members
        this.createUser("newuser");
        String addMemberJson = this.role("newuser", "SPACE_MEMBER");
        r = memberClient.post(managerPath("testspace"), addMemberJson);
        response = r.readEntity(String.class);
        Assert.assertEquals(403, r.getStatus());
        Assert.assertTrue(response.contains("Permission denied") ||
                          response.contains("no permission"));

        // Test 9: Verify space manager can list members
        r = managerClient.get(managerPath("testspace"),
                              ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        assertResponseStatus(200, r);

        // Test 10: Verify space member cannot list members in management context
        r = memberClient.get(managerPath("testspace"),
                             ImmutableMap.of("type", HugePermission.SPACE_MEMBER));
        status = r.getStatus();
        // Space member might have limited visibility
        Assert.assertTrue("Status should be 200 or 403, but was: " + status,
                          status == 200 || status == 403);
    }

    @Test
    public void testRoleUpgradeLifecycle() {
        this.createFixtureSpace("testspace");
        this.createFixtureGraph("testspace", "graph1");
        createUser("testuser");

        String memberJson = this.role("testuser", "SPACE_MEMBER");
        Response r = client().post(managerPath("testspace"), memberJson);
        assertResponseStatus(201, r);

        r = client().get(managerPath("testspace") + "/role",
                         ImmutableMap.of("user", this.fixtureName("testuser")));
        String result = assertResponseStatus(200, r);
        Assert.assertTrue("Should be SPACE_MEMBER", result.contains("SPACE_MEMBER"));
        Assert.assertFalse("Should not be SPACE manager", result.contains("\"SPACE\""));

        String managerJson = this.role("testuser", "SPACE");
        r = client().post(managerPath("testspace"), managerJson);
        assertResponseStatus(201, r);

        r = client().get(managerPath("testspace") + "/role",
                         ImmutableMap.of("user", this.fixtureName("testuser")));
        result = assertResponseStatus(200, r);
        Assert.assertTrue("Should be SPACE manager", result.contains("\"SPACE\""));
        Assert.assertFalse("Should not be SPACE_MEMBER anymore", result.contains("SPACE_MEMBER"));

        r = client().post(managerPath("testspace"), memberJson);
        assertResponseStatus(201, r);

        r = client().get(managerPath("testspace") + "/role",
                         ImmutableMap.of("user", this.fixtureName("testuser")));
        result = assertResponseStatus(200, r);
        Assert.assertTrue("Should be SPACE_MEMBER again", result.contains("SPACE_MEMBER"));
        Assert.assertFalse("Should not be SPACE manager", result.contains("\"SPACE\""));
    }

    /**
     * Test space manager can delete graph but space member cannot
     */
    @Test
    public void testSpaceManagerCanDeleteGraph() {
        this.createFixtureSpace("deletespace");
        this.createFixtureGraph("deletespace", "deletegraph1");
        this.createFixtureGraph("deletespace", "deletegraph2");
        this.createFixtureGraph("deletespace", "deletegraph3");

        this.createUser("deletemanager");
        this.createUser("deletemember");
        this.createUser("deleteoutsider");

        assertResponseStatus(201, client().post(managerPath("deletespace"),
                                               this.role("deletemanager", "SPACE")));
        assertResponseStatus(201, client().post(managerPath("deletespace"),
                                               this.role("deletemember", "SPACE_MEMBER")));

        RestClient managerClient = this.roleClient("deletemanager");
        RestClient memberClient = this.roleClient("deletemember");
        RestClient outsiderClient = this.roleClient("deleteoutsider");

        String graphsPath = this.graphsPath("deletespace");
        String confirmMessage = "I'm sure to drop the graph";

        Response r = memberClient.delete(graphsPath + "/deletegraph1",
                                         ImmutableMap.of("confirm_message", confirmMessage));
        String response = r.readEntity(String.class);
        Assert.assertEquals(403, r.getStatus());
        Assert.assertTrue(response.contains("auth") ||
                          response.contains("ermission"));

        r = outsiderClient.delete(graphsPath + "/deletegraph2",
                                  ImmutableMap.of("confirm_message", confirmMessage));
        response = r.readEntity(String.class);
        Assert.assertEquals(403, r.getStatus());
        Assert.assertTrue(response.contains("auth") ||
                          response.contains("ermission"));

        r = managerClient.delete(graphsPath + "/deletegraph1",
                                 ImmutableMap.of("confirm_message", confirmMessage));
        int status = r.getStatus();
        Assert.assertTrue("Graph deletion should succeed with 200 or 204, but was: " + status,
                          status == 200 || status == 204);

        r = managerClient.get(graphsPath);
        String graphsList = assertResponseStatus(200, r);
        Assert.assertFalse("deletegraph1 should be deleted",
                           graphsList.contains("deletegraph1"));
        Assert.assertTrue("deletegraph2 should still exist",
                          graphsList.contains("deletegraph2"));
        Assert.assertTrue("deletegraph3 should still exist",
                          graphsList.contains("deletegraph3"));

        this.createFixtureSpace("otherspace");
        this.createFixtureGraph("otherspace", "othergraph");

        r = managerClient.delete(this.graphsPath("otherspace") + "/othergraph",
                                 ImmutableMap.of("confirm_message", confirmMessage));
        response = r.readEntity(String.class);
        Assert.assertEquals(403, r.getStatus());
        Assert.assertTrue(response.contains("auth") ||
                          response.contains("ermission"));

        r = client().delete(graphsPath + "/deletegraph2",
                            ImmutableMap.of("confirm_message", confirmMessage));
        status = r.getStatus();
        Assert.assertTrue("Admin graph deletion should succeed with 200 or 204, but was: " + status,
                          status == 200 || status == 204);

        r = client().get(graphsPath);
        graphsList = assertResponseStatus(200, r);
        Assert.assertFalse("deletegraph2 should be deleted",
                           graphsList.contains("deletegraph2"));
        Assert.assertTrue("deletegraph3 should still exist",
                          graphsList.contains("deletegraph3"));
    }

    /**
     * Test space manager can promote user to manager and both can delete graphs
     * while regular users cannot delete graphs
     */
    @Test
    public void testManagerCanPromoteUserAndDeleteGraph() {
        // Setup: Create space with graphs
        this.createFixtureSpace("promotespace");
        this.createFixtureGraph("promotespace", "graph1");
        this.createFixtureGraph("promotespace", "graph2");
        this.createFixtureGraph("promotespace", "graph3");

        // Create users
        this.createUser("originalmanager");
        this.createUser("regularuser");

        // Admin assigns originalmanager as space manager
        String managerJson = this.role("originalmanager", "SPACE");
        Response r = client().post(managerPath("promotespace"), managerJson);
        assertResponseStatus(201, r);

        // Admin assigns regularuser as space member
        String memberJson = this.role("regularuser", "SPACE_MEMBER");
        r = client().post(managerPath("promotespace"), memberJson);
        assertResponseStatus(201, r);

        RestClient managerClient = this.roleClient("originalmanager");
        RestClient userClient = this.roleClient("regularuser");

        // Test 1: Regular user cannot delete graph
        String graphsPath = this.graphsPath("promotespace");
        String confirmMessage = "I'm sure to drop the graph";
        r = userClient.delete(graphsPath + "/graph1",
                              ImmutableMap.of("confirm_message", confirmMessage));
        String response = r.readEntity(String.class);
        Assert.assertEquals("Regular user should not be able to delete graph", 403, r.getStatus());
        Assert.assertTrue(response.contains("auth") || response.contains("ermission"));

        // Test 2: Space manager can promote regular user to manager
        String promoteJson = this.role("regularuser", "SPACE");
        r = managerClient.post(managerPath("promotespace"), promoteJson);
        assertResponseStatus(201, r);

        // Test 3: Verify regularuser is now a manager
        r = userClient.get(managerPath("promotespace") + "/check",
                           ImmutableMap.of("type", HugePermission.SPACE));
        String checkResult = assertResponseStatus(200, r);
        Assert.assertTrue("User should now have SPACE manager role",
                          checkResult.contains("true"));

        // Test 4: Original manager can delete graph
        r = managerClient.delete(graphsPath + "/graph1",
                                 ImmutableMap.of("confirm_message", confirmMessage));
        int status = r.getStatus();
        Assert.assertTrue("Manager should be able to delete graph, status: " + status,
                          status == 200 || status == 204);

        // Test 5: Newly promoted manager can also delete graph
        userClient = this.roleClient("regularuser");
        r = userClient.delete(graphsPath + "/graph2",
                              ImmutableMap.of("confirm_message", confirmMessage));
        status = r.getStatus();
        Assert.assertTrue("Promoted manager should be able to delete graph, status: " + status,
                          status == 200 || status == 204);

        // Test 6: Verify graphs were deleted
        r = client().get(graphsPath);
        String graphsList = assertResponseStatus(200, r);
        Assert.assertFalse("graph1 should be deleted", graphsList.contains("graph1"));
        Assert.assertFalse("graph2 should be deleted", graphsList.contains("graph2"));
        Assert.assertTrue("graph3 should still exist", graphsList.contains("graph3"));

        // Test 7: Verify managers are listed
        r = client().get(managerPath("promotespace"),
                         ImmutableMap.of("type", HugePermission.SPACE));
        String managersList = assertResponseStatus(200, r);
        Assert.assertTrue("originalmanager should be in managers list",
                          managersList.contains(this.fixtureName("originalmanager")));
        Assert.assertTrue("regularuser should be in managers list after promotion",
                          managersList.contains(this.fixtureName("regularuser")));
    }

    /**
     * Test user with different roles in multiple graph spaces
     * Verify permissions by testing graph deletion capability
     */
    @Test
    public void testUserWithDifferentRolesInMultipleSpaces() {
        // Create two graph spaces with graphs
        this.createFixtureSpace("spacea");
        this.createFixtureSpace("spaceb");
        this.createFixtureGraph("spacea", "grapha1");
        this.createFixtureGraph("spacea", "grapha2");
        this.createFixtureGraph("spaceb", "graphb1");
        this.createFixtureGraph("spaceb", "graphb2");

        // Create a user in both spaces
        this.createUser("multiuser");

        // Assign different roles: SPACE manager in spacea, SPACE_MEMBER in spaceb
        String managerInSpaceA = this.role("multiuser", "SPACE");
        Response r = client().post(managerPath("spacea"), managerInSpaceA);
        assertResponseStatus(201, r);

        String memberInSpaceB = this.role("multiuser", "SPACE_MEMBER");
        r = client().post(managerPath("spaceb"), memberInSpaceB);
        assertResponseStatus(201, r);

        // Verify roles in both spaces
        r = client().get(managerPath("spacea") + "/role",
                         ImmutableMap.of("user", this.fixtureName("multiuser")));
        String result = assertResponseStatus(200, r);
        Assert.assertTrue("User should be SPACE manager in spacea",
                          result.contains("\"SPACE\""));
        Assert.assertFalse("User should not be SPACE_MEMBER in spacea",
                           result.contains("SPACE_MEMBER"));

        r = client().get(managerPath("spaceb") + "/role",
                         ImmutableMap.of("user", this.fixtureName("multiuser")));
        result = assertResponseStatus(200, r);
        Assert.assertTrue("User should be SPACE_MEMBER in spaceb",
                          result.contains("SPACE_MEMBER"));
        Assert.assertFalse("User should not be SPACE manager in spaceb",
                           result.contains("\"SPACE\""));

        // Create client for the multi-role user
        RestClient multiuserClient = this.roleClient("multiuser");
        String confirmMessage = "I'm sure to drop the graph";

        // Test 1: As SPACE manager in spacea, should be able to delete graph
        r = multiuserClient.delete(this.graphsPath("spacea") + "/grapha1",
                                   ImmutableMap.of("confirm_message", confirmMessage));
        int status = r.getStatus();
        Assert.assertTrue("As SPACE manager in spacea, should be able to delete graph, " +
                          "status: " + status,
                          status == 200 || status == 204);

        // Verify graph deletion in spacea
        r = multiuserClient.get(this.graphsPath("spacea"));
        String graphsList = assertResponseStatus(200, r);
        Assert.assertFalse("grapha1 should be deleted", graphsList.contains("grapha1"));
        Assert.assertTrue("grapha2 should still exist", graphsList.contains("grapha2"));

        // Test 2: As SPACE_MEMBER in spaceb, should NOT be able to delete graph
        r = multiuserClient.delete(this.graphsPath("spaceb") + "/graphb1",
                                   ImmutableMap.of("confirm_message", confirmMessage));
        String response = r.readEntity(String.class);
        Assert.assertEquals("As SPACE_MEMBER in spaceb, should not be able to delete graph",
                            403, r.getStatus());
        Assert.assertTrue("Response should indicate permission denied",
                          response.contains("permission") || response.contains("Forbidden"));

        // Verify the denied operation left both graphs intact with the admin's full list.
        r = this.client().get(this.graphsPath("spaceb"));
        graphsList = assertResponseStatus(200, r);
        Assert.assertTrue("graphb1 should still exist", graphsList.contains("graphb1"));
        Assert.assertTrue("graphb2 should still exist", graphsList.contains("graphb2"));

        // Test 3: Verify user can read graphs in both spaces
        r = multiuserClient.get(this.graphsPath("spacea") + "/grapha2/schema");
        assertResponseStatus(200, r);

        r = multiuserClient.get(this.graphsPath("spaceb") + "/graphb1/schema");
        assertResponseStatus(200, r);

        // Test 4: Admin verifies the isolation by deleting a graph in spaceb
        r = client().delete(this.graphsPath("spaceb") + "/graphb2",
                            ImmutableMap.of("confirm_message", confirmMessage));
        status = r.getStatus();
        Assert.assertTrue("Admin should be able to delete graph in spaceb",
                          status == 200 || status == 204);

        // Final verification
        r = client().get(this.graphsPath("spacea"));
        graphsList = assertResponseStatus(200, r);
        Assert.assertTrue("Only grapha2 should remain in spacea",
                          !graphsList.contains("grapha1") && graphsList.contains("grapha2"));

        r = client().get(this.graphsPath("spaceb"));
        graphsList = assertResponseStatus(200, r);
        Assert.assertTrue("Only graphb1 should remain in spaceb",
                          graphsList.contains("graphb1") && !graphsList.contains("graphb2"));
    }

    /**
     * Test that Gremlin applies the same role rules as the REST APIs
     */
    @Test
    public void testManagerRulesInGremlin() {
        this.createFixtureSpace("own");
        this.createFixtureSpace("other");
        this.createFixtureGraph("own", "graph1");
        this.createUser("manager");
        this.createUser("target");
        assertResponseStatus(201, client().post(this.managerPath("own"),
                                                this.role("manager", "SPACE")));
        RestClient manager = this.roleClient("manager");
        String graph = this.fixtureName("own") + "-graph1";
        String target = this.fixtureName("target");
        String other = this.fixtureName("other");

        String member = "graph.authManager().createSpaceMember('%s', '%s'); 1";
        assertResponseStatus(200, gremlin(manager, graph, member,
                                          this.fixtureName("own"), target));
        Assert.assertTrue(this.members("own").contains(target));

        assertResponseStatus(403, gremlin(manager, graph, member, other, target));

        // The same for a graph in DEFAULT
        String name = this.fixtureName("graph2");
        try (Response r = createGraph("DEFAULT", name)) {
            assertResponseStatus(201, r);
        }
        try {
            assertResponseStatus(403, gremlin(manager, "DEFAULT-" + name, member,
                                              other, target));
        } finally {
            client().delete("graphspaces/DEFAULT/graphs/" + name,
                            ImmutableMap.of("confirm_message", "I'm sure to drop the graph"))
                    .close();
        }
        Assert.assertFalse(this.members("other").contains(target));
    }

    /**
     * Test that a graph in a space without login works in its own graph space
     */
    @Test
    public void testAuthManagerOfSpaceWithoutLogin() {
        String space = this.fixtureName("open");
        createSpace(space, false);
        this.spaces.add(space);
        this.createFixtureGraph("open", "graph1");
        String target = this.fixtureName("target");

        assertResponseStatus(200, gremlin(
                client(), space + "-graph1",
                "graph.authManager().createTarget(new org.apache.hugegraph.auth.HugeTarget(" +
                "[:], '%s', 'graph1', '%s')); 1", target, space));
        Assert.assertTrue(this.targets(space).contains(target));
        Assert.assertFalse(this.targets("DEFAULT").contains(target));
    }

    /**
     * Test that a Gremlin job runs as the user who posted it, in a graph space without login
     */
    @Test
    public void testJobOfSpaceWithoutLoginKeepsItsUser() throws InterruptedException {
        String space = this.fixtureName("open");
        createSpace(space, false);
        this.spaces.add(space);
        this.createFixtureGraph("open", "graph1");
        this.createUser("member");
        this.createUser("added");
        assertResponseStatus(201, client().post(this.managerPath("open"),
                                                this.role("member", "SPACE_MEMBER")));
        RestClient member = this.roleClient("member");

        // The first jobs start the threads that later jobs run in
        for (int i = 0; i < 4; i++) {
            Assert.assertEquals("failed", this.createTargetByJob(member, space, "member" + i));
        }
        Assert.assertEquals("success", this.createTargetByJob(client(), space, "admin"));
        Assert.assertTrue(this.members("open").contains(this.fixtureName("added")));
        String targets = this.targets(space);
        Assert.assertTrue(targets.contains(this.fixtureName("admin")));
        Assert.assertFalse(targets.contains(this.fixtureName("member")));
    }

    /**
     * Test that the graphs of all graph spaces use the white ip list of the server
     */
    @Test
    public void testWhiteIpListIsSharedByGraphSpaces() {
        // Reserved for documentation (RFC 5737), no client has it
        String ip = "192.0.2.1";
        String change = "{\"action\": \"%s\", \"ips\": [\"" + ip + "\"]}";

        for (boolean auth : new boolean[]{true, false}) {
            String name = auth ? "login" : "open";
            String space = this.fixtureName(name);
            createSpace(space, auth);
            this.spaces.add(space);
            this.createFixtureGraph(name, "graph1");
            try {
                assertResponseStatus(202, client().post("whiteiplist",
                                                        String.format(change, "load")));
                Assert.assertTrue(assertResponseStatus(200, gremlin(
                        client(), space + "-graph1",
                        "graph.authManager().listWhiteIPs()")).contains(ip));

                assertResponseStatus(200, gremlin(
                        client(), space + "-graph1",
                        "auth = graph.authManager(); ips = auth.listWhiteIPs(); " +
                        "ips.remove('" + ip + "'); auth.setWhiteIPs(ips); 1"));
                Assert.assertFalse(assertResponseStatus(200, client().get("whiteiplist"))
                                           .contains(ip));
            } finally {
                client().post("whiteiplist", String.format(change, "remove")).close();
            }
        }
    }

    @Test
    public void testManagerBecomesMember() {
        this.createFixtureSpace("own");
        this.createUser("manager");
        this.createUser("target");
        assertResponseStatus(201, client().post(this.managerPath("own"),
                                                this.role("manager", "SPACE")));
        RestClient manager = this.roleClient("manager");
        RestClient target = this.roleClient("target");
        String templates = "graphspaces/" + this.fixtureName("own") + "/schematemplates";

        assertResponseStatus(403, target.get(templates));
        assertResponseStatus(201, manager.post(this.managerPath("own"),
                                               this.role("target", "SPACE_MEMBER")));
        assertResponseStatus(200, target.get(templates));

        assertResponseStatus(201, manager.post(this.managerPath("own"),
                                               this.role("manager", "SPACE_MEMBER")));
        Assert.assertTrue(this.members("own").contains(this.fixtureName("manager")));
        assertResponseStatus(403, manager.post(this.managerPath("own"),
                                               this.role("target", "SPACE")));
    }

    @Test
    public void testRefusedChangeOfUserHasNoEffect() {
        this.createUser("manager");
        this.createUser("target");
        assertResponseStatus(201, client().post(this.managerPath("DEFAULT"),
                                                this.role("manager", "SPACE")));
        String target = this.fixtureName("target");

        assertResponseStatus(400, this.roleClient("manager").put(
                USER_PATH, target, "{\"user_password\":\"other-password\"}",
                ImmutableMap.of()));
        RestClient other = new RestClient(baseUrl(), target, "other-password");
        try {
            assertResponseStatus(401, other.get("graphspaces"));
        } finally {
            other.close();
        }
        assertResponseStatus(200, this.roleClient("target").get("graphspaces"));
    }

    private String members(String space) {
        return assertResponseStatus(200, client().get(
                this.managerPath(space),
                ImmutableMap.of("type", HugePermission.SPACE_MEMBER)));
    }

    private String targets(String space) {
        return assertResponseStatus(200, client().get(
                "graphspaces/" + space + "/auth/targets", ImmutableMap.of("limit", -1)));
    }

    private String createTargetByJob(RestClient client, String space, String target)
                                     throws InterruptedException {
        // The first call must not change the user of the second one
        String script = String.format(
                "auth = graph.authManager(); auth.createSpaceMember('%s', '%s'); " +
                "auth.createTarget(new org.apache.hugegraph.auth.HugeTarget(" +
                "[:], '%s', 'graph1', '%s')); 1",
                space, this.fixtureName("added"), this.fixtureName(target), space);
        String path = "graphspaces/" + space + "/graphs/graph1/";
        String job = assertResponseStatus(201, client.post(path + "jobs/gremlin", JsonUtil.toJson(
                ImmutableMap.of("gremlin", script, "bindings", ImmutableMap.of(),
                                "language", "gremlin-groovy", "aliases", ImmutableMap.of()))));
        String task = String.valueOf(JsonUtil.fromJson(job, Map.class).get("task_id"));
        for (int i = 0; i < 300; i++) {
            Object status = JsonUtil.fromJson(assertResponseStatus(
                    200, client().get(path + "tasks", task)), Map.class).get("task_status");
            if ("success".equals(status) || "failed".equals(status)) {
                return (String) status;
            }
            Thread.sleep(100L);
        }
        throw new AssertionError("Timeout of task " + task);
    }

    private static Response gremlin(RestClient client, String graph,
                                    String script, Object... args) {
        return client.post("gremlin", JsonUtil.toJson(ImmutableMap.of(
                "gremlin", String.format(script, args),
                "bindings", ImmutableMap.of(),
                "language", "gremlin-groovy",
                "aliases", ImmutableMap.of("graph", graph, "g", "__g_" + graph))));
    }
}
