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

package org.apache.hugegraph.api.auth;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.apache.hugegraph.api.API;
import org.apache.hugegraph.api.filter.StatusFilter.Status;
import org.apache.hugegraph.auth.HugeGraphAuthProxy;
import org.apache.hugegraph.auth.HugeUser;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.define.Checkable;
import org.apache.hugegraph.exception.NotFoundException;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.Log;
import org.apache.hugegraph.util.StringEncoding;
import org.apache.tinkerpop.gremlin.structure.Graph.Hidden;
import org.slf4j.Logger;

import com.codahale.metrics.annotation.Timed;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.inject.Singleton;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;

@Path("graphspaces/{graphspace}/auth/users")
@Singleton
@Tag(name = "UserAPI")
public class UserAPI extends API {

    private static final Logger LOG = Log.logger(UserAPI.class);

    @POST
    @Timed
    @Status(Status.CREATED)
    @Consumes(APPLICATION_JSON)
    @Produces(APPLICATION_JSON_WITH_CHARSET)
    public String create(@Context GraphManager manager,
                         @Parameter(description = "The graph space name")
                         @PathParam("graphspace") String graphSpace,
                         JsonUser jsonUser) {
        LOG.debug("GraphSpace [{}] create user: {}", graphSpace, jsonUser);
        checkCreatingBody(jsonUser);

        HugeUser user = jsonUser.build();
        user.id(manager.authManager().createUser(user));
        return manager.serializer().writeMap(toResponse(user));
    }

    @PUT
    @Timed
    @Path("{id}")
    @Consumes(APPLICATION_JSON)
    @Produces(APPLICATION_JSON_WITH_CHARSET)
    public String update(@Context GraphManager manager,
                         @Parameter(description = "The graph space name")
                         @PathParam("graphspace") String graphSpace,
                         @Parameter(description = "The user id")
                         @PathParam("id") String id,
                         JsonUser jsonUser) {
        LOG.debug("GraphSpace [{}] update user: {}", graphSpace, jsonUser);
        checkUpdatingBody(jsonUser);

        HugeUser user;
        try {
            user = manager.authManager().getUser(UserAPI.parseId(id));
        } catch (NotFoundException e) {
            throw new IllegalArgumentException("Invalid user id: " + id);
        }
        user = jsonUser.build(user);
        manager.authManager().updateUser(user);
        return manager.serializer().writeMap(toResponse(user));
    }

    @GET
    @Timed
    @Produces(APPLICATION_JSON_WITH_CHARSET)
    public String list(@Context GraphManager manager,
                       @Parameter(description = "The graph space name")
                       @PathParam("graphspace") String graphSpace,
                       @Parameter(description = "Filter by user name")
                       @QueryParam("name") String name,
                       @Parameter(description = "The limit of results to return")
                       @QueryParam("limit") @DefaultValue("100") long limit) {
        LOG.debug("GraphSpace [{}] list users, name={}", graphSpace, name);

        if (StringUtils.isNotEmpty(name)) {
            HugeUser user = manager.authManager().findUser(name);
            if (user == null) {
                throw new NotFoundException("Can't find user with name '%s'",
                                            name);
            }
            // Space managers can find any user, but reading one needs the same permission
            // as getting by id
            if (manager.authManager().isSpaceManager(HugeGraphAuthProxy.getRequestGraphSpace(),
                                                     HugeGraphAuthProxy.username())) {
                user = manager.authManager().getUser(user.id());
            }
            return manager.serializer().writeMap(toResponse(user));
        }

        List<HugeUser> users = manager.authManager().listAllUsers(limit);
        return manager.serializer().writeList("users", users.stream()
                                                            .map(UserAPI::toResponse)
                                                            .collect(Collectors.toList()));
    }

    @GET
    @Timed
    @Path("{id}")
    @Produces(APPLICATION_JSON_WITH_CHARSET)
    public String get(@Context GraphManager manager,
                      @Parameter(description = "The graph space name")
                      @PathParam("graphspace") String graphSpace,
                      @Parameter(description = "The user id")
                      @PathParam("id") String id) {
        LOG.debug("GraphSpace [{}] get user: {}", graphSpace, id);

        HugeUser user = manager.authManager().getUser(IdGenerator.of(id));
        return manager.serializer().writeMap(toResponse(user));
    }

    @GET
    @Timed
    @Path("{id}/role")
    @Produces(APPLICATION_JSON_WITH_CHARSET)
    public String role(@Context GraphManager manager,
                       @Parameter(description = "The graph space name")
                       @PathParam("graphspace") String graphSpace,
                       @Parameter(description = "The user id")
                       @PathParam("id") String id) {
        LOG.debug("GraphSpace [{}] get user role: {}", graphSpace, id);

        HugeUser user = manager.authManager().getUser(IdGenerator.of(id));
        return manager.authManager().rolePermission(user).toJson();
    }

    @DELETE
    @Timed
    @Path("{id}")
    @Consumes(APPLICATION_JSON)
    public void delete(@Context GraphManager manager,
                       @Parameter(description = "The graph space name")
                       @PathParam("graphspace") String graphSpace,
                       @Parameter(description = "The user id")
                       @PathParam("id") String id) {
        LOG.debug("GraphSpace [{}] delete user: {}", graphSpace, id);

        try {
            manager.authManager().deleteUser(IdGenerator.of(id));
        } catch (NotFoundException e) {
            throw new IllegalArgumentException("Invalid user id: " + id);
        }
    }

    protected static Id parseId(String id) {
        return IdGenerator.of(id);
    }

    private static Map<String, Object> toResponse(HugeUser user) {
        // HugeUser.asMap() is also the stored form, so drop the password here
        Map<String, Object> map = user.asMap();
        map.remove(Hidden.unHide(HugeUser.P.PASSWORD));
        return map;
    }

    @JsonIgnoreProperties(value = {"id", "user_creator",
                                   "user_create", "user_update"})
    private static class JsonUser implements Checkable {

        @JsonProperty("user_name")
        @Schema(description = "The user name", required = true)
        private String name;
        @JsonProperty("user_password")
        @Schema(description = "The user password", required = true)
        private String password;
        @JsonProperty("user_nickname")
        @Schema(description = "The user nickname")
        private String nickname;
        @JsonProperty("user_phone")
        @Schema(description = "The user phone number")
        private String phone;
        @JsonProperty("user_email")
        @Schema(description = "The user email address")
        private String email;
        @JsonProperty("user_avatar")
        @Schema(description = "The user avatar URL")
        private String avatar;
        @JsonProperty("user_description")
        @Schema(description = "The user description")
        private String description;

        public HugeUser build(HugeUser user) {
            E.checkArgument(this.name == null || user.name().equals(this.name),
                            "The name of user can't be updated");
            if (this.password != null) {
                user.password(StringEncoding.hashPassword(this.password));
            }
            if (this.nickname != null) {
                user.nickname(this.nickname);
            }
            if (this.phone != null) {
                user.phone(this.phone);
            }
            if (this.email != null) {
                user.email(this.email);
            }
            if (this.avatar != null) {
                user.avatar(this.avatar);
            }
            if (this.description != null) {
                user.description(this.description);
            }
            return user;
        }

        public HugeUser build() {
            HugeUser user = new HugeUser(this.name);
            user.password(StringEncoding.hashPassword(this.password));
            user.nickname(this.nickname);
            user.phone(this.phone);
            user.email(this.email);
            user.avatar(this.avatar);
            user.description(this.description);
            return user;
        }

        @Override
        public void checkCreate(boolean isBatch) {
            E.checkArgument(!StringUtils.isEmpty(this.name),
                            "The name of user can't be null");
            E.checkArgument(!StringUtils.isEmpty(this.password),
                            "The password of user can't be null");
        }

        @Override
        public void checkUpdate() {
            E.checkArgument(!StringUtils.isEmpty(this.password) ||
                            this.nickname != null ||
                            this.phone != null ||
                            this.email != null ||
                            this.avatar != null ||
                            this.description != null,
                            "Expect one of user password/nickname/phone/email/avatar/description");
        }
    }
}
