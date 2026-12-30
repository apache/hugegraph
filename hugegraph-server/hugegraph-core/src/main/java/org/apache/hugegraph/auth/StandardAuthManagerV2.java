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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.security.sasl.AuthenticationException;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.HugeGraphParams;
import org.apache.hugegraph.auth.SchemaDefine.AuthElement;
import org.apache.hugegraph.backend.cache.Cache;
import org.apache.hugegraph.backend.cache.CacheManager;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.config.AuthOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.meta.MetaManager;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.Log;
import org.apache.hugegraph.util.StringEncoding;
import org.slf4j.Logger;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import io.jsonwebtoken.Claims;

//only use in pd mode
public class StandardAuthManagerV2 implements AuthManager, Cloneable {

    @Override
    public boolean supportsGraphSpaceAuth() {
        return true;
    }

    public static final String ALL_GRAPHS = "*";
    public static final String ALL_GRAPH_SPACES = "*";
    public static final String DEFAULT_SETTER_ROLE_KEY =
            "_DEFAULT_SETTER_ROLE";
    protected static final Logger LOG = Log.logger(StandardAuthManager.class);
    private static final long AUTH_CACHE_EXPIRE = 10 * 60L;
    private static final long AUTH_CACHE_CAPACITY = 1024 * 10L;
    private static final long AUTH_TOKEN_EXPIRE = 3600 * 24L;
    private static final String DEFAULT_ADMIN_ROLE_KEY = "DEFAULT_ADMIN_ROLE";
    private static final String DEFAULT_ADMIN_TARGET_KEY = "DEFAULT_ADMIN_TARGET";
    private static final String SCOPED_GROUP_PREFIX = "~hubble_role:v1:";
    private static final String USERS_CACHE = "users";
    // Cache of the users with their roles, one per graph, see HugeGraphAuthProxy
    public static final String ROLES_CACHE = "users-role";
    // The caches are shared by all graphs, so one listener is enough
    private static final AtomicBoolean LISTENING = new AtomicBoolean(false);
    // Cache <username, HugeUser>
    private final Cache<Id, HugeUser> usersCache;
    // Cache <hashed passwd, passwd>
    private final Cache<Id, String> pwdCache;
    private final TokenRevocationCache tokenChecks;
    private final TokenGenerator tokenGenerator;
    private final long tokenExpire;
    private final MetaManager metaManager = MetaManager.instance();
    private String graphSpace;

    static void checkGraphSpace(String graphSpace, String entityGraphSpace) {
        E.checkArgument(graphSpace != null &&
                        graphSpace.equals(entityGraphSpace),
                        "The entity graphspace '%s' does not match '%s'",
                        entityGraphSpace, graphSpace);
    }

    public static String scopedGroupPrefix(String graphSpace) {
        String encoded = Base64.getUrlEncoder().withoutPadding()
                               .encodeToString(graphSpace.getBytes(
                                       StandardCharsets.UTF_8));
        return SCOPED_GROUP_PREFIX + encoded + ":";
    }

    /**
     * Get the graph space from the name of a scoped group, null for others
     */
    public static String scopedGroupSpace(String group) {
        if (group == null || !group.startsWith(SCOPED_GROUP_PREFIX)) {
            return null;
        }
        String encoded = group.substring(SCOPED_GROUP_PREFIX.length())
                              .split(":", 2)[0];
        String graphSpace;
        try {
            graphSpace = new String(Base64.getUrlDecoder().decode(encoded),
                                    StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            return null;
        }
        return isScopedGroup(graphSpace, new HugeGroup(group)) ?
               graphSpace : null;
    }

    public static boolean isScopedGroup(String graphSpace, HugeGroup group) {
        if (group == null || group.name() == null) {
            return false;
        }
        String prefix = scopedGroupPrefix(graphSpace);
        String name = group.name();
        return name.startsWith(prefix) &&
               name.substring(prefix.length()).matches("[0-9a-f]{32}");
    }

    static void checkScopedGroup(String graphSpace, HugeGroup group) {
        E.checkArgument(group != null, "The group does not exist");
        E.checkArgument(isScopedGroup(graphSpace, group),
                        "The group does not belong to graphspace '%s'",
                        graphSpace);
    }

    static void deleteGroupRelations(AuthManager authManager,
                                     String graphSpace, Id group) {
        Set<Id> belongs = new HashSet<>();
        for (HugeBelong belong : authManager.listBelongByUser(
                                  graphSpace, group, -1L)) {
            if (HugeBelong.GR.equals(belong.link()) &&
                group.equals(belong.source())) {
                belongs.add(belong.id());
            }
        }
        for (HugeBelong belong : authManager.listBelongByGroup(
                                  graphSpace, group, -1L)) {
            if (HugeBelong.UG.equals(belong.link()) &&
                group.equals(belong.target())) {
                belongs.add(belong.id());
            }
        }
        for (Id belong : belongs) {
            authManager.deleteBelong(graphSpace, belong);
        }
        for (HugeAccess access : authManager.listAccessByGroup(
                                 graphSpace, group, -1L)) {
            if (group.equals(access.source())) {
                authManager.deleteAccess(graphSpace, access.id());
            }
        }
    }

    public StandardAuthManagerV2(HugeGraphParams graph) {
        E.checkNotNull(graph, "graph");
        HugeConfig config = graph.configuration();
        long expired = config.get(AuthOptions.AUTH_CACHE_EXPIRE);
        long capacity = config.get(AuthOptions.AUTH_CACHE_CAPACITY);
        this.tokenExpire = config.get(AuthOptions.AUTH_TOKEN_EXPIRE) * 1000;

        this.graphSpace = graph.graph().graphSpace();

        this.usersCache = this.cache(USERS_CACHE, capacity, expired);
        this.pwdCache = this.cache("users_pwd", capacity, expired);

        this.tokenChecks = new TokenRevocationCache(capacity, expired, this.metaManager::tokenRevoked);
        this.tokenGenerator = new TokenGenerator(config.get(AuthOptions.AUTH_TOKEN_SECRET));
        LOG.info("Randomly generate a JWT secret key now");

        this.listenChanges();
    }

    /**
     * Follow the changes made by other Servers on the same PD. A change that
     * is missed while the watch is down is covered by clearing the caches when
     * the watch is live again. Without a working watch, an entry stays until it
     * expires.
     */
    private void listenChanges() {
        if (!LISTENING.compareAndSet(false, true)) {
            return;
        }
        try {
            this.metaManager.listenAuthEvent(event -> clearUserCaches(null),
                                             () -> clearUserCaches(null));
        } catch (Throwable e) {
            LISTENING.set(false);
            throw e;
        }
    }

    // A local write can commit before PD publishes its event. Clear the
    // writer's cache even if publication fails or a cascade stops partway.
    private void invalidateGrants() {
        clearUserCaches(this.usersCache);
    }

    private static void clearUserCaches(Cache<Id, ?> writer) {
        Map<String, Cache<Id, Object>> caches = CacheManager.instance().caches();
        // A watch has no writer. Look up the current shared cache on each event.
        Cache<Id, ?> shared = caches.get(USERS_CACHE + "-auth");
        if (writer != null && writer != shared) {
            writer.clear();
        }
        if (shared != null) {
            shared.clear();
        }
        // Publish the new versions only after clearing the source of the roles.
        caches.forEach((name, cache) -> {
            if (name.startsWith(ROLES_CACHE + "-")) {
                cache.clear();
            }
        });
    }

    /**
     * Maybe can define an proxy class to choose forward or call local
     */
    public static boolean isLocal(AuthManager authManager) {
        return authManager instanceof StandardAuthManager;
    }

    /**
     * Get this auth manager, with the same data and caches, for a graph in
     * another graph space
     */
    public StandardAuthManagerV2 withGraphSpace(String graphSpace) {
        try {
            StandardAuthManagerV2 copy = (StandardAuthManagerV2) this.clone();
            copy.graphSpace = graphSpace;
            return copy;
        } catch (CloneNotSupportedException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Update creator from current context (from TaskManager ThreadLocal or direct call)
     */
    private AuthElement updateCreator(AuthElement elem) {
        if (elem.creator() == null) {
            String username = currentUsername();
            elem.creator(username != null ? username : "system");
        }
        return elem;
    }

    /**
     * Get current username from TaskManager context
     * The context is set by HugeGraphAuthProxy when API calls are made
     */
    private String currentUsername() {
        // Try to get context from TaskManager ThreadLocal
        String taskContext = org.apache.hugegraph.task.TaskManager.getContext();
        if (taskContext != null && !taskContext.isEmpty()) {
            // Parse username from JSON context
            return parseUsernameFromContext(taskContext);
        }
        return null;
    }

    /**
     * Parse username from context string (JSON format)
     * Context format: {"username":"admin","userId":"xxx",...}
     */
    private String parseUsernameFromContext(String context) {
        try {
            // Simple JSON parsing for username field
            if (context.contains("\"username\"")) {
                int start = context.indexOf("\"username\"");
                int valueStart = context.indexOf(":", start) + 1;
                // Skip whitespace and quote
                while (valueStart < context.length() &&
                       (context.charAt(valueStart) == ' ' || context.charAt(valueStart) == '"')) {
                    valueStart++;
                }
                int valueEnd = context.indexOf("\"", valueStart);
                if (valueEnd > valueStart) {
                    return context.substring(valueStart, valueEnd);
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to parse username from context: {}", context, e);
        }
        return null;
    }

    @Override
    public void init() {
        this.invalidateUserCache();
    }

    private <V> Cache<Id, V> cache(String prefix, long capacity,
                                   long expiredTime) {
        String name = prefix + "-auth";
        Cache<Id, V> cache = CacheManager.instance().cache(name, capacity);
        if (expiredTime > 0L) {
            cache.expire(Duration.ofSeconds(expiredTime).toMillis());
        } else {
            cache.expire(expiredTime);
        }
        return cache;
    }

    @Override
    public boolean close() {
        return true;
    }

    private void invalidateUserCache() {
        this.usersCache.clear();
    }

    @Override
    public Id createUser(HugeUser user) {
        Id username = IdGenerator.of(user.name());
        HugeUser existed = this.usersCache.get(username);
        if (existed != null) {
            throw new HugeException("The user name '%s' has existed",
                                    user.name());
        }

        try {
            user.create(user.update());
            updateCreator(user);
            this.metaManager.createUser(user);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "serialize user", e);
        } finally {
            this.invalidateGrants();
        }

        return username;
    }

    @Override
    public Id updateUser(HugeUser user) {
        try {
            return this.metaManager.updateUser(user).id();
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "serialize user", e);
        } finally {
            // Don't rely on the event, sending it may fail after the user is stored
            this.invalidateGrants();
        }
    }

    public List<String> listGraphSpace() {
        return metaManager.listGraphSpace();
    }

    public List<HugeBelong> listBelongBySource(String graphSpace, Id user,
                                               String link, long limit) {
        try {
            return this.metaManager.listBelongBySource(graphSpace, user, link,
                                                       limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get belong list by user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get belong list by user", e);
        }
    }

    protected void deleteBelongsByUserOrGroup(Id id) {
        // delete role belongs
        List<String> spaces = this.listGraphSpace();
        for (String space : spaces) {
            List<HugeBelong> belongs = this.listBelongBySource(space, id,
                                                               HugeBelong.ALL,
                                                               -1);
            for (HugeBelong belong : belongs) {
                this.deleteBelong(space, belong.id());
            }
        }

        // delete belongs in * space
        List<HugeBelong> belongsAdmin = this.listBelongBySource(ALL_GRAPH_SPACES,
                                                                id,
                                                                HugeBelong.UR,
                                                                -1);
        List<HugeBelong> belongsSource =
                this.listBelongBySource(ALL_GRAPH_SPACES, id, HugeBelong.UG,
                                        -1);
        List<HugeBelong> belongsTarget =
                this.listBelongByTarget(ALL_GRAPH_SPACES, id, HugeBelong.UG,
                                        -1);

        belongsSource.addAll(belongsAdmin);
        belongsSource.addAll(belongsTarget);
        for (HugeBelong belong : belongsSource) {
            this.deleteBelong(ALL_GRAPH_SPACES, belong.id());
        }
    }

    public List<HugeBelong> listBelongByTarget(String graphSpace, Id target,
                                               String link, long limit) {
        try {
            return this.metaManager.listBelongByTarget(graphSpace, target,
                                                       link, limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get belong list by role", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get belong list by role", e);
        }
    }

    @Override
    public HugeUser deleteUser(Id id) {
        if (id.asString().equals("admin")) {
            throw new HugeException("admin could not be removed");
        }

        try {
            HugeUser user = this.findUser(id.asString());
            E.checkArgument(user != null,
                            "The user name '%s' is not existed",
                            id.asString());
            E.checkArgument(!"admin".equals(user.name()),
                            "Delete user '%s' is forbidden", user.name());
            this.deleteBelongsByUserOrGroup(id);
            return this.metaManager.deleteUser(id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize user", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeUser findUser(String name) {
        HugeUser user = this.cachedUser(name);
        return user == null ? null : user.copy();
    }

    private HugeUser cachedUser(String name) {
        if (this.usersCache.capacity() <= 0L) {
            // Without a cache, getOrFetch() returns null and loads nothing
            return this.loadUser(name);
        }
        return this.usersCache.getOrFetch(IdGenerator.of(name), id -> this.loadUser(name));
    }

    private HugeUser loadUser(String name) {
        try {
            return this.metaManager.findUser(name);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize user", e);
        }
    }

    @Override
    public HugeUser getUser(Id id) {
        // The caller may edit the user and write it back, so don't use the cached one
        HugeUser user = this.loadUser(id.asString());
        E.checkArgument(user != null, "The user is not existed");
        return user;
    }

    @Override
    public List<HugeUser> listUsers(List<Id> ids) {
        try {
            return this.metaManager.listUsers(ids);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize user", e);
        }
    }

    @Override
    public List<HugeUser> listAllUsers(long limit) {
        try {
            return this.metaManager.listAllUsers(limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize user", e);
        }
    }

    @Override
    public Id createGroup(HugeGroup group) {
        try {
            group.create(group.update());
            updateCreator(group);
            this.metaManager.createGroup(group);
            Id result = IdGenerator.of(group.name());
            group.id(result);
            return result;
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "serialize group", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id updateGroup(HugeGroup group) {
        try {
            group.create(group.update());
            return this.metaManager.updateGroup(group).id();
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "serialize group", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeGroup deleteGroup(Id id) {
        try {
            this.deleteBelongsByUserOrGroup(id);
            return this.metaManager.deleteGroup(id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize group", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize group", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeGroup deleteGroup(String graphSpace, Id id) {
        HugeGroup group = this.getGroup(id);
        checkScopedGroup(graphSpace, group);
        deleteGroupRelations(this, graphSpace, id);
        try {
            return this.metaManager.deleteGroup(id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize group", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize group", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeGroup getGroup(Id id) {
        try {
            HugeGroup result = this.metaManager.findGroup(id.asString());
            this.invalidateUserCache();
            return result;
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize group", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize group", e);
        }
    }

    @Override
    public List<HugeGroup> listGroups(List<Id> ids) {
        List<HugeGroup> groups = new ArrayList<>();
        for (Id id : ids) {
            HugeGroup group = this.findGroup(id.asString());
            if (group != null) {
                groups.add(group);
            }
        }
        this.invalidateUserCache();
        return groups;
    }

    @Override
    public List<HugeGroup> listAllGroups(long limit) {
        try {
            List<HugeGroup> result = this.metaManager.listGroups(limit);
            this.invalidateUserCache();
            return result;
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize group", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize group", e);
        }
    }

    @Override
    public Id createTarget(HugeTarget target) {
        return this.createTarget(this.graphSpace, target);
    }

    @Override
    public Id createTarget(String graphSpace, HugeTarget target) {
        checkGraphSpace(graphSpace, target.graphSpace());
        try {
            target.create(target.update());
            updateCreator(target);
            return this.metaManager.createTarget(graphSpace, target);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "serialize target", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id updateTarget(HugeTarget target) {
        return this.updateTarget(this.graphSpace, target);
    }

    @Override
    public Id updateTarget(String graphSpace, HugeTarget target) {
        checkGraphSpace(graphSpace, target.graphSpace());
        try {
            return this.metaManager.updateTarget(graphSpace, target).id();
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "serialize target", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeTarget deleteTarget(Id id) {
        return this.deleteTarget(this.graphSpace, id);
    }

    @Override
    public HugeTarget deleteTarget(String graphSpace, Id id) {
        try {
            List<HugeAccess> accesses = this.listAccessByTarget(graphSpace, id,
                                                                -1);
            for (HugeAccess access : accesses) {
                this.deleteAccess(graphSpace, access.id());
            }
            return this.metaManager.deleteTarget(graphSpace, id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize target", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize target", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeTarget getTarget(Id id) {
        return getTarget(this.graphSpace, id);
    }

    @Override
    public HugeTarget getTarget(String graphSpace, Id id) {
        try {
            return this.metaManager.getTarget(graphSpace, id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize target", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize target", e);
        }
    }

    @Override
    public List<HugeTarget> listTargets(List<Id> ids) {
        try {
            return this.metaManager.listTargets(graphSpace, ids);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize target", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize target", e);
        }
    }

    @Override
    public List<HugeTarget> listAllTargets(long limit) {
        return this.listAllTargets(this.graphSpace, limit);
    }

    @Override
    public List<HugeTarget> listAllTargets(String graphSpace, long limit) {
        try {
            return this.metaManager.listAllTargets(graphSpace, limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize target", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize target", e);
        }
    }

    @Override
    public Id createBelong(HugeBelong belong) {
        return this.createBelong(this.graphSpace, belong);
    }

    @Override
    public Id createBelong(String graphSpace, HugeBelong belong) {
        checkGraphSpace(graphSpace, belong.graphSpace());
        try {
            belong.create(belong.update());
            updateCreator(belong);
            return this.metaManager.createBelong(graphSpace, belong);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "create belong", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "create belong", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id updateBelong(HugeBelong belong) {
        return this.updateBelong(this.graphSpace, belong);
    }

    @Override
    public Id updateBelong(String graphSpace, HugeBelong belong) {
        checkGraphSpace(graphSpace, belong.graphSpace());
        try {
            return this.metaManager.updateBelong(graphSpace, belong).id();
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "update belong", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "update belong", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeBelong deleteBelong(Id id) {
        return this.deleteBelong(this.graphSpace, id);
    }

    @Override
    public HugeBelong deleteBelong(String graphSpace, Id id) {
        try {
            return this.metaManager.deleteBelong(graphSpace, id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "delete belong", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "delete belong", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeBelong getBelong(Id id) {
        return this.getBelong(this.graphSpace, id);
    }

    @Override
    public HugeBelong getBelong(String graphSpace, Id id) {
        try {
            return this.metaManager.getBelong(graphSpace, id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get belong", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get belong", e);
        }
    }

    @Override
    public List<HugeBelong> listBelong(List<Id> ids) {
        try {
            return this.metaManager.listBelong(graphSpace, ids);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get belong list by ids", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get belong list by ids", e);
        }
    }

    @Override
    public List<HugeBelong> listAllBelong(long limit) {
        return this.listAllBelong(this.graphSpace, limit);
    }

    @Override
    public List<HugeBelong> listAllBelong(String graphSpace, long limit) {
        try {
            return this.metaManager.listAllBelong(graphSpace, limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get all belong list", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get all belong list", e);
        }
    }

    @Override
    public List<HugeBelong> listBelongByUser(Id user, long limit) {
        return this.listBelongByUser(this.graphSpace, user, limit);
    }

    @Override
    public List<HugeBelong> listBelongByUser(String graphSpace, Id user,
                                             long limit) {
        try {
            return this.metaManager.listBelongBySource(graphSpace, user, "*",
                                                       limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "list belong by user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "list belong by user", e);
        }
    }

    @Override
    public List<HugeBelong> listBelongByGroup(Id role, long limit) {
        return this.listBelongByGroup(this.graphSpace, role, limit);
    }

    @Override
    public List<HugeBelong> listBelongByGroup(String graphSpace, Id role,
                                              long limit) {
        try {
            return this.metaManager.listBelongByTarget(graphSpace, role, "*",
                                                       limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "list belong by user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "list belong by user", e);
        }
    }

    @Override
    public Id createAccess(HugeAccess access) {
        return this.createAccess(this.graphSpace, access);
    }

    @Override
    public Id createAccess(String graphSpace, HugeAccess access) {
        checkGraphSpace(graphSpace, access.graphSpace());
        try {
            access.create(access.update());
            updateCreator(access);
            return this.metaManager.createAccess(graphSpace, access);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "create access", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "create access", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id updateAccess(HugeAccess access) {
        return this.updateAccess(this.graphSpace, access);
    }

    @Override
    public Id updateAccess(String graphSpace, HugeAccess access) {
        checkGraphSpace(graphSpace, access.graphSpace());
        try {
            return this.metaManager.updateAccess(graphSpace, access).id();
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "update access", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "update access", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeAccess deleteAccess(Id id) {
        return this.deleteAccess(this.graphSpace, id);
    }

    @Override
    public HugeAccess deleteAccess(String graphSpace, Id id) {
        try {
            return this.metaManager.deleteAccess(graphSpace, id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "delete access", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "delete access", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeAccess getAccess(Id id) {
        return this.getAccess(this.graphSpace, id);
    }

    @Override
    public HugeAccess getAccess(String graphSpace, Id id) {
        try {
            return this.metaManager.getAccess(graphSpace, id);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get access", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get access", e);
        }
    }

    @Override
    public List<HugeAccess> listAccess(List<Id> ids) {
        try {
            return this.metaManager.listAccess(graphSpace, ids);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get access list", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get access list", e);
        }
    }

    @Override
    public List<HugeAccess> listAllAccess(long limit) {
        return this.listAllAccess(this.graphSpace, limit);
    }

    @Override
    public List<HugeAccess> listAllAccess(String graphSpace, long limit) {
        try {
            return this.metaManager.listAllAccess(graphSpace, limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get all access list", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get all access list", e);
        }
    }

    @Override
    public List<HugeAccess> listAccessByGroup(Id group, long limit) {
        return this.listAccessByGroup(this.graphSpace, group, limit);
    }

    @Override
    public List<HugeAccess> listAccessByGroup(String graphSpace, Id group,
                                              long limit) {
        try {
            return this.metaManager.listAccessByGroup(graphSpace, group, limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get access list by group", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get access list by group", e);
        }
    }

    @Override
    public List<HugeAccess> listAccessByTarget(Id target, long limit) {
        return this.listAccessByTarget(this.graphSpace, target, limit);
    }

    @Override
    public List<HugeAccess> listAccessByTarget(String graphSpace, Id target,
                                               long limit) {
        try {
            return this.metaManager.listAccessByTarget(graphSpace, target,
                                                       limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get access list by target", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get access list by target", e);
        }
    }

    @Override
    public Id createProject(HugeProject project) {
        E.checkArgument(!StringUtils.isEmpty(project.name()),
                        "The name of project can't be null or empty");
        try {
            // Create project admin group
            if (project.adminGroupId() == null) {
                HugeGroup adminGroup = new HugeGroup("admin_" + project.name());
                adminGroup.creator(project.creator());
                Id adminGroupId = this.createGroup(adminGroup);
                project.adminGroupId(adminGroupId);
            }

            // Create project op group
            if (project.opGroupId() == null) {
                HugeGroup opGroup = new HugeGroup("op_" + project.name());
                opGroup.creator(project.creator());
                Id opGroupId = this.createGroup(opGroup);
                project.opGroupId(opGroupId);
            }

            // Create project target to verify permission
            final String targetName = "project_res_" + project.name();
            HugeResource resource = new HugeResource(ResourceType.PROJECT,
                                                     project.name(),
                                                     null);
            Map<String, List<HugeResource>> defaultResources = new LinkedHashMap<>();
            List<HugeResource> resources = new ArrayList<>();
            resources.add(resource);
            defaultResources.put(ALL_GRAPHS, resources);

            HugeTarget target = new HugeTarget(defaultResources,
                                               targetName,
                                               ALL_GRAPHS,
                                               this.graphSpace);

            target.creator(project.creator());
            Id targetId = this.createTarget(target);
            project.targetId(targetId);

            Id adminGroupId = project.adminGroupId();
            Id opGroupId = project.opGroupId();
            HugeAccess adminGroupWriteAccess = new HugeAccess(this.graphSpace,
                                                              adminGroupId, targetId,
                                                              HugePermission.WRITE);
            adminGroupWriteAccess.creator(project.creator());
            HugeAccess adminGroupReadAccess = new HugeAccess(this.graphSpace,
                                                             adminGroupId, targetId,
                                                             HugePermission.READ);
            adminGroupReadAccess.creator(project.creator());
            HugeAccess opGroupReadAccess = new HugeAccess(this.graphSpace,
                                                          opGroupId, targetId,
                                                          HugePermission.READ);
            opGroupReadAccess.creator(project.creator());
            this.createAccess(adminGroupWriteAccess);
            this.createAccess(adminGroupReadAccess);
            this.createAccess(opGroupReadAccess);

            project.create(project.update());
            return this.metaManager.createProject(this.graphSpace, project);
        } catch (Exception e) {
            LOG.error("Exception occurred when trying to create project", e);
            throw new HugeException("Exception occurs when create project", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeProject deleteProject(Id id) {
        try {
            HugeProject oldProject = this.metaManager.getProject(this.graphSpace, id);
            // 检查是否有图绑定到此项目
            if (!CollectionUtils.isEmpty(oldProject.graphs())) {
                String errInfo = String.format("Can't delete project '%s' " +
                                               "that contains any graph, " +
                                               "there are graphs bound " +
                                               "to it", id);
                throw new HugeException(errInfo);
            }
            HugeProject project = this.metaManager.deleteProject(this.graphSpace, id);
            this.deleteGroup(project.adminGroupId());
            this.deleteGroup(project.opGroupId());
            this.deleteTarget(project.targetId());
            return project;
        } catch (Exception e) {
            throw new HugeException("Exception occurs when delete project", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id updateProject(HugeProject project) {
        try {
            return this.metaManager.updateProject(this.graphSpace, project).id();
        } catch (Exception e) {
            throw new HugeException("Exception occurs when update project", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id projectAddGraphs(Id id, Set<String> graphs) {
        E.checkArgument(!CollectionUtils.isEmpty(graphs),
                        "Failed to add graphs to project '%s', the graphs " +
                        "parameter can't be empty", id);
        try {
            HugeProject project = this.metaManager.getProject(this.graphSpace, id);
            Set<String> sourceGraphs = new HashSet<>(project.graphs());
            int oldSize = sourceGraphs.size();
            sourceGraphs.addAll(graphs);
            if (sourceGraphs.size() == oldSize) {
                return id;
            }
            project.graphs(sourceGraphs);
            return this.metaManager.updateProject(this.graphSpace, project).id();
        } catch (Exception e) {
            throw new HugeException("Exception occurs when add graphs to project", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id projectRemoveGraphs(Id id, Set<String> graphs) {
        E.checkArgumentNotNull(id,
                               "Failed to remove graphs, the project id " +
                               "parameter can't be null");
        E.checkArgument(!CollectionUtils.isEmpty(graphs),
                        "Failed to delete graphs from the project '%s', " +
                        "the graphs parameter can't be null or empty", id);
        try {
            HugeProject project = this.metaManager.getProject(this.graphSpace, id);
            Set<String> sourceGraphs = new HashSet<>(project.graphs());
            int oldSize = sourceGraphs.size();
            sourceGraphs.removeAll(graphs);
            if (sourceGraphs.size() == oldSize) {
                return id;
            }
            project.graphs(sourceGraphs);
            return this.metaManager.updateProject(this.graphSpace, project).id();
        } catch (Exception e) {
            throw new HugeException("Exception occurs when remove graphs from project", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public HugeProject getProject(Id id) {
        try {
            return this.metaManager.getProject(this.graphSpace, id);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when get project", e);
        }
    }

    @Override
    public List<HugeProject> listAllProject(long limit) {
        try {
            return this.metaManager.listAllProjects(this.graphSpace, limit);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when list all projects", e);
        }
    }

    @Override
    public HugeUser matchUser(String name, String password) {
        E.checkArgumentNotNull(name, "User name can't be null");
        E.checkArgumentNotNull(password, "User password can't be null");

        HugeUser user = this.findUser(name);
        if (user == null) {
            return null;
        }

        // A new password has a new hash, so an old entry can't match it
        Id hash = IdGenerator.of(user.password());
        if (password.equals(this.pwdCache.get(hash))) {
            return user;
        }

        if (StringEncoding.checkPassword(password, user.password())) {
            // TODO: rehash password if bcrypt work factor is lower than expected
            this.pwdCache.update(hash, password);
            return user;
        }
        return null;
    }

    @Override
    public RolePermission rolePermission(AuthElement element) {
        if (element instanceof HugeUser hugeUser) {
            return this.rolePermission(hugeUser);
        } else if (element instanceof HugeTarget hugeTarget) {
            return this.rolePermission(hugeTarget);
        }

        List<HugeAccess> accesses = new ArrayList<>();
        if (element instanceof HugeBelong belong) {
            accesses.addAll(this.listAccessByGroup(belong.graphSpace(),
                                                   belong.target(), -1));
        } else if (element instanceof HugeGroup group) {
            accesses.addAll(this.listAccessByGroup(group.id(), -1));
        } else if (element instanceof HugeAccess access) {
            accesses.add(access);
        } else {
            E.checkArgument(false, "Invalid type for role permission: %s",
                            element);
        }

        return this.rolePermission(accesses);
    }

    private RolePermission rolePermission(HugeUser user) {
        // The role stays with the cached user until a change clears the cache
        HugeUser cached = this.cachedUser(user.name());
        if (cached == null || !cached.id().equals(user.id())) {
            return this.loadRole(user);
        }
        return this.loadRole(cached).copy();
    }

    private RolePermission loadRole(HugeUser user) {
        if (user.role() != null && user.role().map() != null &&
            user.role().map().size() != 0) {
            // Return cached role (40ms => 10ms)
            return user.role();
        }

        // Collect accesses by user
        RolePermission role = (isAdminManager(user.name())) ?
                              RolePermission.admin() : new RolePermission();
        // If user is admin, return admin role directly
        if (isAdminManager(user.name())) {
            user.role(role);
            return role;
        }

        // For non-admin users, check if user.id() is null
        if (user.id() == null) {
            // If user id is null, this might be a new user being created
            // Return empty role permission for now
            user.role(role);
            return RolePermission.none();
        }

        List<String> graphSpaces = this.listGraphSpace();
        List<HugeGroup> groups = this.listGroupsByUser(user.name(), -1);
        for (String graphSpace : graphSpaces) {
            List<HugeBelong> belongs = this.listBelongBySource(graphSpace,
                                                               user.id(),
                                                               HugeBelong.ALL,
                                                               -1);
            for (HugeGroup group : groups) {
                List<HugeBelong> belongsG =
                        this.listBelongBySource(graphSpace, group.id(),
                                                HugeBelong.ALL, -1);
                belongs.addAll(belongsG);
            }
            for (HugeBelong belong : belongs) {
                List<HugeAccess> accesses = this.listAccessByRole(graphSpace,
                                                                  belong.target(), -1);
                for (HugeAccess access : accesses) {
                    HugePermission accessPerm = access.permission();
                    HugeTarget target = this.getTarget(graphSpace, access.target());
                    role.add(graphSpace, target.graph(),
                             accessPerm, target.resources());
                }
            }
        }

        user.role(role);
        return role;
    }

    public List<HugeAccess> listAccessByRole(String graphSpace, Id role,
                                             long limit) {
        try {
            return this.metaManager.listAccessByRole(graphSpace, role,
                                                     limit);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get access list by role", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get access list by role", e);
        }
    }

    public List<HugeGroup> listGroupsByUser(String user, long limit) {
        try {
            List<HugeBelong> belongs =
                    this.metaManager.listBelongBySource(ALL_GRAPH_SPACES,
                                                        IdGenerator.of(user),
                                                        HugeBelong.UG, limit);

            List<HugeGroup> result = new ArrayList<>();
            for (HugeBelong belong : belongs) {
                result.add(this.metaManager.findGroup(
                        belong.target().asString()));
            }

            return result;
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "get group list by user", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "get group list by user", e);
        }
    }

    private RolePermission rolePermission(List<HugeAccess> accesses) {
        // Mapping of: graph -> action -> resource
        RolePermission role = new RolePermission();
        for (HugeAccess access : accesses) {
            HugePermission accessPerm = access.permission();
            HugeTarget target = this.getTarget(access.graphSpace(),
                                               access.target());
            role.add(target.graphSpace(), target.graph(),
                     accessPerm, target.resources());
        }
        return role;
    }

    private RolePermission rolePermission(HugeTarget target) {
        RolePermission role = new RolePermission();
        // TODO: improve for the actual meaning
        role.add(target.graphSpace(), target.graph(), HugePermission.READ, target.resources());
        return role;
    }

    @Override
    public String loginUser(String username, String password)
            throws AuthenticationException {
        HugeUser user = this.matchUser(username, password);
        if (user == null) {
            String msg = "Incorrect username or password";
            throw new AuthenticationException(msg);
        }

        Map<String, ?> payload =
                ImmutableMap.of(AuthConstant.TOKEN_USER_NAME,
                                username,
                                AuthConstant.TOKEN_USER_ID,
                                user.id.asString());
        return this.tokenGenerator.create(payload, this.tokenExpire);
    }

    // TODO: the expire haven't been implemented yet
    @Override
    public String loginUser(String username, String password, long expire)
            throws AuthenticationException {
        HugeUser user = this.matchUser(username, password);
        if (user == null) {
            String msg = "Incorrect username or password";
            throw new AuthenticationException(msg);
        }

        Map<String, ?> payload = ImmutableMap.of(AuthConstant.TOKEN_USER_NAME,
                                                 username,
                                                 AuthConstant.TOKEN_USER_ID,
                                                 user.id.asString());
        return this.tokenGenerator.create(payload, this.tokenExpire);
    }

    @Override
    public void logoutUser(String token) {
        Claims payload;
        try {
            // Record a token that expires right now too, another Server's clock may be behind
            payload = this.tokenGenerator.verifySignature(token);
        } catch (Throwable t) {
            // An invalid token is already rejected
            LOG.debug("Skip logout of an invalid token", t);
            return;
        }
        String fingerprint = TokenGenerator.fingerprint(payload);
        try {
            this.metaManager.revokeToken(fingerprint, payload.getExpiration().getTime());
        } finally {
            this.tokenChecks.invalidate(fingerprint);
        }
    }

    @Override
    public UserWithRole validateUser(String username, String password) {
        HugeUser user = this.matchUser(username, password);
        if (user == null) {
            return new UserWithRole(username);
        }
        return new UserWithRole(user.id, username, this.rolePermission(user));
    }

    @Override
    public UserWithRole validateUser(String token) {
        Claims payload = this.validClaims(token);
        if (payload == null) {
            return new UserWithRole("");
        }

        String username = (String) payload.get(AuthConstant.TOKEN_USER_NAME);
        HugeUser user = this.findUser(username);
        if (user == null) {
            return new UserWithRole(username);
        }

        return new UserWithRole(user.id(), username, this.rolePermission(user));
    }

    @Override
    public boolean isTokenValid(String token) {
        return this.validClaims(token) != null;
    }

    private Claims validClaims(String token) {
        Claims payload;
        try {
            payload = this.tokenGenerator.verify(token);
        } catch (Throwable t) {
            LOG.error("Failed to verify token", t);
            return null;
        }
        boolean revoked = this.tokenChecks.isRevoked(TokenGenerator.fingerprint(payload));
        return revoked ? null : payload;
    }

    @Override
    public Set<String> listWhiteIPs() {
        return new HashSet<>(this.metaManager.getWhiteIpList());
    }

    @Override
    public void setWhiteIPs(Set<String> ipWhiteList) {
        this.metaManager.setWhiteIpList(new ArrayList<>(ipWhiteList));
    }

    @Override
    public boolean getWhiteIpStatus() {
        return this.metaManager.getWhiteIpStatus();
    }

    @Override
    public void enabledWhiteIpList(boolean status) {
        this.metaManager.setWhiteIpStatus(status);
    }

    @Override
    public Id createSpaceManager(String graphSpace, String user) {
        String role = HugeDefaultRole.SPACE.toString();
        try {
            HugeBelong belong;
            if (HugeGroup.isGroup(user)) {
                belong = new HugeBelong(
                        graphSpace, null, IdGenerator.of(user),
                        IdGenerator.of(role),
                        HugeBelong.GR);
            } else {
                belong = new HugeBelong(
                        graphSpace, IdGenerator.of(user), null,
                        IdGenerator.of(role),
                        HugeBelong.UR);
            }

            this.tryInitDefaultRole(graphSpace,
                                    role,
                                    ALL_GRAPHS);
            // Set creator from current context
            this.updateCreator(belong);
            belong.create(belong.update());
            return this.metaManager.createBelong(graphSpace, belong);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "create space manager", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public void deleteSpaceManager(String graphSpace, String user) {
        try {
            String belongId =
                    this.metaManager.belongId(
                            user, HugeDefaultRole.SPACE.toString());
            this.metaManager.deleteBelong(graphSpace,
                                          IdGenerator.of(belongId));
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "delete space manager", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public List<String> listSpaceManager(String graphSpace) {
        List<String> spaceManagers = new ArrayList<>();
        try {
            List<HugeBelong> belongs =
                    this.metaManager.listBelongByTarget(
                            graphSpace, IdGenerator.of(
                                    HugeDefaultRole.SPACE.toString()),
                            HugeBelong.ALL, -1);
            for (HugeBelong belong : belongs) {
                spaceManagers.add(belong.source().asString());
            }
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "list space manager", e);
        }
        return spaceManagers;
    }

    @Override
    public boolean isSpaceManager(String user) {
        List<String> spaces = this.listGraphSpace();
        for (String space : spaces) {
            if (isSpaceManager(space, user)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isSpaceManager(String graphSpace, String user) {
        try {
            if (existedInGroup(graphSpace, user, HugeDefaultRole.SPACE)) {
                return true;
            }
            String belongId = this.metaManager.belongId(user, HugeDefaultRole.SPACE.toString());
            return this.metaManager.existBelong(graphSpace, IdGenerator.of(belongId));
        } catch (Exception e) {
            throw new HugeException("Exception occurs when check if is space manager.", e);
        }
    }

    private boolean existedInGroup(String graphSpace, String user,
                                   HugeDefaultRole hugeDefaultRole) {
        List<HugeGroup> groups = this.listGroupsByUser(user, -1);
        for (HugeGroup group : groups) {
            String belongIdG =
                    this.metaManager.belongId(group.name(),
                                              hugeDefaultRole.toString(),
                                              HugeBelong.GR);
            if (this.metaManager.existBelong(graphSpace, IdGenerator.of(belongIdG))) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Id createSpaceMember(String graphSpace, String user) {
        String role = HugeDefaultRole.SPACE_MEMBER.toString();
        try {
            HugeBelong belong;
            if (HugeGroup.isGroup(user)) {
                belong = new HugeBelong(
                        graphSpace, null, IdGenerator.of(user),
                        IdGenerator.of(role),
                        HugeBelong.GR);
            } else {
                belong = new HugeBelong(
                        graphSpace, IdGenerator.of(user), null,
                        IdGenerator.of(role),
                        HugeBelong.UR);
            }

            this.tryInitDefaultRole(graphSpace, role, ALL_GRAPHS);

            // Set creator from current context
            this.updateCreator(belong);
            belong.create(belong.update());
            return this.metaManager.createBelong(graphSpace, belong);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when create space member", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public void deleteSpaceMember(String graphSpace, String user) {
        try {
            String belongId =
                    this.metaManager.belongId(user, HugeDefaultRole.SPACE_MEMBER.toString());
            this.metaManager.deleteBelong(graphSpace, IdGenerator.of(belongId));
        } catch (Exception e) {
            throw new HugeException("Exception occurs when delete space member", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public List<String> listSpaceMember(String graphSpace) {
        List<String> spaceManagers = new ArrayList<>();
        try {
            List<HugeBelong> belongs =
                    this.metaManager.listBelongByTarget(graphSpace,
                                                        IdGenerator.of(
                                                                HugeDefaultRole.SPACE_MEMBER.toString()),
                                                        HugeBelong.ALL, -1);
            for (HugeBelong belong : belongs) {
                spaceManagers.add(belong.source().asString());
            }
        } catch (Exception e) {
            throw new HugeException("Exception occurs when list space manager", e);
        }
        return spaceManagers;
    }

    @Override
    public boolean isSpaceMember(String graphSpace, String user) {
        try {
            if (existedInGroup(graphSpace, user,
                               HugeDefaultRole.SPACE_MEMBER)) {
                return true;
            }

            String belongId =
                    this.metaManager.belongId(user, HugeDefaultRole.SPACE_MEMBER.toString());
            return this.metaManager.existBelong(graphSpace, IdGenerator.of(belongId));
        } catch (Exception e) {
            throw new HugeException("Fail call isSpaceMember method", e);
        }
    }

    @Override
    public Id createAdminManager(String user) {
        try {
            HugeBelong belong = new HugeBelong(ALL_GRAPH_SPACES,
                                               IdGenerator.of(user),
                                               IdGenerator.of(DEFAULT_ADMIN_ROLE_KEY));
            this.tryInitAdminRole();
            this.updateCreator(belong);
            belong.create(belong.update());
            return this.metaManager.createBelong(ALL_GRAPH_SPACES, belong);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "create space op manager", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public void deleteAdminManager(String user) {
        try {
            String belongId =
                    this.metaManager.belongId(user,
                                              DEFAULT_ADMIN_ROLE_KEY);
            this.metaManager.deleteBelong(ALL_GRAPH_SPACES,
                                          IdGenerator.of(belongId));
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "delete space op manager", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public List<String> listAdminManager() {
        Set<String> adminManagers = new HashSet<>();
        try {
            List<HugeBelong> belongs =
                    this.metaManager.listBelongByTarget(
                            ALL_GRAPH_SPACES,
                            IdGenerator.of(DEFAULT_ADMIN_ROLE_KEY),
                            HugeBelong.ALL, -1);
            for (HugeBelong belong : belongs) {
                adminManagers.add(belong.source().asString());
            }
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "list admin manager", e);
        }

        // Add DEFAULT admin
        adminManagers.add("admin");

        return new ArrayList<>(adminManagers);
    }

    @Override
    public boolean isAdminManager(String user) {
        if ("admin".equals(user)) {
            return true;
        }

        try {
            String belongId =
                    this.metaManager.belongId(user, DEFAULT_ADMIN_ROLE_KEY);
            return this.metaManager.existBelong(ALL_GRAPH_SPACES,
                                                IdGenerator.of(belongId));
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "check whether is manager", e);
        }
    }

    private void tryInitAdminRole() {
        try {
            HugeRole role = this.metaManager.findRole(ALL_GRAPH_SPACES,
                                                      IdGenerator.of(
                                                              DEFAULT_ADMIN_ROLE_KEY));
            if (role == null) {
                role = new HugeRole(DEFAULT_ADMIN_ROLE_KEY,
                                    ALL_GRAPH_SPACES);
                role.nickname("system-admin");
                this.updateCreator(role);
                role.create(role.update());
                this.metaManager.createRole(ALL_GRAPH_SPACES, role);
            }

            HugeTarget target = this.metaManager.findTarget(ALL_GRAPH_SPACES,
                                                            IdGenerator.of(
                                                                    DEFAULT_ADMIN_TARGET_KEY));
            if (target == null) {
                target = new HugeTarget(DEFAULT_ADMIN_TARGET_KEY,
                                        ALL_GRAPH_SPACES, ALL_GRAPHS);
                target.graphSpace(ALL_GRAPH_SPACES);
                this.updateCreator(target);
                target.create(target.update());
                this.metaManager.createTarget(ALL_GRAPH_SPACES, target);
            }

            String accessId =
                    this.metaManager.accessId(DEFAULT_ADMIN_ROLE_KEY,
                                              DEFAULT_ADMIN_TARGET_KEY,
                                              HugePermission.ADMIN);
            HugeAccess access = this.metaManager.findAccess(ALL_GRAPH_SPACES,
                                                            IdGenerator.of(accessId));
            if (access == null) {
                access = new HugeAccess(ALL_GRAPH_SPACES,
                                        IdGenerator.of(DEFAULT_ADMIN_ROLE_KEY),
                                        IdGenerator.of(DEFAULT_ADMIN_TARGET_KEY),
                                        HugePermission.ADMIN);
                this.updateCreator(access);
                access.create(access.update());
                this.metaManager.createAccess(ALL_GRAPH_SPACES, access);
            }
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "init space op manager role", e);
        }
    }

    @Override
    public HugeGroup findGroup(String name) {
        HugeGroup result = null;
        try {
            result = this.metaManager.findGroup(name);
        } catch (IOException e) {
            throw new HugeException("IOException occurs when " +
                                    "deserialize group", e);
        } catch (ClassNotFoundException e) {
            throw new HugeException("ClassNotFoundException occurs when " +
                                    "deserialize group", e);
        }
        return result;
    }

    @Override
    public void setDefaultGraph(String graphSpace, String graph, String user) {
        try {
            String role = graph + DEFAULT_SETTER_ROLE_KEY;
            String belongId = this.metaManager.belongId(user, role);
            Id id = IdGenerator.of(belongId);
            // Idempotent: if binding already exists, treat as success
            if (this.metaManager.existBelong(graphSpace, id)) {
                return;
            }
            HugeBelong belong = new HugeBelong(graphSpace,
                                               IdGenerator.of(user),
                                               IdGenerator.of(graph +
                                                              DEFAULT_SETTER_ROLE_KEY));
            this.tryInitDefaultGraph(graphSpace, graph);
            this.updateCreator(belong);
            belong.create(belong.update());
            this.metaManager.createBelong(graphSpace, belong);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "set default graph", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public void unsetDefaultGraph(String graphSpace, String graph, String user) {
        String role = graph + DEFAULT_SETTER_ROLE_KEY;
        String belongId = this.metaManager.belongId(user, role);
        Id id = IdGenerator.of(belongId);
        // Check if belong exists before attempting to delete to make this operation idempotent
        if (!this.metaManager.existBelong(graphSpace, id)) {
            // Already unset, treat as success (idempotent behavior)
            return;
        }
        try {
            this.metaManager.deleteBelong(graphSpace, id);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when unset default " +
                                    "graph", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Map<String, Date> getDefaultGraph(String graphSpace, String user) {
        List<HugeBelong> belongs = this.listBelongBySource(graphSpace,
                                                           IdGenerator.of(user),
                                                           HugeBelong.UR, -1);
        Map<String, Date> map = new HashMap<>();
        for (HugeBelong belong : belongs) {
            String role = belong.target().asString();
            if (role.endsWith(DEFAULT_SETTER_ROLE_KEY) &&
                role.length() != DEFAULT_SETTER_ROLE_KEY.length()) {
                map.put(role.substring(0, role.lastIndexOf(
                        DEFAULT_SETTER_ROLE_KEY)), belong.update());
            }
        }
        return map;
    }

    @Override
    public Id createDefaultRole(String graphSpace, String owner,
                                HugeDefaultRole role, String graph) {
        String roleName = (role.isGraphRole()) ?
                getGraphDefaultRole(graph, role.toString()) : role.toString();
        try {
            HugeBelong belong;
            String link;
            HugeUser user = this.findUser(owner);
            HugeGroup group = this.findGroup(owner);
            if (group != null) {
                belong = new HugeBelong(graphSpace, null,
                                        IdGenerator.of(owner),
                                        IdGenerator.of(roleName),
                                        HugeBelong.GR);
                link = HugeBelong.GR;
            } else if (user != null) {
                belong = new HugeBelong(graphSpace, IdGenerator.of(owner),
                                        null, IdGenerator.of(roleName),
                                        HugeBelong.UR);
                link = HugeBelong.UR;
            } else {
                throw new HugeException("The user or group is not exist");
            }

            // Idempotent: if binding already exists, treat as success
            String belongId = this.metaManager.belongId(owner, roleName, link);
            if (this.metaManager.existBelong(graphSpace, IdGenerator.of(belongId))) {
                return IdGenerator.of(belongId);
            }

            this.tryInitDefaultRole(graphSpace, roleName, graph);
            this.updateCreator(belong);
            belong.create(belong.update());
            return this.metaManager.createBelong(graphSpace, belong);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "create " + role + ".", e);
        } finally {
            this.invalidateGrants();
        }
    }

    @Override
    public Id createSpaceDefaultRole(String graphSpace, String owner,
                                     HugeDefaultRole role) {
        return createDefaultRole(graphSpace, owner, role, ALL_GRAPHS);
    }

    @Override
    public boolean isDefaultRole(String graphSpace, String owner,
                                 HugeDefaultRole role) {
        String roleName = role.isGraphRole() ?
                          getGraphDefaultRole(ALL_GRAPHS, role.toString()) :
                          role.toString();
        return isDefaultRole(graphSpace, owner, roleName);
    }

    @Override
    public boolean isDefaultRole(String graphSpace, String graph,
                                 String owner, HugeDefaultRole role) {
        String roleName = getGraphDefaultRole(graph, role.toString());
        if (isDefaultRole(graphSpace, owner, roleName)) {
            return true;
        }
        String allGraphsRole = getGraphDefaultRole(ALL_GRAPHS,
                                                   role.toString());
        return isDefaultRole(graphSpace, owner, allGraphsRole);
    }

    @Override
    public void deleteDefaultRole(String graphSpace, String owner,
                                  HugeDefaultRole role) {
        String roleName = role.isGraphRole() ?
                          getGraphDefaultRole(ALL_GRAPHS, role.toString()) :
                          role.toString();
        deleteDefaultRoleByName(graphSpace, owner, roleName);
    }

    @Override
    public void deleteDefaultRole(String graphSpace, String owner,
                                  HugeDefaultRole role, String graph) {
        String roleName = getGraphDefaultRole(graph, role.toString());
        deleteDefaultRoleByName(graphSpace, owner, roleName);
    }

    private boolean isDefaultRole(String graphSpace, String owner,
                                  String role) {
        try {
            String belongId;
            if (this.findGroup(owner) != null) {
                belongId = this.metaManager.belongId(owner, role,
                                                     HugeBelong.GR);
                return this.metaManager.existBelong(graphSpace,
                                                    IdGenerator.of(belongId));
            }

            List<HugeGroup> groups = this.listGroupsByUser(owner, -1);
            for (HugeGroup group : groups) {
                String belongIdG = this.metaManager.belongId(group.name(),
                                                             role,
                                                             HugeBelong.GR);
                if (this.metaManager.existBelong(graphSpace,
                                                 IdGenerator.of(belongIdG))) {
                    return true;
                }
            }

            belongId = this.metaManager.belongId(owner, role);
            return this.metaManager.existBelong(graphSpace,
                                                IdGenerator.of(belongId));
        } catch (Exception e) {
            throw new HugeException("Exception occurs when check if is " +
                                    role + ".", e);
        }
    }

    private void deleteDefaultRoleByName(String graphSpace, String owner,
                                         String role) {
        try {
            String belongId;
            if (this.findGroup(owner) != null) {
                belongId = this.metaManager.belongId(owner, role,
                                                     HugeBelong.GR);
            } else {
                belongId = this.metaManager.belongId(owner, role,
                                                     HugeBelong.UR);
            }
            Id id = IdGenerator.of(belongId);
            if (!this.metaManager.existBelong(graphSpace, id)) {
                return;
            }
            this.metaManager.deleteBelong(graphSpace, id);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "delete " + role + ".", e);
        } finally {
            this.invalidateGrants();
        }
    }

    private void tryInitDefaultGraph(String graphSpace, String graph) {
        try {
            HugeRole role = this.metaManager.findRole(
                    graphSpace,
                    IdGenerator.of(graph + DEFAULT_SETTER_ROLE_KEY));
            if (role != null) {
                return;
            }
            role = new HugeRole(graph + DEFAULT_SETTER_ROLE_KEY, graphSpace);
            this.updateCreator(role);
            role.create(role.update());
            this.metaManager.createRole(graphSpace, role);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "init default graph role", e);
        }
    }

    public String getGraphDefaultRole(String graph, String role) {
        return graph + "_" + role;
    }

    private void tryInitDefaultRole(String graphSpace,
                                    String roleName,
                                    String graph) {
        try {
            HugeRole role = this.metaManager.findRole(
                    graphSpace, IdGenerator.of(roleName));
            if (role == null) {
                role = new HugeRole(roleName, graphSpace);
                role.nickname(HugeDefaultRole.getNickname(roleName));
                this.updateCreator(role);
                role.create(role.update());
                this.metaManager.createRole(graphSpace, role);
            }

            String targetName = (ALL_GRAPHS.equals(graph)) ?
                                HugeDefaultRole.DEFAULT_SPACE_TARGET_KEY :
                                getGraphTargetName(graph);
            String description = (ALL_GRAPHS.equals(graph)) ?
                                 "All resources in graph space" : graph + "-All resources in graph";
            HugeTarget target = this.metaManager.findTarget(
                    graphSpace, IdGenerator.of(targetName));
            if (target == null) {
                Map<String, List<HugeResource>> spaceResources =
                        new HashMap<>();
                spaceResources.put("ALL", ImmutableList.of(
                        new HugeResource(ResourceType.ALL, null, null)));
                target = new HugeTarget(spaceResources, targetName,
                                        graph, graphSpace
                );
                target.description(description);
                this.updateCreator(target);
                target.create(target.update());
                this.metaManager.createTarget(graphSpace, target);
            }

            createDefaultAccesses(graphSpace, roleName, targetName);
        } catch (Exception e) {
            throw new HugeException("Exception occurs when " +
                                    "init space default role", e);
        }
    }

    public String getGraphTargetName(String graph) {
        return graph + "_" + HugeDefaultRole.DEFAULT_SPACE_TARGET_KEY;
    }

    private void createDefaultAccesses(String graphSpace, String role,
                                       String targetName)
            throws IOException, ClassNotFoundException {
        List<HugePermission> perms;
        if (HugeDefaultRole.SPACE.toString().equals(role)) {
            perms = List.of(HugePermission.SPACE);
        } else if (HugeDefaultRole.SPACE_MEMBER.toString().equals(role)) {
            perms = List.of(HugePermission.SPACE_MEMBER);
        } else if (HugeDefaultRole.ANALYST.toString().equals(role)) {
            perms = Arrays.asList(HugePermission.READ, HugePermission.WRITE,
                                  HugePermission.DELETE, HugePermission.EXECUTE);
        } else if (HugeDefaultRole.isObserver(role)) {
            perms = List.of(HugePermission.READ);
        } else {
            throw new HugeException("Unsupported default role");
        }

        for (HugePermission perm : perms) {
            String accessId = this.metaManager.accessId(role, targetName, perm);
            HugeAccess access =
                    this.metaManager.findAccess(graphSpace, IdGenerator.of(accessId));
            if (access == null) {
                access = new HugeAccess(graphSpace, IdGenerator.of(role),
                                        IdGenerator.of(targetName), perm);
                this.updateCreator(access);
                access.create(access.update());
                this.metaManager.createAccess(graphSpace, access);
            }
        }
    }
}
