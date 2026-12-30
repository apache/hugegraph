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

import java.io.Console;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Scanner;
import java.util.Set;
import java.util.function.LongSupplier;

import org.apache.commons.lang.StringUtils;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.api.profile.WhiteIpListAPI;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.ServerOptions;
import org.apache.hugegraph.rpc.RpcClientProviderWithAuth;
import org.apache.hugegraph.util.ConfigUtil;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.StringEncoding;
import org.apache.tinkerpop.gremlin.server.auth.AuthenticatedUser;
import org.apache.tinkerpop.gremlin.server.auth.AuthenticationException;
import org.apache.tinkerpop.gremlin.structure.util.GraphFactory;

import jakarta.ws.rs.core.SecurityContext;

public class StandardAuthenticator implements HugeAuthenticator {

    private static final String INITING_STORE = "initing_store";

    private HugeGraph graph = null;

    private void initAdminUser() throws Exception {
        if (this.requireInitAdminUser()) {
            this.initAdminUser(this.inputPassword());
        }
        this.graph.close();
    }

    @Override
    public HugeGraph graph() {
        E.checkState(this.graph != null, "Must setup Authenticator first");
        return this.graph;
    }

    @Override
    public void initAdminUser(String password) {
        // Not allowed to call by non-main thread
        String caller = Thread.currentThread().getName();
        E.checkState("main".equals(caller), "Invalid caller '%s'", caller);

        AuthManager authManager = this.graph().hugegraph().authManager();
        // Only init user when local mode and user has not been initialized
        if (this.requireInitAdminUser()) {
            HugeUser admin = new HugeUser(HugeAuthenticator.USER_ADMIN);
            admin.password(StringEncoding.hashPassword(password));
            admin.creator(HugeAuthenticator.USER_SYSTEM);
            authManager.createUser(admin);
        }
    }

    private boolean requireInitAdminUser() {
        AuthManager authManager = this.graph().hugegraph().authManager();
        return StandardAuthManager.isLocal(authManager) &&
               authManager.findUser(HugeAuthenticator.USER_ADMIN) == null;
    }

    private String inputPassword() {
        String inputPrompt = "Please input the admin password:";
        String notEmptyPrompt = "The admin password can't be empty";
        Console console = System.console();
        while (true) {
            String password;
            if (console != null) {
                char[] chars = console.readPassword(inputPrompt);
                password = new String(chars);
            } else {
                // CHECKSTYLE:OFF
                System.out.println(inputPrompt);
                // CHECKSTYLE:ON
                // just wrapper of System.in
                Scanner scanner = new Scanner(System.in);
                password = scanner.nextLine();
            }
            if (!password.isEmpty()) {
                return password;
            }
            // CHECKSTYLE:OFF
            System.out.println(notEmptyPrompt);
            // CHECKSTYLE:ON
        }
    }

    @Override
    public void setup(HugeConfig config) {
        String graphName = config.get(ServerOptions.AUTH_GRAPH_STORE);
        Map<String, String> graphConfs = ConfigUtil.scanGraphsDir(
                config.get(ServerOptions.GRAPHS));
        String graphPath = graphConfs.get(graphName);
        E.checkArgument(graphPath != null,
                        "Can't find graph name '%s' in config '%s' at " +
                        "'rest-server.properties' to store auth information, " +
                        "please ensure the value of '%s' matches it correctly",
                        graphName, ServerOptions.GRAPHS,
                        ServerOptions.AUTH_GRAPH_STORE.name());

        HugeConfig graphConfig = new HugeConfig(graphPath);
        if (config.getProperty(INITING_STORE) != null &&
            config.getBoolean(INITING_STORE)) {
            // Forced set RAFT_MODE to false when initializing backend
            graphConfig.setProperty(CoreOptions.RAFT_MODE.name(), "false");
        }

        // Transfer `raft.group_peers` from server config to graph config
        String raftGroupPeers = config.get(ServerOptions.RAFT_GROUP_PEERS);
        graphConfig.addProperty(ServerOptions.RAFT_GROUP_PEERS.name(),
                                raftGroupPeers);

        this.graph = (HugeGraph) GraphFactory.open(graphConfig);

        String remoteUrl = config.get(ServerOptions.AUTH_REMOTE_URL);
        if (StringUtils.isNotEmpty(remoteUrl)) {
            RpcClientProviderWithAuth clientProvider =
                    new RpcClientProviderWithAuth(config);
            this.graph.switchAuthManager(clientProvider.authManager());
        }

        String whiteIps = config.get(ServerOptions.WHITE_IP_LIST).trim();
        // Otherwise the list is kept by the auth server or in PD
        if (!whiteIps.isEmpty() && StringUtils.isEmpty(remoteUrl) &&
            !this.authManager().supportsGraphSpaceAuth()) {
            Set<String> ips = new HashSet<>(Arrays.asList(whiteIps.split("\\s*,\\s*", -1)));
            ips.forEach(ip -> E.checkArgument(WhiteIpListAPI.checkIp(ip),
                                              "Invalid ip '%s' in white_ip.list", ip));
            this.authManager().setWhiteIPs(ips);
            this.authManager().enabledWhiteIpList(true);
        }
    }

    /**
     * Verify if a user is legal
     *
     * @param username the username for authentication
     * @param password the password for authentication
     * @param token    the token for authentication
     * @return String No permission if return ROLE_NONE else return a role
     */
    @Override
    public UserWithRole authenticate(String username, String password,
                                     String token) {
        UserWithRole userWithRole;
        if (StringUtils.isNotEmpty(token)) {
            userWithRole = this.authManager().validateUser(token);
        } else {
            E.checkArgumentNotNull(username,
                                   "The username parameter can't be null");
            E.checkArgumentNotNull(password,
                                   "The password parameter can't be null");
            userWithRole = this.authManager().validateUser(username, password);
        }

        RolePermission role = userWithRole.role();
        if (role == null) {
            role = ROLE_NONE;
        } else if (USER_ADMIN.equals(userWithRole.username())) {
            role = ROLE_ADMIN;
        } else {
            return userWithRole;
        }

        return new UserWithRole(userWithRole.userId(),
                                userWithRole.username(), role);
    }

    @Override
    public void unauthorize(SecurityContext context) {
        HugeGraphAuthProxy.resetContext();
    }

    @Override
    public AuthManager authManager() {
        return this.graph().authManager();
    }

    @Override
    public SaslNegotiator newSaslNegotiator(InetAddress remoteAddress) {
        return new TokenSaslAuthenticator();
    }

    public static void initAdminUserIfNeeded(String confFile) throws Exception {
        StandardAuthenticator auth = new StandardAuthenticator();
        HugeConfig config = new HugeConfig(confFile);
        String authClass = config.get(ServerOptions.AUTHENTICATOR);
        if (authClass.isEmpty()) {
            return;
        }
        config.addProperty(INITING_STORE, true);
        auth.setup(config);
        if (auth.graph().backendStoreFeatures().supportsPersistence()) {
            auth.initAdminUser();
        }
    }

    // Bind once at login. The event loop only reads the local invalidation counter.
    LongSupplier roleCacheVersion(AuthManager manager) {
        return manager instanceof HugeGraphAuthProxy.AuthManagerProxy proxy ?
               proxy::roleCacheVersion : () -> 0L;
    }

    final class TokenSaslAuthenticator implements SaslNegotiator {

        private static final byte NUL = 0;
        private String username;
        private String password;
        private String token;
        private User owner;
        private LongSupplier version;
        private long created;
        private long updated;

        @Override
        public byte[] evaluateResponse(final byte[] clientResponse) throws AuthenticationException {
            decode(clientResponse);
            return null;
        }

        @Override
        public boolean isComplete() {
            return this.username != null;
        }

        @Override
        public AuthenticatedUser getAuthenticatedUser() throws AuthenticationException {
            if (!this.isComplete()) {
                throw new AuthenticationException(
                        "The SASL negotiation has not yet been completed.");
            }

            final Map<String, String> credentials = new HashMap<>(6, 1);
            credentials.put(KEY_USERNAME, username);
            credentials.put(KEY_PASSWORD, password);
            credentials.put(KEY_TOKEN, token);

            try {
                HugeGraphAuthProxy.resetContext();
                AuthManager manager = authManager();
                if (this.token == null) {
                    this.captureAccountVersion(manager);
                }
                User user = authenticate(credentials);
                HugeUser account = manager.findUser(user.username());
                if (account == null) {
                    throw new AuthenticationException("Account unavailable");
                }
                if (this.token != null) {
                    this.created = account.create().getTime();
                    this.updated = account.update().getTime();
                } else if (!this.username.equals(user.username()) || !this.sameVersion(account)) {
                    throw new AuthenticationException("Account changed during authentication");
                }
                this.version = roleCacheVersion(manager);
                this.owner = User.fromJson(user.toJson());
                return user;
            } catch (RuntimeException failure) {
                GremlinConnectionAuth.logStoreFailure("login", failure);
                throw new AuthenticationException("Account unavailable", failure);
            } finally {
                this.password = null;
                if (this.owner == null) {
                    this.username = null;
                    this.token = null;
                    HugeGraphAuthProxy.resetContext();
                } else if (this.token != null) {
                    this.username = this.owner.username();
                }
            }
        }

        private void captureAccountVersion(AuthManager manager) throws AuthenticationException {
            // A cache miss reads the auth schema before a SASL user exists.
            // Scope the same temporary context as AuthManagerProxy.validateUser()
            // to this lookup, and restore it before checking the password.
            HugeGraphAuthProxy.Context previous = HugeGraphAuthProxy.setContext(HugeGraphAuthProxy.Context.admin());
            try {
                HugeUser account = manager.findUser(this.username);
                if (account == null) {
                    throw new AuthenticationException("Incorrect username or password");
                }
                // The cache can return the same mutable object on both reads.
                this.created = account.create().getTime();
                this.updated = account.update().getTime();
            } finally {
                HugeGraphAuthProxy.setContext(previous);
            }
        }

        private boolean sameVersion(HugeUser account) {
            return account.create().getTime() == this.created &&
                   account.update().getTime() == this.updated;
        }

        boolean owns(User user) {
            return user.equals(this.owner);
        }

        boolean hasToken() {
            return this.token != null;
        }

        long grantVersion() {
            return this.version.getAsLong();
        }

        boolean tokenValid(User user) {
            if (this.token == null) {
                return true;
            }
            UserWithRole login = authManager().validateUser(this.token);
            return login != null && user.username().equals(login.username()) &&
                   login.role() != null && !ROLE_NONE.equals(login.role()) &&
                   (USER_ADMIN.equals(login.username()) || this.owner.role().equals(login.role()));
        }

        boolean grantCurrent(User user) {
            AuthManager manager = authManager();
            if (USER_ADMIN.equals(user.username())) {
                HugeUser account = manager.findUser(user.username());
                return account != null && this.sameVersion(account) && ROLE_ADMIN.equals(this.owner.role());
            }
            // A token hit alone never starts or extends a grant window.
            return this.owner.role().equals(manager.currentRole(user.username(), this.created, this.updated));
        }

        /**
         * SASL PLAIN mechanism specifies that credentials are encoded in a
         * sequence of UTF-8 bytes, delimited by 0 (US-ASCII NUL).
         * The form is : {code}authzId<NUL>authnId<NUL>password<NUL>{code}.
         *
         * @param bytes encoded credentials string sent by the client
         */
        private void decode(byte[] bytes) throws AuthenticationException {
            this.username = null;
            this.password = null;
            this.token = null;
            this.owner = null;

            int end = bytes.length;

            for (int i = bytes.length - 1; i >= 0; i--) {
                if (bytes[i] != NUL) {
                    continue;
                }
                if (this.password == null) {
                    password = new String(Arrays.copyOfRange(bytes, i + 1, end),
                                          StandardCharsets.UTF_8);
                } else if (this.username == null) {
                    username = new String(Arrays.copyOfRange(bytes, i + 1, end),
                                          StandardCharsets.UTF_8);
                }
                end = i;
            }

            if (this.username == null) {
                throw new AuthenticationException("SASL authentication ID must not be null.");
            }
            if (this.password == null) {
                throw new AuthenticationException("SASL password must not be null.");
            }

            /* The trick is here. >_*/
            if (password.isEmpty()) {
                token = username;
            }
        }
    }
}
