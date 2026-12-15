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

package org.apache.hugegraph.ranger;

import java.io.File;
import java.util.Date;

import org.apache.hadoop.fs.Path;
import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.auth.ResourceAuthorizer;
import org.apache.hugegraph.auth.ResourceType;
import org.apache.ranger.plugin.audit.RangerDefaultAuditHandler;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest.ResourceMatchingScope;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Thin wrapper around {@link RangerBasePlugin} that:
 * <ul>
 *   <li>Maps HugeGraph resource/permission concepts to Ranger access requests.</li>
 *   <li>Initialises from a {@code ranger-hugegraph-security.xml} config file or
 *       from the Ranger Admin pull-based refresh cycle.</li>
 * </ul>
 *
 * <h3>Ranger resource hierarchy for HugeGraph</h3>
 * <pre>
 *   graphspace  (e.g. "DEFAULT", "*")
 *   └─ graph    (e.g. "hugegraph", "*")
 *      └─ resource-type  (VERTEX, EDGE, SCHEMA, GREMLIN, …)
 *         └─ label        (vertex/edge label name, "*")
 * </pre>
 *
 * <h3>Access types registered in the Ranger service definition</h3>
 * <pre>
 *   read, write, delete, execute, admin
 * </pre>
 * HugePermission SPACE and SPACE_MEMBER map to {@code admin}; NONE has no
 * access type and is denied.
 */
public class RangerHugeGraphPlugin extends RangerBasePlugin implements ResourceAuthorizer {

    private static final Logger LOG =
            LoggerFactory.getLogger(RangerHugeGraphPlugin.class);

    /** Resource key names used in the Ranger service definition. */
    public static final String RES_GRAPHSPACE    = "graphspace";
    public static final String RES_GRAPH         = "graph";
    public static final String RES_RESOURCE_TYPE = "resource-type";
    public static final String RES_LABEL         = "label";

    /** Ranger application-type that matches the service definition name. */
    public static final String APP_TYPE = "hugegraph";

    private final String configFile;

    public RangerHugeGraphPlugin(String serviceName, String configFile) {
        super(APP_TYPE, serviceName);
        this.configFile = configFile;
    }

    @Override
    public void init() {
        if (configFile != null && !configFile.isEmpty()) {
            File f = new File(configFile);
            if (f.exists()) {
                // Add as a Hadoop Configuration resource after the classpath
                // XML has been loaded — later resources override earlier ones,
                // so this replaces the bundled placeholder values (e.g.
                // ranger-admin-host) with the values from the external file.
                getConfig().addResource(new Path(f.getAbsolutePath()));
                LOG.info("Loaded Ranger config from {}", configFile);
            } else {
                LOG.warn("Ranger config file not found, using classpath defaults: {}",
                         configFile);
            }
        }
        super.init();
        // RangerBasePlugin only invokes the configured audit destinations
        // (file/Solr/...) when a result processor is set — without this,
        // isAccessAllowed() silently skips auditing entirely, no error.
        setResultProcessor(new RangerDefaultAuditHandler());
        LOG.info("RangerHugeGraphPlugin started for service '{}'",
                 getServiceName());
    }

    /**
     * Check whether {@code username} is allowed to perform {@code permission}
     * on the given resource path.
     *
     * @param username     authenticated HugeGraph user
     * @param graphSpace   graph space (or "*" for any)
     * @param graph        graph name (or "*" for any)
     * @param resourceType HugeGraph resource type
     * @param label        vertex/edge label (or "*" for any)
     * @param permission   requested HugePermission
     * @return true if the Ranger policy grants access
     */
    public boolean isAllowed(String username,
                             String graphSpace,
                             String graph,
                             ResourceType resourceType,
                             String label,
                             HugePermission permission) {
        return this.isAllowed(username, graphSpace, graph, resourceType,
                              label, permission, true);
    }

    /**
     * Same as {@link #isAllowed(String, String, String, ResourceType, String,
     * HugePermission)}, but writes the Ranger audit record only when
     * {@code audit} is set. The policy decision is evaluated either way.
     */
    @Override
    public boolean isAllowed(String username,
                             String graphSpace,
                             String graph,
                             ResourceType resourceType,
                             String label,
                             HugePermission permission,
                             boolean audit) {
        RangerAccessRequestImpl request;
        try {
            request = buildRequest(username, graphSpace, graph, resourceType,
                                   label, permission);
        } catch (IllegalArgumentException e) {
            // A permission with no Ranger access type is never granted
            LOG.warn("Ranger check denied, unsupported permission {}: {}",
                     permission, e.getMessage());
            return false;
        }

        // A null result processor skips the audit handler but not evaluation
        RangerAccessResult result = audit ? isAccessAllowed(request) :
                                    isAccessAllowed(request, null);
        boolean allowed = result != null && result.getIsAllowed();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Ranger check user={} gs={} graph={} type={} label={} " +
                      "access={} → {}",
                      username, graphSpace, graph, resourceType,
                      label, request.getAccessType(), allowed ? "ALLOW" : "DENY");
        }
        return allowed;
    }

    /**
     * Whether any policy grants {@code permission} to {@code username} on at
     * least one resource, at any graph space, graph, type or label. Used to
     * decide at login what the user may attempt at all; each actual request is
     * still decided on its real resource.
     *
     * <p>A request value of {@code "*"} would only match policies that
     * themselves list {@code *}, so a policy scoped to one graph space or one
     * graph would not count. This leaves every resource key unset and matches
     * policies on the resources below that point instead. It writes no audit
     * record, since it is not an access to a real resource.
     */
    public boolean hasAnyAccess(String username, HugePermission permission) {
        RangerAccessRequestImpl request;
        try {
            request = buildAnyAccessRequest(username, permission);
        } catch (IllegalArgumentException e) {
            // A permission with no Ranger access type is never granted
            LOG.warn("Ranger any-access check denied, unsupported permission {}: {}",
                     permission, e.getMessage());
            return false;
        }
        RangerAccessResult result = isAccessAllowed(request, null);
        boolean allowed = result != null && result.getIsAllowed();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Ranger any-access check user={} access={} → {}",
                      username, request.getAccessType(),
                      allowed ? "ALLOW" : "DENY");
        }
        return allowed;
    }

    /** Package-visible for unit testing, like {@link #buildRequest}. */
    RangerAccessRequestImpl buildAnyAccessRequest(String username,
                                                  HugePermission permission) {
        String accessType = hugePermToRangerAccess(permission);
        RangerAccessRequestImpl request = new RangerAccessRequestImpl(
                new RangerAccessResourceImpl(), accessType, username,
                null, null);
        request.setResourceMatchingScope(
                ResourceMatchingScope.SELF_OR_DESCENDANTS);
        request.setAccessTime(new Date());
        request.setAction(accessType);
        return request;
    }

    /**
     * Build the Ranger access request for a single permission check. Package-visible
     * for unit testing (constructing a real request without a live policy engine).
     *
     * <p>{@link ResourceType#NONE} is a graph-level check (e.g. list or get a
     * graph) that locally means "any resource of this graph", so it is sent to
     * Ranger without a resource type or label.
     */
    RangerAccessRequestImpl buildRequest(String username,
                                         String graphSpace,
                                         String graph,
                                         ResourceType resourceType,
                                         String label,
                                         HugePermission permission) {
        // NONE means "any resource of this graph" locally. Sent as
        // resource-type="none" / label="*" it would match no policy scoped
        // to a type or label, hiding the graph from listing. Set only the
        // graph levels and match policies on the resources below them.
        ResourceMatchingScope scope = resourceType == ResourceType.NONE ?
                                      ResourceMatchingScope.SELF_OR_DESCENDANTS :
                                      ResourceMatchingScope.SELF;
        RangerAccessResourceImpl resource;
        if (scope == ResourceMatchingScope.SELF_OR_DESCENDANTS) {
            resource = new RangerAccessResourceImpl();
            resource.setValue(RES_GRAPHSPACE, graphSpace);
            resource.setValue(RES_GRAPH, graph);
        } else {
            resource = buildResource(graphSpace, graph, resourceType, label);
        }
        String accessType = hugePermToRangerAccess(permission);

        RangerAccessRequestImpl request = new RangerAccessRequestImpl(
                resource, accessType, username, null, null);
        request.setResourceMatchingScope(scope);
        request.setAccessTime(new Date());
        request.setRequestData(graphSpace + "/" + graph + "/" +
                               resourceType + "/" + label);
        // RangerDefaultAuditHandler populates the audited "Access Type"
        // column from getAction(), not getAccessType() — without this the
        // Ranger Admin UI audit log always shows a null Access Type.
        request.setAction(accessType);
        return request;
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private RangerAccessResourceImpl buildResource(String graphSpace,
                                                   String graph,
                                                   ResourceType resourceType,
                                                   String label) {
        RangerAccessResourceImpl res = new RangerAccessResourceImpl();
        res.setValue(RES_GRAPHSPACE, graphSpace);
        res.setValue(RES_GRAPH, graph);
        res.setValue(RES_RESOURCE_TYPE, resourceType.name().toLowerCase());
        res.setValue(RES_LABEL, label);
        return res;
    }

    /**
     * Map a HugePermission to its Ranger access type. SPACE and SPACE_MEMBER
     * are graph space management privileges; the service definition has no
     * finer access type for them, so they need the strongest one, "admin".
     * Anything without an access type fails closed rather than being treated
     * as a weaker permission.
     *
     * @throws IllegalArgumentException if no Ranger access type applies
     */
    static String hugePermToRangerAccess(HugePermission perm) {
        switch (perm) {
            case READ:         return "read";
            case WRITE:        return "write";
            case DELETE:       return "delete";
            case EXECUTE:      return "execute";
            case SPACE:
            case SPACE_MEMBER:
            case ADMIN:        return "admin";
            default:
                throw new IllegalArgumentException(
                        "No Ranger access type for permission: " + perm);
        }
    }

    static HugePermission rangerAccessToHugePerm(String access) {
        switch (access.toLowerCase()) {
            case "read":    return HugePermission.READ;
            case "write":   return HugePermission.WRITE;
            case "delete":  return HugePermission.DELETE;
            case "execute": return HugePermission.EXECUTE;
            case "admin":   return HugePermission.ADMIN;
            default:        return HugePermission.NONE;
        }
    }
}
