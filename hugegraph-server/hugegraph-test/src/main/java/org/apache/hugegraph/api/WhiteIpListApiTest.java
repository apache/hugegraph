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

package org.apache.hugegraph.api;

import org.apache.hugegraph.testutil.Assert;
import org.junit.Test;

import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.Response;

public class WhiteIpListApiTest extends BaseApiTest {

    private static final String PATH = "whiteiplist";
    private static final String GRAPHS = "graphspaces/DEFAULT/graphs";
    private static final String CLIENT_IP = "127.0.0.1";
    // Reserved for documentation (RFC 5737), no client has it
    private static final String OTHER_IP = "192.0.2.1";

    @Test
    public void testOnlyListedIpIsPermitted() {
        this.update("load", OTHER_IP);
        this.enable(true);
        try {
            assertResponseStatus(403, client().get(GRAPHS));
            assertResponseStatus(200, client().get("versions"));
            // Stays open, so that the list can be corrected
            Assert.assertContains(OTHER_IP, assertResponseStatus(200, client().get(PATH)));

            this.update("load", CLIENT_IP);
            assertResponseStatus(200, client().get(GRAPHS));
            this.update("remove", CLIENT_IP);
            assertResponseStatus(403, client().get(GRAPHS));
        } finally {
            this.enable(false);
            this.update("remove", OTHER_IP);
        }
        assertResponseStatus(200, client().get(GRAPHS));
    }

    private void update(String action, String ip) {
        String body = String.format("{\"action\": \"%s\", \"ips\": [\"%s\"]}", action, ip);
        assertResponseStatus(202, client().post(PATH, body));
    }

    private void enable(boolean status) {
        Response response = client().target().path(PATH).queryParam("status", status)
                                    .request().put(Entity.json("{}"));
        assertResponseStatus(200, response);
    }
}
