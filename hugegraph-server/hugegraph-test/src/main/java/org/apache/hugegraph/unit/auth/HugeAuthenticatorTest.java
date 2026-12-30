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

package org.apache.hugegraph.unit.auth;

import java.util.Locale;

import org.apache.hugegraph.auth.HugeAuthenticator.RequiredPerm;
import org.apache.hugegraph.auth.HugePermission;
import org.apache.hugegraph.auth.ResourceType;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.junit.Test;

public class HugeAuthenticatorTest extends BaseUnitTest {

    @Test
    public void testRequiredPermParsesActionAndResourceAcrossLocales() {
        assertAcrossLocales(() -> {
            RequiredPerm writePerm = RequiredPerm.fromPermission(
                    "$graphspace=DEFAULT $owner=graph1 $action=write");
            Assert.assertEquals(ResourceType.NONE, writePerm.resource());
            Assert.assertEquals(HugePermission.WRITE, writePerm.action());

            RequiredPerm adminPerm = RequiredPerm.fromPermission(
                    "$graphspace=DEFAULT $owner=graph1 $action=admin");
            Assert.assertEquals(ResourceType.NONE, adminPerm.resource());
            Assert.assertEquals(HugePermission.ADMIN, adminPerm.action());

            RequiredPerm indexWritePerm = RequiredPerm.fromPermission(
                    "$graphspace=DEFAULT $owner=graph1 $action=index_label_write");
            Assert.assertEquals(ResourceType.INDEX_LABEL, indexWritePerm.resource());
            Assert.assertEquals(HugePermission.WRITE, indexWritePerm.action());

            RequiredPerm gremlinPerm = RequiredPerm.fromPermission(
                    "$graphspace=DEFAULT $owner=graph1 $action=gremlin_execute");
            Assert.assertEquals(ResourceType.GREMLIN, gremlinPerm.resource());
            Assert.assertEquals(HugePermission.EXECUTE, gremlinPerm.action());

            RequiredPerm metricsPerm = RequiredPerm.fromPermission(
                    "$graphspace=DEFAULT $owner=graph1 $action=metrics_read");
            Assert.assertEquals(ResourceType.METRICS, metricsPerm.resource());
            Assert.assertEquals(HugePermission.READ, metricsPerm.action());
        });
    }

    private static void assertAcrossLocales(Runnable assertions) {
        Locale original = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            Locale.setDefault(Locale.ROOT);
            assertions.run();
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertions.run();
        } finally {
            Locale.setDefault(original);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }
}
