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

package org.apache.hugegraph.store.core.raft;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.List;

import org.apache.hugegraph.store.raft.util.RaftUtils;
import org.junit.Test;

import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.entity.PeerId;

public class RaftUtilsConfigurationTest {

    @Test
    public void testGetAllEndpoints() {
        Configuration config = configuration(8101, 8102);

        assertEquals(List.of("127.0.0.1:8101", "127.0.0.1:8102"),
                     RaftUtils.getAllEndpoints(config));
    }

    @Test
    public void testGetPeerEndpoints() {
        assertEquals(List.of("127.0.0.1:8101"),
                     RaftUtils.getPeerEndpoints(configuration(8101, 8102)));
    }

    @Test
    public void testGetLearnerEndpoints() {
        assertEquals(List.of("127.0.0.1:8102"),
                     RaftUtils.getLearnerEndpoints(configuration(8101, 8102)));
    }

    @Test
    public void testConfigurationEquals() {
        Configuration config = configuration(8101, 8102);

        assertTrue(RaftUtils.configurationEquals(config, configuration(8101, 8102)));
        assertFalse(RaftUtils.configurationEquals(config, configuration(8103, 8102)));
        assertFalse(RaftUtils.configurationEquals(config, configuration(8101, 8103)));
    }

    private static Configuration configuration(int peerPort, int learnerPort) {
        PeerId peer = new PeerId("127.0.0.1", peerPort, 0, 0);
        PeerId learner = new PeerId("127.0.0.1", learnerPort, 0, 0);
        return new Configuration(List.of(peer), List.of(learner));
    }
}
