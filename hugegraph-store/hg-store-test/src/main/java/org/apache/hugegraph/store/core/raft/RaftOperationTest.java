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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.raft.RaftOperation;
import org.junit.Test;

public class RaftOperationTest {

    @Test
    public void testCreateWithoutRequest() {
        byte op = RaftOperation.BLANK_TASK;
        RaftOperation result = RaftOperation.create(op);

        assertEquals(op, result.getOp());
        assertNull(result.getReq());
        assertArrayEquals(new byte[]{op}, result.getValues());
    }

    @Test
    public void testCreateWithSerializedRequest() {
        byte op = RaftOperation.IN_WRITE_OP;
        byte[] payload = "content".getBytes(StandardCharsets.UTF_8);
        RaftOperation result = RaftOperation.create(op, payload, "req");

        assertEquals(op, result.getOp());
        assertArrayEquals(payload, result.getValues());
        assertEquals("req", result.getReq());
    }

    @Test
    public void testCreateWithObjectRequest() throws IOException {
        byte op = RaftOperation.IN_WRITE_OP;
        RaftOperation result = RaftOperation.create(op, "req");

        assertEquals(op, result.getOp());
        assertEquals("req", result.getReq());
        assertEquals(op, result.getValues()[0]);
        assertEquals("req", RaftOperation.toObject(result.getValues(), 0));
    }

    @Test
    public void testCreateWithProtobufRequest() throws IOException {
        byte op = RaftOperation.SYNC_PARTITION;
        Metapb.Graph request = Metapb.Graph.newBuilder().setGraphName("name").build();
        RaftOperation result = RaftOperation.create(op, request);
        byte[] payload = result.getValues();

        assertEquals(op, result.getOp());
        assertEquals(request, result.getReq());
        assertEquals(op, payload[0]);
        assertEquals(request, Metapb.Graph.parseFrom(Arrays.copyOfRange(payload, 1, payload.length)));
    }
}
