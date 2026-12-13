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

package org.apache.hugegraph.store.client.query;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hugegraph.store.grpc.stream.KvStream;
import org.apache.hugegraph.store.grpc.stream.KvStreamType;
import org.junit.Test;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;

public class KvStreamTypeTest {

    @Test
    public void testWireTagAndBufferFastPath() throws Exception {
        byte[] bytes = {11, 22, 33};
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        AtomicInteger completions = new AtomicInteger();
        KvStream.Builder builder = KvStream.newBuilder()
                                           .setStream(buffer)
                                           .setType(KvStreamType.STREAM_TYPE_KV);
        builder.complete(ignored -> completions.incrementAndGet());
        KvStream message = builder.build();

        assertSame(buffer, message.getStream());
        assertEquals(7, message.getSerializedSize());
        byte[] wire = message.toByteArray();
        assertArrayEquals(new byte[]{42, 3, 11, 22, 33, 48, 1}, wire);
        assertEquals(1, completions.get());

        KvStream parsed = KvStream.parseFrom(wire);
        assertEquals(KvStreamType.STREAM_TYPE_KV, parsed.getType());
        assertEquals(buffer, parsed.getStream());
        assertEquals(message, parsed);
        assertEquals(message.hashCode(), parsed.hashCode());
    }

    @Test
    public void testUnknownTypeIsPreserved() throws Exception {
        byte[] wire = {48, 37};
        KvStream parsed = KvStream.parseFrom(wire);

        assertEquals(KvStreamType.UNRECOGNIZED, parsed.getType());
        assertEquals(37, parsed.getTypeValue());
        assertArrayEquals(wire, parsed.toBuilder().build().toByteArray());
        assertArrayEquals(wire, KvStream.newBuilder().setTypeValue(37).build().toByteArray());
    }

    @Test
    public void testTypeInDescriptorAndBuilderState() {
        KvStream.Builder builder = KvStream.newBuilder().setType(KvStreamType.STREAM_TYPE_SK);
        FieldDescriptor field = KvStream.getDescriptor().findFieldByName("type");
        KvStream message = builder.build();

        assertEquals(6, field.getNumber());
        assertEquals(FieldDescriptor.Type.ENUM, field.getType());
        assertEquals(4, ((EnumValueDescriptor) message.getField(field)).getNumber());
        assertEquals(message, message.toBuilder().build());

        assertNotEquals(message, builder.setType(KvStreamType.STREAM_TYPE_K).build());
        assertEquals(KvStreamType.STREAM_TYPE_NONE, builder.clear().build().getType());
        assertArrayEquals(new byte[0], builder.build().toByteArray());
    }

    @Test
    public void testPayloadRemainsBytesInProtobufReflection() throws Exception {
        FieldDescriptor field = KvStream.getDescriptor().findFieldByName("stream");
        ByteString bytes = ByteString.copyFrom(new byte[]{11, 22, 33});
        KvStream.Builder builder = KvStream.newBuilder()
                                           .setType(KvStreamType.STREAM_TYPE_KV)
                                           .setField(field, bytes);
        KvStream message = builder.build();

        assertEquals(bytes, message.getField(field));
        assertEquals(bytes, message.getAllFields().get(field));
        assertTrue(message.toString().contains("stream:"));
        DynamicMessage dynamic = DynamicMessage.parseFrom(message.getDescriptorForType(),
                                                          message.toByteArray());
        assertEquals(bytes, dynamic.getField(field));
        assertEquals(message, KvStream.parseFrom(dynamic.toByteArray()));
        assertFalse(builder.clearField(field).build().hasField(field));
    }

    @Test
    public void testMergeTypeOnlyPreservesPayload() throws Exception {
        byte[] payload = {11, 22, 33};
        KvStream frame = KvStream.newBuilder().setStream(ByteBuffer.wrap(payload)).build();
        KvStream typeOnly = KvStream.newBuilder().setType(KvStreamType.STREAM_TYPE_KV).build();
        KvStream expected = KvStream.newBuilder()
                                    .setStream(ByteBuffer.wrap(payload))
                                    .setType(KvStreamType.STREAM_TYPE_KV)
                                    .build();

        KvStream merged = frame.toBuilder().mergeFrom(typeOnly).build();
        KvStream mergedFromWire = KvStream.newBuilder()
                                         .mergeFrom(frame.toByteArray())
                                         .mergeFrom(typeOnly.toByteArray())
                                         .build();

        assertEquals(expected, merged);
        assertEquals(expected, mergedFromWire);
    }

    @Test
    public void testPayloadWithOffsetOrInaccessibleArray() throws Exception {
        ByteBuffer padded = ByteBuffer.wrap(new byte[]{99, 11, 22, 33, 99});
        padded.position(1).limit(4);
        ByteBuffer slice = padded.slice();
        ByteBuffer direct = ByteBuffer.allocateDirect(4);
        direct.put(new byte[]{11, 22, 33, 99}).limit(3);

        for (ByteBuffer buffer : new ByteBuffer[]{slice, slice.asReadOnlyBuffer(), direct}) {
            buffer.position(1);
            KvStream message = KvStream.newBuilder().setStream(buffer).build();
            ByteString expected = ByteString.copyFrom(new byte[]{11, 22, 33});
            assertEquals(expected, message.getStreamBytes());
            byte[] wire = message.toByteArray();
            assertArrayEquals(new byte[]{42, 3, 11, 22, 33}, wire);
            KvStream parsed = KvStream.parseFrom(wire);
            assertEquals(message, parsed);
            assertEquals(message.hashCode(), parsed.hashCode());
            assertEquals(1, buffer.position());
            assertEquals(3, buffer.limit());
        }
    }
}
