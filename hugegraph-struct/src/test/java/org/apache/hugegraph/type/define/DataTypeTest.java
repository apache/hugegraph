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

package org.apache.hugegraph.type.define;

import java.nio.ByteBuffer;

import org.apache.hugegraph.util.Blob;
import org.junit.Assert;
import org.junit.Test;

public class DataTypeTest {

    @Test
    public void testValueToNumberReturnsNullForNonNumberTypes() {
        Assert.assertNull(DataType.TEXT.valueToNumber("NaN"));
        Assert.assertNull(DataType.BOOLEAN.valueToNumber("Infinity"));
        Assert.assertNull(DataType.DATE.valueToNumber("-Infinity"));
        Assert.assertNull(DataType.BOOLEAN.valueToNumber(1));
    }

    @Test
    public void testValueToNumberKeepsNumberTypeConversions() {
        Assert.assertEquals(3, DataType.INT.valueToNumber(3));
        Assert.assertEquals(3L, DataType.LONG.valueToNumber(3));
        Assert.assertTrue(Double.isNaN(DataType.DOUBLE.valueToNumber("NaN").doubleValue()));
        Assert.assertEquals(Float.POSITIVE_INFINITY,
                            DataType.FLOAT.valueToNumber("Infinity"));
        Assert.assertNull(DataType.INT.valueToNumber("3"));
    }

    @Test
    public void testValueToBlobUsesRemainingBytesOfSlice() {
        ByteBuffer buffer = ByteBuffer.wrap(new byte[]{1, 2, 3, 4, 5}, 1, 3).slice();
        buffer.position(1).limit(2).mark();

        assertBlobConversion(buffer, new byte[]{3});
        buffer.reset();
        Assert.assertEquals(1, buffer.position());
    }

    @Test
    public void testValueToBlobSupportsDirectBuffers() {
        ByteBuffer buffer = ByteBuffer.allocateDirect(4);
        buffer.put(new byte[]{1, 2, 3, 4}).flip();
        buffer.position(1).limit(3);

        assertBlobConversion(buffer, new byte[]{2, 3});
    }

    @Test
    public void testValueToBlobSupportsReadOnlyAndEmptyBuffers() {
        ByteBuffer buffer = ByteBuffer.wrap(new byte[]{1, 2, 3}).asReadOnlyBuffer();
        buffer.position(1);

        assertBlobConversion(buffer, new byte[]{2, 3});
        buffer.position(buffer.limit());
        assertBlobConversion(buffer, new byte[0]);
    }

    @Test
    public void testValueToBlobKeepsOrdinaryHeapAndExistingInputs() {
        byte[] bytes = {1, 2, 3};
        assertBlobConversion(ByteBuffer.wrap(bytes), bytes);
        Assert.assertArrayEquals(bytes, DataType.BLOB.valueToBlob(bytes).bytes());

        Blob blob = Blob.wrap(bytes);
        Assert.assertSame(blob, DataType.BLOB.valueToBlob(blob));
    }

    private static void assertBlobConversion(ByteBuffer buffer, byte[] expected) {
        int position = buffer.position();
        int limit = buffer.limit();

        Assert.assertArrayEquals(expected, DataType.BLOB.valueToBlob(buffer).bytes());
        Assert.assertEquals(position, buffer.position());
        Assert.assertEquals(limit, buffer.limit());
    }
}
