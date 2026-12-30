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

package org.apache.hugegraph.store.util;

import java.math.BigInteger;

@Deprecated
public class Base58Encoder {

    private static final Base58Codec CODEC = new Base58Codec("Invalid character");

    public static final char[] CHAR_SET = CODEC.alphabet();

    /**
     * Converts the input bytes to a Base58 encoded string without checksum.
     */
    public static String convertToBase58(byte[] byteArray) {
        if (byteArray.length == 0) {
            return "";
        }
        return CODEC.encode(byteArray);
    }

    public static byte[] convertFromBase58(String encodedStr) throws IllegalArgumentException {
        if (encodedStr.isEmpty()) {
            return new byte[0];
        }
        return CODEC.decode(encodedStr);
    }

    public static BigInteger convertToBigInt(String encodedStr) throws IllegalArgumentException {
        return new BigInteger(1, convertFromBase58(encodedStr));
    }
}
