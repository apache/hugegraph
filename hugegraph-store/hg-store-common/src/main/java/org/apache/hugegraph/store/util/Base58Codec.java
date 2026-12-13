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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public final class Base58Codec {

    private static final String DEFAULT_ALPHABET =
            "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

    private final char[] alphabet;
    private final int[] indexes;
    private final String invalidCharacterPrefix;

    public Base58Codec() {
        this("Illegal character");
    }

    Base58Codec(String invalidCharacterPrefix) {
        this.alphabet = DEFAULT_ALPHABET.toCharArray();
        this.indexes = new int[128];
        Arrays.fill(this.indexes, -1);
        for (int i = 0; i < this.alphabet.length; i++) {
            this.indexes[this.alphabet[i]] = i;
        }
        this.invalidCharacterPrefix = invalidCharacterPrefix;
    }

    /**
     * Returns this codec's mutable encoding alphabet for the legacy wrappers.
     * The decoding lookup retains the alphabet captured at construction.
     */
    public char[] alphabet() {
        return this.alphabet;
    }

    public String encode(byte[] input) {
        if (input.length == 0) {
            return "";
        }
        byte[] number = input.clone();
        int zeroCount = leadingZeros(number);
        byte[] encoded = new byte[number.length * 2];
        int output = encoded.length;
        int start = zeroCount;
        while (start < number.length) {
            byte digit = divide(number, start, 256, 58);
            if (number[start] == 0) {
                start++;
            }
            encoded[--output] = (byte) this.alphabet[digit];
        }
        while (output < encoded.length && encoded[output] == this.alphabet[0]) {
            output++;
        }
        while (zeroCount-- > 0) {
            encoded[--output] = (byte) this.alphabet[0];
        }
        return new String(encoded, output, encoded.length - output, StandardCharsets.US_ASCII);
    }

    public byte[] decode(String input) {
        if (input.length() == 0) {
            return new byte[0];
        }
        byte[] digits = new byte[input.length()];
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            int digit = c < this.indexes.length ? this.indexes[c] : -1;
            if (digit < 0) {
                throw new IllegalArgumentException(this.invalidCharacterPrefix + " " + c + " at " + i);
            }
            digits[i] = (byte) digit;
        }
        int zeroCount = leadingZeros(digits);
        byte[] decoded = new byte[digits.length];
        int output = decoded.length;
        int start = zeroCount;
        while (start < digits.length) {
            decoded[--output] = divide(digits, start, 58, 256);
            if (digits[start] == 0) {
                start++;
            }
        }
        while (output < decoded.length && decoded[output] == 0) {
            output++;
        }
        return Arrays.copyOfRange(decoded, output - zeroCount, decoded.length);
    }

    private static int leadingZeros(byte[] digits) {
        int count = 0;
        while (count < digits.length && digits[count] == 0) {
            count++;
        }
        return count;
    }

    private static byte divide(byte[] digits, int start, int base, int divisor) {
        int remainder = 0;
        for (int i = start; i < digits.length; i++) {
            int value = remainder * base + (digits[i] & 0xff);
            digits[i] = (byte) (value / divisor);
            remainder = value % divisor;
        }
        return (byte) remainder;
    }
}
