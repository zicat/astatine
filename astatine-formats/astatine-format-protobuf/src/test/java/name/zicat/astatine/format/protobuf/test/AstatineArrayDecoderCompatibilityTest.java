/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package name.zicat.astatine.format.protobuf.test;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import name.zicat.astatine.format.protobuf.parser.AstatineArrayDecoder;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Random;

/** Compatibility and input-sharing tests for the array decoder. */
public class AstatineArrayDecoderCompatibilityTest {

    @Test
    public void testPrimitiveValuesMatchCodedInputStream() throws Exception {
        final var random = new Random(8424);
        final var bytes = new ByteArrayOutputStream();
        final var output = CodedOutputStream.newInstance(bytes);
        final int[] integers = {0, 1, -1, 127, 128, Integer.MIN_VALUE, Integer.MAX_VALUE};
        final long[] longs = {0, 1, -1, 127, 128, Long.MIN_VALUE, Long.MAX_VALUE};
        for (int i = 0; i < 100; i++) {
            output.writeInt32(1, i < integers.length ? integers[i] : random.nextInt());
            output.writeInt64(2, i < longs.length ? longs[i] : random.nextLong());
            output.writeEnum(3, i % 3);
            output.writeBool(4, i % 2 == 0);
            output.writeFloat(5, Float.intBitsToFloat(random.nextInt()));
            output.writeDouble(6, Double.longBitsToDouble(random.nextLong()));
            output.writeString(7, i % 2 == 0 ? "" : "string-\u4e2d\u6587-" + i);
            output.writeByteArray(8, new byte[] {(byte) i, 0, -1});
        }
        output.flush();

        final byte[] payload = bytes.toByteArray();
        final var expected = CodedInputStream.newInstance(payload);
        final var actual = new AstatineArrayDecoder(payload);
        while (!expected.isAtEnd()) {
            final int tag = expected.readTag();
            Assert.assertEquals(tag, actual.readTag());
            Assert.assertEquals(tag, actual.getLastTag());
            switch (WireFormat.getTagFieldNumber(tag)) {
                case 1 -> Assert.assertEquals(expected.readInt32(), actual.readInt32());
                case 2 -> Assert.assertEquals(expected.readInt64(), actual.readInt64());
                case 3 -> Assert.assertEquals(expected.readEnum(), actual.readEnum());
                case 4 -> Assert.assertEquals(expected.readBool(), actual.readBool());
                case 5 ->
                        Assert.assertEquals(
                                Float.floatToRawIntBits(expected.readFloat()),
                                Float.floatToRawIntBits(actual.readFloat()));
                case 6 ->
                        Assert.assertEquals(
                                Double.doubleToRawLongBits(expected.readDouble()),
                                Double.doubleToRawLongBits(actual.readDouble()));
                case 7 ->
                        Assert.assertEquals(
                                expected.readString(), actual.readStringData().toString());
                case 8 ->
                        Assert.assertArrayEquals(expected.readByteArray(), actual.readByteArray());
                default -> Assert.fail("Unexpected field");
            }
        }
        Assert.assertTrue(actual.isAtEnd());
        Assert.assertEquals(0, actual.readTag());
        Assert.assertEquals(0, actual.getLastTag());
    }

    @Test
    public void testStringSharesInputArrayAndBytesAreCopied() throws Exception {
        final byte[] input = {99, 3, 'a', 'b', 'c', 2, 10, 20, 99};
        final var decoder = new AstatineArrayDecoder(input, 1, 7);
        final var string = (BinaryStringData) decoder.readStringData();
        Assert.assertEquals("abc", string.toString());
        Assert.assertSame(input, string.getSegments()[0].getArray());
        Assert.assertEquals(2, string.getOffset());
        Assert.assertEquals(3, string.getSizeInBytes());
        final byte[] bytes = decoder.readByteArray();
        Assert.assertArrayEquals(new byte[] {10, 20}, bytes);
        input[6] = 30;
        Assert.assertEquals(10, bytes[0]);
        Assert.assertTrue(decoder.isAtEnd());
    }

    @Test
    public void testNestedAndPackedLimitsMatchCodedInputStream() throws Exception {
        final byte[] input = {4, 3, 'a', 'b', 'c', 3, 1, 2, 3, 42};
        final var expected = CodedInputStream.newInstance(input);
        final var actual = new AstatineArrayDecoder(input);
        final int expectedLimit = expected.pushLimit(expected.readRawVarint32());
        final int actualLimit = actual.pushLimit(actual.readRawVarint32());
        Assert.assertEquals(expected.readString(), actual.readStringData().toString());
        Assert.assertTrue(actual.isAtEnd());
        expected.popLimit(expectedLimit);
        actual.popLimit(actualLimit);
        final int expectedPackedLimit = expected.pushLimit(expected.readRawVarint32());
        final int actualPackedLimit = actual.pushLimit(actual.readRawVarint32());
        while (!expected.isAtEnd()) {
            Assert.assertEquals(expected.readInt32(), actual.readInt32());
        }
        Assert.assertTrue(actual.isAtEnd());
        expected.popLimit(expectedPackedLimit);
        actual.popLimit(actualPackedLimit);
        Assert.assertEquals(expected.readInt32(), actual.readInt32());
        Assert.assertTrue(actual.isAtEnd());
    }

    @Test
    public void testSubDecoderAndRemainingStringShareInput() throws Exception {
        final byte[] input = {3, 'a', 'b', 'c', 42};
        final var decoder = new AstatineArrayDecoder(input);
        final var nested = decoder.readSubDecoder();
        final var string = (BinaryStringData) nested.readRemainingStringData();
        Assert.assertEquals("abc", string.toString());
        Assert.assertSame(input, string.getSegments()[0].getArray());
        Assert.assertTrue(nested.isAtEnd());
        Assert.assertEquals(42, decoder.readInt32());
        Assert.assertTrue(decoder.isAtEnd());
    }

    @Test
    public void testSkipUnknownFieldsMatchesCodedInputStream() throws Exception {
        final var bytes = new ByteArrayOutputStream();
        final var output = CodedOutputStream.newInstance(bytes);
        output.writeInt64(1, -1L);
        output.writeFixed64(2, 42L);
        output.writeString(3, "unknown");
        output.writeTag(4, WireFormat.WIRETYPE_START_GROUP);
        output.writeInt32(1, 7);
        output.writeTag(5, WireFormat.WIRETYPE_START_GROUP);
        output.writeString(1, "nested group");
        output.writeTag(5, WireFormat.WIRETYPE_END_GROUP);
        output.writeTag(4, WireFormat.WIRETYPE_END_GROUP);
        output.writeFixed32(6, 123);
        output.writeInt32(7, 99);
        output.flush();

        final byte[] input = bytes.toByteArray();
        final var expected = CodedInputStream.newInstance(input);
        final var actual = new AstatineArrayDecoder(input);
        while (!expected.isAtEnd()) {
            final int tag = expected.readTag();
            Assert.assertEquals(tag, actual.readTag());
            if (WireFormat.getTagFieldNumber(tag) == 7) {
                Assert.assertEquals(expected.readInt32(), actual.readInt32());
            } else {
                expected.skipField(tag);
                actual.skipField(tag);
            }
        }
        Assert.assertTrue(actual.isAtEnd());
    }

    @Test
    public void testMalformedInputsThrowIOException() {
        Assert.assertThrows(
                IOException.class, () -> new AstatineArrayDecoder(new byte[] {0}).readTag());
        Assert.assertThrows(
                IOException.class,
                () -> new AstatineArrayDecoder(new byte[] {(byte) 0x80}).readInt32());
        final byte[] malformed = new byte[11];
        Arrays.fill(malformed, (byte) 0x80);
        Assert.assertThrows(
                IOException.class, () -> new AstatineArrayDecoder(malformed).readInt32());
        Assert.assertThrows(
                IOException.class, () -> new AstatineArrayDecoder(malformed).readInt64());
        Assert.assertThrows(
                IOException.class,
                () -> new AstatineArrayDecoder(new byte[] {3, 1}).readStringData());
        Assert.assertThrows(
                IOException.class,
                () -> new AstatineArrayDecoder(new byte[] {3, 1}).readByteArray());
        Assert.assertThrows(
                IOException.class,
                () -> new AstatineArrayDecoder(new byte[] {3, 1}).readSubDecoder());
        Assert.assertThrows(
                IOException.class,
                () -> new AstatineArrayDecoder(new byte[] {1, 2, 3}).readFloat());
        Assert.assertThrows(
                IOException.class,
                () -> new AstatineArrayDecoder(new byte[] {1, 2, 3}).readDouble());
        Assert.assertThrows(
                IOException.class, () -> new AstatineArrayDecoder(new byte[] {1}).pushLimit(2));
        Assert.assertThrows(
                IOException.class, () -> new AstatineArrayDecoder(new byte[] {1}).pushLimit(-1));
        Assert.assertThrows(
                IOException.class, () -> new AstatineArrayDecoder(new byte[] {1}).skipField(15));
    }

    @Test
    public void testConstructorRejectsInvalidSlices() {
        final byte[] input = new byte[3];
        Assert.assertThrows(
                IndexOutOfBoundsException.class, () -> new AstatineArrayDecoder(input, -1, 1));
        Assert.assertThrows(
                IndexOutOfBoundsException.class, () -> new AstatineArrayDecoder(input, 0, -1));
        Assert.assertThrows(
                IndexOutOfBoundsException.class, () -> new AstatineArrayDecoder(input, 2, 2));
        Assert.assertThrows(
                IndexOutOfBoundsException.class,
                () -> new AstatineArrayDecoder(input, 1, Integer.MAX_VALUE));
        Assert.assertTrue(new AstatineArrayDecoder(input, input.length, 0).isAtEnd());
    }
}
