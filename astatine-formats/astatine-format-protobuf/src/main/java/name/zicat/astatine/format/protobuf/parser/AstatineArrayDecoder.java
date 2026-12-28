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

package name.zicat.astatine.format.protobuf.parser;

import org.apache.flink.table.data.StringData;

import com.google.protobuf.WireFormat;

import java.io.IOException;
import java.util.Arrays;

/**
 * Minimal protobuf array decoder used by the V2 RowData deserializers.
 *
 * <p>Decoded strings share the input array. Callers must not mutate it while the decoded values are
 * still in use.
 */
public final class AstatineArrayDecoder {

    private final byte[] buffer;
    private int pos;
    private final int limit;
    private int currentLimit;
    private int lastTag;

    public AstatineArrayDecoder(byte[] buffer) {
        this(buffer, 0, buffer.length);
    }

    public AstatineArrayDecoder(byte[] buffer, int offset, int length) {
        if (offset < 0 || length < 0 || offset > buffer.length - length) {
            throw new IndexOutOfBoundsException();
        }
        this.buffer = buffer;
        this.pos = offset;
        this.limit = offset + length;
        this.currentLimit = this.limit;
    }

    public boolean isAtEnd() {
        return pos >= currentLimit;
    }

    public int readTag() throws IOException {
        if (isAtEnd()) {
            lastTag = 0;
            return 0;
        }
        lastTag = readRawVarint32();
        if (lastTag == 0) {
            throw new IOException("Invalid protobuf tag");
        }
        return lastTag;
    }

    public int getLastTag() {
        return lastTag;
    }

    public int readInt32() throws IOException {
        return readRawVarint32();
    }

    public long readInt64() throws IOException {
        return readRawVarint64();
    }

    public int readEnum() throws IOException {
        return readRawVarint32();
    }

    public boolean readBool() throws IOException {
        return readRawVarint64() != 0;
    }

    public float readFloat() throws IOException {
        return Float.intBitsToFloat(readRawLittleEndian32());
    }

    public double readDouble() throws IOException {
        return Double.longBitsToDouble(readRawLittleEndian64());
    }

    public byte[] readByteArray() throws IOException {
        final int size = readRawVarint32();
        checkLength(size);
        final byte[] result = Arrays.copyOfRange(buffer, pos, pos + size);
        pos += size;
        return result;
    }

    /**
     * Reads a protobuf string as Flink StringData without copying the UTF-8 bytes when the value is
     * contiguous in the input array.
     */
    public StringData readStringData() throws IOException {
        final int size = readRawVarint32();
        checkLength(size);
        final StringData result = StringData.fromBytes(buffer, pos, size);
        pos += size;
        return result;
    }

    /** Wraps all remaining bytes in this decoder as UTF-8 StringData. */
    public StringData readRemainingStringData() {
        final StringData result = StringData.fromBytes(buffer, pos, currentLimit - pos);
        pos = currentLimit;
        return result;
    }

    public AstatineArrayDecoder readSubDecoder() throws IOException {
        final int size = readRawVarint32();
        checkLength(size);
        final AstatineArrayDecoder result = new AstatineArrayDecoder(buffer, pos, size);
        pos += size;
        return result;
    }

    public void skipField(int tag) throws IOException {
        switch (WireFormat.getTagWireType(tag)) {
            case WireFormat.WIRETYPE_VARINT -> readRawVarint64();
            case WireFormat.WIRETYPE_FIXED64 -> skipBytes(8);
            case WireFormat.WIRETYPE_LENGTH_DELIMITED -> {
                final int size = readRawVarint32();
                checkLength(size);
                pos += size;
            }
            case WireFormat.WIRETYPE_START_GROUP -> {
                while (true) {
                    final int innerTag = readTag();
                    if (innerTag == 0 || !skipFieldInternal(innerTag)) {
                        break;
                    }
                }
            }
            case WireFormat.WIRETYPE_END_GROUP -> {
                return;
            }
            case WireFormat.WIRETYPE_FIXED32 -> skipBytes(4);
            default -> throw new IOException("Invalid protobuf wire type");
        }
    }

    private boolean skipFieldInternal(int tag) throws IOException {
        final int wireType = WireFormat.getTagWireType(tag);
        if (wireType == WireFormat.WIRETYPE_END_GROUP) {
            return false;
        }
        switch (wireType) {
            case WireFormat.WIRETYPE_VARINT -> readRawVarint64();
            case WireFormat.WIRETYPE_FIXED64 -> skipBytes(8);
            case WireFormat.WIRETYPE_LENGTH_DELIMITED -> {
                final int size = readRawVarint32();
                checkLength(size);
                pos += size;
            }
            case WireFormat.WIRETYPE_START_GROUP -> {
                while (true) {
                    final int innerTag = readTag();
                    if (innerTag == 0 || !skipFieldInternal(innerTag)) {
                        break;
                    }
                }
            }
            case WireFormat.WIRETYPE_FIXED32 -> skipBytes(4);
            default -> throw new IOException("Invalid protobuf wire type");
        }
        return true;
    }

    public int pushLimit(int byteLimit) throws IOException {
        if (byteLimit < 0) {
            throw new IOException("Negative protobuf size");
        }
        checkLength(byteLimit);
        final int oldLimit = currentLimit;
        currentLimit = pos + byteLimit;
        return oldLimit;
    }

    public void popLimit(int oldLimit) {
        currentLimit = oldLimit;
    }

    private void checkLength(int length) throws IOException {
        if (length < 0 || length > currentLimit - pos) {
            throw new IOException("Truncated protobuf message");
        }
    }

    private void skipBytes(int length) throws IOException {
        checkLength(length);
        pos += length;
    }

    public int readRawVarint32() throws IOException {
        int result = 0;
        for (int shift = 0; shift < 32; shift += 7) {
            final byte b = readRawByte();
            result |= (b & 0x7f) << shift;
            if (b >= 0) {
                return result;
            }
        }
        for (int i = 0; i < 5; i++) {
            if (readRawByte() >= 0) {
                return result;
            }
        }
        throw new IOException("Malformed protobuf varint");
    }

    private long readRawVarint64() throws IOException {
        long result = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            final byte b = readRawByte();
            result |= (long) (b & 0x7f) << shift;
            if (b >= 0) {
                return result;
            }
        }
        throw new IOException("Malformed protobuf varint");
    }

    private int readRawLittleEndian32() throws IOException {
        return (readRawByte() & 0xff)
                | ((readRawByte() & 0xff) << 8)
                | ((readRawByte() & 0xff) << 16)
                | ((readRawByte() & 0xff) << 24);
    }

    private long readRawLittleEndian64() throws IOException {
        return (readRawLittleEndian32() & 0xffffffffL) | ((long) readRawLittleEndian32() << 32);
    }

    private byte readRawByte() throws IOException {
        if (pos >= currentLimit || pos >= limit) {
            throw new IOException("Truncated protobuf message");
        }
        return buffer[pos++];
    }
}
