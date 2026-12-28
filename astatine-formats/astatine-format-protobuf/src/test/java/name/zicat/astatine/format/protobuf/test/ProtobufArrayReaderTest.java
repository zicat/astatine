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

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.Descriptors;
import name.zicat.astatine.format.protobuf.parser.AstatineArrayDecoder;
import name.zicat.astatine.format.protobuf.parser.PBFactory;
import name.zicat.astatine.format.protobuf.parser.PBValueReader;
import name.zicat.astatine.formats.protobuf.Test.NameScoreTs;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Exercises the complete reader/setter chain with array-backed strings. */
public class ProtobufArrayReaderTest {

    private static final RowType NESTED_TYPE =
            RowType.of(
                    new LogicalType[] {new VarCharType(), new IntType(), new BigIntType()},
                    new String[] {"name", "score", "ts"});

    private static final RowType ROW_TYPE =
            new RowType(
                    List.of(
                            new RowType.RowField("nested", NESTED_TYPE),
                            new RowType.RowField("names", new ArrayType(new VarCharType())),
                            new RowType.RowField("numbers", new ArrayType(new IntType())),
                            new RowType.RowField(
                                    "labels", new MapType(new VarCharType(), new VarCharType())),
                            new RowType.RowField("raw", new VarCharType()),
                            new RowType.RowField("enabled", new BooleanType()),
                            new RowType.RowField("ratio", new FloatType()),
                            new RowType.RowField("value", new DoubleType()),
                            new RowType.RowField("kind", new VarCharType())));

    @Test
    public void testNestedRepeatedMapAndScalarReaders() throws Exception {
        final byte[] payload =
                encode(
                        output -> {
                            output.writeByteArray(
                                    1,
                                    NameScoreTs.newBuilder()
                                            .setName("nested")
                                            .setScore(-7)
                                            .setTs(123)
                                            .build()
                                            .toByteArray());
                            output.writeString(2, "one");
                            output.writeInt32(3, 1);
                            output.writeByteArray(3, new byte[] {2, 3});
                            output.writeString(2, "two");
                            output.writeInt32(3, -1);
                            output.writeByteArray(4, mapEntry("key", "old"));
                            output.writeByteArray(4, mapEntry("key", "new"));
                            output.writeByteArray(4, new byte[0]);
                            output.writeByteArray(5, "bytes".getBytes(StandardCharsets.UTF_8));
                            output.writeBool(6, true);
                            output.writeFloat(7, 0.25f);
                            output.writeDouble(8, -0.5d);
                            output.writeEnum(9, 1);
                            output.writeString(100, "unknown");
                        });
        final var reader = reader(ROW_TYPE);
        final var row = (RowData) reader.read(new AstatineArrayDecoder(payload));

        final var nested = row.getRow(0, 3);
        assertSharedString(payload, "nested", nested.getString(0));
        Assert.assertEquals(-7, nested.getInt(1));
        Assert.assertEquals(123L, nested.getLong(2));
        final var names = row.getArray(1);
        Assert.assertEquals(2, names.size());
        assertSharedString(payload, "one", names.getString(0));
        assertSharedString(payload, "two", names.getString(1));
        final var numbers = row.getArray(2);
        Assert.assertArrayEquals(new int[] {1, 2, 3, -1}, numbers.toIntArray());
        final var map = row.getMap(3);
        final Map<String, String> labels = new HashMap<>();
        for (int i = 0; i < map.size(); i++) {
            labels.put(
                    map.keyArray().getString(i).toString(),
                    map.valueArray().getString(i).toString());
        }
        Assert.assertEquals(Map.of("key", "new", "", ""), labels);
        assertSharedString(payload, "bytes", row.getString(4));
        Assert.assertTrue(row.getBoolean(5));
        Assert.assertEquals(0.25f, row.getFloat(6), 0f);
        Assert.assertEquals(-0.5d, row.getDouble(7), 0d);
        Assert.assertEquals("SECOND", row.getString(8).toString());

        final var defaults = (RowData) reader.read(new AstatineArrayDecoder(new byte[0]));
        Assert.assertEquals("nested", nested.getString(0).toString());
        Assert.assertEquals("", defaults.getRow(0, 3).getString(0).toString());
        Assert.assertEquals(0, defaults.getArray(1).size());
        Assert.assertEquals(0, defaults.getArray(2).size());
        Assert.assertEquals(0, defaults.getMap(3).size());
        Assert.assertEquals("", defaults.getString(4).toString());
        Assert.assertFalse(defaults.getBoolean(5));
    }

    @Test
    public void testProjectionSkipsUnselectedFields() throws Exception {
        final var type = new RowType(List.of(new RowType.RowField("enabled", new BooleanType())));
        final byte[] payload =
                encode(
                        output -> {
                            output.writeByteArray(
                                    1,
                                    NameScoreTs.newBuilder().setName("skip").build().toByteArray());
                            output.writeString(2, "skip");
                            output.writeByteArray(3, new byte[] {1, 2, 3});
                            output.writeByteArray(4, mapEntry("skip", "skip"));
                            output.writeBool(6, true);
                        });
        final var row = (RowData) reader(type).read(new AstatineArrayDecoder(payload));
        Assert.assertEquals(1, row.getArity());
        Assert.assertTrue(row.getBoolean(0));
    }

    @Test
    public void testNestedLengthCannotConsumeFollowingField() throws Exception {
        final byte[] payload =
                encode(
                        output -> {
                            output.writeByteArray(1, new byte[] {10, 5, 'a'});
                            output.writeBool(6, true);
                        });
        Assert.assertThrows(
                IOException.class, () -> reader(ROW_TYPE).read(new AstatineArrayDecoder(payload)));
    }

    private static PBValueReader reader(RowType type) throws Exception {
        final var entry =
                DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("LabelsEntry")
                        .setOptions(DescriptorProtos.MessageOptions.newBuilder().setMapEntry(true))
                        .addField(field("key", 1, Type.TYPE_STRING))
                        .addField(field("value", 2, Type.TYPE_STRING));
        final var message =
                DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Payload")
                        .addNestedType(entry)
                        .addEnumType(
                                DescriptorProtos.EnumDescriptorProto.newBuilder()
                                        .setName("Kind")
                                        .addValue(
                                                DescriptorProtos.EnumValueDescriptorProto
                                                        .newBuilder()
                                                        .setName("FIRST")
                                                        .setNumber(0))
                                        .addValue(
                                                DescriptorProtos.EnumValueDescriptorProto
                                                        .newBuilder()
                                                        .setName("SECOND")
                                                        .setNumber(1)))
                        .addField(
                                field("nested", 1, Type.TYPE_MESSAGE)
                                        .setTypeName(
                                                "." + NameScoreTs.getDescriptor().getFullName()))
                        .addField(
                                field("names", 2, Type.TYPE_STRING).setLabel(Label.LABEL_REPEATED))
                        .addField(
                                field("numbers", 3, Type.TYPE_INT32)
                                        .setLabel(Label.LABEL_REPEATED)
                                        .setOptions(
                                                DescriptorProtos.FieldOptions.newBuilder()
                                                        .setPacked(true)))
                        .addField(
                                field("labels", 4, Type.TYPE_MESSAGE)
                                        .setLabel(Label.LABEL_REPEATED)
                                        .setTypeName(".arraytest.Payload.LabelsEntry"))
                        .addField(field("raw", 5, Type.TYPE_BYTES))
                        .addField(field("enabled", 6, Type.TYPE_BOOL))
                        .addField(field("ratio", 7, Type.TYPE_FLOAT))
                        .addField(field("value", 8, Type.TYPE_DOUBLE))
                        .addField(
                                field("kind", 9, Type.TYPE_ENUM)
                                        .setTypeName(".arraytest.Payload.Kind"));
        final var dependency = NameScoreTs.getDescriptor().getFile();
        final var file =
                Descriptors.FileDescriptor.buildFrom(
                        DescriptorProtos.FileDescriptorProto.newBuilder()
                                .setName("array-reader-test.proto")
                                .setPackage("arraytest")
                                .setSyntax("proto3")
                                .addDependency(dependency.getName())
                                .addMessageType(message)
                                .build(),
                        new Descriptors.FileDescriptor[] {dependency});
        return new PBFactory().createValueReader(file.findMessageTypeByName("Payload"), type);
    }

    private static DescriptorProtos.FieldDescriptorProto.Builder field(
            String name, int number, Type type) {
        return DescriptorProtos.FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setType(type)
                .setLabel(Label.LABEL_OPTIONAL);
    }

    private static byte[] mapEntry(String key, String value) throws IOException {
        return encode(
                output -> {
                    output.writeString(1, key);
                    output.writeString(2, value);
                });
    }

    private static byte[] encode(Writer writer) throws IOException {
        final var bytes = new ByteArrayOutputStream();
        final var output = CodedOutputStream.newInstance(bytes);
        writer.write(output);
        output.flush();
        return bytes.toByteArray();
    }

    private static void assertSharedString(byte[] input, String expected, StringData actual) {
        Assert.assertEquals(expected, actual.toString());
        Assert.assertSame(input, ((BinaryStringData) actual).getSegments()[0].getArray());
    }

    @FunctionalInterface
    private interface Writer {
        void write(CodedOutputStream output) throws IOException;
    }
}
