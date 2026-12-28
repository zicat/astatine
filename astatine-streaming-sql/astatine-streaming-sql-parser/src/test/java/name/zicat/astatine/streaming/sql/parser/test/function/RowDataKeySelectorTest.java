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

package name.zicat.astatine.streaming.sql.parser.test.function;

import name.zicat.astatine.streaming.sql.parser.function.RowDataKeyByFieldsSelectorFunctionFactory.RowDataKeySelector;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.utils.ProjectedRowData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.InstantiationUtil;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Map;

/** Tests code-generated key projection independently of the streaming runtime. */
public class RowDataKeySelectorTest {

  @Test
  public void testProjectionAndIndependentCopies() throws Exception {
    final LogicalType[] types = {new IntType(), new VarCharType(), new IntType()};
    final int[] mapping = {2, 0, 2};
    final var selector = new RowDataKeySelector(types, mapping);
    final var row = GenericRowData.of(StringData.fromString("first"), 7, 42);
    final var first = selector.getKey(row);
    Assert.assertEquals(expected(types, mapping, row), first);
    Assert.assertTrue(first instanceof BinaryRowData);

    row.setField(0, StringData.fromString("second"));
    row.setField(2, 99);
    Assert.assertEquals(expected(types, mapping, row), selector.getKey(row));
    Assert.assertEquals(42, first.getInt(0));
    Assert.assertEquals("first", first.getString(1).toString());
    Assert.assertEquals(42, first.getInt(2));
  }

  @Test
  public void testBinaryInputProjection() throws Exception {
    final LogicalType[] inputTypes = {new VarCharType(), new IntType(), new IntType()};
    final LogicalType[] types = {new IntType(), new VarCharType()};
    final int[] mapping = {2, 0};
    final var input =
        new RowDataSerializer(inputTypes)
            .toBinaryRow(GenericRowData.of(StringData.fromString("binary"), 7, 42));
    Assert.assertEquals(
        expected(types, mapping, input), new RowDataKeySelector(types, mapping).getKey(input));
  }

  @Test
  public void testNullsAndRowKinds() throws Exception {
    final LogicalType[] types = {new VarCharType(), new IntType()};
    final int[] mapping = {1, 0};
    final var selector = new RowDataKeySelector(types, mapping);
    for (final var kind : RowKind.values()) {
      final var row = GenericRowData.of(7, StringData.fromString("value"));
      row.setRowKind(kind);
      Assert.assertEquals(expected(types, mapping, row), selector.getKey(row));
      final var nullRow = new GenericRowData(kind, 2);
      final var key = selector.getKey(nullRow);
      Assert.assertEquals(expected(types, mapping, nullRow), key);
      Assert.assertTrue(key.isNullAt(0));
      Assert.assertTrue(key.isNullAt(1));
      Assert.assertEquals(kind, key.getRowKind());
    }
  }

  @Test
  public void testNonNullableFieldsAndNoProjection() throws Exception {
    final LogicalType[] types = {
      new IntType(false), new VarCharType(false, VarCharType.MAX_LENGTH)
    };
    final var selector = new RowDataKeySelector(types);
    final var row = GenericRowData.of(42, StringData.fromString("value"));
    final var binary = new RowDataSerializer(types).toBinaryRow(row);
    Assert.assertEquals(binary, selector.getKey(row));
    final var key = selector.getKey(binary);
    Assert.assertEquals(binary, key);
    Assert.assertNotSame(binary, key);
  }

  @Test
  public void testComplexFields() throws Exception {
    final LogicalType[] types = {
      new DecimalType(20, 3),
      new TimestampType(9),
      new ArrayType(new IntType()),
      new MapType(new VarCharType(), new IntType()),
      RowType.of(new IntType(), new VarCharType())
    };
    final int[] mapping = {4, 3, 2, 1, 0};
    final var row =
        GenericRowData.of(
            GenericRowData.of(12, StringData.fromString("nested")),
            new GenericMapData(Map.of(StringData.fromString("key"), 9)),
            new GenericArrayData(new Integer[] {1, null, 3}),
            TimestampData.fromEpochMillis(1234, 567890),
            DecimalData.fromBigDecimal(new BigDecimal("12345678901234567.890"), 20, 3));
    final var selector = new RowDataKeySelector(types, mapping);
    Assert.assertEquals(expected(types, mapping, row), selector.getKey(row));
    Assert.assertEquals(
        expected(types, mapping, new GenericRowData(5)), selector.getKey(new GenericRowData(5)));
  }

  @Test
  public void testWideProjection() throws Exception {
    final LogicalType[] types = new LogicalType[130];
    final int[] mapping = new int[types.length];
    final var row = new GenericRowData(types.length);
    Arrays.fill(types, new IntType());
    for (int i = 0; i < types.length; i++) {
      mapping[i] = types.length - i - 1;
      row.setField(i, i % 3 == 0 ? null : i);
    }
    Assert.assertEquals(
        expected(types, mapping, row), new RowDataKeySelector(types, mapping).getKey(row));
  }

  @Test
  public void testSerializationBeforeAndAfterCompilation() throws Exception {
    final LogicalType[] types = {new VarCharType()};
    final int[] mapping = {1};
    final var row = GenericRowData.of(42, StringData.fromString("value"));
    final var selector = new RowDataKeySelector(types, mapping);
    for (int i = 0; i < 2; i++) {
      final RowDataKeySelector restored =
          InstantiationUtil.deserializeObject(
              InstantiationUtil.serializeObject(selector), getClass().getClassLoader());
      Assert.assertEquals(selector, restored);
      Assert.assertEquals(selector.hashCode(), restored.hashCode());
      Assert.assertEquals(expected(types, mapping, row), restored.getKey(row));
      selector.getKey(row);
    }
  }

  @Test
  public void testDefensiveCopiesAndEquality() throws Exception {
    final LogicalType[] types = {new IntType()};
    final int[] mapping = {1};
    final TypeSerializer<?>[] serializers = {InternalSerializers.create(types[0])};
    final var selector = new RowDataKeySelector(types, mapping, serializers);
    final var equal = new RowDataKeySelector(types, mapping);
    types[0] = new VarCharType();
    mapping[0] = 0;
    serializers[0] = InternalSerializers.create(types[0]);
    Assert.assertEquals(42, selector.getKey(GenericRowData.of(7, 42)).getInt(0));
    Assert.assertEquals(equal, selector);
    Assert.assertEquals(equal.hashCode(), selector.hashCode());
    Assert.assertNotEquals(new RowDataKeySelector(new LogicalType[] {new IntType()}), selector);
    Assert.assertNotEquals(
        new RowDataKeySelector(new LogicalType[] {new IntType()}, new int[] {0}), selector);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testInvalidProjectionLength() {
    new RowDataKeySelector(new LogicalType[] {new IntType()}, new int[] {0, 1});
  }

  private static BinaryRowData expected(LogicalType[] types, int[] mapping, RowData row) {
    return new RowDataSerializer(types)
        .toBinaryRow(ProjectedRowData.from(mapping).replaceRow(row))
        .copy();
  }
}
