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

package name.zicat.astatine.streaming.sql.runtime.process.windows;

import name.zicat.astatine.streaming.sql.parser.function.RowDataKeyByFieldsSelectorFunctionFactory.RowDataKeySelector;
import name.zicat.astatine.streaming.sql.parser.transform.TransformContext;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.*;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

/** Session-to-tumble keys are emitted from keyed context, not window values. */
public class Session2TumbleKeyOutputTest {
  private static final RowType INPUT_TYPE =
      RowType.of(
          new LogicalType[] {
            new VarCharType(), new IntType(), new VarCharType(),
            new TimestampType(3), new VarBinaryType(), new VarBinaryType()
          },
          new String[] {"id", "tenant", "dim", "ts", "v", "time_series"});
  private static final RowType KEY_TYPE =
      RowType.of(
          new LogicalType[] {new IntType(), new VarCharType()}, new String[] {"tenant", "id"});

  @Test
  public void testRepeatedKeysAndAliasesAreExcludedFromState() throws Exception {
    for (String fields : List.of("dim", "id,dim,tenant", "tenant AS ignored,dim,id")) {
      var function = function(fields, true);
      Assert.assertEquals(
          List.of("tenant", "id", "dim", "ts", "v", "time_series"),
          function.returnRowType().getFieldNames());
      try (var harness = harness(function, false)) {
        harness.open();
        harness.processElement(input("a", "first", 1_500, 100, 1_200), 0);
        Assert.assertEquals(4, function.windowState.get(1_100L).getArity());
        Assert.assertEquals(4, function.windowState.get(2_100L).getArity());
        harness.processWatermark(2_100);
        var rows = rows(harness);
        Assert.assertEquals(2, rows.size());
        for (int i = 0; i < rows.size(); i++) {
          var row = rows.get(i);
          assertKey(row, "a");
          Assert.assertEquals("first", row.getString(2).toString());
          Assert.assertEquals(i * 1_000L + 999, row.getTimestamp(3, 3).getMillisecond());
          assertSeries(row.getBinary(4), i + 1);
          assertTimes(row.getBinary(5), i == 0 ? 100 : 1_200);
        }
      }
    }
  }

  @Test
  public void testOmittedAndEmptyFields() throws Exception {
    for (String fields : new String[] {null, "", "id,tenant"}) {
      var function = function(fields, true);
      Assert.assertEquals(
          List.of("tenant", "id", "ts", "v", "time_series"),
          function.returnRowType().getFieldNames());
      try (var harness = harness(function, false)) {
        harness.open();
        harness.processElement(input("a", "unused", 500, 100), 0);
        Assert.assertEquals(3, function.windowState.get(1_100L).getArity());
        harness.processWatermark(1_100);
        var row = rows(harness).get(0);
        assertKey(row, "a");
        assertSeries(row.getBinary(3), 1);
        assertTimes(row.getBinary(4), 100);
      }
    }
  }

  @Test
  public void testOmittedFieldsAndValues() throws Exception {
    var function = function(null, false);
    try (var harness = harness(function, false)) {
      harness.open();
      harness.processElement(input("a", "unused", 500, 100), 0);
      Assert.assertEquals(2, function.windowState.get(1_100L).getArity());
      harness.processWatermark(1_100);
      var row = rows(harness).get(0);
      Assert.assertEquals(4, row.getArity());
      assertKey(row, "a");
      assertTimes(row.getBinary(3), 100);
    }
  }

  @Test
  public void testSnapshotRestoreWithNullableCompositeKey() throws Exception {
    try (var original = harness(function("dim", true), false);
        var restored = harness(function("dim", true), false)) {
      original.open();
      original.processElement(input(null, "first", 500, 100), 0);
      original.processElement(input("b", "second", 500, 200), 0);
      var snapshot = original.snapshot(1, 1);
      restored.initializeState(snapshot);
      restored.open();
      restored.processWatermark(1_100);
      var rows = rows(restored);
      Assert.assertEquals(2, rows.size());
      for (var row : rows) {
        Assert.assertEquals(7, row.getInt(0));
        if (row.isNullAt(1)) {
          Assert.assertEquals("first", row.getString(2).toString());
          assertTimes(row.getBinary(5), 100);
        } else {
          assertKey(row, "b");
          Assert.assertEquals("second", row.getString(2).toString());
          assertTimes(row.getBinary(5), 200);
        }
        assertSeries(row.getBinary(4), 1);
      }
    }
  }

  @Test
  public void testIndependentInputsAcrossKeysAndWindowsWithObjectReuse() throws Exception {
    for (boolean reuse : new boolean[] {false, true}) {
      try (var harness = harness(function("dim AS label", true), reuse)) {
        harness.open();
        harness.processElement(input("a", "first", 1_500, 100, 1_200), 0);
        harness.processElement(input("b", "other", 1_500, 100, 1_200), 0);
        harness.processWatermark(2_100);
        var rows = rows(harness);
        Assert.assertEquals(4, rows.size());
        for (var output : rows) {
          Assert.assertEquals(7, output.getInt(0));
          Assert.assertEquals(
              output.getString(1).toString().equals("a") ? "first" : "other",
              output.getString(2).toString());
        }
      }
    }
  }

  @Test
  public void testLateSeriesKeepsValuesAlignedAndNullEventTimeIsDropped() throws Exception {
    var function = function("dim", true);
    try (var harness = harness(function, false)) {
      harness.open();
      harness.processWatermark(1_100);
      harness.processElement(input("a", "first", 1_500, 100, 1_200), 0);
      harness.processElement(input("b", "old", 500, 100), 0);
      var nullTime = input("c", "null", 500, 100);
      nullTime.setField(3, null);
      harness.processElement(nullTime, 0);
      harness.processWatermark(2_100);
      var rows = rows(harness);
      Assert.assertEquals(1, rows.size());
      assertKey(rows.get(0), "a");
      assertSeries(rows.get(0).getBinary(4), 2);
      assertTimes(rows.get(0).getBinary(5), 1_200);
      Assert.assertEquals(2, function.dropCounter.getCount());
    }
  }

  private SessionTumble2TumbleWindowFunction function(String fields, boolean values) {
    var config = new Configuration();
    if (fields != null) {
      config.setString("fields", fields);
    }
    config.setString("eventtime", "ts");
    config.setString("session.duration", "100 ms");
    config.setString("tumble.interval", "1 s");
    if (values) {
      config.setString("values", "v");
      config.setString("values.origin-type", "INT");
    }
    return new SessionTumble2TumbleWindowFunctionFactory()
        .createFunction(new TransformContext(null, config), INPUT_TYPE, KEY_TYPE);
  }

  private KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness(
      SessionTumble2TumbleWindowFunction function, boolean reuse) throws Exception {
    var selector =
        new RowDataKeySelector(
            KEY_TYPE.getChildren().toArray(new LogicalType[0]), new int[] {1, 0});
    var harness =
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(function), selector, InternalTypeInfo.of(KEY_TYPE));
    if (reuse) {
      harness.getExecutionConfig().enableObjectReuse();
    }
    harness.setup(
        InternalTypeInfo.of(function.returnRowType())
            .createSerializer(harness.getExecutionConfig().getSerializerConfig()));
    return harness;
  }

  private GenericRowData input(String id, String dim, long end, long... times) throws Exception {
    var values = new Int2BytesAggregationFunction();
    var series = new Long2BytesAggregationFunction();
    byte[] valueAcc = null;
    byte[] timeAcc = null;
    for (int i = 0; i < times.length; i++) {
      valueAcc = values.accumulate(valueAcc, i + 1);
      timeAcc = series.accumulate(timeAcc, times[i]);
    }
    return GenericRowData.of(
        id == null ? null : StringData.fromString(id),
        7,
        StringData.fromString(dim),
        TimestampData.fromEpochMillis(end),
        values.output(valueAcc),
        series.output(timeAcc));
  }

  private List<RowData> rows(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness) {
    return harness.getOutput().stream()
        .filter(StreamRecord.class::isInstance)
        .map(record -> (RowData) ((StreamRecord<?>) record).getValue())
        .toList();
  }

  private void assertKey(RowData row, String id) {
    Assert.assertEquals(7, row.getInt(0));
    Assert.assertEquals(id, row.getString(1).toString());
  }

  private void assertSeries(byte[] bytes, int... expected) throws Exception {
    var iterator = new Int2BytesAggregationFunction().outputIterator(bytes);
    for (int value : expected) {
      Assert.assertEquals(value, iterator.next());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  private void assertTimes(byte[] bytes, long... expected) throws Exception {
    var iterator = new Long2BytesAggregationFunction().outputIterator(bytes);
    for (long value : expected) {
      Assert.assertEquals(value, iterator.next());
    }
    Assert.assertFalse(iterator.hasNext());
  }
}
