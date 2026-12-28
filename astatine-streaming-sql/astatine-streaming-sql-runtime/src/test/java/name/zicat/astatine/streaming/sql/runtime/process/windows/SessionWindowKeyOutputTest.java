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

/** Key fields are reconstructed at emission, not stored in session rows. */
public class SessionWindowKeyOutputTest {
  private static final RowType INPUT_TYPE =
      RowType.of(
          new LogicalType[] {
            new IntType(),
            new IntType(),
            new IntType(),
            new IntType(),
            new VarCharType(),
            new IntType(),
            new TimestampType(3),
            new BigIntType()
          },
          new String[] {"vid", "cid", "uid", "vos_id", "source_ip", "delay", "wk", "custom_ts"});
  private static final RowType KEY_TYPE =
      RowType.of(
          new LogicalType[] {new IntType(), new IntType(), new IntType(), new IntType()},
          new String[] {"vid", "cid", "uid", "vos_id"});

  @Test
  public void testOmittedAndRepeatedKeysHaveIdenticalOutputAndCompactState() throws Exception {
    for (String fields :
        List.of(
            "source_ip",
            "vid,cid,uid,vos_id,source_ip",
            "source_ip,vos_id,uid,cid,vid",
            "vos_id AS ignored,source_ip")) {
      var function = function(fields, false);
      Assert.assertEquals(List.of("source_ip"), List.of(function.fieldTypes[0].getName()));
      Assert.assertEquals(6, function.valueStateType.getFieldCount());
      Assert.assertEquals(
          List.of("source_ip", "vos_id_series", "delay", "wk"),
          function.inputStateFields().stream().map(RowType.RowField::getName).toList());
      Assert.assertEquals(
          List.of(
              "vid",
              "cid",
              "uid",
              "vos_id",
              "source_ip",
              "vos_id_series",
              "delay",
              "wk",
              "time_series",
              "_window_start_timestamp"),
          function.returnRowType().getFieldNames());
      try (var harness = harness(function)) {
        harness.open();
        harness.processElement(input(4, 10, 100), 0);
        Assert.assertEquals(4, function.inputState.get(100L).get(0).getArity());
        harness.processWatermark(100);
        Assert.assertEquals(6, function.valueState.value().getArity());
        harness.processElement(input(4, 20, 150), 0);
        harness.processElement(input(8, 30, 100), 0);
        harness.processWatermark(1_100);
        var rows = rows(harness);
        Assert.assertEquals(2, rows.size());
        for (var row : rows) {
          assertKeys(row);
          int vosId = row.getInt(3);
          assertSeries(row.getBinary(5), vosId == 4 ? new int[] {4, 4} : new int[] {8});
          assertSeries(row.getBinary(6), vosId == 4 ? new int[] {10, 20} : new int[] {30});
        }
      }
    }
  }

  @Test
  public void testVoqaSessionKeepsVosIdSeriesAfterRemovingKeysFromFields() throws Exception {
    var function = function("source_ip", false);
    Assert.assertEquals(
        List.of(
            "vid",
            "cid",
            "uid",
            "vos_id",
            "source_ip",
            "vos_id_series",
            "delay",
            "wk",
            "time_series",
            "_window_start_timestamp"),
        function.returnRowType().getFieldNames());
    Assert.assertEquals(
        List.of("source_ip", "vos_id_series", "delay", "wk"),
        function.inputStateFields().stream().map(RowType.RowField::getName).toList());

    try (var harness = harness(function)) {
      harness.open();
      harness.processElement(input(4, 10, 100), 0);
      harness.processElement(input(4, 20, 150), 0);
      harness.processWatermark(1_100);

      var row = rows(harness).get(0);
      assertKeys(row);
      assertSeries(row.getBinary(5), 4, 4);
      assertSeries(row.getBinary(6), 10, 20);
    }
  }

  @Test
  public void testLateOutputAndNonKeyAliasesFollowKeyFields() throws Exception {
    var function = function("source_ip AS ip,vid,cid,uid,vos_id", false);
    Assert.assertEquals(
        List.of("vid", "cid", "uid", "vos_id", "ip"),
        function.returnRowType().getFieldNames().subList(0, 5));
    try (var harness = harness(function)) {
      harness.open();
      harness.processWatermark(500);
      harness.processElement(input(4, 10, 100), 0);
      var row = rows(harness).get(0);
      Assert.assertEquals(1, row.getInt(0));
      assertKeys(row);
      Assert.assertEquals("ip", row.getString(4).toString());
      assertSeries(row.getBinary(5), 4);
    }
  }

  @Test
  public void testCustomTimeSeriesAndBufferedSnapshotRestore() throws Exception {
    var function = function("source_ip", true);
    try (var original = harness(function);
        var restored = harness(function("source_ip", true))) {
      original.open();
      original.processElement(input(4, 10, 100), 0);
      var snapshot = original.snapshot(1, 1);
      restored.initializeState(snapshot);
      restored.open();
      restored.processWatermark(100);
      restored.processElement(input(4, 20, 150), 0);
      restored.processWatermark(1_100);
      var row = rows(restored).get(0);
      assertKeys(row);
      var iterator = new Long2BytesAggregationFunction().outputIterator(row.getBinary(8));
      Assert.assertEquals(9_100L, iterator.next());
      Assert.assertEquals(9_150L, iterator.next());
      Assert.assertFalse(iterator.hasNext());
    }
  }

  @Test
  public void testFieldsCanBeOmitted() throws Exception {
    var function = function(null, false);
    Assert.assertEquals(0, function.fieldTypes.length);
    try (var harness = harness(function)) {
      harness.open();
      harness.processElement(input(4, 10, 100), 0);
      harness.processWatermark(1_100);
      var row = rows(harness).get(0);
      assertKeys(row);
      assertSeries(row.getBinary(4), 4);
    }
  }

  @Test
  public void testNullableKeyAndActiveSessionSnapshotRestore() throws Exception {
    try (var original = harness(function("source_ip", false));
        var restored = harness(function("source_ip", false))) {
      original.open();
      var input = (GenericRowData) input(4, 10, 100);
      input.setField(0, null);
      original.processElement(input, 0);
      original.processWatermark(100);
      var snapshot = original.snapshot(1, 1);
      restored.initializeState(snapshot);
      restored.open();
      restored.processWatermark(1_100);
      var row = rows(restored).get(0);
      Assert.assertTrue(row.isNullAt(0));
      Assert.assertEquals(2, row.getInt(1));
      Assert.assertEquals(3, row.getInt(2));
      Assert.assertEquals(4, row.getInt(3));
      assertSeries(row.getBinary(5), 4);
      assertSeries(row.getBinary(6), 10);
    }
  }

  @Test
  public void testReusableOutputAcrossWindowsKeysAndLateRecords() throws Exception {
    for (boolean objectReuse : new boolean[] {false, true}) {
      try (var harness = harness(function("source_ip", false))) {
        if (objectReuse) {
          harness.getExecutionConfig().enableObjectReuse();
        }
        harness.open();
        harness.processElement(input(4, 10, 100), 0);
        harness.processElement(input(4, 20, 1_500), 0);
        harness.processElement(input(8, 30, 100), 0);
        harness.processWatermark(5_000);
        harness.processElement(input(9, 40, 50), 0);

        var output = rows(harness);
        Assert.assertEquals(4, output.size());
        int key4Windows = 0;
        for (var row : output) {
          assertKeys(row);
          int vosId = row.getInt(3);
          assertSeries(row.getBinary(5), vosId);
          if (vosId == 4) {
            long windowEnd = row.getTimestamp(7, 3).getMillisecond();
            Assert.assertTrue(windowEnd == 1_100 || windowEnd == 2_100);
            assertSeries(row.getBinary(6), windowEnd == 1_100 ? 10 : 20);
            key4Windows++;
          } else {
            Assert.assertTrue(vosId == 8 || vosId == 9);
            assertSeries(row.getBinary(6), vosId == 8 ? 30 : 40);
          }
        }
        Assert.assertEquals(2, key4Windows);
      }
    }
  }

  @Test
  public void testOnlyKeysAndTimeSeriesWhenFieldsAndValuesAreOmitted() throws Exception {
    var config = new Configuration();
    config.setString("eventtime", "wk");
    config.setString("session.duration", "1 s");
    var function =
        new SessionTumbleWindowFunctionFactory()
            .createFunction(new TransformContext(null, config), INPUT_TYPE, KEY_TYPE);
    Assert.assertEquals(0, function.fieldTypes.length);
    Assert.assertEquals(0, function.valueFields.length);
    Assert.assertEquals(3, function.valueStateType.getFieldCount());
    Assert.assertEquals(
        List.of("vid", "cid", "uid", "vos_id", "wk", "time_series", "_window_start_timestamp"),
        function.returnRowType().getFieldNames());
    try (var harness = harness(function)) {
      harness.open();
      harness.processElement(input(4, 10, 100), 0);
      harness.processWatermark(1_100);
      var row = rows(harness).get(0);
      assertKeys(row);
      Assert.assertEquals(4, row.getInt(3));
      var values = new Long2BytesAggregationFunction().outputIterator(row.getBinary(5));
      Assert.assertEquals(100L, values.next());
      Assert.assertFalse(values.hasNext());
    }
  }

  @Test
  public void testDisorderOutputDoesNotReplaceActiveSessionKeys() throws Exception {
    var function = function("source_ip", false);
    try (var harness = harness(function)) {
      harness.open();
      harness.processElement(input(4, 10, 100), 0);
      harness.processWatermark(100);
      harness.processElement(input(4, 20, 50), 0);
      harness.processWatermark(1_100);
      var output = rows(harness);
      Assert.assertEquals(2, output.size());
      for (var row : output) {
        assertKeys(row);
        Assert.assertEquals(4, row.getInt(3));
      }
      assertSeries(output.get(0).getBinary(6), 20);
      assertSeries(output.get(1).getBinary(6), 10);
    }
  }

  private SessionTumbleWindowFunction function(String fields, boolean custom) {
    var config = new Configuration();
    if (fields != null) {
      config.setString("fields", fields);
    }
    config.setString("eventtime", "wk");
    config.setString("values", "vos_id AS vos_id_series,delay");
    config.setString("session.duration", "1 s");
    config.setString("disorder.max-tolerance.duration", "30 min");
    if (custom) {
      config.setString("time-series.field", "custom_ts");
    }
    return new SessionTumbleWindowFunctionFactory()
        .createFunction(new TransformContext(null, config), INPUT_TYPE, KEY_TYPE);
  }

  private KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness(
      SessionTumbleWindowFunction function) throws Exception {
    var selector =
        new RowDataKeySelector(
            KEY_TYPE.getChildren().toArray(new LogicalType[0]), new int[] {0, 1, 2, 3});
    var harness =
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(function), selector, InternalTypeInfo.of(KEY_TYPE));
    harness.setup(
        InternalTypeInfo.of(function.returnRowType())
            .createSerializer(harness.getExecutionConfig().getSerializerConfig()));
    return harness;
  }

  private RowData input(int vosId, int delay, long time) {
    return GenericRowData.of(
        1,
        2,
        3,
        vosId,
        StringData.fromString("ip"),
        delay,
        TimestampData.fromEpochMillis(time),
        time + 9_000);
  }

  private List<RowData> rows(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness) {
    return harness.getOutput().stream()
        .filter(StreamRecord.class::isInstance)
        .map(record -> (RowData) ((StreamRecord<?>) record).getValue())
        .toList();
  }

  private void assertKeys(RowData row) {
    Assert.assertEquals(1, row.getInt(0));
    Assert.assertEquals(2, row.getInt(1));
    Assert.assertEquals(3, row.getInt(2));
  }

  private void assertSeries(byte[] bytes, int... expected) throws Exception {
    var iterator = new Int2BytesAggregationFunction().outputIterator(bytes);
    for (int value : expected) {
      Assert.assertEquals(value, iterator.next());
    }
    Assert.assertFalse(iterator.hasNext());
  }
}
