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

package name.zicat.astatine.streaming.sql.runtime.process;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.ServiceLoader;
import name.zicat.astatine.streaming.sql.parser.function.FunctionFactory;
import name.zicat.astatine.streaming.sql.parser.function.RowDataKeyByFieldsSelectorFunctionFactory.RowDataKeySelector;
import name.zicat.astatine.streaming.sql.parser.transform.TransformContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.UpdatableRowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataTypeQueryable;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.junit.Assert;
import org.junit.Test;

/** Event-time concurrency, factory validation, cleanup and restore tests. */
public class PcuCuProcessFunctionTest {

  private static final RowType INPUT =
      new RowType(
          List.of(
              new RowType.RowField("vid", new BigIntType()),
              new RowType.RowField("session_id", new VarCharType()),
              new RowType.RowField("status", new IntType()),
              new RowType.RowField("ts", new TimestampType(3)),
              new RowType.RowField("device", new VarCharType())));

  private static final RowType KEY = new RowType(List.of(INPUT.getFields().get(0)));

  @Test
  public void testDistinctHeartbeatAndExplicitExit() throws Exception {
    try (var h = harness(config(), false)) {
      h.open();
      h.processElement(row(1, "a", 0, 100), 0);
      h.processElement(row(1, "a", 2, 200), 0);
      h.processElement(row(1, "b", 7, 300), 0);
      h.processElement(row(1, "a", 1, 400), 0);
      h.processElement(row(1, "unknown", 1, 500), 0);
      h.processWatermark(1001);
      assertRows(h, "1/999/2/1");
      h.processElement(row(1, "b", 1, 1200), 0);
      h.processWatermark(2002);
      assertRows(h, "1/999/2/1", "1/1999/1/0");
      assertClean(h);
      h.processWatermark(10000);
      Assert.assertEquals(2, h.extractOutputValues().size());
    }
  }

  @Test
  public void testTenSecondWindowsForFourOverlappingSessions() throws Exception {
    final var config = config();
    config.setString("interval", "10 s");
    config.setString("ttl.sub-key", "1 min");
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        for (boolean enterFirst : new boolean[] {false, true}) {
          try (var h = harness(config, rocks)) {
            if (reuse) {
              h.getExecutionConfig().enableObjectReuse();
            }
            h.open();
            h.processElement(row(1, "1", 0, 0), 0);
            h.processElement(row(1, "2", 0, 4000), 0);
            h.processElement(row(1, "3", 0, 8000), 0);
            h.processElement(row(1, "2", 1, 9000), 0);
            if (enterFirst) {
              h.processElement(row(1, "4", 0, 18000), 0);
              h.processElement(row(1, "1", 1, 18000), 0);
            } else {
              h.processElement(row(1, "1", 1, 18000), 0);
              h.processElement(row(1, "4", 0, 18000), 0);
            }
            h.processElement(row(1, "3", 1, 25000), 0);
            h.processElement(row(1, "4", 1, 36000), 0);
            h.processWatermark(10001);
            assertRows(h, "1/9999/3/2");
            h.processWatermark(20001);
            assertRows(h, "1/9999/3/2", "1/19999/2/2");
            h.processWatermark(30001);
            assertRows(h, "1/9999/3/2", "1/19999/2/2", "1/29999/2/1");
            h.processWatermark(36001);
            Assert.assertEquals(3, h.extractOutputValues().size());
            Assert.assertTrue(h.numEventTimeTimers() > 0);
            h.processWatermark(40002);
            assertRows(h, "1/9999/3/2", "1/19999/2/2", "1/29999/2/1", "1/39999/1/0");
            for (var result : h.extractOutputValues()) {
              Assert.assertEquals(3L, result.getLong(3));
            }
            assertClean(h);
            h.processWatermark(120001);
            Assert.assertEquals(4, h.extractOutputValues().size());
            assertClean(h);
          }
        }
      }
    }
  }

  @Test
  public void testOutOfOrderEventsAreReplayedByEventTime() throws Exception {
    try (var h = harness(config(), false)) {
      h.open();
      h.processElement(row(1, "b", 0, 500), 0);
      h.processElement(row(1, "a", 1, 400), 0);
      h.processElement(row(1, "a", 0, 100), 0);
      h.processWatermark(1001);
      assertRows(h, "1/999/1/1");
    }
  }

  @Test
  public void testPassiveExitStrictWatermarkAndNoProcessingTimeTtl() throws Exception {
    final var config = config();
    config.setString("ttl.sub-key", "500 ms");
    try (var h = harness(config, false)) {
      h.open();
      h.processElement(row(1, "a", 0, 500), 0);
      h.processWatermark(1000);
      Assert.assertTrue(h.extractOutputValues().isEmpty());
      Assert.assertTrue(h.numKeyedStateEntries() > 0);
      h.setProcessingTime(1000000);
      Assert.assertTrue(h.numKeyedStateEntries() > 0);
      h.processWatermark(1001);
      assertRows(h, "1/999/1/0");
      h.processWatermark(1002);
      assertClean(h);
    }
  }

  @Test
  public void testHeartbeatRefreshAndWatermarkJump() throws Exception {
    try (var h = harness(config(), false)) {
      h.open();
      h.processElement(row(1, "a", 0, 100), 0);
      h.processElement(row(1, "a", 2, 1900), 0);
      h.processWatermark(10000);
      assertRows(h, "1/999/1/1", "1/1999/1/1", "1/2999/1/1", "1/3999/1/0");
      assertClean(h);
    }
  }

  @Test
  public void testExpiresAndReentersWithinWindow() throws Exception {
    final var config = config();
    config.setString("ttl.sub-key", "200 ms");
    try (var h = harness(config, false)) {
      h.open();
      h.processElement(row(1, "a", 0, 100), 0);
      h.processElement(row(1, "b", 0, 400), 0);
      h.processElement(row(1, "a", 2, 500), 0);
      h.processWatermark(1002);
      assertRows(h, "1/999/2/0");
      assertClean(h);
    }
  }

  @Test
  public void testBoundaryEventsBelongToNextWindowAndPeakCarriesOver() throws Exception {
    try (var h = harness(config(), false)) {
      h.open();
      h.processElement(row(1, "a", 0, 100), 0);
      h.processElement(row(1, "b", 0, 1000), 0);
      h.processElement(row(1, "a", 1, 1100), 0);
      h.processElement(row(1, "b", 1, 1200), 0);
      h.processWatermark(10000);
      assertRows(h, "1/999/1/1", "1/1999/2/0");
      assertClean(h);
    }
  }

  @Test(timeout = 30000)
  public void testCleanupPreservesFutureBufferedEvents() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (var alignment : List.of("1 ms", "1 s", "5 s")) {
        final var config = config();
        config.setString("timer.interval", alignment);
        config.setString("ttl.key", "2 s");
        final OperatorSubtaskState snapshot;
        try (var h = harness(config, rocks)) {
          h.open();
          h.processElement(row(1, "a", 0, 100), 0);
          h.processElement(row(1, "c", 0, 100), 0);
          h.processElement(row(1, "a", 1, 200), 0);
          h.processElement(row(1, "c", 1, 300), 0);
          h.processElement(row(1, "b", 2, 5100), 0);
          h.processWatermark(5000);
          assertRows(h, "1/999/2/0");
          Assert.assertEquals(2L, h.extractOutputValues().get(0).getLong(3));
          final var backend = h.getOperator().getKeyedStateBackend();
          for (var name : List.of("pcu-active", "pcu-expirations", "pcu-aggregate")) {
            try (var keys = backend.getKeys(name, VoidNamespace.INSTANCE)) {
              Assert.assertEquals(name, 0, keys.count());
            }
          }
          try (var keys = backend.getKeys("pcu-pending", VoidNamespace.INSTANCE)) {
            Assert.assertEquals(1, keys.count());
          }
          Assert.assertEquals(1, h.numEventTimeTimers());
          snapshot = h.snapshot(1, 1);
        }
        try (var h = harness(config, rocks)) {
          h.initializeState(snapshot);
          h.open();
          h.processWatermark(20000);
          assertRows(h, "1/5999/1/1", "1/6999/1/1", "1/7999/1/0");
          for (var result : h.extractOutputValues()) {
            Assert.assertEquals(1L, result.getLong(3));
          }
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testDefaultAndExplicitZeroKeyTtlEndLifecycleImmediately() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean explicit : new boolean[] {false, true}) {
        for (var alignment : List.of("1 ms", "1 s", "5 s")) {
          final var config = config();
          config.setString("timer.interval", alignment);
          if (explicit) {
            config.setString("ttl.key", "0 ms");
          }
          final OperatorSubtaskState snapshot;
          try (var h = harness(config, rocks)) {
            h.open();
            h.processElement(row(1, "a", 0, 100), 0);
            h.processElement(row(1, "b", 0, 100), 0);
            h.processElement(row(1, "a", 1, 200), 0);
            h.processElement(row(1, "b", 1, 200), 0);
            h.processElement(row(1, "c", 2, 1000), 0);
            h.processElement(row(1, "c", 1, 1100), 0);
            h.processElement(row(1, "future", 2, 5100), 0);
            h.processWatermark(5000);
            assertRows(h, "1/999/2/0", "1/1999/1/0");
            Assert.assertEquals(2L, h.extractOutputValues().get(0).getLong(3));
            Assert.assertEquals(1L, h.extractOutputValues().get(1).getLong(3));
            for (var name : List.of("pcu-active", "pcu-expirations", "pcu-aggregate")) {
              try (var keys =
                  h.getOperator().getKeyedStateBackend().getKeys(name, VoidNamespace.INSTANCE)) {
                Assert.assertEquals(name, 0, keys.count());
              }
            }
            Assert.assertEquals(1, h.numEventTimeTimers());
            snapshot = h.snapshot(1, 1);
          }
          try (var h = harness(config, rocks)) {
            h.initializeState(snapshot);
            h.open();
            h.processWatermark(10000);
            assertRows(h, "1/5999/1/1", "1/6999/1/1", "1/7999/1/0");
            for (var result : h.extractOutputValues()) {
              Assert.assertEquals(1L, result.getLong(3));
            }
            assertClean(h);
          }
        }
      }
    }
  }

  @Test
  public void testRepeatedLifecyclesLeaveNoStateOrTimers() throws Exception {
    final var config = config();
    config.setString("ttl.sub-key", "100 ms");
    config.setString("ttl.key", "250 ms");
    for (boolean rocks : new boolean[] {false, true}) {
      try (var h = harness(config, rocks)) {
        h.open();
        for (int cycle = 0; cycle < 30; cycle++) {
          final long start = cycle * 3000L;
          // Reuse one key and also exercise keys that never return.
          h.processElement(row(1, "a", 2, start + 100), 0);
          h.processElement(row(cycle + 2, "b", 2, start + 100), 0);
          h.processWatermark(start + 1251);
          Assert.assertEquals(2, h.extractOutputValues().size());
          for (var result : h.extractOutputValues()) {
            Assert.assertEquals(1L, result.getLong(3));
            Assert.assertEquals(0L, result.getLong(4));
          }
          assertClean(h);
          h.getOutput().clear();
        }
      }
    }
  }

  @Test
  public void testIdleGraceSurvivesRestoreAndHeartbeatPreservesLifetimePeak() throws Exception {
    final var config = config();
    config.setString("ttl.key", "2 s");
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 100), 0);
        h.processElement(row(1, "a", 1, 200), 0);
        h.processElement(row(1, "b", 1, 200), 0);
        h.processWatermark(1001);
        assertRows(h, "1/999/2/0");
        Assert.assertEquals(1, h.numEventTimeTimers());
        h.setProcessingTime(1000000);
        Assert.assertEquals(1, h.numEventTimeTimers());
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config, rocks)) {
        h.initializeState(snapshot);
        h.open();
        // A heartbeat alone resumes the lifecycle even if the join was lost.
        h.processElement(row(1, "c", 2, 1500), 0);
        h.processElement(row(1, "c", 1, 1600), 0);
        h.processWatermark(2001);
        assertRows(h, "1/1999/1/0");
        Assert.assertEquals(2L, h.extractOutputValues().get(0).getLong(3));
        // The cancelled 3001 cleanup timer must not be retained.
        Assert.assertEquals(1, h.numEventTimeTimers());
        h.processElement(row(1, "unknown", 1, 3500), 0);
        h.processWatermark(4000);
        Assert.assertEquals(1, h.numEventTimeTimers());
        Assert.assertEquals(1, h.extractOutputValues().size());
        h.processWatermark(4001);
        assertClean(h);
        h.getOutput().clear();
        h.processElement(row(1, "next", 2, 4100), 0);
        h.processWatermark(10000);
        assertRows(h, "1/4999/1/1", "1/5999/1/1", "1/6999/1/0");
        for (var result : h.extractOutputValues()) {
          Assert.assertEquals(1L, result.getLong(3));
        }
        assertClean(h);
      }
    }
  }

  @Test
  public void testIdleCleanupAfterRestoreWithoutNewActivity() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (var alignment : List.of("1 ms", "1 s", "5 s")) {
        final var config = config();
        config.setString("ttl.sub-key", "100 ms");
        config.setString("ttl.key", "12 s");
        config.setString("timer.interval", alignment);
        final OperatorSubtaskState snapshot;
        try (var h = harness(config, rocks)) {
          h.open();
          h.processElement(row(1, "a", 2, 100), 0);
          h.processWatermark(5000);
          assertRows(h, "1/999/1/0");
          Assert.assertEquals(1, h.numEventTimeTimers());
          snapshot = h.snapshot(1, 1);
        }
        try (var h = harness(config, rocks)) {
          h.initializeState(snapshot);
          h.open();
          h.setProcessingTime(1000000);
          h.processWatermark(13000);
          Assert.assertEquals(1, h.numEventTimeTimers());
          Assert.assertTrue(h.extractOutputValues().isEmpty());
          h.processWatermark(20000);
          Assert.assertTrue(h.extractOutputValues().isEmpty());
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testCleanupBoundaryAndFuturePendingAcrossAlignedBuckets() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (var alignment : List.of("1 ms", "500 ms", "5 s")) {
        for (long resume : new long[] {2999, 3000, 3001, 7100}) {
          final var config = config();
          config.setString("timer.interval", alignment);
          config.setString("ttl.key", "2 s");
          final OperatorSubtaskState snapshot;
          try (var h = harness(config, rocks)) {
            h.open();
            h.processElement(row(1, "a", 0, 100), 0);
            h.processElement(row(1, "b", 0, 100), 0);
            h.processElement(row(1, "a", 1, 200), 0);
            h.processElement(row(1, "b", 1, 200), 0);
            h.processElement(row(1, "next", 2, resume), 0);
            h.processElement(row(1, "next", 1, resume + 100), 0);
            snapshot = h.snapshot(1, 1);
          }
          try (var h = harness(config, rocks)) {
            h.initializeState(snapshot);
            h.open();
            h.processWatermark(20000);
            final var results = h.extractOutputValues();
            Assert.assertEquals(resume == 2999 ? 3 : 2, results.size());
            Assert.assertEquals(2L, results.get(0).getLong(3));
            for (int i = 1; i < results.size(); i++) {
              Assert.assertEquals(resume == 2999 ? 2L : 1L, results.get(i).getLong(3));
            }
            assertClean(h);
          }
        }
      }
    }
  }

  @Test
  public void testCancellingCleanupPreservesSharedWindowInputAndExpiryTimers() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final var config = config();
      config.setString("timer.interval", "1 s");
      config.setString("ttl.key", "2 s");
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 100), 0);
        h.processElement(row(1, "a", 1, 200), 0);
        h.processElement(row(1, "b", 1, 200), 0);
        h.processElement(row(1, "c", 2, 2100), 0);
        h.processElement(row(1, "d", 2, 3500), 0);
        h.processWatermark(20000);
        assertRows(h, "1/999/2/0", "1/2999/1/1", "1/3999/2/2", "1/4999/2/1", "1/5999/1/0");
        for (var result : h.extractOutputValues()) {
          Assert.assertEquals(2L, result.getLong(3));
        }
        assertClean(h);
      }
    }
  }

  @Test
  public void testCancellingCleanupPreservesTimerUsedOnlyByEntityExpiry() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final var config = config();
      config.setString("interval", "10 s");
      config.setString("timer.interval", "1 s");
      config.setString("ttl.key", "2 s");
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 100), 0);
        h.processElement(row(1, "a", 1, 200), 0);
        h.processElement(row(1, "b", 1, 200), 0);
        h.processElement(row(1, "c", 2, 10500), 0);
        h.processWatermark(11000);
        assertRows(h, "1/9999/2/0");
        // The old cleanup at 12000 and expiry at 12500 share the 13000 timer.
        Assert.assertEquals(2, h.numEventTimeTimers());
        h.processWatermark(13000);
        Assert.assertEquals(1, h.numEventTimeTimers());
        h.processWatermark(30000);
        assertRows(h, "1/9999/2/0", "1/19999/1/0");
        Assert.assertEquals(2L, h.extractOutputValues().get(1).getLong(3));
        assertClean(h);
      }
    }
  }

  @Test
  public void testCancellingCleanupPreservesTimerUsedOnlyByPendingInput() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final var config = config();
      config.setString("interval", "10 s");
      config.setString("timer.interval", "1 s");
      config.setString("ttl.sub-key", "1 min");
      config.setString("ttl.key", "2 s");
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "a", 1, 200), 0);
        h.processElement(row(1, "c", 2, 11000), 0);
        h.processElement(row(1, "d", 2, 12500), 0);
        h.processElement(row(1, "c", 1, 14000), 0);
        h.processElement(row(1, "d", 1, 15000), 0);
        h.processWatermark(12000);
        // Only d's pending input still needs the cancelled cleanup's 13000 timer.
        h.processWatermark(30000);
        assertRows(h, "1/9999/1/0", "1/19999/2/0");
        Assert.assertEquals(2L, h.extractOutputValues().get(1).getLong(3));
        assertClean(h);
      }
    }
  }

  @Test
  public void testExpiryWindowAndNewActivityShareTimer() throws Exception {
    final var config = config();
    config.setString("ttl.sub-key", "500 ms");
    for (boolean rocks : new boolean[] {false, true}) {
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 500), 0);
        h.processElement(row(1, "a", 2, 1000), 0);
        h.processElement(row(1, "b", 0, 1000), 0);
        h.processWatermark(10000);
        assertRows(h, "1/999/1/0", "1/1999/2/0");
        assertClean(h);
      }
    }
  }

  @Test
  public void testHeartbeatCancelsExpiryWithoutCancellingSharedInputTimer() throws Exception {
    final var config = config();
    config.setString("ttl.sub-key", "500 ms");
    try (var h = harness(config, false)) {
      h.open();
      h.processElement(row(1, "a", 0, 100), 0);
      h.processElement(row(1, "a", 2, 200), 0);
      h.processElement(row(1, "b", 0, 600), 0);
      h.processWatermark(10000);
      assertRows(h, "1/999/2/1", "1/1999/1/0");
      assertClean(h);
    }
  }

  @Test
  public void testNegativeTimestampsUseFloorAlignedWindows() throws Exception {
    try (var h = harness(config(), false)) {
      h.open();
      h.processElement(row(1, "a", 0, -500), 0);
      h.processElement(row(1, "a", 1, 100), 0);
      h.processWatermark(10000);
      assertRows(h, "1/-1/1/1", "1/999/1/0");
      assertClean(h);
    }
  }

  @Test
  public void testCompositeKeysDoNotCollideAndKeysAreIsolated() throws Exception {
    final var config = config();
    config.setString("field.input.sub-key", "session_id, device");
    try (var h = harness(config, false)) {
      h.open();
      h.processElement(row(1, "a,b", "c", 0, 100), 0);
      h.processElement(row(1, "a", "b,c", 0, 100), 0);
      h.processElement(row(1, "a", null, 0, 100), 0);
      h.processElement(row(1, "a", null, 2, 200), 0);
      h.processElement(row(2, "a", null, 0, 100), 0);
      h.processWatermark(1001);
      final var actual = rendered(h);
      actual.sort(String::compareTo);
      Assert.assertEquals(List.of("1/999/3/3", "2/999/1/1"), actual);
      h.processWatermark(10000);
      assertClean(h);
    }
  }

  @Test
  public void testLateAndNullRecordsDoNotCreateState() throws Exception {
    try (var h = harness(config(), false)) {
      h.open();
      h.processWatermark(100);
      h.processElement(row(1, "a", 0, 100), 0);
      final var nullTime = row(1, "a", 0, 200);
      nullTime.setField(3, null);
      h.processElement(nullTime, 0);
      final var nullStatus = row(1, "a", 0, 200);
      nullStatus.setField(2, null);
      h.processElement(nullStatus, 0);
      h.processElement(row(1, "a", 1, 200), 0);
      h.processWatermark(10000);
      Assert.assertTrue(h.extractOutputValues().isEmpty());
      assertClean(h);
    }
  }

  @Test
  public void testSnapshotRestoreOnBothBackends() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config(), rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 1500), 0);
        h.processWatermark(501);
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config(), rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processWatermark(10000);
        assertRows(h, "1/999/1/1", "1/1999/2/2", "1/2999/2/1", "1/3999/1/0");
        assertClean(h);
      }
    }
  }

  @Test(timeout = 30000)
  @SuppressWarnings("unchecked")
  public void testPendingStoresOnlyIndependentEntityStatusAndTime() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        final var config = config();
        final var function =
            new PcuCuProcessFunctionFactory()
                .createFunction(new TransformContext(null, config), INPUT, KEY);
        final OperatorSubtaskState snapshot;
        try (var h = harness(function, rocks)) {
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.open();
          final var input = row(1, "a", "unused-payload".repeat(1000), 0, 100);
          h.processElement(input, 0);
          input.setField(1, StringData.fromString("b"));
          input.setField(2, 2);
          input.setField(3, TimestampData.fromEpochMillis(200));
          h.processElement(input, 0);
          input.setField(0, 999L);
          input.setField(1, StringData.fromString("mutated"));
          input.setField(2, 1);
          input.setField(3, TimestampData.fromEpochMillis(9999));
          input.setField(4, null);

          final var field = PcuCuProcessFunction.class.getDeclaredField("pending");
          field.setAccessible(true);
          final var pending = (MapState<Long, List<RowData>>) field.get(function);
          final var first = pending.get(101L).get(0);
          final var second = pending.get(201L).get(0);
          Assert.assertEquals(3, first.getArity());
          Assert.assertEquals(3, second.getArity());
          Assert.assertEquals(1, first.getRow(0, 1).getArity());
          Assert.assertEquals("a", first.getRow(0, 1).getString(0).toString());
          Assert.assertEquals("b", second.getRow(0, 1).getString(0).toString());
          Assert.assertEquals(0, first.getInt(1));
          Assert.assertEquals(2, second.getInt(1));
          Assert.assertEquals(100L, first.getLong(2));
          Assert.assertEquals(200L, second.getLong(2));
          h.processWatermark(101);
          snapshot = h.snapshot(1, 1);
        }
        try (var h = harness(config, rocks)) {
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.initializeState(snapshot);
          h.open();
          h.processWatermark(10000);
          assertRows(h, "1/999/2/2", "1/1999/2/2", "1/2999/2/0");
          assertClean(h);
        }
      }
    }
  }

  @Test(timeout = 30000)
  public void testDefaultAlignedTimersCoalesceDenseInputAndKeepWindowBoundaries() throws Exception {
    final var config = config();
    config.removeConfig(ConfigOptions.key("timer.interval").stringType().noDefaultValue());
    for (boolean rocks : new boolean[] {false, true}) {
      try (var h = harness(config, rocks)) {
        h.open();
        final var registrations = countInputTimerRegistrations(h);
        h.processElement(row(1, "c", 0, 999), 0);
        h.processElement(row(1, "a", 0, 0), 0);
        h.processElement(row(1, "b", 0, 500), 0);
        h.processElement(row(1, "b", 1, 1000), 0);
        h.processElement(row(1, "d", 0, 1000), 0);
        h.processElement(row(1, "a", 1, 1500), 0);
        h.processElement(row(1, "c", 2, 2500), 0);
        Assert.assertEquals(List.of(1000L, 2000L, 3000L), registrations);
        Assert.assertEquals(3, h.numEventTimeTimers());
        h.processWatermark(1999);
        Assert.assertTrue(h.extractOutputValues().isEmpty());
        h.processWatermark(2000);
        assertRows(h, "1/999/3/3");
        h.processWatermark(10000);
        assertRows(h, "1/999/3/3", "1/1999/3/2", "1/2999/2/1", "1/3999/1/1", "1/4999/1/0");
        for (var result : h.extractOutputValues()) {
          Assert.assertEquals(3L, result.getLong(3));
        }
        assertClean(h);
      }
    }
  }

  @Test
  public void testAlignedBatchReadsEachEntityOnceAcrossDenseTimestamps() throws Exception {
    final var config = config();
    config.setString("timer.interval", "1 s");
    for (boolean rocks : new boolean[] {false, true}) {
      final var function =
          new PcuCuProcessFunctionFactory()
              .createFunction(new TransformContext(null, config), INPUT, KEY);
      try (var h = harness(function, rocks)) {
        h.open();
        final var registrations = countInputTimerRegistrations(h);
        final var activeCalls = countStateCalls(function, "active");
        final var expiryCalls = countStateCalls(function, "expirations");
        final var pendingCalls = countStateCalls(function, "pending");
        for (int repeat = 2; repeat >= 0; repeat--) {
          for (int i = 0; i < 64; i++) {
            h.processElement(row(1, "s" + i, 2, 100 + repeat * 200 + i), 0);
          }
        }
        Assert.assertEquals(List.of(1000L), registrations);
        Assert.assertEquals(1, h.numEventTimeTimers());
        pendingCalls.clear();
        h.processWatermark(1000);
        Assert.assertEquals(Integer.valueOf(64), activeCalls.get("get"));
        Assert.assertEquals(Integer.valueOf(64), activeCalls.get("put"));
        Assert.assertEquals(Integer.valueOf(2), expiryCalls.get("get"));
        Assert.assertEquals(Integer.valueOf(1), expiryCalls.get("put"));
        Assert.assertEquals(Integer.valueOf(1), pendingCalls.get("get"));
        Assert.assertEquals(Integer.valueOf(1), pendingCalls.get("remove"));
        h.processWatermark(10000);
        assertRows(h, "1/999/64/64", "1/1999/64/64", "1/2999/64/0");
        assertClean(h);
      }
    }
  }

  @Test(timeout = 30000)
  public void testSameBucketHeartbeatsOverwriteExpiryWithoutRemoval() throws Exception {
    final var config = config();
    config.setString("timer.interval", "1 s");
    config.setString("ttl.sub-key", "2500 ms");
    for (boolean rocks : new boolean[] {false, true}) {
      final var function =
          new PcuCuProcessFunctionFactory()
              .createFunction(new TransformContext(null, config), INPUT, KEY);
      final OperatorSubtaskState snapshot;
      try (var h = harness(function, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 900), 0);
        h.processElement(row(1, "b", 0, 900), 0);
        h.processWatermark(1000);
        final var calls = countExpiryIndexCalls(function);
        h.processElement(row(1, "a", 2, 1100), 0);
        h.processElement(row(1, "a", 2, 1200), 0);
        h.processElement(row(1, "a", 2, 1499), 0);
        h.processWatermark(2000);
        Assert.assertEquals(0, calls.getOrDefault("remove", 0).intValue());
        Assert.assertEquals(Integer.valueOf(3), calls.get("put"));
        assertRows(h, "1/999/2/2");

        calls.clear();
        h.processElement(row(1, "b", 2, 2100), 0);
        h.processElement(row(1, "a", 2, 2200), 0);
        h.processWatermark(3000);
        Assert.assertEquals(Integer.valueOf(2), calls.get("remove"));
        assertRows(h, "1/999/2/2", "1/1999/2/2");
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config, rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processWatermark(10000);
        assertRows(h, "1/2999/2/2", "1/3999/2/2", "1/4999/2/0");
        assertClean(h);
      }
    }
  }

  @Test(timeout = 30000)
  public void testAlignedBucketReplaysExpiryBeforeLaterInput() throws Exception {
    final var config = config();
    config.setString("timer.interval", "1 s");
    config.setString("ttl.sub-key", "200 ms");
    for (boolean rocks : new boolean[] {false, true}) {
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "b", 0, 500), 0);
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "a", 2, 250), 0);
        h.processWatermark(10000);
        assertRows(h, "1/999/1/0");
        Assert.assertEquals(1L, h.extractOutputValues().get(0).getLong(3));
        assertClean(h);
      }
    }
  }

  @Test(timeout = 30000)
  public void testAlignedSchedulingMatchesExactSchedulingAcrossRestore() throws Exception {
    final var random = new Random(731);
    final List<RowData> records = new ArrayList<>();
    for (int i = 0; i < 400; i++) {
      records.add(
          row(
              1 + random.nextInt(3),
              "s" + random.nextInt(12),
              random.nextInt(3),
              random.nextInt(9000) - 2000));
    }
    Collections.shuffle(records, random);
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        List<String> expected = null;
        for (var timerInterval : List.of("1 ms", "500 ms", "1 s")) {
          final var config = config();
          config.setString("timer.interval", timerInterval);
          config.setString("interval", "700 ms");
          config.setString("ttl.sub-key", "350 ms");
          config.setString("ttl.key", "1100 ms");
          final OperatorSubtaskState snapshot;
          final List<String> actual = new ArrayList<>();
          try (var h = harness(config, rocks)) {
            if (reuse) {
              h.getExecutionConfig().enableObjectReuse();
            }
            h.open();
            for (var record : records) {
              h.processElement(record, 0);
            }
            h.processWatermark(1500);
            actual.addAll(renderedIncludingLifetime(h));
            snapshot = h.snapshot(1, 1);
          }
          try (var h = harness(config, rocks)) {
            if (reuse) {
              h.getExecutionConfig().enableObjectReuse();
            }
            h.initializeState(snapshot);
            h.open();
            h.processWatermark(100000);
            actual.addAll(renderedIncludingLifetime(h));
            assertClean(h);
          }
          actual.sort(String::compareTo);
          if (expected == null) {
            expected = actual;
          } else {
            Assert.assertEquals(timerInterval, expected, actual);
          }
        }
      }
    }
  }

  @Test
  public void testInputTimerRegisteredOnlyForNewTimestampBuckets() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config(), rocks)) {
        h.open();
        final var registrations = countInputTimerRegistrations(h);
        for (int i = 0; i < 64; i++) {
          h.processElement(row(1, "s" + i, 0, 100), 0);
          h.processElement(row(1, "s" + i, 2, 200), 0);
        }
        Assert.assertEquals(List.of(101L, 201L), registrations);
        Assert.assertEquals(2, h.numEventTimeTimers());
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config(), rocks)) {
        h.initializeState(snapshot);
        h.open();
        final var registrations = countInputTimerRegistrations(h);
        for (int i = 0; i < 64; i++) {
          h.processElement(row(1, "s" + i, 2, 100), 0);
          h.processElement(row(1, "s" + i, 2, 200), 0);
          h.processElement(row(1, "s" + i, 2, 300), 0);
        }
        Assert.assertEquals(List.of(301L), registrations);
        Assert.assertEquals(3, h.numEventTimeTimers());
        h.processWatermark(10000);
        assertRows(h, "1/999/64/64", "1/1999/64/64", "1/2999/64/0");
        assertClean(h);
      }
    }
  }

  @Test
  public void testBatchReadsEachEntityAndExpiryBucketOnce() throws Exception {
    final var config = config();
    config.setString("field.input.sub-key", "session_id,device");
    final int entities = 64;
    for (boolean rocks : new boolean[] {false, true}) {
      final var function =
          new PcuCuProcessFunctionFactory()
              .createFunction(new TransformContext(null, config), INPUT, KEY);
      try (var h = harness(function, rocks)) {
        h.open();
        for (int i = 0; i < entities; i++) {
          h.processElement(row(1, "s" + i, i % 2 == 0 ? null : "device", 0, 100), 0);
        }
        h.processWatermark(101);
        final var activeCalls = countStateCalls(function, "active");
        final var expiryCalls = countStateCalls(function, "expirations");
        final var pendingCalls = countStateCalls(function, "pending");
        for (int i = 0; i < entities; i++) {
          for (int repeat = 0; repeat < 3; repeat++) {
            h.processElement(row(1, "s" + i, i % 2 == 0 ? null : "device", 2, 200), 0);
          }
        }
        pendingCalls.clear();
        h.processWatermark(201);
        Assert.assertEquals(Integer.valueOf(entities), activeCalls.get("get"));
        Assert.assertEquals(Integer.valueOf(entities), activeCalls.get("put"));
        Assert.assertEquals(Integer.valueOf(3), expiryCalls.get("get"));
        Assert.assertEquals(Integer.valueOf(1), expiryCalls.get("put"));
        Assert.assertEquals(Integer.valueOf(1), expiryCalls.get("remove"));
        Assert.assertEquals(Integer.valueOf(1), pendingCalls.get("get"));
        Assert.assertEquals(Integer.valueOf(1), pendingCalls.get("contains"));
        h.processWatermark(10000);
        assertRows(h, "1/999/64/64", "1/1999/64/64", "1/2999/64/0");
        assertClean(h);
      }
    }
  }

  @Test
  public void testRepeatedSameTimeChangesSurviveRestore() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config(), rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 100), 0);
        h.processWatermark(101);
        h.processElement(row(1, "a", 2, 200), 0);
        h.processElement(row(1, "a", 2, 200), 0);
        h.processElement(row(1, "a", 1, 200), 0);
        h.processElement(row(1, "a", 1, 200), 0);
        h.processElement(row(1, "a", 0, 200), 0);
        h.processElement(row(1, "a", 0, 200), 0);
        h.processElement(row(1, "unknown", 1, 200), 0);
        h.processElement(row(1, "unknown", 1, 200), 0);
        h.processElement(row(1, "c", 0, 200), 0);
        h.processElement(row(1, "c", 1, 200), 0);
        h.processElement(row(1, "b", 1, 200), 0);
        h.processElement(row(1, "b", 0, 200), 0);
        h.processWatermark(201);
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config(), rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processWatermark(10000);
        assertRows(h, "1/999/2/2", "1/1999/2/2", "1/2999/2/0");
        assertClean(h);
      }
    }
  }

  @Test
  public void testSharedBucketsAndInPlaceUpdatesSurviveRestore() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config(), rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 100), 0);
        h.processWatermark(101);
        h.processElement(row(1, "a", 2, 200), 0);
        h.processElement(row(1, "c", 0, 200), 0);
        h.processWatermark(201);
        h.processElement(row(1, "a", 1, 300), 0);
        h.processWatermark(301);
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config(), rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processWatermark(10000);
        assertRows(h, "1/999/3/2", "1/1999/2/2", "1/2999/2/0");
        assertClean(h);
      }
    }
  }

  @Test
  public void testCompositeKeyDimensionsSurviveSnapshotRestore() throws Exception {
    final var config = config();
    final var keyType = new RowType(List.of(INPUT.getFields().get(4), INPUT.getFields().get(0)));
    for (boolean rocks : new boolean[] {false, true}) {
      for (var device : new String[] {"first-device", null}) {
        final OperatorSubtaskState snapshot;
        try (var h = harness(config, rocks, keyType, 4, 0)) {
          h.open();
          h.processElement(row(1, "a", device, 0, 100), 0);
          h.processElement(row(1, "b", device, 0, 200), 0);
          h.processWatermark(501);
          snapshot = h.snapshot(1, 1);
        }
        try (var h = harness(config, rocks, keyType, 4, 0)) {
          h.initializeState(snapshot);
          h.open();
          h.processWatermark(10000);
          final var output = h.extractOutputValues();
          Assert.assertEquals(3, output.size());
          for (int i = 0; i < output.size(); i++) {
            final var result = output.get(i);
            if (device == null) {
              Assert.assertTrue(result.isNullAt(0));
            } else {
              Assert.assertEquals(device, result.getString(0).toString());
            }
            Assert.assertEquals(1L, result.getLong(1));
            Assert.assertEquals(999L + i * 1000L, result.getTimestamp(2, 3).getMillisecond());
            Assert.assertEquals(2L, result.getLong(3));
            Assert.assertEquals(2L, result.getLong(4));
            Assert.assertEquals(i == 2 ? 0L : 2L, result.getLong(5));
          }
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testOutputUsesActualCurrentKeyAndKeepsKeysIsolated() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        final var function =
            new PcuCuProcessFunctionFactory()
                .createFunction(new TransformContext(null, config()), INPUT, KEY);
        final var selector = keySelector(KEY, 0);
        try (var h =
            new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(function),
                (RowData input) -> selector.getKey(GenericRowData.of(input.getLong(0) + 100)),
                InternalTypeInfo.of(KEY))) {
          if (rocks) {
            h.setStateBackend(new EmbeddedRocksDBStateBackend());
          }
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.setup(
              InternalTypeInfo.of(function.returnRowType())
                  .createSerializer(h.getExecutionConfig().getSerializerConfig()));
          h.open();
          h.processElement(row(1, "a", 2, 100), 0);
          h.processElement(row(2, "a", 2, 100), 0);
          h.processElement(row(2, "b", 2, 200), 0);
          h.processWatermark(1001);
          final var actual = rendered(h);
          actual.sort(String::compareTo);
          Assert.assertEquals(List.of("101/999/1/1", "102/999/2/2"), actual);
          h.processWatermark(10000);
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testAggregateRestorePreservesPeakAfterAllEntitiesExit() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config(), rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 200), 0);
        h.processElement(row(1, "a", 1, 300), 0);
        h.processElement(row(1, "b", 1, 400), 0);
        h.processWatermark(501);
        Assert.assertTrue(h.extractOutputValues().isEmpty());
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config(), rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processElement(row(1, "c", 0, 1500), 0);
        h.processElement(row(1, "c", 1, 1600), 0);
        h.processWatermark(10000);
        assertRows(h, "1/999/2/0", "1/1999/1/0");
        assertClean(h);
      }
    }
  }

  @Test
  public void testAggregateRestoreAfterWindowRollover() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config(), rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 200), 0);
        h.processElement(row(1, "c", 0, 300), 0);
        h.processElement(row(1, "b", 1, 400), 0);
        h.processElement(row(1, "c", 1, 500), 0);
        h.processWatermark(1001);
        assertRows(h, "1/999/3/1");
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config(), rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processElement(row(1, "a", 2, 1200), 0);
        h.processElement(row(1, "a", 1, 1500), 0);
        h.processWatermark(10000);
        assertRows(h, "1/1999/1/0");
        assertClean(h);
      }
    }
  }

  @Test
  public void testOutputRowsSurviveStateReuseAcrossWindows() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        try (var h = harness(config(), rocks)) {
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.open();
          h.processElement(row(1, "a", 0, 100), 0);
          h.processWatermark(1001);
          assertRows(h, "1/999/1/1");
          h.processElement(row(1, "b", 0, 1200), 0);
          h.processElement(row(1, "b", 1, 1500), 0);
          h.processWatermark(2001);
          assertRows(h, "1/999/1/1", "1/1999/2/1");
          h.processWatermark(10000);
          assertRows(h, "1/999/1/1", "1/1999/2/1", "1/2999/1/0");
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testLifetimePeakSurvivesRolloverRestoreAndResetsAfterCleanup() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        for (boolean passive : new boolean[] {false, true}) {
          final OperatorSubtaskState snapshot;
          try (var h = harness(config(), rocks)) {
            if (reuse) {
              h.getExecutionConfig().enableObjectReuse();
            }
            h.open();
            h.processElement(row(1, "a", 0, 100), 0);
            h.processElement(row(1, "b", 0, 100), 0);
            h.processElement(row(1, "c", 0, 100), 0);
            h.processElement(row(1, "b", 1, 200), 0);
            h.processElement(row(1, "c", 1, 200), 0);
            h.processWatermark(1001);
            assertRows(h, "1/999/3/1");
            Assert.assertEquals(3L, h.extractOutputValues().get(0).getLong(3));
            snapshot = h.snapshot(1, 1);
          }
          try (var h = harness(config(), rocks)) {
            if (reuse) {
              h.getExecutionConfig().enableObjectReuse();
            }
            h.initializeState(snapshot);
            h.open();
            h.processElement(row(1, "a", 1, 1100), 0);
            h.processElement(row(1, "d", 0, 1200), 0);
            if (!passive) {
              h.processElement(row(1, "d", 1, 2500), 0);
            }
            h.processWatermark(4002);
            assertRows(
                h,
                passive
                    ? new String[] {"1/1999/1/1", "1/2999/1/1", "1/3999/1/0"}
                    : new String[] {"1/1999/1/1", "1/2999/1/0"});
            for (var result : h.extractOutputValues()) {
              Assert.assertEquals(3L, result.getLong(3));
            }
            assertClean(h);
            h.getOutput().clear();
            h.processElement(row(1, "e", 0, 4100), 0);
            h.processWatermark(10000);
            assertRows(h, "1/4999/1/1", "1/5999/1/1", "1/6999/1/0");
            for (var result : h.extractOutputValues()) {
              Assert.assertEquals(1L, result.getLong(3));
            }
            assertClean(h);
          }
        }
      }
    }
  }

  @Test
  public void testAggregateWrappingRemainsBoundedAcrossWindowsAndRestore() throws Exception {
    final var config = config();
    final var outputType =
        new PcuCuProcessFunctionFactory()
            .createFunction(new TransformContext(null, config), INPUT, KEY)
            .returnRowType();
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        final OperatorSubtaskState snapshot;
        try (var h = harness(config, rocks)) {
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.open();
          assertAggregateNotRewrapped(h, outputType, rocks, 0);
          snapshot = h.snapshot(1, 1);
        }
        try (var h = harness(config, rocks)) {
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.initializeState(snapshot);
          h.open();
          assertAggregateNotRewrapped(h, outputType, rocks, 2000);
          h.processWatermark(5000000);
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testPeakEventTimesUseFirstExactTimestampAndIgnoreSimultaneousTransients()
      throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        for (var alignment : List.of("1 ms", "1 s", "5 s")) {
          final var config = config();
          config.setString("timer.interval", alignment);
          try (var h = harness(config, rocks)) {
            if (reuse) {
              h.getExecutionConfig().enableObjectReuse();
            }
            h.open();
            // Deliberately buffer out of event-time order.
            h.processElement(row(1, "c", 0, 400), 0);
            h.processElement(row(1, "a", 0, 100), 0);
            h.processElement(row(1, "b", 0, 200), 0);
            h.processElement(row(1, "a", 1, 300), 0);
            h.processElement(row(1, "d", 0, 450), 0);
            h.processElement(row(1, "b", 1, 450), 0);
            h.processElement(row(1, "c", 1, 600), 0);
            h.processElement(row(1, "d", 1, 700), 0);
            h.processWatermark(10000);
            assertRows(h, "1/999/2/0");
            assertPeakTimes(h, 200, 200);
            assertClean(h);
          }
        }
      }
    }
  }

  @Test
  public void testPeakEventTimesCarryAcrossWindowsAndRestore() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (boolean reuse : new boolean[] {false, true}) {
        final OperatorSubtaskState snapshot;
        try (var h = harness(config(), rocks)) {
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.open();
          h.processElement(row(1, "a", 0, 100), 0);
          h.processElement(row(1, "b", 0, 200), 0);
          h.processElement(row(1, "c", 0, 300), 0);
          h.processElement(row(1, "b", 1, 400), 0);
          h.processElement(row(1, "c", 1, 500), 0);
          h.processWatermark(1001);
          assertRows(h, "1/999/3/1");
          assertPeakTimes(h, 300, 300);
          snapshot = h.snapshot(1, 1);
        }
        try (var h = harness(config(), rocks)) {
          if (reuse) {
            h.getExecutionConfig().enableObjectReuse();
          }
          h.initializeState(snapshot);
          h.open();
          h.processElement(row(1, "a", 2, 1200), 0);
          h.processElement(row(1, "a", 1, 1500), 0);
          h.processWatermark(10000);
          assertRows(h, "1/1999/1/0");
          assertPeakTimes(h, 1000, 300);
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testPeakEventTimesSurviveGraceRestoreAndResetAfterCleanup() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final var config = config();
      config.setString("ttl.key", "2 s");
      final OperatorSubtaskState snapshot;
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 200), 0);
        h.processElement(row(1, "c", 0, 300), 0);
        h.processElement(row(1, "a", 1, 400), 0);
        h.processElement(row(1, "b", 1, 500), 0);
        h.processElement(row(1, "c", 1, 600), 0);
        h.processWatermark(1001);
        assertRows(h, "1/999/3/0");
        assertPeakTimes(h, 300, 300);
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config, rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processElement(row(1, "d", 0, 1500), 0);
        h.processElement(row(1, "e", 0, 1600), 0);
        h.processElement(row(1, "d", 1, 1700), 0);
        h.processElement(row(1, "e", 1, 1700), 0);
        h.processElement(row(1, "f", 0, 4500), 0);
        h.processWatermark(10000);
        assertRows(h, "1/1999/2/0", "1/4999/1/1", "1/5999/1/1", "1/6999/1/0");
        assertPeakTimes(h, 1600, 300, 4500, 4500, 5000, 4500, 6000, 4500);
        assertClean(h);
      }
    }
  }

  @Test
  public void testLifetimePeakEventTimeChangesOnlyForNewPeak() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      final var config = config();
      config.setString("ttl.sub-key", "10 s");
      try (var h = harness(config, rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processElement(row(1, "b", 0, 200), 0);
        h.processElement(row(1, "b", 1, 300), 0);
        h.processElement(row(1, "b", 0, 1200), 0);
        h.processElement(row(1, "c", 0, 2200), 0);
        h.processElement(row(1, "a", 1, 2300), 0);
        h.processElement(row(1, "b", 1, 2300), 0);
        h.processElement(row(1, "c", 1, 2300), 0);
        h.processWatermark(10000);
        assertRows(h, "1/999/2/1", "1/1999/2/2", "1/2999/3/0");
        assertPeakTimes(h, 200, 200, 1200, 200, 2200, 2200);
        assertClean(h);
      }
    }
  }

  @Test
  public void testZeroPeakAndNegativePeakEventTimesAreNotNull() throws Exception {
    for (boolean rocks : new boolean[] {false, true}) {
      for (long time : new long[] {-900, 0, 100}) {
        try (var h = harness(config(), rocks)) {
          h.open();
          h.processElement(row(1, "a", 0, time), 0);
          h.processElement(row(1, "a", 1, time), 0);
          h.processWatermark(10000);
          final var result = h.extractOutputValues().get(0);
          Assert.assertEquals(0L, result.getLong(2));
          Assert.assertEquals(0L, result.getLong(3));
          assertPeakTimes(h, time, time);
          assertClean(h);
        }
      }
    }
  }

  @Test
  public void testPeakEventTimeNamesCanChangeAcrossRestore() throws Exception {
    final var factory = new PcuCuProcessFunctionFactory();
    final var config = config();
    config.setString("field.output.interval-pcu-eventime", " interval_peak_ms ");
    config.setString("field.output.lifetime-pcu-eventime", " lifetime_peak_ms ");
    final var outputType =
        factory.createFunction(new TransformContext(null, config), INPUT, KEY).returnRowType();
    Assert.assertEquals("interval_peak_ms", outputType.getFieldNames().get(5));
    Assert.assertEquals("lifetime_peak_ms", outputType.getFieldNames().get(6));
    Assert.assertEquals(new BigIntType(false), outputType.getTypeAt(5));
    Assert.assertEquals(new BigIntType(false), outputType.getTypeAt(6));
    for (boolean rocks : new boolean[] {false, true}) {
      final OperatorSubtaskState snapshot;
      try (var h = harness(config(), rocks)) {
        h.open();
        h.processElement(row(1, "a", 0, 100), 0);
        h.processWatermark(501);
        snapshot = h.snapshot(1, 1);
      }
      try (var h = harness(config, rocks)) {
        h.initializeState(snapshot);
        h.open();
        h.processWatermark(10000);
        assertRows(h, "1/999/1/1", "1/1999/1/1", "1/2999/1/0");
        assertPeakTimes(h, 100, 100, 1000, 100, 2000, 100);
        assertClean(h);
      }
    }
  }

  @Test
  public void testFactoryTransformAndServiceRegistration() {
    final var factory = new PcuCuProcessFunctionFactory();
    final var env = StreamExecutionEnvironment.getExecutionEnvironment();
    final DataStream<RowData> input =
        env.fromData(List.<RowData>of(row(1, "a", 0, 100)), InternalTypeInfo.of(INPUT));
    final var result =
        factory.transform(
            new TransformContext(null, config()),
            input.keyBy(row -> GenericRowData.of(row.getLong(0)), InternalTypeInfo.of(KEY)));
    final var output =
        (RowType) ((DataTypeQueryable) result.getType()).getDataType().getLogicalType();
    Assert.assertEquals(
        List.of(
            "vid",
            "ts",
            "interval_pcu",
            "lifetime_pcu",
            "cu",
            "interval_pcu_eventtime",
            "lifetime_pcu_eventtime"),
        output.getFieldNames());
    Assert.assertEquals(new BigIntType(false), output.getTypeAt(2));
    Assert.assertEquals(new BigIntType(false), output.getTypeAt(3));
    Assert.assertEquals(new BigIntType(false), output.getTypeAt(4));
    Assert.assertEquals(new BigIntType(false), output.getTypeAt(5));
    Assert.assertEquals(new BigIntType(false), output.getTypeAt(6));
    Assert.assertTrue(
        ServiceLoader.load(FunctionFactory.class).stream()
            .anyMatch(provider -> provider.type().equals(PcuCuProcessFunctionFactory.class)));
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  public void testFactoryUsesKeySchemaAndRejectsNonRowDataKey() {
    final var factory = new PcuCuProcessFunctionFactory();
    final var context = new TransformContext(null, config());
    final var env = StreamExecutionEnvironment.getExecutionEnvironment();
    final DataStream<RowData> input =
        env.fromData(List.<RowData>of(row(1, "a", 0, 100)), InternalTypeInfo.of(INPUT));
    final var keyType =
        new RowType(List.of(new RowType.RowField("group_id", new BigIntType(false))));
    final var result =
        factory.transform(
            context, input.keyBy(keySelector(keyType, 0), InternalTypeInfo.of(keyType)));
    final var output =
        (RowType) ((DataTypeQueryable) result.getType()).getDataType().getLogicalType();
    Assert.assertEquals(
        List.of(
            "group_id",
            "ts",
            "interval_pcu",
            "lifetime_pcu",
            "cu",
            "interval_pcu_eventtime",
            "lifetime_pcu_eventtime"),
        output.getFieldNames());
    Assert.assertEquals(new BigIntType(false), output.getTypeAt(0));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            factory.transform(
                context, (KeyedStream) input.keyBy(row -> row.getLong(0), Types.LONG)));
    final var conflictingKey = new RowType(List.of(new RowType.RowField("cu", new BigIntType())));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> factory.createFunction(context, INPUT, conflictingKey));
  }

  @Test
  public void testEventTimeTypesAndPrecision() throws Exception {
    for (boolean ltz : new boolean[] {false, true}) {
      for (int precision : new int[] {0, 3, 6}) {
        final var timeType =
            ltz ? new LocalZonedTimestampType(precision) : new TimestampType(precision);
        final var fields = new ArrayList<>(INPUT.getFields());
        fields.set(INPUT.getFieldIndex("ts"), new RowType.RowField("ts", timeType));
        final var inputType = new RowType(fields);
        final var factory = new PcuCuProcessFunctionFactory();
        final var context = new TransformContext(null, config());
        if (precision != 3) {
          Assert.assertThrows(
              IllegalArgumentException.class,
              () -> factory.createFunction(context, inputType, KEY));
          continue;
        }
        for (boolean rocks : new boolean[] {false, true}) {
          final var function = factory.createFunction(context, inputType, KEY);
          Assert.assertEquals(timeType.copy(false), function.returnRowType().getTypeAt(1));
          try (var h = harness(function, rocks)) {
            h.open();
            h.processElement(row(1, "a", 0, 100), 0);
            h.processWatermark(10000);
            assertRows(h, "1/999/1/1", "1/1999/1/1", "1/2999/1/0");
            assertClean(h);
          }
        }
      }
    }
  }

  @Test
  public void testOutputEventTimeDefaultsToInputNameAndAllowsOverride() throws Exception {
    for (boolean ltz : new boolean[] {false, true}) {
      final var fields = new ArrayList<>(INPUT.getFields());
      final LogicalType timeType = ltz ? new LocalZonedTimestampType(3) : new TimestampType(3);
      fields.set(3, new RowType.RowField("event_ts", timeType));
      final var inputType = new RowType(fields);
      for (var outputTime : new String[] {null, "window_end"}) {
        final var config = config();
        config.setString("field.input.eventtime", " event_ts ");
        if (outputTime != null) {
          config.setString("field.output.eventtime", outputTime);
        }
        final var function =
            new PcuCuProcessFunctionFactory()
                .createFunction(new TransformContext(null, config), inputType, KEY);
        Assert.assertEquals(
            outputTime == null ? "event_ts" : outputTime,
            function.returnRowType().getFieldNames().get(1));
        Assert.assertEquals(timeType.copy(false), function.returnRowType().getTypeAt(1));
        for (boolean rocks : new boolean[] {false, true}) {
          try (var h = harness(function, rocks)) {
            h.open();
            h.processElement(row(1, "a", 2, 100), 0);
            h.processWatermark(10000);
            assertRows(h, "1/999/1/1", "1/1999/1/1", "1/2999/1/0");
            assertClean(h);
          }
        }
      }
    }
  }

  @Test
  public void testRejectsInvalidConfiguration() {
    for (var option : List.of("interval", "timer.interval", "ttl.sub-key")) {
      for (var value : List.of("0 ms", "-1 ms", "1 ns")) {
        invalid(option, value);
      }
    }
    for (var value : List.of("-1 ms", "1 ns")) {
      invalid("ttl.key", value);
    }
    final var missingSubKeyTtl = config();
    missingSubKeyTtl.removeConfig(ConfigOptions.key("ttl.sub-key").stringType().noDefaultValue());
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            new PcuCuProcessFunctionFactory()
                .createFunction(new TransformContext(null, missingSubKeyTtl), INPUT, KEY));
    for (var value : List.of("", "session_id,", "session_id,session_id", "unknown")) {
      invalid("field.input.sub-key", value);
    }
    invalid("field.input.eventtime", "status");
    invalid("field.input.state", "session_id");
    invalid("field.output.eventtime", "vid");
    invalid("field.output.eventtime", "");
    invalid("field.output.eventtime", " ");
    invalid("field.output.cu", "interval_pcu");
    invalid("field.output.interval-pcu", " ");
    invalid("field.output.lifetime-pcu", " ");
    invalid("field.output.lifetime-pcu", "interval_pcu");
    for (var option :
        List.of("field.output.interval-pcu-eventime", "field.output.lifetime-pcu-eventime")) {
      for (var value : List.of("", " ", "vid", "ts", "cu")) {
        invalid(option, value);
      }
    }
    invalid("field.output.interval-pcu-eventime", "lifetime_pcu_eventtime");
    invalid("field.output.lifetime-pcu-eventime", "interval_pcu_eventtime");
    invalid("field.output.cu", "interval_pcu_eventtime");
    invalid("field.output.fields", "unknown");
    invalid("field.output.fields", "vid");
    invalid("field.output.fields", "");
  }

  @Test
  public void testRowKindDoesNotAffectStatus() throws Exception {
    for (var kind : RowKind.values()) {
      try (var h = harness(config(), false)) {
        h.open();
        final var activity = row(1, "a", 0, 100);
        activity.setRowKind(kind);
        h.processElement(activity, 0);
        final var exit = row(1, "a", 1, 200);
        exit.setRowKind(kind);
        h.processElement(exit, 0);
        h.processWatermark(1001);
        assertRows(h, "1/999/1/0");
        h.processWatermark(1002);
        assertClean(h);
      }
    }
  }

  private static void assertAggregateNotRewrapped(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> h,
      RowType outputType,
      boolean rocks,
      int firstWindow)
      throws Exception {
    final var backend = h.getOperator().getKeyedStateBackend();
    backend.setCurrentKey(keySelector(KEY, 0).getKey(row(1, "a", 0, 100)));
    final var aggregateTypes = new ArrayList<>(outputType.getChildren().subList(1, 7));
    aggregateTypes.add(new BigIntType());
    final var aggregate =
        backend.getPartitionedState(
            VoidNamespace.INSTANCE,
            VoidNamespaceSerializer.INSTANCE,
            new ValueStateDescriptor<>(
                "pcu-aggregate",
                InternalTypeInfo.of(RowType.of(aggregateTypes.toArray(new LogicalType[0])))));
    RowData first = null;
    RowData base = null;
    for (int window = firstWindow; window < firstWindow + 2000; window++) {
      final long activity = window * 1000L + 100;
      final long end = (window + 1) * 1000L;
      h.processElement(row(1, "a", 2, activity), 0);
      for (int phase = 0; phase < 2; phase++) {
        h.processWatermark(phase == 0 ? activity + 1 : end + 1);
        final var stored = aggregate.value();
        if (rocks) {
          Assert.assertTrue(stored instanceof BinaryRowData);
        } else {
          Assert.assertTrue(stored instanceof UpdatableRowData);
          final var underlying = ((UpdatableRowData) stored).getRow();
          if (first == null) {
            first = stored;
            base = underlying;
            Assert.assertTrue(base instanceof GenericRowData || base instanceof BinaryRowData);
          }
          Assert.assertSame("aggregate wrapper must be reused", first, stored);
          Assert.assertSame("aggregate base must not grow", base, underlying);
        }
        Assert.assertEquals(7, stored.getArity());
        Assert.assertTrue(stored.isNullAt(6));
        Assert.assertEquals(end - 1 + phase * 1000L, stored.getTimestamp(0, 3).getMillisecond());
        Assert.assertEquals(1L, stored.getLong(1));
        Assert.assertEquals(1L, stored.getLong(2));
        Assert.assertEquals(1L, stored.getLong(3));
      }
    }
    Assert.assertEquals(2000, h.extractOutputValues().size());
  }

  private static List<Long> countInputTimerRegistrations(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> h) throws Exception {
    final var contextField = KeyedProcessOperator.class.getDeclaredField("context");
    contextField.setAccessible(true);
    final var context = contextField.get(h.getOperator());
    final var timerField = context.getClass().getDeclaredField("timerService");
    timerField.setAccessible(true);
    final var delegate = timerField.get(context);
    final List<Long> registrations = new ArrayList<>();
    timerField.set(
        context,
        Proxy.newProxyInstance(
            TimerService.class.getClassLoader(),
            new Class<?>[] {TimerService.class},
            (proxy, method, arguments) -> {
              if (method.getName().equals("registerEventTimeTimer")) {
                registrations.add((Long) arguments[0]);
              }
              try {
                return method.invoke(delegate, arguments);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            }));
    return registrations;
  }

  private static Map<String, Integer> countExpiryIndexCalls(PcuCuProcessFunction function)
      throws Exception {
    final var field = PcuCuProcessFunction.class.getDeclaredField("expirations");
    field.setAccessible(true);
    final var delegate = field.get(function);
    final Map<String, Integer> calls = new HashMap<>();
    field.set(
        function,
        Proxy.newProxyInstance(
            MapState.class.getClassLoader(),
            new Class<?>[] {MapState.class},
            (proxy, method, arguments) -> {
              try {
                final var result = method.invoke(delegate, arguments);
                if (!method.getName().equals("get") || result == null) {
                  return result;
                }
                return Proxy.newProxyInstance(
                    Map.class.getClassLoader(),
                    new Class<?>[] {Map.class},
                    (mapProxy, mapMethod, mapArguments) -> {
                      calls.merge(mapMethod.getName(), 1, Integer::sum);
                      try {
                        return mapMethod.invoke(result, mapArguments);
                      } catch (InvocationTargetException e) {
                        throw e.getCause();
                      }
                    });
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            }));
    return calls;
  }

  private static Map<String, Integer> countStateCalls(PcuCuProcessFunction function, String name)
      throws Exception {
    final var field = PcuCuProcessFunction.class.getDeclaredField(name);
    field.setAccessible(true);
    final var delegate = field.get(function);
    final Map<String, Integer> calls = new HashMap<>();
    field.set(
        function,
        Proxy.newProxyInstance(
            MapState.class.getClassLoader(),
            new Class<?>[] {MapState.class},
            (proxy, method, arguments) -> {
              calls.merge(method.getName(), 1, Integer::sum);
              try {
                return method.invoke(delegate, arguments);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            }));
    return calls;
  }

  private static void invalid(String option, String value) {
    final var config = config();
    config.setString(option, value);
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            new PcuCuProcessFunctionFactory()
                .createFunction(new TransformContext(null, config), INPUT, KEY));
  }

  private static Configuration config() {
    final var config = new Configuration();
    config.setString("field.input.sub-key", "session_id");
    config.setString("field.input.eventtime", "ts");
    config.setString("field.input.state", "status");
    config.setString("field.output.interval-pcu", "interval_pcu");
    config.setString("field.output.lifetime-pcu", "lifetime_pcu");
    config.setString("field.output.cu", "cu");
    config.setString("interval", "1 s");
    config.setString("timer.interval", "1 ms");
    config.setString("ttl.sub-key", "2 s");
    return config;
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness(
      Configuration config, boolean rocks) throws Exception {
    return harness(config, rocks, KEY, 0);
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness(
      Configuration config, boolean rocks, RowType keyType, int... keyFields) throws Exception {
    final var function =
        new PcuCuProcessFunctionFactory()
            .createFunction(new TransformContext(null, config), INPUT, keyType);
    return harness(function, rocks, keyType, keyFields);
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness(
      PcuCuProcessFunction function, boolean rocks) throws Exception {
    return harness(function, rocks, KEY, 0);
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness(
      PcuCuProcessFunction function, boolean rocks, RowType keyType, int... keyFields)
      throws Exception {
    final var h =
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(function),
            keySelector(keyType, keyFields),
            InternalTypeInfo.of(keyType));
    if (rocks) {
      h.setStateBackend(new EmbeddedRocksDBStateBackend());
    }
    h.setup(
        InternalTypeInfo.of(function.returnRowType())
            .createSerializer(h.getExecutionConfig().getSerializerConfig()));
    return h;
  }

  private static RowDataKeySelector keySelector(RowType keyType, int... fields) {
    return new RowDataKeySelector(keyType.getChildren().toArray(new LogicalType[0]), fields);
  }

  private static GenericRowData row(long vid, String session, int status, long time) {
    return row(vid, session, "device", status, time);
  }

  private static GenericRowData row(
      long vid, String session, String device, int status, long time) {
    return GenericRowData.of(
        vid,
        StringData.fromString(session),
        status,
        TimestampData.fromEpochMillis(time),
        device == null ? null : StringData.fromString(device));
  }

  private static List<String> renderedIncludingLifetime(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> h) {
    final List<String> rows = new ArrayList<>();
    for (var row : h.extractOutputValues()) {
      rows.add(
          row.getLong(0)
              + "/"
              + row.getTimestamp(1, 3).getMillisecond()
              + "/"
              + row.getLong(2)
              + "/"
              + row.getLong(3)
              + "/"
              + row.getLong(4)
              + "/"
              + row.getLong(5)
              + "/"
              + row.getLong(6));
    }
    return rows;
  }

  private static List<String> rendered(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> h) {
    return rendered(h.extractOutputValues());
  }

  private static List<String> rendered(List<RowData> records) {
    final var rows = new ArrayList<String>();
    for (var row : records) {
      Assert.assertEquals(7, row.getArity());
      Assert.assertFalse(row.isNullAt(5));
      Assert.assertFalse(row.isNullAt(6));
      Assert.assertTrue(row.getLong(3) >= row.getLong(2));
      rows.add(
          row.getLong(0)
              + "/"
              + row.getTimestamp(1, 3).getMillisecond()
              + "/"
              + row.getLong(2)
              + "/"
              + row.getLong(4));
    }
    return rows;
  }

  private static void assertRows(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> h, String... expected) {
    Assert.assertEquals(List.of(expected), rendered(h));
  }

  private static void assertPeakTimes(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> h, long... expected) {
    final var rows = h.extractOutputValues();
    Assert.assertEquals(expected.length, rows.size() * 2);
    for (int i = 0; i < rows.size(); i++) {
      final var row = rows.get(i);
      Assert.assertFalse(row.isNullAt(5));
      Assert.assertFalse(row.isNullAt(6));
      Assert.assertEquals(expected[i * 2], row.getLong(5));
      Assert.assertEquals(expected[i * 2 + 1], row.getLong(6));
    }
  }

  private static void assertClean(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> h) {
    for (var name : List.of("pcu-pending", "pcu-active", "pcu-expirations", "pcu-aggregate")) {
      try (var keys =
          h.getOperator().getKeyedStateBackend().getKeys(name, VoidNamespace.INSTANCE)) {
        Assert.assertEquals(name, 0, keys.count());
      }
    }
    Assert.assertEquals(0, h.numEventTimeTimers());
    Assert.assertEquals(0, h.numProcessingTimeTimers());
  }
}
