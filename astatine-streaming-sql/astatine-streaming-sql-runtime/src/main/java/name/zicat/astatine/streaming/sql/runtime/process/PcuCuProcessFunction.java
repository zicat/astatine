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

import static name.zicat.astatine.streaming.sql.runtime.utils.RowUtils.toUpdatable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import name.zicat.astatine.streaming.sql.parser.function.RowDataKeyByFieldsSelectorFunctionFactory.RowDataKeySelector;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.heap.AbstractHeapState;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.UpdatableRowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.data.utils.ProjectedRowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

/**
 * Replays records in event-time order. Windows are [start, end), output time is end - 1, and CU is
 * measured at end before records timestamped end. Timers fire at the first aligned boundary
 * strictly after logical event time. Each callback replays original timestamps, including
 * expirations and window boundaries, without rounding the calculation.
 */
public class PcuCuProcessFunction extends KeyedProcessFunction<RowData, RowData, RowData> {

  private static final int OUTPUT_TIME_INDEX = 0;
  private static final int PEAK_INDEX = 1;
  private static final int LIFETIME_PEAK_INDEX = 2;
  private static final int CURRENT_INDEX = 3;
  private static final int PEAK_TIME_INDEX = 4;
  private static final int LIFETIME_PEAK_TIME_INDEX = 5;
  private static final int CLEANUP_INDEX = 6;

  private final RowType subKeyType;
  private final RowType returnType;
  private final RowType aggregateType;
  private final int[] subKeys;
  private final int timeIndex;
  private final int statusIndex;
  private final long interval;
  private final long timerInterval;
  private final long keyTtl;
  private final long subKeyTtl;

  private transient MapState<Long, List<RowData>> pending;
  private transient MapState<RowData, Long> active;
  private transient MapState<Long, Map<RowData, Long>> expirations;
  private transient ValueState<RowData> aggregate;
  private transient RowDataKeySelector subKeySelector;
  private transient JoinedRowData output;
  private transient ProjectedRowData outputFields;
  private transient Counter dropped;
  private transient boolean isHeapBackend;

  public PcuCuProcessFunction(
      RowType inputType,
      int[] subKeys,
      int timeIndex,
      int statusIndex,
      RowType returnType,
      long interval,
      long timerInterval,
      long subKeyTtl,
      long keyTtl) {
    if (interval <= 0 || timerInterval <= 0 || subKeyTtl <= 0) {
      throw new IllegalArgumentException(
          "interval, timer.interval and ttl.sub-key must be positive");
    }
    if (keyTtl < 0) {
      throw new IllegalArgumentException("ttl.key must be non-negative");
    }
    this.subKeys = subKeys.clone();
    this.timeIndex = timeIndex;
    this.statusIndex = statusIndex;
    this.returnType = returnType;
    final var aggregateTypes =
        new ArrayList<>(
            returnType
                .getChildren()
                .subList(returnType.getFieldCount() - 6, returnType.getFieldCount()));
    aggregateTypes.add(new BigIntType());
    this.aggregateType = RowType.of(aggregateTypes.toArray(new LogicalType[0]));
    this.interval = interval;
    this.timerInterval = timerInterval;
    this.keyTtl = keyTtl;
    this.subKeyTtl = subKeyTtl;
    this.subKeyType = projectType(inputType, subKeys);
  }

  private static RowType projectType(RowType type, int[] fields) {
    return new RowType(Arrays.stream(fields).mapToObj(type.getFields()::get).toList());
  }

  @Override
  public void open(Configuration parameters) throws Exception {
    final var context = getRuntimeContext();
    final var subType = InternalTypeInfo.of(subKeyType);
    final var pendingType =
        RowType.of(
            new LogicalType[] {subKeyType, new IntType(false), new BigIntType(false)},
            new String[] {"sub_key", "status", "event_time"});
    pending =
        context.getMapState(
            new MapStateDescriptor<>(
                "pcu-pending", Types.LONG, Types.LIST(InternalTypeInfo.of(pendingType))));
    active = context.getMapState(new MapStateDescriptor<>("pcu-active", subType, Types.LONG));
    expirations =
        context.getMapState(
            new MapStateDescriptor<>(
                "pcu-expirations", Types.LONG, Types.MAP(subType, Types.LONG)));
    aggregate =
        context.getState(
            new ValueStateDescriptor<>("pcu-aggregate", InternalTypeInfo.of(aggregateType)));
    isHeapBackend = aggregate instanceof AbstractHeapState;
    subKeySelector =
        new RowDataKeySelector(subKeyType.getChildren().toArray(new LogicalType[0]), subKeys);
    output = new JoinedRowData();
    outputFields = ProjectedRowData.from(new int[] {0, 1, 2, 3, 4, 5});
    dropped = context.getMetricGroup().counter("numLateRecordsDropped");
  }

  @Override
  public void processElement(RowData row, Context ctx, Collector<RowData> out) throws Exception {
    if (row.isNullAt(timeIndex) || row.isNullAt(statusIndex)) {
      dropped.inc();
      return;
    }
    final long time = row.getTimestamp(timeIndex, 3).getMillisecond();
    if (time <= ctx.timerService().currentWatermark()) {
      dropped.inc();
      return;
    }
    final long timer = timerTime(time);
    var rows = pending.get(timer);
    final boolean newTime = rows == null;
    if (newTime) {
      rows = new ArrayList<>();
    }
    // The copied subkey does not retain the input row or its other fields.
    rows.add(GenericRowData.of(subKeySelector.getKey(row), row.getInt(statusIndex), time));
    if (newTime || !isHeapBackend) {
      pending.put(timer, rows);
    }
    if (newTime) {
      ctx.timerService().registerEventTimeTimer(timer);
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext ctx, Collector<RowData> out) throws Exception {
    final var timers = ctx.timerService();
    final var previousState = aggregate.value();
    // Reuse an existing wrapper so heap state never accumulates update layers.
    var state = toUpdatable(previousState);
    final var batch =
        new Batch(
            timestamp,
            timers,
            state == null || state.isNullAt(CLEANUP_INDEX) ? null : state.getLong(CLEANUP_INDEX));
    var rows = pending.get(timestamp);
    if (rows == null) {
      rows = List.of();
    } else {
      pending.remove(timestamp);
      // List.sort is stable: arrival order is retained within an exact event timestamp.
      rows.sort(Comparator.comparingLong(this::eventTime));
    }
    int position = 0;
    while (position < rows.size()
        || !batch.due.isEmpty()
        || (state != null && batch.controlTime(state) < timestamp)) {
      long time = position < rows.size() ? eventTime(rows.get(position)) : Long.MAX_VALUE;
      if (!batch.due.isEmpty()) {
        time = Math.min(time, batch.due.firstKey());
      }
      if (state != null && batch.controlTime(state) < timestamp) {
        time = Math.min(time, batch.controlTime(state));
      }
      batch.expire(time, state);
      if (state != null && Objects.equals(batch.cleanupTime, time)) {
        // CU is already zero; future pending records belong to a new lifecycle.
        state = null;
        batch.cleanupTime = null;
      } else if (state != null && windowEnd(state) == time && batch.cleanupTime == null) {
        final long current = state.getLong(CURRENT_INDEX);
        out.collect(output.replace(ctx.getCurrentKey(), outputFields.replaceRow(state)));
        if (current == 0) {
          if (keyTtl == 0) {
            state = null;
          } else {
            batch.cleanupTime = Math.addExact(time, keyTtl);
            batch.register(batch.cleanupTime);
          }
        } else {
          final long next = Math.addExact(time, interval);
          state.setField(OUTPUT_TIME_INDEX, TimestampData.fromEpochMillis(next - 1));
          state.setField(PEAK_INDEX, current);
          state.setField(PEAK_TIME_INDEX, time);
          batch.register(next);
        }
      }
      final int first = position;
      while (position < rows.size() && eventTime(rows.get(position)) == time) {
        state = batch.apply(rows.get(position++), time, state);
      }
      if (position != first && state != null) {
        // Same-time changes are simultaneous for PCU, not per-record transient counts.
        final long current = state.getLong(CURRENT_INDEX);
        if (current > state.getLong(PEAK_INDEX)) {
          state.setField(PEAK_INDEX, current);
          state.setField(PEAK_TIME_INDEX, time);
        }
        if (current > state.getLong(LIFETIME_PEAK_INDEX)) {
          state.setField(LIFETIME_PEAK_INDEX, current);
          state.setField(LIFETIME_PEAK_TIME_INDEX, time);
        }
      }
    }
    batch.flush(state);
    if (state == null) {
      if (previousState != null) {
        aggregate.clear();
      }
    } else {
      state.setField(CLEANUP_INDEX, batch.cleanupTime);
      if (!isHeapBackend || state != previousState) {
        // New rows and wrappers created after restore must also be installed in heap state.
        aggregate.update(state);
      }
    }
  }

  /** Caches are scoped to one key and aligned time bucket, never across timer callbacks. */
  private final class Batch {
    private final long timestamp;
    private final TimerService timers;
    private final Map<RowData, Activity> activities = new HashMap<>();
    private final Map<Long, ExpiryBucket> buckets = new HashMap<>();
    private final TreeMap<Long, List<RowData>> due = new TreeMap<>();
    private final HashSet<Long> obsoleteTimers = new HashSet<>();
    private Long cleanupTime;

    private Batch(long timestamp, TimerService timers, Long cleanupTime) throws Exception {
      this.timestamp = timestamp;
      this.timers = timers;
      this.cleanupTime = cleanupTime;
      for (var entry : bucket(timestamp).keys.entrySet()) {
        schedule(entry.getKey(), entry.getValue());
      }
    }

    private UpdatableRowData apply(RowData row, long time, UpdatableRowData state)
        throws Exception {
      final var key = row.getRow(0, subKeyType.getFieldCount());
      var activity = activities.get(key);
      if (activity == null) {
        activity = new Activity(active.get(key));
        activities.put(key, activity);
      }
      if (row.getInt(1) == 1) {
        if (activity.expiry != null) {
          bucket(timerTime(activity.expiry)).keys.remove(key);
          activity.expiry = null;
          state.setField(CURRENT_INDEX, state.getLong(CURRENT_INDEX) - 1);
        }
        return state;
      }
      final long expiry = Math.addExact(time, subKeyTtl);
      if (activity.expiry != null && activity.expiry == expiry) {
        return state;
      }
      final long timer = timerTime(expiry);
      if (activity.expiry != null) {
        final long previousTimer = timerTime(activity.expiry);
        if (previousTimer != timer) {
          bucket(previousTimer).keys.remove(key);
        }
      }
      if (state == null) {
        final long end = nextWindow(time);
        final var initial =
            GenericRowData.of(TimestampData.fromEpochMillis(end - 1), 0L, 0L, 0L, time, time, null);
        state = toUpdatable(initial);
        register(end);
      } else if (cleanupTime != null) {
        obsoleteTimers.add(timerTime(cleanupTime));
        cleanupTime = null;
        final long end = nextWindow(time);
        state.setField(OUTPUT_TIME_INDEX, TimestampData.fromEpochMillis(end - 1));
        state.setField(PEAK_INDEX, 0L);
        state.setField(PEAK_TIME_INDEX, time);
        register(end);
      }
      if (activity.expiry == null) {
        state.setField(CURRENT_INDEX, state.getLong(CURRENT_INDEX) + 1);
      }
      bucket(timer).keys.put(key, expiry);
      if (timer == timestamp) {
        schedule(key, expiry);
      }
      activity.expiry = expiry;
      return state;
    }

    private void schedule(RowData key, long expiry) {
      due.computeIfAbsent(expiry, ignored -> new ArrayList<>()).add(key);
    }

    private void expire(long time, UpdatableRowData state) {
      final var keys = due.remove(time);
      if (keys == null) {
        return;
      }
      final var bucket = buckets.get(timestamp);
      for (var key : keys) {
        if (!Objects.equals(bucket.keys.get(key), time)) {
          continue;
        }
        bucket.keys.remove(key);
        // The expiry index supplies the original value without another active.get.
        var activity = activities.computeIfAbsent(key, k -> new Activity(time));
        activity.expiry = null;
        state.setField(CURRENT_INDEX, state.getLong(CURRENT_INDEX) - 1);
      }
    }

    private void register(long time) {
      final long timer = timerTime(time);
      if (timer > timestamp) {
        timers.registerEventTimeTimer(timer);
      }
    }

    private long controlTime(RowData state) {
      return cleanupTime == null ? windowEnd(state) : cleanupTime;
    }

    private ExpiryBucket bucket(long timer) throws Exception {
      var bucket = buckets.get(timer);
      if (bucket == null) {
        bucket = new ExpiryBucket(expirations.get(timer));
        buckets.put(timer, bucket);
      }
      return bucket;
    }

    private void flush(UpdatableRowData state) throws Exception {
      for (var entry : activities.entrySet()) {
        final var activity = entry.getValue();
        if (!Objects.equals(activity.previous, activity.expiry)) {
          if (activity.expiry == null) {
            active.remove(entry.getKey());
          } else {
            active.put(entry.getKey(), activity.expiry);
          }
        }
      }
      for (var entry : buckets.entrySet()) {
        final long timer = entry.getKey();
        final var bucket = entry.getValue();
        if (bucket.keys.isEmpty()) {
          if (!bucket.isNew) {
            expirations.remove(timer);
            obsoleteTimers.add(timer);
          }
        } else {
          if (bucket.isNew || !isHeapBackend) {
            expirations.put(timer, bucket.keys);
          }
          if (bucket.isNew && timer > timestamp) {
            timers.registerEventTimeTimer(timer);
          }
        }
      }
      for (long timer : obsoleteTimers) {
        // Input, entity expiry and lifecycle control may share this physical timer.
        if (timer > timestamp
            && (state == null || timerTime(controlTime(state)) != timer)
            && !pending.contains(timer)
            && !expirations.contains(timer)) {
          timers.deleteEventTimeTimer(timer);
        }
      }
    }
  }

  private static final class Activity {
    private final Long previous;
    private Long expiry;

    private Activity(Long expiry) {
      this.previous = expiry;
      this.expiry = expiry;
    }
  }

  private static final class ExpiryBucket {
    private final boolean isNew;
    private final Map<RowData, Long> keys;

    private ExpiryBucket(Map<RowData, Long> keys) {
      this.isNew = keys == null;
      this.keys = isNew ? new HashMap<>() : keys;
    }
  }

  private long windowEnd(RowData state) {
    return Math.addExact(state.getTimestamp(OUTPUT_TIME_INDEX, 3).getMillisecond(), 1);
  }

  private long nextWindow(long time) {
    return Math.addExact(Math.subtractExact(time, Math.floorMod(time, interval)), interval);
  }

  private long eventTime(RowData row) {
    return row.getLong(2);
  }

  private long timerTime(long time) {
    return Math.addExact(time, timerInterval - Math.floorMod(time, timerInterval));
  }

  public RowType returnRowType() {
    return returnType;
  }
}
