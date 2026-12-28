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

import name.zicat.astatine.streaming.sql.runtime.utils.MultiJoinedRowData;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.ListTypeInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.heap.AbstractHeapState;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.UpdatableRowData;
import org.apache.flink.table.data.utils.ProjectedRowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.util.Collector;

import java.util.*;

import static name.zicat.astatine.streaming.sql.runtime.utils.RowUtils.toUpdatable;
import static name.zicat.astatine.streaming.sql.runtime.utils.StateUtils.registerSmallestTimer;
import static name.zicat.astatine.streaming.sql.runtime.utils.StateUtils.registerTimer;
import static org.apache.flink.table.data.RowData.createFieldGetter;
import static org.apache.flink.table.data.TimestampData.fromEpochMillis;

/**
 * SessionTumbleWindowFunction.
 *
 * <p>ValueState Struct:
 *
 * <p>[Non-key Field Rows, ValueSeries Rows, EventTime, TimeSeries, WindowStartTime]. Key fields are
 * reconstructed from the current keyed context when emitting output.
 */
public class SessionTumbleWindowFunction extends KeyedProcessFunction<RowData, RowData, RowData> {

  private static final String LATE_ELEMENTS_DROPPED_METRIC_NAME = "numLateRecordsDropped";
  private static final String DISORDER_COUNTER_METRIC_NAME = "numRecordsDisorder";

  protected final RowData.FieldGetter eventTimeGetter;
  protected final RowType.RowField eventTimeField;
  protected final int[] fieldMapping;
  protected final RowType.RowField[] fieldTypes;
  protected final int[] valueMapping;
  protected final RowType.RowField[] valueFields;
  protected final RowType.RowField[] originalValueFields;

  protected final long sessionMillis;
  protected final int timeSeriesOffset;
  protected final int eventTimeOffset;
  protected final int windowStartOffset;
  protected final int fieldsOffset;
  protected final int valuesOffset;
  protected final long disorderMaxToleranceMillis;
  protected final String timeSeriesFieldName;
  protected final RowType valueStateType;
  private final RowType outputRowType;
  private transient MultiJoinedRowData output;
  protected transient RowData.FieldGetter[] inputValueFieldGetters;
  protected transient List<BytesAggregationFunction> valueHandles;
  protected transient BytesAggregationFunction timeSeriesHandle;
  protected transient int[] fieldInProjectRow;
  protected transient ValueState<RowData> valueState;
  protected transient ValueState<Long> registeredTimer;
  protected transient MapState<Long, List<RowData>> inputState;
  protected transient ProcessableRows processableRows;
  protected transient Counter dropCounter;
  protected transient Counter disorderCounter;
  protected transient boolean isHeapBackend;

  public SessionTumbleWindowFunction(
      RowType keyType,
      RowData.FieldGetter eventTimeGetter,
      RowType.RowField eventTimeField,
      int[] fieldMapping,
      RowType.RowField[] fieldTypes,
      int[] valueMapping,
      RowType.RowField[] valueFields,
      RowType.RowField[] originalValueFields,
      String timeSeriesFieldName,
      long sessionMillis,
      long disorderMaxToleranceMillis) {
    this.eventTimeGetter = eventTimeGetter;
    this.eventTimeField = eventTimeField;
    this.fieldMapping = fieldMapping;
    this.fieldTypes = fieldTypes;
    this.valueMapping = valueMapping;
    this.originalValueFields = originalValueFields;
    this.valueFields = valueFields;
    this.sessionMillis = sessionMillis;
    this.disorderMaxToleranceMillis = disorderMaxToleranceMillis;
    this.timeSeriesFieldName = timeSeriesFieldName;
    this.fieldsOffset = 0;
    this.valuesOffset = fieldTypes.length;
    this.eventTimeOffset = valuesOffset + valueFields.length;
    this.timeSeriesOffset = eventTimeOffset + 1;
    this.windowStartOffset = eventTimeOffset + 2;
    this.valueStateType =
        createReturnRowType(eventTimeField, fieldTypes, valueFields, timeSeriesFieldName);
    final var outputFields = new ArrayList<>(keyType.getFields());
    outputFields.addAll(valueStateType.getFields());
    this.outputRowType = new RowType(outputFields);
  }

  @Override
  public void open(Configuration parameters) throws Exception {
    final var context = getRuntimeContext();
    this.valueState =
        context.getState(
            new ValueStateDescriptor<>("valueState", InternalTypeInfo.of(valueStateType)));
    this.registeredTimer = context.getState(new ValueStateDescriptor<>("timer", Types.LONG));
    inputState =
        context.getMapState(
            new MapStateDescriptor<>(
                "inputState",
                Types.LONG,
                new ListTypeInfo<>(InternalTypeInfo.of(new RowType(inputStateFields())))));
    this.dropCounter = context.getMetricGroup().counter(LATE_ELEMENTS_DROPPED_METRIC_NAME);
    this.disorderCounter = context.getMetricGroup().counter(DISORDER_COUNTER_METRIC_NAME);
    this.processableRows = new ProcessableRows();
    this.output = new MultiJoinedRowData();
    this.fieldInProjectRow = new int[fieldTypes.length];
    for (int i = 0; i < fieldTypes.length; i++) {
      this.fieldInProjectRow[i] = i;
    }
    this.inputValueFieldGetters = new RowData.FieldGetter[originalValueFields.length];
    this.valueHandles = new ArrayList<>(originalValueFields.length);
    final var valueOffset = fieldTypes.length;
    for (int i = 0; i < originalValueFields.length; i++) {
      this.inputValueFieldGetters[i] =
          createFieldGetter(originalValueFields[i].getType(), valueOffset + i);
      this.valueHandles.add(
          BytesAggregationFunction.createAggregationFunction(originalValueFields[i].getType()));
    }
    this.timeSeriesHandle = createTimeSeriesHandle();
    this.isHeapBackend = (registeredTimer instanceof AbstractHeapState);
  }

  @Override
  public void processElement(
      RowData rowData,
      KeyedProcessFunction<RowData, RowData, RowData>.Context context,
      Collector<RowData> collector)
      throws Exception {
    final var eventTimestampData = (TimestampData) eventTimeGetter.getFieldOrNull(rowData);
    if (eventTimestampData == null) {
      return;
    }
    final var timeService = context.timerService();
    final var currentWatermark = timeService.currentWatermark();
    final long eventTime = eventTimestampData.getMillisecond();
    if (currentWatermark != Long.MIN_VALUE
        && eventTime < currentWatermark - disorderMaxToleranceMillis) {
      dropCounter.inc();
      return;
    }
    rowData = projectInputRowData(rowData, eventTimestampData);
    final var oldRowInState = valueState.value();
    var rowInState = oldRowInState;
    if (rowInState == null) {
      if (eventTime < currentWatermark) {
        processDisorderData(
            rowData, eventTimestampData, context.getCurrentKey(), collector, currentWatermark);
      } else {
        putAndRegisterSmallestTimer(rowData, eventTime, timeService);
      }
      return;
    }
    final var delta = eventTime - getStartTime(rowInState);
    if (delta >= sessionMillis) {
      putAndRegisterSmallestTimer(rowData, eventTime, timeService);
    } else if (delta < 0) {
      processDisorderData(
          rowData, eventTimestampData, context.getCurrentKey(), collector, currentWatermark);
    } else {
      // in-order accumulate values and time series directly
      rowInState = accumulateValuesTimeSeries(toUpdatable(rowInState), rowData, eventTimestampData);
      if (!isHeapBackend || oldRowInState != rowInState) {
        valueState.update(rowInState);
      }
    }
  }

  private void processDisorderData(
      RowData rowData,
      TimestampData timestampData,
      RowData key,
      Collector<RowData> collector,
      long watermark) {
    final var eventTime = timestampData.getMillisecond();
    disorderCounter.inc();
    var disorderRow = initStateRowData(rowData, eventTime, eventTime);
    disorderRow = accumulateValuesTimeSeries(disorderRow, rowData, timestampData);
    final long end;
    if (watermark == Long.MIN_VALUE) {
      end = eventTime + sessionMillis;
    } else {
      end = Math.min(watermark, eventTime + sessionMillis);
    }
    collectIfNeed(disorderRow, end, key, collector);
  }

  @Override
  public void onTimer(
      long timestamp,
      KeyedProcessFunction<RowData, RowData, RowData>.OnTimerContext ctx,
      Collector<RowData> out)
      throws Exception {

    final var key = ctx.getCurrentKey();
    final var oldRowInState = valueState.value();
    var updateRow = toUpdatable(oldRowInState);
    if (updateRow != null && getStartTime(updateRow) + sessionMillis == timestamp) {
      if (collectIfNeed(updateRow, timestamp, key, out)) {
        updateRow = initStateRowData(updateRow, timestamp, timestamp);
      } else {
        updateRow = null;
      }
    }

    final var timerService = ctx.timerService();
    final var processableRows = processableSortedRows(timerService.currentWatermark());
    final var processableInputRows = processableRows.processableRows;

    var windowEnd = updateRow != null ? getStartTime(updateRow) + sessionMillis : null;
    for (var entry : processableInputRows) {
      final var eventTime = entry.getKey();
      for (var row : entry.getValue()) {
        if (windowEnd == null) {
          updateRow = initStateRowData(row, eventTime, eventTime);
          windowEnd = eventTime + sessionMillis;
        } else if (windowEnd <= eventTime) {
          final var notEmpty = collectIfNeed(updateRow, windowEnd, key, out);
          if (notEmpty && eventTime < windowEnd + sessionMillis) {
            updateRow = initStateRowData(row, eventTime, windowEnd);
            windowEnd = windowEnd + sessionMillis;
          } else {
            updateRow = initStateRowData(row, eventTime, eventTime);
            windowEnd = eventTime + sessionMillis;
          }
        }
        updateRow = accumulateValuesTimeSeries(updateRow, row, fromEpochMillis(eventTime));
      }
    }

    final var lastUnprocessedTime = processableRows.lastUnprocessedTime;
    if (windowEnd == null && lastUnprocessedTime == Long.MAX_VALUE) {
      cleanUpdateState();
      return;
    }
    final long nextEventTime;
    if (windowEnd == null) {
      nextEventTime = lastUnprocessedTime;
    } else {
      nextEventTime = Math.min(windowEnd, lastUnprocessedTime);
    }
    registerTimer(registeredTimer, nextEventTime, timerService);
    if (!isHeapBackend || oldRowInState != updateRow) {
      valueState.update(updateRow);
    }
  }

  private ProcessableRows processableSortedRows(long watermark) throws Exception {
    final var processableInputRows = new ArrayList<Map.Entry<Long, List<RowData>>>();
    final var it = inputState.entries().iterator();
    var lastUnprocessedTime = Long.MAX_VALUE;
    while (it.hasNext()) {
      final var entry = it.next();
      final var eventTime = entry.getKey();
      if (eventTime > watermark) {
        lastUnprocessedTime = Math.min(lastUnprocessedTime, eventTime);
        continue;
      }
      it.remove();
      processableInputRows.add(entry);
    }
    processableInputRows.sort(Map.Entry.comparingByKey());
    return processableRows.replace(lastUnprocessedTime, processableInputRows);
  }

  protected boolean collectIfNeed(
      UpdatableRowData updatableRow, long timestamp, RowData key, Collector<RowData> out) {
    if (emptyElementInStateRow(updatableRow)) {
      return false;
    }
    updatableRow.setTimestamp(eventTimeOffset, fromEpochMillis(timestamp), 3);
    getValuesTimeSeries(updatableRow);
    out.collect(output.replace(key, updatableRow));
    return true;
  }

  protected UpdatableRowData initStateRowData(RowData rowData, long eventTime, long startTime) {
    final var timestampRow = new GenericRowData(3);
    timestampRow.setField(0, fromEpochMillis(eventTime));
    timestampRow.setField(1, null);
    timestampRow.setField(2, startTime);
    final var valueRow = new GenericRowData(valueFields.length);
    if (rowData instanceof UpdatableRowData updatableRowData
        && updatableRowData.getRow() instanceof MultiJoinedRowData multiJoinedRowData) {
      multiJoinedRowData.replace(1, valueRow);
      multiJoinedRowData.replace(2, timestampRow);
      return new UpdatableRowData(multiJoinedRowData, multiJoinedRowData.getArity());
    }
    final var joinedRowData = new MultiJoinedRowData();
    joinedRowData.replace(
        ProjectedRowData.from(fieldInProjectRow).replaceRow(rowData), valueRow, timestampRow);
    return new UpdatableRowData(joinedRowData, joinedRowData.getArity());
  }

  protected void cleanUpdateState() {
    registeredTimer.clear();
    valueState.clear();
    inputState.clear();
  }

  protected UpdatableRowData accumulateValuesTimeSeries(
      UpdatableRowData rowInState, RowData rowData, TimestampData eventTime) {
    if (emptyElementInStateRow(rowInState)) {
      // Retain the first record's non-key fields for the new window.
      final var preEventTime = rowInState.getTimestamp(eventTimeOffset, 3);
      final var startTime = getStartTime(rowInState);
      rowInState = initStateRowData(rowData, preEventTime.getMillisecond(), startTime);
    }
    rowInState.setTimestamp(eventTimeOffset, eventTime, 3);
    for (int i = 0; i < valueFields.length; i++) {
      final var value = inputValueFieldGetters[i].getFieldOrNull(rowData);
      final var valueOffset = i + valuesOffset;
      final var valueInstate = rowInState.getBinary(valueOffset);
      rowInState.setField(valueOffset, valueHandles.get(i).accumulate(valueInstate, value));
    }
    rowInState.setField(
        timeSeriesOffset,
        timeSeriesHandle.accumulate(
            rowInState.getBinary(timeSeriesOffset), timeSeriesValue(rowData, eventTime)));
    return rowInState;
  }

  private void getValuesTimeSeries(UpdatableRowData rowInState) {
    for (int i = 0; i < valueFields.length; i++) {
      final var valueOffset = i + valuesOffset;
      final var value = rowInState.getBinary(valueOffset);
      rowInState.setField(valueOffset, valueHandles.get(i).output(value));
    }
    rowInState.setField(
        timeSeriesOffset, timeSeriesHandle.output(rowInState.getBinary(timeSeriesOffset)));
  }

  private void putAndRegisterSmallestTimer(
      RowData rowData, long eventTime, TimerService timeService) throws Exception {
    var listRows = inputState.get(eventTime);
    if (listRows == null) {
      listRows = new ArrayList<>();
      inputState.put(eventTime, listRows);
      registerSmallestTimer(registeredTimer, eventTime, timeService);
    }
    listRows.add(rowData);
    if (!isHeapBackend) {
      inputState.put(eventTime, listRows);
    }
  }

  /**
   * project input row data. the order is fields, values, event time.
   *
   * @param rowData rowData
   * @param eventTime eventTime
   * @return RowData
   */
  protected RowData projectInputRowData(RowData rowData, TimestampData eventTime) {
    var eventTimeRow = new GenericRowData(1);
    eventTimeRow.setField(0, eventTime);
    return new MultiJoinedRowData()
        .replace(
            ProjectedRowData.from(fieldMapping).replaceRow(rowData),
            ProjectedRowData.from(valueMapping).replaceRow(rowData),
            eventTimeRow);
  }

  protected Object timeSeriesValue(RowData rowData, TimestampData eventTime) {
    return eventTime;
  }

  protected BytesAggregationFunction createTimeSeriesHandle() {
    return new TimeSeries2BytesAggregationFunction();
  }

  protected List<RowType.RowField> inputStateFields() {
    final var inputFields = new ArrayList<>(Arrays.asList(fieldTypes));
    inputFields.addAll(Arrays.asList(valueFields));
    inputFields.add(eventTimeField);
    return inputFields;
  }

  public RowType returnRowType() {
    return outputRowType;
  }

  private static RowType createReturnRowType(
      RowType.RowField eventTimeField,
      RowType.RowField[] fieldTypes,
      RowType.RowField[] valueFields,
      String timeSeriesFieldName) {
    final var fields = new ArrayList<>(Arrays.asList(fieldTypes));
    for (final RowType.RowField valueField : valueFields) {
      fields.add(new RowType.RowField(valueField.getName(), new VarBinaryType()));
    }
    fields.add(eventTimeField);
    fields.add(new RowType.RowField(timeSeriesFieldName, new VarBinaryType()));
    fields.add(new RowType.RowField("_window_start_timestamp", new BigIntType()));
    return new RowType(fields);
  }

  private Long getStartTime(RowData rowInState) {
    return rowInState.getLong(windowStartOffset);
  }

  public boolean emptyElementInStateRow(RowData rowInState) {
    return timeSeriesHandle.valueSize(rowInState.getBinary(timeSeriesOffset)) == 0;
  }

  /** ProcessableRow. */
  protected static class ProcessableRows {
    public Long lastUnprocessedTime = Long.MAX_VALUE;
    public List<Map.Entry<Long, List<RowData>>> processableRows = Collections.emptyList();

    public ProcessableRows replace(
        Long lastUnprocessedTime, List<Map.Entry<Long, List<RowData>>> processableRows) {
      this.lastUnprocessedTime = lastUnprocessedTime;
      this.processableRows = processableRows;
      return this;
    }
  }
}
