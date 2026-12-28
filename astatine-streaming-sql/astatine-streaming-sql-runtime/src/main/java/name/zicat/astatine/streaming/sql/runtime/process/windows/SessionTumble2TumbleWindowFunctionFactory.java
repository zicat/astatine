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

import name.zicat.astatine.streaming.sql.parser.function.KeyedProcessFunctionFactory;
import name.zicat.astatine.streaming.sql.parser.transform.TransformContext;
import name.zicat.astatine.streaming.sql.parser.utils.Types;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataTypeQueryable;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeParser;

import java.io.Serializable;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;

import static name.zicat.astatine.streaming.sql.parser.utils.Types.fieldsNameTypes;

/** SessionTumble2TumbleWindowFunctionFactory. */
public class SessionTumble2TumbleWindowFunctionFactory
    implements KeyedProcessFunctionFactory<RowData, RowData, RowData> {

  public static final String IDENTITY = "session_tumble_2_tumble_window";
  public static final ConfigOption<String> OPTION_FIELDS =
      ConfigOptions.key("fields").stringType().defaultValue("");
  public static final ConfigOption<String> OPTION_VALUES =
      ConfigOptions.key("values").stringType().defaultValue(null);
  public static final ConfigOption<String> OPTION_TIME_SERIES_NAME =
      ConfigOptions.key("time-series.name")
          .stringType()
          .defaultValue(SessionTumbleWindowFunctionFactory.OPTION_TIME_SERIES_NAME.defaultValue());
  public static final ConfigOption<Duration> OPTION_TUMBLE_INTERVAL =
      ConfigOptions.key("tumble.interval").durationType().noDefaultValue();
  public static final ConfigOption<String> OPTION_EVENTTIME =
      ConfigOptions.key("eventtime").stringType().noDefaultValue();
  public static final ConfigOption<Duration> OPTION_SESSION_DURATION =
      ConfigOptions.key("session.duration").durationType().noDefaultValue();
  public static final ConfigOption<String> OPTION_VALUES_ORIGIN_TYPE =
      ConfigOptions.key("values.origin-type").stringType().defaultValue(null);

  @Override
  public DataStream<RowData> transform(
      TransformContext context, KeyedStream<RowData, RowData> keyedStream) {
    final var type = (DataTypeQueryable) keyedStream.getType();
    final var rowType = (RowType) type.getDataType().getLogicalType();

    final var function =
        createFunction(context, rowType, Types.toRowType(keyedStream.getKeyType()));
    return keyedStream
        .process(function)
        .returns(InternalTypeInfo.of(function.returnRowType()))
        .assignTimestampsAndWatermarks(
            new SessionTumble2TumbleWindowWatermarkStrategy(
                context.get(OPTION_SESSION_DURATION).toMillis()))
        .name(IDENTITY);
  }

  SessionTumble2TumbleWindowFunction createFunction(
      TransformContext context, RowType rowType, RowType keyRowType) {
    final var fields = context.get(OPTION_FIELDS);
    final var selectedFields =
        fields.isBlank() ? new Types.FieldNameType[0] : fieldsNameTypes(rowType, fields);
    final var fieldNameTypes =
        Arrays.stream(selectedFields)
            .filter(field -> keyRowType.getFieldIndex(field.getSourceName()) < 0)
            .toArray(Types.FieldNameType[]::new);
    final var values = context.get(OPTION_VALUES);
    final var valueNameTypes =
        values == null || values.isBlank()
            ? new Types.FieldNameType[0]
            : fieldsNameTypes(rowType, context.get(OPTION_VALUES));
    final var timeSeriesType = fieldsNameTypes(rowType, context.get(OPTION_TIME_SERIES_NAME))[0];
    final var eventtimeType = fieldsNameTypes(rowType, context.get(OPTION_EVENTTIME))[0];
    final var tumbleIntervalMs = context.get(OPTION_TUMBLE_INTERVAL).toMillis();
    final var sessionDurationMs = context.get(OPTION_SESSION_DURATION).toMillis();

    final var valuesOriginType = context.get(OPTION_VALUES_ORIGIN_TYPE);
    final var valueOriginTypes =
        valuesOriginType == null
            ? Collections.<LogicalTypeRoot>emptyList()
            : Arrays.stream(valuesOriginType.split(","))
                .map(String::toUpperCase)
                .map(
                    v ->
                        LogicalTypeParser.parse(v, Thread.currentThread().getContextClassLoader())
                            .getTypeRoot())
                .toList();

    return new SessionTumble2TumbleWindowFunction(
        keyRowType,
        eventtimeType.fieldGetter(),
        eventtimeType.targetRowField(),
        Arrays.stream(fieldNameTypes).mapToInt(Types.FieldNameType::getIndex).toArray(),
        Arrays.stream(fieldNameTypes)
            .map(Types.FieldNameType::targetNullableRowField)
            .toList()
            .toArray(new RowType.RowField[] {}),
        Arrays.stream(valueNameTypes).mapToInt(Types.FieldNameType::getIndex).toArray(),
        Arrays.stream(valueNameTypes)
            .map(Types.FieldNameType::targetNullableRowField)
            .toList()
            .toArray(new RowType.RowField[] {}),
        valueOriginTypes,
        timeSeriesType.getIndex(),
        timeSeriesType.targetRowField(),
        tumbleIntervalMs,
        sessionDurationMs);
  }

  @Override
  public KeyedProcessFunction<RowData, RowData, RowData> createKeyedProcess(
      TransformContext context) {
    throw new UnsupportedOperationException();
  }

  @Override
  public TypeInformation<RowData> returns() {
    throw new UnsupportedOperationException();
  }

  @Override
  public String identity() {
    return IDENTITY;
  }

  /** SessionTumble2TumbleWindowWatermarkStrategy. */
  private static class SessionTumble2TumbleWindowWatermarkStrategy
      implements WatermarkStrategy<RowData>, Serializable {

    private final long sessionDuration;

    public SessionTumble2TumbleWindowWatermarkStrategy(long sessionDuration) {
      this.sessionDuration = sessionDuration;
    }

    @Override
    public WatermarkGenerator<RowData> createWatermarkGenerator(
        WatermarkGeneratorSupplier.Context context) {
      return new SessionTumble2TumbleWindowWatermarkGenerator(sessionDuration);
    }
  }

  /** SessionTumble2TumbleWindowWatermarkGenerator. */
  private static class SessionTumble2TumbleWindowWatermarkGenerator
      implements WatermarkGenerator<RowData>, Serializable {

    private transient long currentWatermark = Long.MIN_VALUE;
    private final long sessionDuration;

    public SessionTumble2TumbleWindowWatermarkGenerator(long sessionDuration) {
      this.sessionDuration = sessionDuration;
    }

    @Override
    public void onEvent(RowData event, long eventTimestamp, WatermarkOutput output) {
      if (eventTimestamp != Long.MIN_VALUE) {
        currentWatermark = Math.max(currentWatermark, eventTimestamp - sessionDuration);
      }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      output.emitWatermark(new Watermark(currentWatermark));
    }
  }
}
