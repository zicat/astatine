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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataTypeQueryable;
import org.apache.flink.table.types.logical.RowType;

import java.time.Duration;
import java.util.Arrays;

import static name.zicat.astatine.streaming.sql.parser.utils.Types.fieldsNameTypes;

/** SessionTumbleWindowFunctionFactory. */
public class SessionTumbleWindowFunctionFactory
    implements KeyedProcessFunctionFactory<RowData, RowData, RowData> {

  public static final String IDENTITY = "session_tumble_window";

  public static final ConfigOption<String> OPTION_FIELDS =
      ConfigOptions.key("fields").stringType().defaultValue("");
  public static final ConfigOption<String> OPTION_EVENTTIME =
      ConfigOptions.key("eventtime").stringType().noDefaultValue();
  public static final ConfigOption<String> OPTION_VALUES =
      ConfigOptions.key("values").stringType().defaultValue(null);
  public static final ConfigOption<String> OPTION_TIME_SERIES_NAME =
      ConfigOptions.key("time-series.name").stringType().defaultValue("time_series");
  public static final ConfigOption<String> OPTION_TIME_SERIES_FIELD =
      ConfigOptions.key("time-series.field").stringType().defaultValue(null);
  public static final ConfigOption<Duration> OPTION_SESSION_DURATION =
      ConfigOptions.key("session.duration").durationType().noDefaultValue();
  public static final ConfigOption<Duration> OPTION_DISORDER_MAX_TOLERANCE =
      ConfigOptions.key("disorder.max-tolerance.duration")
          .durationType()
          .defaultValue(Duration.ZERO);

  @Override
  public DataStream<RowData> transform(
      TransformContext context, KeyedStream<RowData, RowData> keyedStream) {
    final var type = (DataTypeQueryable) keyedStream.getType();
    final var rowType = (RowType) type.getDataType().getLogicalType();
    final var keyRowType = Types.toRowType(keyedStream.getKeyType());
    final var function = createFunction(context, rowType, keyRowType);
    return keyedStream
        .process(function)
        .returns(InternalTypeInfo.of(function.returnRowType()))
        .name(IDENTITY);
  }

  SessionTumbleWindowFunction createFunction(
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
    final var eventtimeType = fieldsNameTypes(rowType, context.get(OPTION_EVENTTIME))[0];
    final var timeSeriesField = context.get(OPTION_TIME_SERIES_FIELD);
    return timeSeriesField == null || timeSeriesField.isBlank()
        ? createFunction(context, keyRowType, eventtimeType, fieldNameTypes, valueNameTypes)
        : createCustomTimeSeriesFunction(
            context,
            keyRowType,
            eventtimeType,
            fieldsNameTypes(rowType, timeSeriesField)[0],
            fieldNameTypes,
            valueNameTypes);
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

  private SessionTumbleWindowFunction createFunction(
      TransformContext context,
      RowType keyRowType,
      Types.FieldNameType eventtimeType,
      Types.FieldNameType[] fieldNameTypes,
      Types.FieldNameType[] valueNameTypes) {
    return new SessionTumbleWindowFunction(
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
        Arrays.stream(valueNameTypes)
            .map(Types.FieldNameType::targetRowField)
            .toList()
            .toArray(new RowType.RowField[] {}),
        context.get(OPTION_TIME_SERIES_NAME),
        context.get(OPTION_SESSION_DURATION).toMillis(),
        context.get(OPTION_DISORDER_MAX_TOLERANCE).toMillis());
  }

  private SessionTumbleWindowFunction createCustomTimeSeriesFunction(
      TransformContext context,
      RowType keyRowType,
      Types.FieldNameType eventtimeType,
      Types.FieldNameType timeSeriesFieldType,
      Types.FieldNameType[] fieldNameTypes,
      Types.FieldNameType[] valueNameTypes) {
    return new CustomTimeSeriesFieldSessionTumbleWindowFunction(
        keyRowType,
        eventtimeType.fieldGetter(),
        eventtimeType.targetRowField(),
        timeSeriesFieldType.fieldGetter(),
        timeSeriesFieldType.targetRowField(),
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
        Arrays.stream(valueNameTypes)
            .map(Types.FieldNameType::targetRowField)
            .toList()
            .toArray(new RowType.RowField[] {}),
        context.get(OPTION_TIME_SERIES_NAME),
        context.get(OPTION_SESSION_DURATION).toMillis(),
        context.get(OPTION_DISORDER_MAX_TOLERANCE).toMillis());
  }
}
