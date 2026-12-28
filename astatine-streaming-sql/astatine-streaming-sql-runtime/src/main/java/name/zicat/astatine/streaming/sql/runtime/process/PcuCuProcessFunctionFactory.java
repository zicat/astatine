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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import name.zicat.astatine.streaming.sql.parser.function.KeyedProcessFunctionFactory;
import name.zicat.astatine.streaming.sql.parser.transform.TransformContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataTypeQueryable;
import org.apache.flink.table.types.logical.*;

/** Creates event-time distinct concurrency and peak concurrency operators. */
public class PcuCuProcessFunctionFactory
    implements KeyedProcessFunctionFactory<RowData, RowData, RowData> {

  private static final ConfigOption<String> SUB_KEYS = stringOption("field.input.sub-key");
  private static final ConfigOption<String> INPUT_TIME = stringOption("field.input.eventtime");
  private static final ConfigOption<String> INPUT_STATE = stringOption("field.input.state");
  private static final ConfigOption<String> OUTPUT_FIELDS = stringOption("field.output.fields");
  private static final ConfigOption<String> OUTPUT_TIME = stringOption("field.output.eventtime");
  private static final ConfigOption<String> OUTPUT_INTERVAL_PCU =
      stringOption("field.output.interval-pcu");
  private static final ConfigOption<String> OUTPUT_LIFETIME_PCU =
      stringOption("field.output.lifetime-pcu");
  private static final ConfigOption<String> OUTPUT_CU = stringOption("field.output.cu");
  private static final ConfigOption<String> OUTPUT_INTERVAL_PCU_TIME =
      ConfigOptions.key("field.output.interval-pcu-eventime")
          .stringType()
          .defaultValue("interval_pcu_eventtime");
  private static final ConfigOption<String> OUTPUT_LIFETIME_PCU_TIME =
      ConfigOptions.key("field.output.lifetime-pcu-eventime")
          .stringType()
          .defaultValue("lifetime_pcu_eventtime");
  private static final ConfigOption<Duration> INTERVAL =
      ConfigOptions.key("interval").durationType().noDefaultValue();
  private static final ConfigOption<Duration> TIMER_INTERVAL =
      ConfigOptions.key("timer.interval").durationType().defaultValue(Duration.ofSeconds(1));
  private static final ConfigOption<Duration> KEY_TTL =
      ConfigOptions.key("ttl.key").durationType().defaultValue(Duration.ZERO);
  private static final ConfigOption<Duration> SUB_KEY_TTL =
      ConfigOptions.key("ttl.sub-key").durationType().noDefaultValue();

  @Override
  public DataStream<RowData> transform(
      TransformContext context, KeyedStream<RowData, RowData> keyedStream) {
    final var inputType =
        (RowType) ((DataTypeQueryable) keyedStream.getType()).getDataType().getLogicalType();
    final var keyType = keyedStream.getKeyType();
    if (!RowData.class.isAssignableFrom(keyType.getTypeClass())
        || !(keyType instanceof DataTypeQueryable keySchema)
        || !(keySchema.getDataType().getLogicalType() instanceof RowType keyRowType)) {
      throw new IllegalArgumentException("pcu_cu requires a RowData key with RowType metadata");
    }
    final var function = createFunction(context, inputType, keyRowType);
    return keyedStream
        .process(function)
        .returns(InternalTypeInfo.of(function.returnRowType()))
        .name(identity());
  }

  public PcuCuProcessFunction createFunction(
      TransformContext context, RowType inputType, RowType keyType) {
    if (context.getOptional(OUTPUT_FIELDS).isPresent()) {
      throw new IllegalArgumentException(
          "field.output.fields is not supported; output dimensions are the key fields");
    }
    final var subKeys = fields(inputType, context.get(SUB_KEYS), "field.input.sub-key");
    final int time = field(inputType, context.get(INPUT_TIME), "field.input.eventtime");
    final int status = field(inputType, context.get(INPUT_STATE), "field.input.state");
    final var timeType = inputType.getTypeAt(time);
    if (!(timeType instanceof TimestampType timestamp && timestamp.getPrecision() == 3)
        && !(timeType instanceof LocalZonedTimestampType timestampLtz
            && timestampLtz.getPrecision() == 3)) {
      throw new IllegalArgumentException(
          "field.input.eventtime must be TIMESTAMP(3) or TIMESTAMP_LTZ(3)");
    }
    if (inputType.getTypeAt(status).getTypeRoot() != LogicalTypeRoot.INTEGER) {
      throw new IllegalArgumentException("field.input.state must be INT");
    }
    final var result = new ArrayList<>(keyType.getFields());
    result.add(
        new RowType.RowField(
            name(
                context.getOptional(OUTPUT_TIME).orElse(inputType.getFields().get(time).getName()),
                "field.output.eventtime"),
            timeType instanceof LocalZonedTimestampType
                ? new LocalZonedTimestampType(false, 3)
                : new TimestampType(false, 3)));
    result.add(
        new RowType.RowField(
            name(context.get(OUTPUT_INTERVAL_PCU), "field.output.interval-pcu"),
            new BigIntType(false)));
    result.add(
        new RowType.RowField(
            name(context.get(OUTPUT_LIFETIME_PCU), "field.output.lifetime-pcu"),
            new BigIntType(false)));
    result.add(
        new RowType.RowField(
            name(context.get(OUTPUT_CU), "field.output.cu"), new BigIntType(false)));
    result.add(
        new RowType.RowField(
            name(context.get(OUTPUT_INTERVAL_PCU_TIME), "field.output.interval-pcu-eventime"),
            new BigIntType(false)));
    result.add(
        new RowType.RowField(
            name(context.get(OUTPUT_LIFETIME_PCU_TIME), "field.output.lifetime-pcu-eventime"),
            new BigIntType(false)));
    if (result.stream().map(RowType.RowField::getName).distinct().count() != result.size()) {
      throw new IllegalArgumentException("Output field names must be distinct");
    }
    return new PcuCuProcessFunction(
        inputType,
        subKeys,
        time,
        status,
        new RowType(result),
        millis(context.get(INTERVAL), "interval"),
        millis(context.get(TIMER_INTERVAL), "timer.interval"),
        millis(context.get(SUB_KEY_TTL), "ttl.sub-key"),
        millis(context.get(KEY_TTL), "ttl.key", 0));
  }

  private static long millis(Duration duration, String option) {
    return millis(duration, option, 1);
  }

  private static long millis(Duration duration, String option, long minimum) {
    if (duration == null
        || duration.isNegative()
        || duration.toMillis() < minimum
        || !duration.equals(Duration.ofMillis(duration.toMillis()))) {
      throw new IllegalArgumentException(
          option
              + " must be a "
              + (minimum == 0 ? "non-negative" : "positive")
              + " whole number of milliseconds");
    }
    return duration.toMillis();
  }

  private static int[] fields(RowType type, String value, String option) {
    final var names = name(value, option).split(",", -1);
    final var seen = new HashSet<String>();
    return Arrays.stream(names)
        .map(String::trim)
        .mapToInt(
            n -> {
              if (!seen.add(n)) {
                throw new IllegalArgumentException("Duplicate " + option + " field: " + n);
              }
              return field(type, n, option);
            })
        .toArray();
  }

  private static int field(RowType type, String value, String option) {
    final var n = name(value, option);
    final int index = type.getFieldIndex(n);
    if (index < 0) {
      throw new IllegalArgumentException("Unknown " + option + " field: " + n);
    }
    return index;
  }

  private static String name(String value, String option) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(option + " must be configured and non-blank");
    }
    return value.trim();
  }

  private static ConfigOption<String> stringOption(String key) {
    return ConfigOptions.key(key).stringType().noDefaultValue();
  }

  @Override
  public KeyedProcessFunction<RowData, RowData, RowData> createKeyedProcess(
      TransformContext context) {
    throw new UnsupportedOperationException("Input schema is required; use transform");
  }

  @Override
  public TypeInformation<RowData> returns() {
    throw new UnsupportedOperationException("Output schema depends on configuration");
  }

  @Override
  public String identity() {
    return "pcu_cu";
  }
}
