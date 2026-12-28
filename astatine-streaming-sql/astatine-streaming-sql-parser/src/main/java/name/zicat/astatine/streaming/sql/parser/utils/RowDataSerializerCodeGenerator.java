/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package name.zicat.astatine.streaming.sql.parser.utils;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.runtime.generated.CompileUtils;
import org.apache.flink.table.runtime.typeutils.ArrayDataSerializer;
import org.apache.flink.table.runtime.typeutils.MapDataSerializer;
import org.apache.flink.table.runtime.typeutils.RawValueDataSerializer;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.DistinctType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.util.FlinkRuntimeException;

import java.io.IOException;

import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getFieldCount;
import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getPrecision;
import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getScale;

/** Generates a binary RowData converter with optional source-field projection. */
public final class RowDataSerializerCodeGenerator {

  private static final String CLASS_NAME = "AstatineGeneratedRowDataConverter";
  private static final String PACKAGE_NAME =
      RowDataSerializerCodeGenerator.class.getPackage().getName();
  private static final int FIELDS_PER_METHOD = 64;

  /** Converts a row to a reusable binary row. */
  public interface BinaryRowDataConverter {

    BinaryRowData toBinaryRow(RowData row) throws IOException;
  }

  public static BinaryRowDataConverter createConverter(
      String code, TypeSerializer<?>[] fieldSerializers) {
    return createConverter(code, fieldSerializers, null);
  }

  public static BinaryRowDataConverter createConverter(
      String code, TypeSerializer<?>[] fieldSerializers, int[] projectMapping) {
    Class<BinaryRowDataConverter> converterClass =
        CompileUtils.compile(
            RowDataSerializerCodeGenerator.class.getClassLoader(),
            PACKAGE_NAME + "." + CLASS_NAME,
            code);
    try {
      return converterClass
          .getConstructor(TypeSerializer[].class, int[].class)
          .newInstance(fieldSerializers, projectMapping);
    } catch (ReflectiveOperationException e) {
      throw new FlinkRuntimeException("Could not instantiate binary row converter.", e);
    }
  }

  public static String generateCode(
      LogicalType[] types, boolean checkSchemaNull, int[] projectMapping) {
    if (projectMapping != null && projectMapping.length != types.length) {
      throw new IllegalArgumentException(
          "Projection length must match type length: "
              + (projectMapping.length)
              + " != "
              + types.length);
    }

    StringBuilder code = new StringBuilder();
    code.append("package ")
        .append(PACKAGE_NAME)
        .append(";\n")
        .append("import ")
        .append(TypeSerializer.class.getCanonicalName())
        .append(";\n")
        .append("import ")
        .append(RowData.class.getCanonicalName())
        .append(";\n")
        .append("import ")
        .append(BinaryRowData.class.getCanonicalName())
        .append(";\n")
        .append("import ")
        .append(BinaryRowWriter.class.getCanonicalName())
        .append(";\n")
        .append("public final class ")
        .append(CLASS_NAME)
        .append(" implements ")
        .append(BinaryRowDataConverter.class.getCanonicalName())
        .append(" {\n")
        .append("private final TypeSerializer[] serializers;\n")
        .append("private final int[] projectMapping;\n")
        .append("private BinaryRowData reuseRow;\n")
        .append("private BinaryRowWriter writer;\n")
        .append("public ")
        .append(CLASS_NAME)
        .append("(TypeSerializer[] serializers, int[] projectMapping) {\n")
        .append("this.serializers = serializers;\n")
        .append("this.projectMapping = projectMapping;\n}\n")
        .append("public BinaryRowData toBinaryRow(RowData row) {\n")
        .append(
            "if (row instanceof BinaryRowData && projectMapping == null) { return (BinaryRowData)"
                + " row; }\n")
        .append("if (reuseRow == null) {\n")
        .append("reuseRow = new BinaryRowData(")
        .append(types.length)
        .append(");\n")
        .append("writer = new BinaryRowWriter(reuseRow);\n}\n")
        .append("writer.reset();\n")
        .append("writer.writeRowKind(row.getRowKind());\n");

    if (types.length > FIELDS_PER_METHOD) {
      for (int start = 0; start < types.length; start += FIELDS_PER_METHOD) {
        code.append("writeFields").append(start).append("(row);\n");
      }
    } else {
      appendFields(code, types, 0, types.length, checkSchemaNull, projectMapping);
    }
    code.append("writer.complete();\nreturn reuseRow;\n}\n");

    if (types.length > FIELDS_PER_METHOD) {
      for (int start = 0; start < types.length; start += FIELDS_PER_METHOD) {
        code.append("private void writeFields").append(start).append("(RowData row) {\n");
        appendFields(
            code,
            types,
            start,
            Math.min(start + FIELDS_PER_METHOD, types.length),
            checkSchemaNull,
            projectMapping);
        code.append("}\n");
      }
    }
    return code.append("}\n").toString();
  }

  private static void appendFields(
      StringBuilder code,
      LogicalType[] types,
      int start,
      int end,
      boolean checkSchemaNull,
      int[] projectMapping) {
    for (int i = start; i < end; i++) {
      int sourceIndex = projectMapping == null ? i : projectMapping[i];
      if (checkSchemaNull && !types[i].isNullable()) {
        code.append(fieldWrite(types[i], i, sourceIndex)).append('\n');
        continue;
      }
      code.append("if (row.isNullAt(")
          .append(sourceIndex)
          .append(")) {\n")
          .append("writer.setNullAt(")
          .append(i)
          .append(");\n")
          .append("} else {\n")
          .append(fieldWrite(types[i], i, sourceIndex))
          .append("\n}\n");
    }
  }

  private static String fieldWrite(LogicalType type, int outputIndex, int sourceIndex) {
    return switch (type.getTypeRoot()) {
      case BOOLEAN -> write("Boolean", outputIndex, sourceIndex);
      case TINYINT -> write("Byte", outputIndex, sourceIndex);
      case SMALLINT -> write("Short", outputIndex, sourceIndex);
      case INTEGER, DATE, TIME_WITHOUT_TIME_ZONE, INTERVAL_YEAR_MONTH ->
          write("Int", outputIndex, sourceIndex);
      case BIGINT, INTERVAL_DAY_TIME -> write("Long", outputIndex, sourceIndex);
      case FLOAT -> write("Float", outputIndex, sourceIndex);
      case DOUBLE -> write("Double", outputIndex, sourceIndex);
      case CHAR, VARCHAR -> write("String", outputIndex, sourceIndex);
      case BINARY, VARBINARY -> write("Binary", outputIndex, sourceIndex);
      case DECIMAL ->
          "writer.writeDecimal("
              + outputIndex
              + ", row.getDecimal("
              + sourceIndex
              + ", "
              + getPrecision(type)
              + ", "
              + getScale(type)
              + "), "
              + getPrecision(type)
              + ");";
      case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE ->
          "writer.writeTimestamp("
              + outputIndex
              + ", row.getTimestamp("
              + sourceIndex
              + ", "
              + getPrecision(type)
              + "), "
              + getPrecision(type)
              + ");";
      case ARRAY ->
          writeWithSerializer(
              "Array", "row.getArray(" + sourceIndex + ")", outputIndex, ArrayDataSerializer.class);
      case MAP, MULTISET ->
          writeWithSerializer(
              "Map", "row.getMap(" + sourceIndex + ")", outputIndex, MapDataSerializer.class);
      case ROW, STRUCTURED_TYPE ->
          writeWithSerializer(
              "Row",
              "row.getRow(" + sourceIndex + ", " + getFieldCount(type) + ")",
              outputIndex,
              RowDataSerializer.class);
      case RAW ->
          writeWithSerializer(
              "RawValue",
              "row.getRawValue(" + sourceIndex + ")",
              outputIndex,
              RawValueDataSerializer.class);
      case DISTINCT_TYPE ->
          fieldWrite(((DistinctType) type).getSourceType(), outputIndex, sourceIndex);
      default -> throw new UnsupportedOperationException("Not support type: " + type);
    };
  }

  private static String write(String method, int outputIndex, int sourceIndex) {
    return "writer.write"
        + method
        + "("
        + outputIndex
        + ", row.get"
        + method
        + "("
        + sourceIndex
        + "));";
  }

  private static String writeWithSerializer(
      String method, String getter, int outputIndex, Class<?> serializerClass) {
    return "writer.write"
        + method
        + "("
        + outputIndex
        + ", "
        + getter
        + ", ("
        + serializerClass.getCanonicalName()
        + ") serializers["
        + outputIndex
        + "]);";
  }

  private RowDataSerializerCodeGenerator() {}
}
