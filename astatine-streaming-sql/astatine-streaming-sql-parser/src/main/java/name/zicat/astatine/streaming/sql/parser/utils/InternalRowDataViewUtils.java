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

package name.zicat.astatine.streaming.sql.parser.utils;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.transformations.SourceTransformationWrapper;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.internal.StreamTableEnvironmentImpl;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.operations.DataStreamQueryOperation;
import org.apache.flink.table.operations.ExternalQueryOperation;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.utils.DataTypeUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.stream.IntStream;

import static name.zicat.astatine.streaming.sql.parser.parser.PlusSqlTableEnvironment
        .OPTION_SKIP_INPUT_CONVERSION_OPERATOR;
import static org.apache.flink.table.types.logical.utils.LogicalTypeUtils.removeTimeAttributes;

/** Opt-in input-conversion bypass for compatible internal RowData views. */
public final class InternalRowDataViewUtils {

    private static final Logger LOG = LoggerFactory.getLogger(InternalRowDataViewUtils.class);

    private InternalRowDataViewUtils() {}

    /**
     * Registers a compatible view, or returns false to use normal registration.
     *
     * <p>The caller must supply non-null, INSERT-only RowData records. Nullable fields are supported.
     * Existing upstream watermarks and record timestamps pass through, even without a view watermark.
     *
     * @param tableEnv table environment
     * @param name view name
     * @param stream input stream
     * @param schema view schema, or null to infer it through the normal API
     * @return whether registration bypassed input conversion
     */
    public static boolean tryRegister(
            StreamTableEnvironmentImpl tableEnv,
            String name,
            DataStream<?> stream,
            Schema schema) {
        if (stream.getType().getTypeClass() != RowData.class) {
            return reject(name, "the stream must have an internal RowData row type");
        }
        final LogicalType inputType;
        if (stream.getType() instanceof InternalTypeInfo<?> internalTypeInfo) {
            inputType = internalTypeInfo.toLogicalType();
        } else if (stream.getType() instanceof ExternalTypeInfo<?> externalTypeInfo
                && DataTypeUtils.isInternal(externalTypeInfo.getDataType())) {
            // The standard Table-to-DataStream bridge uses ExternalTypeInfo even for RowData.
            inputType = externalTypeInfo.getDataType().getLogicalType();
        } else {
            return reject(name, "the stream must have a known internal RowData row type");
        }
        if (!(inputType instanceof RowType inputRowType)) {
            return reject(name, "the stream logical type must be a row");
        }

        // Resolve with the normal API, including its execution-environment validation.
        final var externalTable =
                schema == null
                        ? tableEnv.fromDataStream(stream)
                        : tableEnv.fromDataStream(stream, schema);
        if (!(externalTable.getQueryOperation() instanceof ExternalQueryOperation<?> operation)
                || !operation.isTopLevelRecord()) {
            return reject(name, "the schema requires projection or top-level record wrapping");
        }
        final var resolvedSchema = externalTable.getResolvedSchema();
        if (!resolvedSchema.getColumns().stream().allMatch(Column::isPhysical)) {
            return reject(name, "computed or metadata columns require the normal input path");
        }
        final var watermarks = resolvedSchema.getWatermarkSpecs();
        if (!watermarks.isEmpty()
                && (watermarks.size() != 1
                        || !isSourceWatermark(watermarks.get(0).getWatermarkExpression()))) {
            return reject(name, "the watermark must be absent or SOURCE_WATERMARK()");
        }

        // toSourceRowDataType() strips rowtime, causing a CAST Calc when the view is expanded.
        final var viewRowType =
                RowType.of(
                        false,
                        resolvedSchema.getColumnDataTypes().stream()
                                .map(DataType::getLogicalType)
                                .toArray(LogicalType[]::new),
                        resolvedSchema.getColumnNames().toArray(String[]::new));
        if (!removeTimeAttributes(inputRowType.copy(false))
                .equals(removeTimeAttributes(viewRowType.copy(false)))) {
            return reject(name, "the view schema does not match the stream field names and types");
        }

        final var internalStream =
                new SchemaAwareRowDataStream(stream, InternalTypeInfo.of(viewRowType));
        final int[] fieldIndices = IntStream.range(0, viewRowType.getFieldCount()).toArray();
        tableEnv.createTemporaryView(
                name,
                tableEnv.createTable(
                        new DataStreamQueryOperation<>(
                                internalStream, fieldIndices, resolvedSchema)));
        LOG.info(
                "View '{}': {}=true took effect; InputConversionOperator is bypassed. "
                        + "The input must contain non-null, INSERT-only RowData records. "
                        + "Existing upstream watermarks and record timestamps pass through.",
                name,
                OPTION_SKIP_INPUT_CONVERSION_OPERATOR.key());
        return true;
    }

    private static boolean isSourceWatermark(ResolvedExpression expression) {
        if (expression instanceof CallExpression call) {
            return call.getFunctionDefinition() == BuiltInFunctionDefinitions.SOURCE_WATERMARK;
        }
        try {
            // Planner SQL expressions can live in an isolated loader; do not link its classes.
            final Object rexNode =
                    expression.getClass().getMethod("getRexNode").invoke(expression);
            if (rexNode == null) {
                return false;
            }
            final Object operator = rexNode.getClass().getMethod("getOperator").invoke(rexNode);
            return operator != null
                    && operator.getClass().getMethod("getDefinition").invoke(operator)
                            == BuiltInFunctionDefinitions.SOURCE_WATERMARK;
        } catch (ReflectiveOperationException | SecurityException | LinkageError e) {
            LOG.debug("Cannot identify the watermark function without planner dependencies.", e);
            return false;
        }
    }

    private static boolean reject(String name, String reason) {
        LOG.warn(
                "View '{}': {}=true did not take effect: {}. Keeping InputConversionOperator.",
                name,
                OPTION_SKIP_INPUT_CONVERSION_OPERATOR.key(),
                reason);
        return false;
    }

    private static final class SchemaAwareRowDataStream extends DataStream<RowData> {
        private final TypeInformation<RowData> type;

        private SchemaAwareRowDataStream(DataStream<?> stream, TypeInformation<RowData> type) {
            super(stream.getExecutionEnvironment(), isolateTransformation(stream));
            this.type = type;
        }

        @SuppressWarnings("unchecked")
        private static Transformation<RowData> isolateTransformation(DataStream<?> stream) {
            final var input = ((DataStream<RowData>) stream).getTransformation();
            // A virtual wrapper isolates output-type updates without adding a runtime node.
            final var wrapper = new SourceTransformationWrapper<>(input);
            wrapper.setParallelism(input.getParallelism(), input.isParallelismConfigured());
            if (input.getMaxParallelism() > 0) {
                wrapper.setMaxParallelism(input.getMaxParallelism());
            }
            return wrapper;
        }

        @Override
        public TypeInformation<RowData> getType() {
            return type;
        }
    }
}
