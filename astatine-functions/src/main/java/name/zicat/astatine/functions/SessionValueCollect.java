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

package name.zicat.astatine.functions;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.SpecializedFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.utils.DataTypeUtils;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Optional;

/** Decodes a session value series into an array of the literal element type. */
public class SessionValueCollect extends TableFunction<RowData> implements SpecializedFunction {

    private LogicalTypeRoot elementType;
    private transient ValueDecoder decoder;

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .inputTypeStrategy(
                        InputTypeStrategies.sequence(
                                InputTypeStrategies.and(
                                        InputTypeStrategies.explicit(DataTypes.STRING()),
                                        InputTypeStrategies.LITERAL),
                                InputTypeStrategies.explicit(DataTypes.BYTES())))
                .outputTypeStrategy(
                        context ->
                                Optional.of(
                                        DataTypeUtils.toInternalDataType(
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "collect_result",
                                                                DataTypes.ARRAY(
                                                                        resolveType(context)))))))
                .build();
    }

    @Override
    public UserDefinedFunction specialize(SpecializedContext context) {
        final SessionValueCollect function = new SessionValueCollect();
        function.elementType =
                resolveType(context.getCallContext()).getLogicalType().getTypeRoot();
        return function;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        super.open(context);
        if (elementType == null) {
            throw new IllegalStateException(
                    "SESSION_VALUE_COLLECT must be specialized before opening");
        }
        decoder = createDecoder(elementType);
    }

    public void eval(String type, byte[] valueSeries) {
        if (valueSeries == null) {
            return;
        }
        collect(GenericRowData.of(decoder.decode(valueSeries)));
    }

    private static ValueDecoder createDecoder(LogicalTypeRoot elementType) {
        return switch (elementType) {
            case BOOLEAN -> Decoder.BOOLEAN;
            case TINYINT -> Decoder.TINYINT;
            case SMALLINT -> Decoder.SMALLINT;
            case INTEGER -> Decoder.INTEGER;
            case BIGINT -> Decoder.BIGINT;
            case FLOAT -> Decoder.FLOAT;
            case DOUBLE -> Decoder.DOUBLE;
            case CHAR, VARCHAR -> Decoder.STRING;
            case BINARY, VARBINARY -> Decoder.BINARY;
            default -> throw new IllegalStateException("Unsupported session element type: " + elementType);
        };
    }

    private interface ValueDecoder {
        GenericArrayData decode(byte[] valueSeries);
    }

    private enum Decoder implements ValueDecoder {
        BOOLEAN {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final boolean[] result = new boolean[valueSeries.length];
                for (int i = 0; i < result.length; i++) {
                    result[i] = valueSeries[i] == 1;
                }
                return new GenericArrayData(result);
            }
        },
        TINYINT {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                return new GenericArrayData(valueSeries.clone());
            }
        },
        SMALLINT {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final short[] result = new short[elementCount(valueSeries, Short.BYTES)];
                ByteBuffer.wrap(valueSeries).asShortBuffer().get(result);
                return new GenericArrayData(result);
            }
        },
        INTEGER {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final int[] result = new int[elementCount(valueSeries, Integer.BYTES)];
                ByteBuffer.wrap(valueSeries).asIntBuffer().get(result);
                return new GenericArrayData(result);
            }
        },
        BIGINT {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final long[] result = new long[elementCount(valueSeries, Long.BYTES)];
                ByteBuffer.wrap(valueSeries).asLongBuffer().get(result);
                return new GenericArrayData(result);
            }
        },
        FLOAT {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final float[] result = new float[elementCount(valueSeries, Float.BYTES)];
                ByteBuffer.wrap(valueSeries).asFloatBuffer().get(result);
                return new GenericArrayData(result);
            }
        },
        DOUBLE {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final double[] result = new double[elementCount(valueSeries, Double.BYTES)];
                ByteBuffer.wrap(valueSeries).asDoubleBuffer().get(result);
                return new GenericArrayData(result);
            }
        },
        STRING {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final var result = new ArrayList<StringData>();
                final var buffer = ByteBuffer.wrap(valueSeries);
                while (buffer.hasRemaining()) {
                    result.add(StringData.fromBytes(readBytes(buffer)));
                }
                return new GenericArrayData(result.toArray(new StringData[0]));
            }
        },
        BINARY {
            @Override
            public GenericArrayData decode(byte[] valueSeries) {
                final var result = new ArrayList<byte[]>();
                final var buffer = ByteBuffer.wrap(valueSeries);
                while (buffer.hasRemaining()) {
                    result.add(readBytes(buffer));
                }
                return new GenericArrayData(result.toArray(new byte[0][]));
            }
        }
    }

    private static int elementCount(byte[] valueSeries, int width) {
        if (valueSeries.length % width != 0) {
            throw new BufferUnderflowException();
        }
        return valueSeries.length / width;
    }

    private static byte[] readBytes(ByteBuffer buffer) {
        // Lengths use unsigned base-128 encoding, followed by the raw bytes.
        long size = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            final byte value = buffer.get();
            size |= (long) (value & 0x7F) << shift;
            if ((value & 0x80) == 0) {
                if (size > buffer.remaining()) {
                    throw new IllegalArgumentException("Invalid session value length: " + size);
                }
                final byte[] bytes = new byte[(int) size];
                buffer.get(bytes);
                return bytes;
            }
        }
        throw new IllegalArgumentException("Invalid session value length encoding");
    }

    static DataType resolveType(CallContext context) {
        if (!context.isArgumentLiteral(0) || context.isArgumentNull(0)) {
            throw context.newValidationError(
                    "SESSION_VALUE_COLLECT element type must be a non-null string literal");
        }
        final String schema =
                context.getArgumentValue(0, String.class)
                        .orElseThrow(
                                () ->
                                        context.newValidationError(
                                                "SESSION_VALUE_COLLECT element type must be a string literal"));
        final DataType dataType;
        try {
            dataType = context.getDataTypeFactory().createDataType(schema);
        } catch (Exception e) {
            throw new ValidationException(
                    "Invalid SESSION_VALUE_COLLECT element type: " + schema, e);
        }
        return switch (dataType.getLogicalType().getTypeRoot()) {
            case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, CHAR, VARCHAR, BINARY, VARBINARY ->
                    dataType;
            default -> throw context.newValidationError(
                    "Unsupported SESSION_VALUE_COLLECT element type: %s", schema);
        };
    }
}
