package name.zicat.astatine.functions;

import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonToRowDataConverters;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.SpecializedFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import org.apache.flink.table.types.utils.DataTypeUtils;
import org.apache.flink.util.jackson.JacksonMapperFactory;

import java.util.Optional;

/** Parses JSON into a typed ROW, ARRAY or MAP using Flink's JSON conversion rules. */
public class FromJson extends ScalarFunction implements SpecializedFunction {

    private final LogicalType resultType;
    private final boolean ignoreParseErrors;
    private transient ObjectMapper mapper;
    private transient JsonToRowDataConverters.JsonToRowDataConverter converter;

    public FromJson() {
        this(null, true);
    }

    protected FromJson(LogicalType resultType, boolean ignoreParseErrors) {
        this.resultType = resultType;
        this.ignoreParseErrors = ignoreParseErrors;
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        final var string = InputTypeStrategies.explicit(DataTypes.STRING());
        final var schema = InputTypeStrategies.and(string, InputTypeStrategies.LITERAL);
        final var ignoreErrors =
                InputTypeStrategies.and(
                        InputTypeStrategies.explicit(DataTypes.BOOLEAN()),
                        InputTypeStrategies.LITERAL);
        return TypeInference.newBuilder()
                .inputTypeStrategy(
                        InputTypeStrategies.or(
                                InputTypeStrategies.sequence(string, schema),
                                InputTypeStrategies.sequence(string, schema, ignoreErrors)))
                .outputTypeStrategy(
                        context -> {
                            ignoreParseErrors(context);
                            return Optional.of(
                                    DataTypeUtils.toInternalDataType(resolveType(context)));
                        })
                .build();
    }

    @Override
    public UserDefinedFunction specialize(SpecializedContext context) {
        final CallContext call = context.getCallContext();
        return new FromJson(resolveType(call).getLogicalType(), ignoreParseErrors(call));
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        super.open(context);
        if (resultType == null) {
            throw new IllegalStateException("FROM_JSON must be specialized before evaluation");
        }
        mapper = JacksonMapperFactory.createObjectMapper();
        if (LogicalTypeChecks.hasNested(resultType, t -> t.is(LogicalTypeRoot.DECIMAL))) {
            mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        }
        mapper.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        converter =
                new JsonToRowDataConverters(false, ignoreParseErrors, TimestampFormat.ISO_8601)
                        .createConverter(resultType);
    }

    public Object eval(String json, String schema) {
        return eval(json, schema, ignoreParseErrors);
    }

    public Object eval(String json, String schema, boolean ignoreErrors) {
        if (json == null) {
            return null;
        }
        if (converter == null) {
            throw new IllegalStateException("FROM_JSON must be opened before evaluation");
        }
        try {
            final JsonNode root = mapper.readTree(json);
            if (root == null) {
                throw new IllegalArgumentException("Empty JSON document");
            }
            if (root.isNull()) {
                return null;
            }
            final boolean expectedArray = resultType.is(LogicalTypeRoot.ARRAY);
            if (expectedArray ? !root.isArray() : !root.isObject()) {
                throw new IllegalArgumentException("JSON document does not match the schema");
            }
            return converter.convert(root);
        } catch (Exception e) {
            if (ignoreParseErrors) {
                return null;
            }
            throw new IllegalArgumentException("Failed to parse JSON as " + resultType, e);
        }
    }

    static DataType resolveType(CallContext context) {
        if (!context.isArgumentLiteral(1) || context.isArgumentNull(1)) {
            throw context.newValidationError("FROM_JSON schema must be a non-null string literal");
        }
        final String schema =
                context.getArgumentValue(1, String.class)
                        .orElseThrow(
                                () ->
                                        context.newValidationError(
                                                "FROM_JSON schema must be a string literal"));
        final DataType dataType;
        try {
            dataType = context.getDataTypeFactory().createDataType(schema);
        } catch (Exception e) {
            throw new ValidationException("Invalid FROM_JSON schema: " + schema, e);
        }
        final LogicalType type = dataType.getLogicalType();
        if (!type.is(LogicalTypeRoot.ROW)
                && !type.is(LogicalTypeRoot.ARRAY)
                && !type.is(LogicalTypeRoot.MAP)) {
            throw context.newValidationError("FROM_JSON schema must be a ROW, ARRAY or MAP");
        }
        if (LogicalTypeChecks.hasNested(type, t -> !t.isNullable())) {
            throw context.newValidationError("FROM_JSON schema must not contain NOT NULL types");
        }
        try {
            new JsonToRowDataConverters(false, true, TimestampFormat.ISO_8601)
                    .createConverter(type);
        } catch (Exception e) {
            throw new ValidationException("Unsupported FROM_JSON schema: " + schema, e);
        }
        return dataType;
    }

    static boolean ignoreParseErrors(CallContext context) {
        if (context.getArgumentDataTypes().size() == 2) {
            return true;
        }
        if (!context.isArgumentLiteral(2) || context.isArgumentNull(2)) {
            throw context.newValidationError(
                    "FROM_JSON ignore-parse-errors flag must be a non-null boolean literal");
        }
        return context.getArgumentValue(2, Boolean.class)
                .orElseThrow(
                        () ->
                                context.newValidationError(
                                        "FROM_JSON ignore-parse-errors flag must be a boolean literal"));
    }
}
