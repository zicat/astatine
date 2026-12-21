package name.zicat.astatine.functions;

import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.SpecializedFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

/** Parses one JSON object and emits its fields as one table-function row. */
public class FromJsonTable extends TableFunction<RowData> implements SpecializedFunction {

    protected final FromJson parser;

    public FromJsonTable() {
        this(new FromJson());
    }

    protected FromJsonTable(FromJson parser) {
        this.parser = parser;
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        final TypeInference scalar = parser.getTypeInference(typeFactory);
        return TypeInference.newBuilder()
                .inputTypeStrategy(scalar.getInputTypeStrategy())
                .outputTypeStrategy(
                        context ->
                                scalar.getOutputTypeStrategy()
                                        .inferType(context)
                                        .map(
                                                type -> {
                                                    if (!type.getLogicalType()
                                                            .is(LogicalTypeRoot.ROW)) {
                                                        throw context.newValidationError(
                                                                "FROM_JSON_TABLE schema must be a ROW");
                                                    }
                                                    return type;
                                                }))
                .build();
    }

    @Override
    public UserDefinedFunction specialize(SpecializedContext context) {
        return new FromJsonTable((FromJson) parser.specialize(context));
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        super.open(context);
        parser.open(context);
    }

    public void eval(String json, String schema) {
        emit(parser.eval(json, schema));
    }

    public void eval(String json, String schema, boolean ignoreParseErrors) {
        emit(parser.eval(json, schema, ignoreParseErrors));
    }

    protected void emit(Object parsed) {
        if (parsed != null) {
            collect((RowData) parsed);
        }
    }
}
