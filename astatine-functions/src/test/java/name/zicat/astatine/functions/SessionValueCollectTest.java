package name.zicat.astatine.functions;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.flink.util.InstantiationUtil;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Decoding and planner/runtime tests for SESSION_VALUE_COLLECT. */
public class SessionValueCollectTest {

    private static final List<TableEnvironment> ENVIRONMENTS = new ArrayList<>();

    @BeforeClass
    public static void setup() {
        for (EnvironmentSettings settings :
                Arrays.asList(
                        EnvironmentSettings.inBatchMode(), EnvironmentSettings.inStreamingMode())) {
            final TableEnvironment environment = TableEnvironment.create(settings);
            environment.getConfig().set("parallelism.default", "1");
            environment.createTemporarySystemFunction(
                    "session_value_collect", SessionValueCollect.class);
            ENVIRONMENTS.add(environment);
        }
    }

    @Test
    public void testFixedWidthDecoding() throws Exception {
        final ArrayData bools = decode(LogicalTypeRoot.BOOLEAN, new byte[] {0, 1, 2});
        Assert.assertFalse(bools.getBoolean(0));
        Assert.assertTrue(bools.getBoolean(1));
        Assert.assertFalse(bools.getBoolean(2));
        final ArrayData bytes = decode(LogicalTypeRoot.TINYINT, new byte[] {-128, 127});
        Assert.assertEquals(-128, bytes.getByte(0));
        Assert.assertEquals(127, bytes.getByte(1));
        final ArrayData shorts =
                decode(
                        LogicalTypeRoot.SMALLINT,
                        ByteBuffer.allocate(4).putShort((short) -7).putShort((short) 9).array());
        Assert.assertEquals(-7, shorts.getShort(0));
        Assert.assertEquals(9, shorts.getShort(1));
        final ArrayData ints =
                decode(LogicalTypeRoot.INTEGER, ByteBuffer.allocate(8).putInt(-7).putInt(9).array());
        Assert.assertEquals(-7, ints.getInt(0));
        Assert.assertEquals(9, ints.getInt(1));
        final ArrayData longs =
                decode(
                        LogicalTypeRoot.BIGINT,
                        ByteBuffer.allocate(16)
                                .putLong(Long.MIN_VALUE)
                                .putLong(Long.MAX_VALUE)
                                .array());
        Assert.assertEquals(Long.MIN_VALUE, longs.getLong(0));
        Assert.assertEquals(Long.MAX_VALUE, longs.getLong(1));
        final ArrayData floats =
                decode(
                        LogicalTypeRoot.FLOAT,
                        ByteBuffer.allocate(8).putFloat(-1.5f).putFloat(Float.NaN).array());
        Assert.assertEquals(-1.5f, floats.getFloat(0), 0);
        Assert.assertTrue(Float.isNaN(floats.getFloat(1)));
        final ArrayData doubles =
                decode(
                        LogicalTypeRoot.DOUBLE,
                        ByteBuffer.allocate(16)
                                .putDouble(-1.5)
                                .putDouble(Double.POSITIVE_INFINITY)
                                .array());
        Assert.assertEquals(-1.5, doubles.getDouble(0), 0);
        Assert.assertEquals(Double.POSITIVE_INFINITY, doubles.getDouble(1), 0);
    }

    @Test
    public void testVariableWidthDecoding() throws Exception {
        final byte[] text = "\u4f60\u597d".getBytes(StandardCharsets.UTF_8);
        final byte[] series =
                ByteBuffer.allocate(text.length + 2)
                        .put((byte) 0)
                        .put((byte) text.length)
                        .put(text)
                        .array();
        final ArrayData strings = decode(LogicalTypeRoot.VARCHAR, series);
        Assert.assertEquals("", strings.getString(0).toString());
        Assert.assertEquals("\u4f60\u597d", strings.getString(1).toString());
        final byte[] large = new byte[130];
        Arrays.fill(large, (byte) 0xFF);
        final byte[] binarySeries =
                ByteBuffer.allocate(133)
                        .put((byte) 0)
                        .put((byte) 0x82)
                        .put((byte) 1)
                        .put(large)
                        .array();
        final ArrayData binaries = decode(LogicalTypeRoot.VARBINARY, binarySeries);
        Assert.assertArrayEquals(new byte[0], binaries.getBinary(0));
        Assert.assertArrayEquals(large, binaries.getBinary(1));
    }

    @Test
    public void testPrimitiveArraysAndFixedWidthValidation() throws Exception {
        final LogicalTypeRoot[] types = {
            LogicalTypeRoot.BOOLEAN, LogicalTypeRoot.TINYINT, LogicalTypeRoot.SMALLINT,
            LogicalTypeRoot.INTEGER, LogicalTypeRoot.BIGINT, LogicalTypeRoot.FLOAT,
            LogicalTypeRoot.DOUBLE
        };
        final int[] widths = {1, 1, 2, 4, 8, 4, 8};
        for (int i = 0; i < types.length; i++) {
            final LogicalTypeRoot type = types[i];
            final int width = widths[i];
            final GenericArrayData empty = (GenericArrayData) decode(type, new byte[0]);
            Assert.assertTrue(empty.isPrimitiveArray());
            Assert.assertEquals(0, empty.size());
            final GenericArrayData values = (GenericArrayData) decode(type, new byte[width * 2]);
            Assert.assertTrue(values.isPrimitiveArray());
            Assert.assertEquals(2, values.size());
            if (width > 1) {
                for (int tail = 1; tail < width; tail++) {
                    final byte[] truncated = new byte[width + tail];
                    Assert.assertThrows(
                            BufferUnderflowException.class, () -> decode(type, truncated));
                }
            }
        }
    }

    @Test
    public void testDecodedArraysDoNotAliasInput() throws Exception {
        final byte[] bytes = {1, 2};
        final ArrayData values = decode(LogicalTypeRoot.TINYINT, bytes);
        bytes[0] = 9;
        Assert.assertEquals(1, values.getByte(0));
        final byte[] next = {3, 4};
        decode(LogicalTypeRoot.TINYINT, next);
        Assert.assertEquals(1, values.getByte(0));
    }

    @Test
    public void testDecoderInitializationAfterSerialization() throws Exception {
        for (LogicalTypeRoot type : Arrays.asList(
                LogicalTypeRoot.BOOLEAN, LogicalTypeRoot.TINYINT, LogicalTypeRoot.SMALLINT,
                LogicalTypeRoot.INTEGER, LogicalTypeRoot.BIGINT, LogicalTypeRoot.FLOAT,
                LogicalTypeRoot.DOUBLE, LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR,
                LogicalTypeRoot.BINARY, LogicalTypeRoot.VARBINARY)) {
            final SessionValueCollect function = createFunction(type);
            Assert.assertEquals(
                    0,
                    evaluate(InstantiationUtil.clone(function), new byte[0])
                            .get(0).getArray(0).size());
            Assert.assertEquals(0, evaluate(function, new byte[0]).get(0).getArray(0).size());
            Assert.assertEquals(
                    0,
                    evaluate(InstantiationUtil.clone(function), new byte[0])
                            .get(0).getArray(0).size());
        }
    }

    @Test
    public void testEmptyNullAndInvalidInput() throws Exception {
        Assert.assertEquals(0, decode(LogicalTypeRoot.INTEGER, new byte[0]).size());
        Assert.assertTrue(evaluate(LogicalTypeRoot.INTEGER, null).isEmpty());
        Assert.assertThrows(
                IllegalStateException.class,
                () -> new SessionValueCollect().open(new FunctionContext(null)));
        Assert.assertThrows(
                BufferUnderflowException.class,
                () -> decode(LogicalTypeRoot.INTEGER, new byte[1]));
        Assert.assertThrows(
                BufferUnderflowException.class,
                () -> decode(LogicalTypeRoot.VARCHAR, new byte[] {(byte) 0x80}));
        Assert.assertThrows(
                IllegalArgumentException.class,
                () -> decode(LogicalTypeRoot.VARBINARY, new byte[] {2, 1}));
        Assert.assertThrows(
                IllegalArgumentException.class,
                () -> decode(LogicalTypeRoot.VARCHAR, new byte[] {-1, -1, -1, -1, -1}));
    }

    @Test
    public void testSqlTypesAndExecution() throws Exception {
        final String[][] cases = {
            {"BOOLEAN", "0001", "false", "true"},
            {"TINYINT", "FF01", "-1", "1"},
            {"SMALLINT", "FFFF0001", "-1", "1"},
            {"INT", "FFFFFFFF00000001", "-1", "1"},
            {"BIGINT", "FFFFFFFFFFFFFFFF0000000000000001", "-1", "1"},
            {"FLOAT", "BFC000003FC00000", "-1.5", "1.5"},
            {"DOUBLE", "BFF80000000000003FF8000000000000", "-1.5", "1.5"},
            {"STRING", "01610162", "a", "b"},
            {"BYTES", "010001FF", null, null}
        };
        for (TableEnvironment environment : ENVIRONMENTS) {
            for (String[] test : cases) {
                final String source =
                        " FROM (VALUES (X'" + test[1] + "')) AS v(payload)"
                                + " CROSS JOIN LATERAL TABLE(session_value_collect('"
                                + test[0] + "', payload)) AS s";
                final var table = environment.sqlQuery("SELECT collect_result" + source);
                Assert.assertEquals(
                        DataTypes.ARRAY(resolveSqlType(test[0])),
                        table.getResolvedSchema().getColumnDataTypes().get(0));
                final List<Row> rows = collect(environment, "SELECT collect_result" + source);
                Assert.assertEquals(1, rows.size());
                final Object[] array = (Object[]) rows.get(0).getField(0);
                Assert.assertEquals(2, array.length);
                if (test[2] == null) {
                    Assert.assertArrayEquals(new byte[] {0}, (byte[]) array[0]);
                    Assert.assertArrayEquals(new byte[] {-1}, (byte[]) array[1]);
                } else {
                    Assert.assertEquals(test[2], array[0].toString());
                    Assert.assertEquals(test[3], array[1].toString());
                }
            }
        }
    }

    @Test
    public void testDifferentTypesInOneQuery() throws Exception {
        for (TableEnvironment environment : ENVIRONMENTS) {
            Assert.assertEquals(
                    Arrays.asList(Row.of(7, "a")),
                    collect(
                            environment,
                            "SELECT i.collect_result[1], s.collect_result[1]"
                                    + " FROM (VALUES (X'00000007', X'0161')) AS v(ints, strings)"
                                    + " CROSS JOIN LATERAL TABLE(session_value_collect('INT', ints)) AS i"
                                    + " CROSS JOIN LATERAL TABLE(session_value_collect('STRING', strings)) AS s"));
        }
    }

    @Test
    public void testEmptyAndNullSql() throws Exception {
        for (TableEnvironment environment : ENVIRONMENTS) {
            Assert.assertEquals(
                    Arrays.asList(Row.of(0)),
                    collect(
                            environment,
                            "SELECT CARDINALITY(collect_result)"
                                    + " FROM (VALUES (X'')) AS v(payload)"
                                    + " CROSS JOIN LATERAL TABLE(session_value_collect('INT', payload))"));
            Assert.assertTrue(
                    collect(
                                    environment,
                                    "SELECT collect_result"
                                            + " FROM (VALUES (CAST(NULL AS BYTES))) AS v(payload)"
                                            + " CROSS JOIN LATERAL TABLE(session_value_collect('INT', payload))")
                            .isEmpty());
            Assert.assertEquals(
                    Arrays.asList(Row.of((Object) null)),
                    collect(
                            environment,
                            "SELECT collect_result"
                                    + " FROM (VALUES (CAST(NULL AS BYTES))) AS v(payload)"
                                    + " LEFT JOIN LATERAL TABLE(session_value_collect('INT', payload)) ON TRUE"));
        }
    }

    @Test
    public void testInvalidTypesRejected() {
        final TableEnvironment environment = ENVIRONMENTS.get(0);
        for (String type :
                Arrays.asList(
                        "'ARRAY<INT>'", "'ROW<a INT>'", "'DECIMAL(10, 2)'", "'DATE'",
                        "'not_a_type'", "CAST(NULL AS STRING)", "kind")) {
            Assert.assertThrows(
                    ValidationException.class,
                    () ->
                            environment.sqlQuery(
                                    "SELECT * FROM (VALUES ('INT', X'00000001')) AS v(kind, payload)"
                                            + " CROSS JOIN LATERAL TABLE(session_value_collect("
                                            + type + ", payload))"));
        }
    }

    private static DataType resolveSqlType(String type) {
        switch (type) {
            case "BOOLEAN":
                return DataTypes.BOOLEAN();
            case "TINYINT":
                return DataTypes.TINYINT();
            case "SMALLINT":
                return DataTypes.SMALLINT();
            case "INT":
                return DataTypes.INT();
            case "BIGINT":
                return DataTypes.BIGINT();
            case "FLOAT":
                return DataTypes.FLOAT();
            case "DOUBLE":
                return DataTypes.DOUBLE();
            case "STRING":
                return DataTypes.STRING();
            case "BYTES":
                return DataTypes.BYTES();
            default:
                throw new IllegalArgumentException(type);
        }
    }

    private static ArrayData decode(LogicalTypeRoot type, byte[] bytes) throws Exception {
        return evaluate(type, bytes).get(0).getArray(0);
    }

    private static SessionValueCollect createFunction(LogicalTypeRoot type) throws Exception {
        final SessionValueCollect function = new SessionValueCollect();
        // Unit tests set planner state directly; SQL tests exercise actual specialization.
        final var field = SessionValueCollect.class.getDeclaredField("elementType");
        field.setAccessible(true);
        field.set(function, type);
        return function;
    }

    private static List<RowData> evaluate(LogicalTypeRoot type, byte[] bytes) throws Exception {
        return evaluate(createFunction(type), bytes);
    }

    private static List<RowData> evaluate(SessionValueCollect function, byte[] bytes)
            throws Exception {
        final List<RowData> rows = new ArrayList<>();
        function.setCollector(
                new Collector<RowData>() {
                    @Override
                    public void collect(RowData row) {
                        rows.add(row);
                    }

                    @Override
                    public void close() {}
                });
        function.open(new FunctionContext(null));
        try {
            function.eval("unused after specialization", bytes);
        } finally {
            function.close();
        }
        return rows;
    }

    private static List<Row> collect(TableEnvironment environment, String sql) throws Exception {
        final List<Row> rows = new ArrayList<>();
        try (var iterator = environment.executeSql(sql).collect()) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }
}
