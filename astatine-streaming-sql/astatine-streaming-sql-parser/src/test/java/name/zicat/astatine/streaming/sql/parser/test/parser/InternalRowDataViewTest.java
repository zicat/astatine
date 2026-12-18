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

package name.zicat.astatine.streaming.sql.parser.test.parser;

import name.zicat.astatine.streaming.sql.parser.parser.PlusSqlTableEnvironment;
import name.zicat.astatine.streaming.sql.parser.utils.InternalRowDataViewUtils;
import name.zicat.astatine.streaming.sql.parser.utils.ViewUtils;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.bridge.java.internal.StreamTableEnvironmentImpl;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.operators.source.InputConversionOperator;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampKind;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.Assert;
import org.junit.Test;

import java.net.URL;
import java.net.URLClassLoader;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static name.zicat.astatine.streaming.sql.parser.parser.PlusSqlTableEnvironment
        .OPTION_SKIP_INPUT_CONVERSION_OPERATOR;

/** Opt-in internal RowData view registration tests. */
public class InternalRowDataViewTest {

    @Test
    public void testDefaultAndExplicitFalseKeepConversion() throws Exception {
        Assert.assertFalse(OPTION_SKIP_INPUT_CONVERSION_OPERATOR.defaultValue());
        final var fixture = new Fixture();
        fixture.register("default_view", null, "SOURCE_WATERMARK()");
        fixture.register("disabled_view", false, "SOURCE_WATERMARK()");
        Assert.assertEquals(1, conversionCount(fixture.output("default_view")));
        Assert.assertEquals(1, conversionCount(fixture.output("disabled_view")));
        fixture.register("default_without_watermark", null, null);
        Assert.assertEquals(1, conversionCount(fixture.output("default_without_watermark")));
    }

    @Test
    public void testOptionIsLocalAndDoesNotInheritGlobalSetting() throws Exception {
        final var fixture = new Fixture();
        fixture.tableEnv.getConfig().set(OPTION_SKIP_INPUT_CONVERSION_OPERATOR, true);
        fixture.register("global_only", null, null);
        fixture.register("enabled", true, null);
        fixture.register("later_default", null, null);
        Assert.assertEquals(1, conversionCount(fixture.output("global_only")));
        Assert.assertEquals(0, conversionCount(fixture.output("enabled")));
        Assert.assertEquals(1, conversionCount(fixture.output("later_default")));
    }

    @Test
    public void testBypassWithoutExtraCalc() throws Exception {
        for (var timestampType :
                List.of(DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_LTZ(3))) {
            for (String watermark : new String[] {null, "SOURCE_WATERMARK()"}) {
                final var fixture = new Fixture(timestampType);
                fixture.register("fast_view", watermark);
                final var output = fixture.output("fast_view");
                Assert.assertEquals(0, conversionCount(output));
                Assert.assertFalse(
                        output.getTransitivePredecessors().toString(),
                        output.getTransitivePredecessors().stream()
                                .anyMatch(t -> t.getName().startsWith("Calc")));
                if (watermark != null) {
                    final var logicalType =
                            fixture.tableEnv
                                    .from("fast_view")
                                    .getResolvedSchema()
                                    .getColumnDataTypes()
                                    .get(0)
                                    .getLogicalType();
                    final var kind =
                            logicalType instanceof TimestampType timestamp
                                    ? timestamp.getKind()
                                    : ((LocalZonedTimestampType) logicalType).getKind();
                    Assert.assertEquals(TimestampKind.ROWTIME, kind);
                }
            }
        }
    }

    @Test
    public void testRuntimeGraphOnlyRemovesConversion() throws Exception {
        final var normal = new Fixture();
        normal.tableEnv.createTemporaryView("normal_view", normal.stream);
        Assert.assertEquals(1, conversionCount(normal.output("normal_view")));
        final var normalGraph = normal.env.getStreamGraph();
        final var optimized = new Fixture();
        optimized.register("fast_view", null);
        Assert.assertEquals(0, conversionCount(optimized.output("fast_view")));
        final var optimizedGraph = optimized.env.getStreamGraph();
        Assert.assertEquals(
                normalGraph.getStreamNodes().size() - 1,
                optimizedGraph.getStreamNodes().size());
        Assert.assertTrue(
                optimizedGraph.getStreamNodes().stream()
                        .allMatch(node -> node.getParallelism() == 1));
    }

    @Test
    public void testSharedUpstreamTypeIsNotModified() throws Exception {
        final var fixture = new Fixture();
        final var originalType = fixture.stream.getType();
        fixture.register("with_watermark", "SOURCE_WATERMARK()");
        fixture.register("without_watermark", null);
        Assert.assertEquals(0, conversionCount(fixture.output("with_watermark")));
        Assert.assertEquals(0, conversionCount(fixture.output("without_watermark")));
        Assert.assertSame(originalType, fixture.stream.getType());
        Assert.assertSame(originalType, fixture.stream.getTransformation().getOutputType());
        fixture.tableEnv.createTemporaryView("normal_view", fixture.stream);
        Assert.assertEquals(1, conversionCount(fixture.output("normal_view")));
    }

    @Test
    public void testGeneratedWatermarkKeepsConversion() throws Exception {
        final var fixture = new Fixture();
        fixture.register("generated_watermark", "wk");
        Assert.assertEquals(1, conversionCount(fixture.output("generated_watermark")));
        Assert.assertFalse(
                InternalRowDataViewUtils.tryRegister(
                        fixture.tableEnv,
                        "generated_interval_watermark",
                        fixture.stream,
                        Schema.newBuilder()
                                .column("wk", DataTypes.TIMESTAMP(3))
                                .column("value", DataTypes.STRING())
                                .watermark("wk", "wk - INTERVAL '1' SECOND")
                                .build()));
    }

    @Test
    public void testExternalRowKeepsConversion() throws Exception {
        final var fixture = new Fixture();
        fixture.plusEnv
                .streamCache()
                .put(
                        "input",
                        fixture.env.fromCollection(
                                List.of(Row.of(LocalDateTime.of(2020, 1, 1, 0, 0), "v")),
                                new RowTypeInfo(Types.LOCAL_DATE_TIME, Types.STRING)));
        fixture.register("external_view", null);
        Assert.assertEquals(1, conversionCount(fixture.output("external_view")));
    }

    @Test
    public void testMismatchedSchemaIsRejected() {
        final var fixture = new Fixture();
        Assert.assertFalse(
                InternalRowDataViewUtils.tryRegister(
                        fixture.tableEnv,
                        "mismatched_view",
                        fixture.stream,
                        Schema.newBuilder()
                                .column("wk", DataTypes.TIMESTAMP(3))
                                .column("value", DataTypes.BYTES())
                                .build()));
        Assert.assertEquals(0, fixture.tableEnv.listTemporaryViews().length);
    }

    @Test
    public void testComputedAndMetadataColumnsAreRejected() {
        final var fixture = new Fixture();
        Assert.assertFalse(
                InternalRowDataViewUtils.tryRegister(
                        fixture.tableEnv,
                        "computed_view",
                        fixture.stream,
                        Schema.newBuilder()
                                .column("wk", DataTypes.TIMESTAMP(3))
                                .column("value", DataTypes.STRING())
                                .columnByExpression("extra", "1")
                                .build()));
        Assert.assertFalse(
                InternalRowDataViewUtils.tryRegister(
                        fixture.tableEnv,
                        "metadata_view",
                        fixture.stream,
                        Schema.newBuilder()
                                .column("wk", DataTypes.TIMESTAMP(3))
                                .column("value", DataTypes.STRING())
                                .columnByMetadata("rt", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
                                .build()));
    }

    @Test
    public void testInvalidSchemaStillFailsValidation() {
        final var fixture = new Fixture();
        Assert.assertThrows(
                ValidationException.class,
                () ->
                        InternalRowDataViewUtils.tryRegister(
                                fixture.tableEnv,
                                "invalid_view",
                                fixture.stream,
                                Schema.newBuilder()
                                        .column("wk", DataTypes.INT())
                                        .column("value", DataTypes.STRING())
                                        .watermark("wk", "SOURCE_WATERMARK()")
                                        .build()));
    }

    @Test
    public void testStandardTableToStreamBridgeSupportsBypass() throws Exception {
        final var fixture = new Fixture();
        fixture.tableEnv.createTemporaryView(
                "table_source",
                fixture.tableEnv.fromValues(
                        DataTypes.ROW(
                                DataTypes.FIELD("wk", DataTypes.TIMESTAMP(3)),
                                DataTypes.FIELD("value", DataTypes.STRING())),
                        Row.of(LocalDateTime.of(2020, 1, 1, 0, 0), "v")));
        fixture.plusEnv.executeSql(
                fixture.tableEnv.createStatementSet(),
                """
                CREATE STREAM bridge_stream FROM table_source WITH (
                    'product.type' = 'RowData'
                )
                """);
        fixture.plusEnv.executeSql(
                fixture.tableEnv.createStatementSet(),
                """
                CREATE VIEW bridge_view WITH (
                    'expression.watermark' = 'WATERMARK FOR wk AS SOURCE_WATERMARK()',
                    'optimize.skip-input-conversion-operator' = 'true'
                ) FROM bridge_stream
                """);
        Assert.assertEquals(0, conversionCount(fixture.output("bridge_view")));
        try (var rows = fixture.tableEnv.from("bridge_view").execute().collect()) {
            Assert.assertTrue(rows.hasNext());
            Assert.assertEquals("v", rows.next().getField(1));
            Assert.assertFalse(rows.hasNext());
        }
    }

    @Test
    public void testDefaultPathRejectsUpsertRecordsAtRuntime() throws Exception {
        final var fixture = new Fixture();
        fixture.plusEnv
                .streamCache()
                .put(
                        "input",
                        fixture.env.fromCollection(
                                List.<RowData>of(
                                        GenericRowData.ofKind(
                                                RowKind.UPDATE_AFTER,
                                                TimestampData.fromEpochMillis(100),
                                                StringData.fromString("updated"))),
                                InternalTypeInfo.of(fixture.rowType)));
        fixture.register("default_view", null, null);
        final var failure =
                Assert.assertThrows(
                        Exception.class,
                        () -> {
                            try (var rows =
                                    fixture.tableEnv.from("default_view").execute().collect()) {
                                while (rows.hasNext()) {
                                    rows.next();
                                }
                            }
                        });
        boolean rowKindRejected = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause.getMessage() != null
                    && cause.getMessage().contains("Conversion expects insert-only")) {
                rowKindRejected = true;
                break;
            }
        }
        Assert.assertTrue(failure.toString(), rowKindRejected);
    }

    @Test
    public void testNullableFieldsAtRuntime() throws Exception {
        final var fixture = new Fixture();
        fixture.register("fast_view", null);
        try (var rows = fixture.tableEnv.from("fast_view").execute().collect()) {
            Assert.assertTrue(rows.hasNext());
            final var row = rows.next();
            Assert.assertEquals(2, row.getArity());
            Assert.assertNull(row.getField(1));
            Assert.assertFalse(rows.hasNext());
        }
    }

    @Test
    public void testSourceWatermarksAtRuntime() throws Exception {
        for (var timestampType :
                List.of(DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_LTZ(3))) {
            final var fixture = new Fixture(timestampType);
            fixture.plusEnv
                    .streamCache()
                    .put(
                            "input",
                            fixture.env
                                    .addSource(new WatermarkedRows())
                                    .returns(InternalTypeInfo.of(fixture.rowType)));
            fixture.register("fast_view", "SOURCE_WATERMARK()");
            final var counts =
                    fixture.tableEnv.sqlQuery(
                            """
                            SELECT COUNT(*) AS cnt
                            FROM TABLE(TUMBLE(TABLE fast_view, DESCRIPTOR(wk), INTERVAL '1' SECOND))
                            GROUP BY window_start, window_end
                            """);
            final var results = new ArrayList<Long>();
            try (var rows = counts.execute().collect()) {
                while (rows.hasNext()) {
                    results.add((Long) rows.next().getField(0));
                }
            }
            Collections.sort(results);
            // The second record is late only if the first watermark reaches the window.
            Assert.assertEquals(Arrays.asList(1L, 1L), results);
        }
    }

    @Test
    public void testRegistrationWithPlannerHiddenFromUserCode() throws Exception {
        final var fixture = new Fixture();
        final var schema =
                Schema.newBuilder()
                        .column("wk", DataTypes.TIMESTAMP(3))
                        .column("value", DataTypes.STRING())
                        .watermark("wk", "SOURCE_WATERMARK()")
                        .build();
        final String helperName = InternalRowDataViewUtils.class.getName();
        final URL classes =
                InternalRowDataViewUtils.class.getProtectionDomain().getCodeSource().getLocation();
        try (var loader =
                new URLClassLoader(new URL[] {classes}, getClass().getClassLoader()) {
                    @Override
                    protected synchronized Class<?> loadClass(String name, boolean resolve)
                            throws ClassNotFoundException {
                        if (name.startsWith("org.apache.flink.table.planner.")
                                || name.startsWith("org.apache.calcite.")) {
                            throw new ClassNotFoundException(name);
                        }
                        if (name.equals(helperName) || name.startsWith(helperName + "$")) {
                            Class<?> loaded = findLoadedClass(name);
                            if (loaded == null) {
                                loaded = findClass(name);
                            }
                            if (resolve) {
                                resolveClass(loaded);
                            }
                            return loaded;
                        }
                        return super.loadClass(name, resolve);
                    }
                }) {
            final var register =
                    loader.loadClass(helperName)
                            .getMethod(
                                    "tryRegister",
                                    StreamTableEnvironmentImpl.class,
                                    String.class,
                                    DataStream.class,
                                    Schema.class);
            Assert.assertEquals(
                    Boolean.TRUE,
                    register.invoke(
                            null, fixture.tableEnv, "isolated_view", fixture.stream, schema));
            Assert.assertEquals(0, conversionCount(fixture.output("isolated_view")));
            Assert.assertEquals(
                    Boolean.FALSE,
                    register.invoke(
                            null,
                            fixture.tableEnv,
                            "generated_watermark",
                            fixture.stream,
                            Schema.newBuilder()
                                    .column("wk", DataTypes.TIMESTAMP(3))
                                    .column("value", DataTypes.STRING())
                                    .watermark("wk", "wk")
                                    .build()));
        }
    }

    private static long conversionCount(Transformation<?> output) {
        return output.getTransitivePredecessors().stream()
                .filter(t -> t instanceof OneInputTransformation<?, ?>)
                .map(t -> ((OneInputTransformation<?, ?>) t).getOperatorFactory())
                .filter(
                        factory ->
                                factory.getStreamOperatorClass(
                                                InternalRowDataViewTest.class.getClassLoader())
                                        == InputConversionOperator.class)
                .count();
    }

    private static final class Fixture {
        private final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        private final StreamTableEnvironmentImpl tableEnv;
        private final PlusSqlTableEnvironment plusEnv;
        private final RowType rowType;
        private final DataStream<RowData> stream;

        private Fixture() {
            this(DataTypes.TIMESTAMP(3));
        }

        private Fixture(DataType timestampType) {
            env.setParallelism(1);
            tableEnv = (StreamTableEnvironmentImpl) StreamTableEnvironment.create(env);
            plusEnv = new PlusSqlTableEnvironment(tableEnv);
            rowType =
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("wk", timestampType),
                                            DataTypes.FIELD("value", DataTypes.STRING()))
                                    .getLogicalType();
            stream =
                    env.fromCollection(
                            List.<RowData>of(
                                    GenericRowData.of(TimestampData.fromEpochMillis(100), null)),
                            InternalTypeInfo.of(rowType));
            plusEnv.streamCache().put("input", stream);
        }

        private void register(String name, String watermark) throws Exception {
            register(name, true, watermark);
        }

        private void register(String name, Boolean enabled, String watermark) throws Exception {
            final var options = new ArrayList<String>();
            if (watermark != null) {
                options.add(
                        "'expression.watermark' = 'WATERMARK FOR wk AS "
                                + watermark.replace("'", "''")
                                + "'");
            }
            if (enabled != null) {
                options.add("'optimize.skip-input-conversion-operator' = '" + enabled + "'");
            }
            final var withClause =
                    options.isEmpty() ? "" : " WITH (" + String.join(", ", options) + ")";
            plusEnv.executeSql(
                    tableEnv.createStatementSet(),
                    "CREATE VIEW " + name + withClause + " FROM input");
        }

        private Transformation<RowData> output(String name) {
            return ViewUtils.table2Stream(tableEnv, tableEnv.from(name)).getTransformation();
        }
    }

    private static final class WatermarkedRows implements SourceFunction<RowData> {
        @Override
        public void run(SourceContext<RowData> ctx) {
            synchronized (ctx.getCheckpointLock()) {
                ctx.collectWithTimestamp(
                        GenericRowData.of(TimestampData.fromEpochMillis(100), null), 100);
                ctx.emitWatermark(new Watermark(999));
                ctx.collectWithTimestamp(
                        GenericRowData.of(TimestampData.fromEpochMillis(200), null), 200);
                ctx.collectWithTimestamp(
                        GenericRowData.of(TimestampData.fromEpochMillis(1100), null), 1100);
                ctx.emitWatermark(new Watermark(1999));
            }
        }

        @Override
        public void cancel() {}
    }
}
