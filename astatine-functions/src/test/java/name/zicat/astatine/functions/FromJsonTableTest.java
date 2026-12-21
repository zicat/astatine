package name.zicat.astatine.functions;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.types.Row;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Integration tests for dynamic ROW schemas in FROM_JSON_TABLE. */
public class FromJsonTableTest {

    private static final List<TableEnvironment> ENVIRONMENTS = new ArrayList<>();

    @BeforeClass
    public static void setup() {
        for (EnvironmentSettings settings :
                Arrays.asList(
                        EnvironmentSettings.inBatchMode(), EnvironmentSettings.inStreamingMode())) {
            final TableEnvironment environment = TableEnvironment.create(settings);
            environment.getConfig().set("parallelism.default", "1");
            environment.createTemporarySystemFunction("from_json", FromJson.class);
            environment.createTemporarySystemFunction("from_json_table", FromJsonTable.class);
            ENVIRONMENTS.add(environment);
        }
    }

    @Test
    public void testMultipleColumnsAndDifferentSchemas() throws Exception {
        for (TableEnvironment environment : ENVIRONMENTS) {
            Assert.assertEquals(
                    Arrays.asList(Row.of(200, "vendor")),
                    collect(
                            environment,
                            "SELECT a.code, b.name"
                                    + " FROM (VALUES ('{\"code\":200,\"name\":\"vendor\"}'))"
                                    + " AS v(payload)"
                                    + " CROSS JOIN LATERAL TABLE(from_json_table(payload,"
                                    + " 'ROW<code INT>')) AS a"
                                    + " CROSS JOIN LATERAL TABLE(from_json_table(payload,"
                                    + " 'ROW<name STRING>')) AS b"));
        }
    }

    @Test
    public void testLeftJoinPreservesNullAndCrossJoinDropsIt() throws Exception {
        for (TableEnvironment environment : ENVIRONMENTS) {
            final String source =
                    " FROM (VALUES (1, CAST(NULL AS STRING)), (2, 'null'),"
                            + " (3, 'bad'), (4, '{\"code\":200}')) AS v(id, payload)";
            Assert.assertEquals(
                    Arrays.asList(
                            Row.of(1, null), Row.of(2, null), Row.of(3, null), Row.of(4, 200)),
                    collect(
                            environment,
                            "SELECT v.id, j.code"
                                    + source
                                    + " LEFT JOIN LATERAL TABLE(from_json_table(payload,"
                                    + " 'ROW<code INT>')) AS j ON TRUE"));
            Assert.assertEquals(
                    Arrays.asList(Row.of(4, 200)),
                    collect(
                            environment,
                            "SELECT v.id, j.code"
                                    + source
                                    + " CROSS JOIN LATERAL TABLE(from_json_table(payload,"
                                    + " 'ROW<code INT>')) AS j"));
        }
    }

    @Test
    public void testArrayUsesScalarFunction() throws Exception {
        for (TableEnvironment environment : ENVIRONMENTS) {
            Assert.assertEquals(
                    Arrays.asList(Row.of(0), Row.of(500)),
                    collect(
                            environment,
                            "SELECT r.code FROM (VALUES ('[{\"code\":0},{\"code\":500}]'))"
                                    + " AS v(payload) CROSS JOIN UNNEST(from_json(payload,"
                                    + " 'ARRAY<ROW<code INT>>')) AS r(code)"));
        }
    }

    @Test
    public void testNonRowSchemaRejected() {
        final TableEnvironment environment = ENVIRONMENTS.get(0);
        Assert.assertThrows(
                ValidationException.class,
                () ->
                        environment.sqlQuery(
                                "SELECT * FROM (VALUES ('[]')) AS v(payload)"
                                        + " CROSS JOIN LATERAL TABLE(from_json_table(payload,"
                                        + " 'ARRAY<INT>')) AS j"));
    }

    private static List<Row> collect(TableEnvironment environment, String sql) throws Exception {
        final List<Row> rows = new ArrayList<>();
        try (var iterator = environment.executeSql(sql).collect()) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }
}
