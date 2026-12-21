# Astatine Built-In Functions

Astatine Built-In Functions in Astatine-Functions is defined as template
in [function.ftl](../astatine-sql/template/function.ftl).

Before using those functions, please include the related template macro first. e.g. import
to_timestamp function as follows:

```
<#import "env_local.ftl" as template>
<@template.udf_time />
```

## Scalar Functions

| SQL Function                                                                                                       | template name | Description                                                                                                                           |
|--------------------------------------------------------------------------------------------------------------------|---------------|---------------------------------------------------------------------------------------------------------------------------------------|
| [to_timestamp(param)](../astatine-functions/src/main/java/name/zicat/astatine/functions/ToTimestamp3.java)         | udf_time      | Return the timestamp by long linux timestamp(13) of param                                                                             |
| [to_long_timestamp(param)](../astatine-functions/src/main/java/name/zicat/astatine/functions/ToLongTimestamp.java) | udf_time      | Return the long linux timestamp(13) by timestamp(3) of param                                                                          |
| [to_date(param1,param2)](../astatine-functions/src/main/java/name/zicat/astatine/functions/Timestamp2Date.java)    | udf_time      | Return the `DATE` TYPE date by long or timestamp(3) of param1 and option timezone of params2 like 'GMT+8',default params2 is 'GMT'    |
| [to_hour(param1,param2)](../astatine-functions/src/main/java/name/zicat/astatine/functions/Timestamp2Hour.java)    | udf_time      | Return the `INT` TYPE hour(HH) by long or timestamp(3) of param1 and option timezone of params2 like 'GMT+8',default params2 is 'GMT' |
| [hash_code(param)](../astatine-functions/src/main/java/name/zicat/astatine/functions/math/HashCode.java)           | udf_math      | Return the long hashcode of param                                                                                                     |
| [modular(param)](../astatine-functions/src/main/java/name/zicat/astatine/functions/math/Modular.java)              | udf_math      | Return the int modular of param                                                                                                       |
| [line_separator()](../astatine-functions/src/main/java/name/zicat/astatine/functions/LineSeparator.java)           | udf_basic     | Return the line separator of system                                                                                                   |
| [from_json(json, schema [, ignore_parse_errors])](../astatine-functions/src/main/java/name/zicat/astatine/functions/FromJson.java) | udf_basic | Parse JSON into a typed ROW, ARRAY or MAP. The schema must be a SQL string literal. |

### from_json

`from_json` uses Flink's JSON conversion rules. The root schema must be `ROW`, `ARRAY` or `MAP`; nested types are supported, MAP keys must be `STRING`, and types must be nullable. The optional error flag is a non-null boolean literal and defaults to `TRUE`.

```sql
SELECT from_json('{"code":200,"duration":2.5}', 'ROW<code INT, duration DOUBLE>');
SELECT from_json('[{"code":0},{"code":500}]', 'ARRAY<ROW<code INT>>');
```

The schema is resolved during planning and the converter is initialized once per runtime function instance. A column cannot be used as the schema argument. Invalid documents return `NULL` by default; use `FALSE` to fail on parsing/conversion errors.

## Aggregation Functions

| SQL Function                                                                                                                                         | template name  | Description                                                                     |
|------------------------------------------------------------------------------------------------------------------------------------------------------|----------------|---------------------------------------------------------------------------------|
| [percentile_temporary(param)](../astatine-functions/src/main/java/name/zicat/astatine/functions/statistics/percentile/PercentileTemporary.java)      | udf_statistics | Return the percentile temporary result by metrics of param                      |
| [percentile(param1, param2)](../astatine-functions/src/main/java/name/zicat/astatine/functions/statistics/percentile/Percentile.java)                | udf_statistics | Return the percentile result by metrics of param1 and double quantile of param2 |
| [hyper_log_log_temporary(param)](../astatine-functions/src/main/java/name/zicat/astatine/functions/statistics/hyperloglog/HyperloglogTemporary.java) | udf_statistics | Return the count distinct temporary result by metrics of param                  |
| [hyper_log_log(param)](../astatine-functions/src/main/java/name/zicat/astatine/functions/statistics/hyperloglog/Hyperloglog.java)                    | udf_statistics | Return the count distinct result by metrics of param                            |

## Table Functions

| SQL Function | template name | Description |
|---|---|---|
| [from_json_table(json, schema [, ignore_parse_errors])](../astatine-functions/src/main/java/name/zicat/astatine/functions/FromJsonTable.java) | udf_basic | Parse one JSON object and emit its fields as one row. The root schema must be `ROW<...>`. |

`from_json_table` is useful when several fields are needed from one JSON object. It parses once per invocation and emits the schema fields directly, so no `UNNEST(ARRAY[...])` wrapper is needed:

```sql
SELECT v.id, j.code, j.vendor
FROM source_events v
LEFT JOIN LATERAL TABLE(
    from_json_table(v.info, 'ROW<code INT, vendor STRING>')
) AS j ON TRUE;
```

Use `LEFT JOIN LATERAL TABLE(...) ... ON TRUE` to preserve source records when the JSON is null or invalid; use `CROSS JOIN LATERAL TABLE(...)` to keep only successfully emitted rows. Use scalar `from_json` with `UNNEST` when the root schema is an ARRAY.
