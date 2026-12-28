# Astatine Streaming SQL

Astatine Streaming SQL is a superset of Flink SQL fully compatible with Flink SQL supporting orchestrating Flink Streaming Jobs.

This page lists all the supported statements supported in Astatine Streaming SQL for now:

- CREATE STREAM identity FROM identity2 transforms
- CREATE VIEW identity FROM identity2 transforms
- [PRINT FROM identity transforms](#print-from)
- [BLACKHOLE FROM identity transforms](#blackhole-from)

## CREATE STREAM FROM

`CREATE STREAM identity FROM identity2` support to create a stream from a stream, table or view named identity2.

``` sql
-- flink sql
CREATE TABLE source (
  name STRING ,
  score INT
) <@template.table_socket_source hostname = 'localhost' />

-- astatine sql, create stream from table/view
CREATE STREAM stream_source 
FROM source
MAP WITH (
    'identity' = 'row_2_pojo',
    'mapping.class' = 'name.zicat.astatine.streaming.sql.parser.test.function.NameScore'
);

-- astatine sql, create stream from other stream
CREATE STREAM stream_source_double 
FROM stream_source
MAP WITH (
    'identity' = 'score_double'
);

PRINT FROM stream_source_double;
```
Note:

1. The return type of the stream depend on the last operator of the stream.

    Like the example above, the product type of the stream `stream_source_double` is `NameScore` defined in [ScoreDoubleMapFunctionFactory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/test/java/name/zicat/astatine/streaming/sql/parser/test/function/ScoreDoubleMapFunctionFactory.java).

2. The default return type of the stream is `Row` if the stream is converted from table/view like below.

    ```sql
    CREATE TABLE source (
        name STRING ,
        score INT
    ) <@template.table_socket_source hostname = 'localhost' />
    
    CREATE STREAM stream_source FROM source;
    ```
3. Setting the return type of the stream as `RowData` by the param `product.type` in `WITH` clause.

    ```sql
    CREATE TABLE source (
        name STRING ,
        score INT
    ) <@template.table_socket_source hostname = 'localhost' />
    
    CREATE STREAM stream_source FROM source WITH (
        'product.type' = 'RowData'
    );
    ```

## CREATE VIEW FROM

`CREATE VIEW identity FROM identity2` support to create a view from a stream named identity2.

```sql
CREATE TABLE source (
  name              STRING,
  score             INT,
  ts                TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) <@template.table_socket_source hostname = 'localhost' />

CREATE STREAM stream_source FROM source WITH (
  'product.type' = 'RowData'
);

CREATE VIEW view_source WITH (
    'expression.watermark' = 'WATERMARK FOR ts AS SOURCE_WATERMARK()'
) FROM stream_source;

PRINT FROM view_source;
```

Note:

1. Creating view support to set watermark expression with `expression.watermark` in `WITH` clause.

    The `SOURCE_WATERMARK()` is a built-in function to get the watermark of the source stream.

### Optional Input Conversion Bypass

`optimize.skip-input-conversion-operator` is a view-local option, defaulting to
`false`. It is read only from the view's `WITH` clause, not from global settings.
Leaving it unset or setting it to `false` keeps the original registration path.

When explicitly enabled, `CREATE VIEW ... FROM stream` bypasses
`InputConversionOperator` if the stream has a known internal `RowData` row type
and the resolved view schema has identical field names, order, types, and field
nullability. Both `InternalTypeInfo<RowData>` and the standard Table-to-DataStream
bridge's `ExternalTypeInfo` with a row type bridged to `RowData` are supported.

The view must contain only physical columns, need no top-level record wrapping
or projection, and either declare no watermark or use the built-in
`SOURCE_WATERMARK()`. Other streams and unsupported schemas retain the normal
registration path; the reason is logged at WARN. Invalid SQL and schemas still
undergo normal Flink validation.

```sql
CREATE VIEW fast_view WITH (
    'expression.watermark' = 'WATERMARK FOR wk AS SOURCE_WATERMARK()',
    'optimize.skip-input-conversion-operator' = 'true'
) FROM internal_stream;

-- A view without a watermark declaration can also bypass input conversion.
CREATE VIEW fast_view_without_watermark WITH (
    'optimize.skip-input-conversion-operator' = 'true'
) FROM internal_stream;
```

The input producer must guarantee non-null records and INSERT-only row kinds.
Nullable fields are supported. These record-level guarantees are not verified
by scanning the stream during registration, and violations do not trigger
per-record fallback.

**Do not enable this option for upsert or retract streams.** The normal
insert-only input conversion validates RowKind and rejects non-INSERT records.
Bypassing it also removes that validation: the job may fail downstream or,
more dangerously, silently treat updates and deletes as inserts. Matching
RowData types and schemas do not prove that the stream is insert-only.

Bypassing input conversion preserves existing upstream watermarks and record
timestamps, including when the view declares no watermark. It does not generate
watermarks. The normal input conversion path can filter watermarks and clear
record timestamps, so check event-time behavior when adopting this optimization.
Resolved rowtime attributes are preserved to avoid an extra CAST Calc, and the
shared upstream transformation's output type is not modified.

**Upgrade compatibility:** explicitly enabling or disabling this optimization
changes runtime topology. Check checkpoint/savepoint restoration for existing
jobs before changing it, even though the removed conversion operator is stateless.
Revalidate the internal Flink API integration, execution plan, and planner-loader
class loading when upgrading Flink. Fewer chained operators do not necessarily
mean fewer tasks or higher throughput.


## PRINT FROM

`PRINT FROM identity [transforms]` prints records from an existing stream, table,
or view using Flink's built-in `print` connector. It is useful for debugging and
inspecting results without creating a sink table.

```sql
CREATE TABLE source (
  name              STRING,
  score             INT,
  ts                TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) <@template.table_socket_source hostname = 'localhost' />

PRINT FROM source;
```

Transforms can be applied before printing. For example, using `stream_source`
from the examples above:

```sql
PRINT FROM stream_source
MAP WITH (
    'identity' = 'score_double'
);
```

Records are written to the standard output of the sink tasks. In a deployed
Flink cluster, check the corresponding TaskManager standard output rather than
the SQL client's console.

## BLACKHOLE FROM

`BLACKHOLE FROM identity [transforms]` consumes records from an existing stream,
table, or view and discards the final results using Flink's built-in `blackhole`
connector. No sink table needs to be created.

```sql
BLACKHOLE FROM source;

-- Apply transforms before discarding, using stream_source from the examples above.
BLACKHOLE FROM stream_source
MAP WITH (
    'identity' = 'score_double'
);
```

The source and upstream transforms still run normally. The blackhole sink does
not print or persist records; it only discards them. This is useful for testing
or benchmarking a pipeline without writing its results to an external system.
It does not suppress logging or other side effects in upstream transforms.

Both `PRINT FROM` and `BLACKHOLE FROM` are case-insensitive and support the same
transform chains as `CREATE STREAM`. They register sink operations in the
`StatementSet`; they do not create a named stream or view. When using
`PlusSqlTableEnvironment.executeSql`, execute the `StatementSet` after registering
the statements to start the job.

## Transforms

Astatine use `Transforms` to organize the pipeline of stream processing.

The syntax of `Transforms` is as follows:

```sql
trasnaform_id WITH (
    'identity' = 'identity_name',
    ......
)
```

The following is the list of supported transforms:

- MAP WITH

  Define a [map function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/MapFunctionFactory.java) registering by spi to map the input stream.

- FLAT MAP WITH

  Define
  a [flat map function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/FlatMapFunctionFactory.java)
  registering by spi to flat map the input stream.

- UNION identity2

  The union operator is used to combine two streams with same type into a single stream.

- REDUCE

  Define
  a [reduce function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/ReduceFunctionFactory.java)
  registering by spi to reduce the keyed input stream.

- JOIN identity2 WITH

  Define
  a [join function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/JoinFunctionFactory.java)
  registering by spi to transform the JoinedStreams.

- INTERVAL JOIN identity2 WITH

  Define
  an [interval join function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/IntervalJoinFunctionFactory.java)
  registering by spi to transform the IntervalJoinedStreams.

- CONNECT identity2 WITH

  Define
  a [connect function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/ConnectFunctionFactory.java)
  registering by spi to transform the ConnectedStreams.

- FILTER

  Define
  a [filter function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/FilterFunctionFactory.java)
  registering by spi to filter the input stream.

- KEY BY WITH

  Define
  a [key by function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/KeyByFunctionFactory.java)
  registering by spi to key by the input stream.

- PROCESS WITH

  Define
  a [process function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/ProcessFunctionFactory.java)
  registering by spi to process the input stream.

  Define
  a [keyed process function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/KeyedProcessFunctionFactory.java)
  registering by spi to process the keyed input stream.

- FORWARD

  The forward operator is used to forward the input stream to the output stream.

If the transforms above does not meet the requirements, you can use common transform to define your own operator.

- TRANSFORM [identity2] WITH

  Define
  a [transform function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/OneTransformFunctionFactory.java)
  registering by spi to transform the input stream to other stream.

  Define
  a [two transform function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/TwoTransformFunctionFactory.java)
  registering by spi to transform the 2 input streams to other stream if having identity2.

  Define
  a [keyed transform function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/OneKeyedTransformFunctionFactory.java)
  registering by spi to transform the keyed input stream to other stream.

  Define
  a [keyed two transform function factory](../astatine-streaming-sql/astatine-streaming-sql-parser/src/main/java/name/zicat/astatine/streaming/sql/parser/function/TwoKeyedTransformFunctionFactory.java)
  registering by spi to transform the 2 keyed input streams to other stream if having identity2.

## Example of mixed usage of Flink SQL and Astatine Streaming SQL
```sql
CREATE TABLE source (
  name              STRING,
  score             INT,
  ts                TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) <@template.table_socket_source hostname = 'localhost' />

-- create a view with watermark from stream sql operators
-- the whole operators include table->streaming->key by->process by field_value_watch_changed_emitter->view
CREATE VIEW view_stream_demo WITH(
    'expression.watermark' = 'WATERMARK FOR ts AS SOURCE_WATERMARK()'
) FROM source WITH(
  'product.type' = 'RowData'
) KEY BY WITH(
    'identity' = 'key_by_rowdata',
    'fields' = 'name'
) PROCESS WITH(
    'identity' = 'field_value_watch_changed_emitter',
    'watch.field' = 'score',
    'eventtime' = 'ts'
);

-- create a view with tumbling window
CREATE VIEW view_avg_changed_result_score AS
SELECT name, SUM(score) AS avg_score, TUMBLE_END(ts, INTERVAL '1' MINUTE) AS ts
FROM view_stream_demo
GROUP BY name, TUMBLE(ts, INTERVAL '1' MINUTE);

-- print
PRINT FROM view_avg_changed_result_score;
```

Input:

```shell
$ nc -l 9999
{"name":"n1","score":90,"ts":"2025-01-22 12:00:10"}
{"name":"n1","score":90,"ts":"2025-01-22 12:00:15"}
{"name":"n1","score":93,"ts":"2025-01-22 12:00:20"}
{"name":"n1","score":93,"ts":"2025-01-22 12:00:25"}
{"name":"n1","score":95,"ts":"2025-01-22 12:00:30"}
{"name":"n1","score":99,"ts":"2025-01-22 12:00:55"}
{"name":"n2","score":99,"ts":"2025-01-22 12:01:20"}
```

Output:

```text
+I[n1, 94, 2025-01-22T12:01] # 90+93+95+99=377
```
