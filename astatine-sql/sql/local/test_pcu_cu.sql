SET 'parallelism.default' = '1';
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.auto-watermark-interval' = '100ms';

CREATE TABLE source (
    vid          BIGINT,
    session_id   STRING,
    status       INT,
    ts           TIMESTAMP(3),
    WATERMARK FOR ts AS ts
) <@template.table_socket_source hostname = 'localhost' />

CREATE VIEW view_pcu WITH (
    'expression.watermark' = 'WATERMARK FOR window_time AS SOURCE_WATERMARK()'
) FROM source WITH (
    'product.type' = 'RowData'
) KEY BY WITH (
    'identity' = 'key_by_rowdata',
    'fields' = 'vid'
) PROCESS WITH (
    'identity' = 'pcu_cu',
    'field.input.sub-key' = 'session_id',
    'field.input.eventtime' = 'ts',
    'field.input.state' = 'status',
    'field.output.eventtime' = 'window_time',
    'field.output.interval-pcu' = 'interval_pcu',
    'field.output.lifetime-pcu' = 'lifetime_pcu',
    'field.output.cu' = 'cu',
    'field.output.interval-pcu-eventime' = 'interval_pcu_eventtime',
    'field.output.lifetime-pcu-eventime' = 'lifetime_pcu_eventtime',
    'interval' = '10s',
    'timer.interval' = '1s',
    'ttl.sub-key' = '15s',
    'ttl.key' = '20s'
);

PRINT FROM view_pcu;
