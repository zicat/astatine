# PCU / CU Operator

`pcu_cu` calculates distinct active entities and peak concurrency for each outer
key. Both input rows and outer keys must be `RowData`; the key must carry
`RowType` metadata, as produced by `key_by_rowdata`.

## Local Example

The runnable script is [test_pcu_cu.sql](../../astatine-sql/sql/local/test_pcu_cu.sql).
It uses the existing `table_socket_source` template with `localhost:9999`, JSON
input, parallelism 1 and UTC. Start `nc -l 9999`, then launch the script through
the SQL client with the local templates.

```sql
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
```

Send the following JSON lines in order. Duplicate activity for `a` refreshes its
timeout without increasing CU; `2` is a heartbeat and `1` is an explicit exit.
The final record advances the source watermark without creating activity for
its own key.

```json
{"vid":1,"session_id":"a","status":0,"ts":"2026-12-28 00:00:01"}
{"vid":1,"session_id":"a","status":0,"ts":"2026-12-28 00:00:03"}
{"vid":1,"session_id":"b","status":0,"ts":"2026-12-28 00:00:04"}
{"vid":1,"session_id":"a","status":1,"ts":"2026-12-28 00:00:08"}
{"vid":1,"session_id":"b","status":2,"ts":"2026-12-28 00:00:12"}
{"vid":1,"session_id":"b","status":1,"ts":"2026-12-28 00:00:22"}
{"vid":999,"session_id":"watermark","status":1,"ts":"2026-12-28 00:01:01"}
```

Expected results for `vid=1`, in output-column order:

| vid | window_time | interval_pcu | lifetime_pcu | cu | interval_pcu_eventtime | lifetime_pcu_eventtime |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 2026-12-28 00:00:09.999 | 2 | 2 | 1 | 1798416004000 | 1798416004000 |
| 1 | 2026-12-28 00:00:19.999 | 1 | 2 | 1 | 1798416010000 | 1798416004000 |
| 1 | 2026-12-28 00:00:29.999 | 1 | 2 | 0 | 1798416020000 | 1798416004000 |

`PRINT` may add a subtask prefix and `+I` row-kind marker. The last result starts
a cleanup grace period ending at `00:00:50`; the final input advances the
watermark far enough to clear it. No empty windows are emitted during grace.
To test passive expiry instead, omit `b`'s exit at `00:00:22`: its heartbeat at
`00:00:12` expires at `00:00:27`, producing the same three results.

## Configuration

| Option | Required / Default | Meaning |
| --- | --- | --- |
| `identity` | Required: `pcu_cu` | Operator identity. |
| `field.input.sub-key` | Required | Comma-separated entity fields, compared structurally, including nulls. |
| `field.input.eventtime` | Required | Input `TIMESTAMP(3)` or `TIMESTAMP_LTZ(3)` field. |
| `field.input.state` | Required | Input `INT`: `1` exits; every other nonnull value enters or refreshes activity. |
| `field.output.eventtime` | Input event-time field name | Output timestamp name; type matches the input timestamp type, with `NOT NULL`. |
| `field.output.interval-pcu` | Required | Output interval peak count name, `BIGINT NOT NULL`. |
| `field.output.lifetime-pcu` | Required | Output lifecycle peak count name, `BIGINT NOT NULL`. |
| `field.output.cu` | Required | Output current count name, `BIGINT NOT NULL`. |
| `field.output.interval-pcu-eventime` | `interval_pcu_eventtime` | Interval peak event-time name, `BIGINT NOT NULL` epoch milliseconds. |
| `field.output.lifetime-pcu-eventime` | `lifetime_pcu_eventtime` | Lifecycle peak event-time name, `BIGINT NOT NULL` epoch milliseconds. |
| `interval` | Required | Positive whole-millisecond natural-window duration. |
| `timer.interval` | `1s` | Positive whole-millisecond timer alignment; use `1ms` for exact-time triggering. |
| `ttl.sub-key` | Required | Positive whole-millisecond event-time inactivity timeout per entity. |
| `ttl.key` | `0ms` | Non-negative whole-millisecond event-time cleanup grace after a zero-CU window. |

Output columns are all key fields in key-schema order, output timestamp,
interval PCU, lifetime PCU, CU, interval peak event time, then lifetime peak event
time. Both peak-time columns are always emitted. Output names must be nonblank
and distinct, including key names. `field.output.fields` is not supported.

The peak-time option keys deliberately use `eventime`, while default column
names use `eventtime`. Use `field.output.lifetime-pcu-eventime`, not
`field.output.lifetime-pcu-eventtime`.

When renaming the output event-time field, also use that name in the view's
`expression.watermark` declaration, as shown with `window_time` above.

## Event-Time Semantics

- Windows are `[start, end)`, aligned to multiples of `interval` relative to the
  epoch, including negative timestamps. Output timestamp is `end - 1ms`.
- Interval PCU is the maximum distinct active count within the window. Active
  entities carry across windows without another heartbeat. CU is measured at
  `end`, after passive exits at that time but before input events timestamped
  `end`; those inputs belong to the next window.
- Peak times record the first exact event time at which each peak is reached.
  Equal peaks and heartbeats do not replace them. Carried activity initializes
  the next interval peak at the new window's start, retaining the lifetime
  peak time. If simultaneous inputs leave a new lifecycle at zero, both peak
  times are initialized to that input timestamp and remain nonnull.
- Passive expiry is the latest activity time plus `ttl.sub-key`. Activity
  refreshes the deadline; explicit exits remove both activity and its deadline.
  Repeated exits for an inactive entity do not create activity.
- Records are replayed in event-time order. At one timestamp, passive exits
  happen first, window output or cleanup second, and input records last.
  Input ties preserve arrival order, but PCU is updated only after the entire
  timestamp group, excluding transient per-record concurrency peaks.
- Logical time `t` triggers at the first multiple of `timer.interval` strictly
  greater than `t`. With `1s` alignment, `1100ms` triggers at `2000ms`, while
  `2000ms` triggers at `3000ms`. Alignment affects scheduling only, not the
  original timestamps used for TTL or aggregation. Each crossed window is
  emitted separately, even within a single timer callback.
- Input at or behind the current watermark, or with null event time or status,
  is dropped and increments `numLateRecordsDropped`. `RowKind` is ignored;
  changelog retractions do not undo previous activity.

Watermark progress is required for output, passive expiry and cleanup.
Processing time and an idle socket do not advance event time. The local example
uses `WATERMARK FOR ts AS ts`, so send timestamps in increasing order; use a
delayed source watermark if out-of-order records should be accepted.

## Lifecycle And State

Lifetime PCU survives window rollover and checkpoints. A zero-CU window is still
emitted so its interval peak is not lost. With `ttl.key=0`, that output ends the
lifecycle immediately. With positive `ttl.key`, output pauses and the aggregate
is retained until the zero-CU window's logical end plus `ttl.key`. Activity
before this deadline resumes output with the same lifetime peak and peak time.
Activity at or after the deadline starts a new lifecycle. Inactive exits do not
extend the deadline.

Pending input, active entities, expiration indexes and the aggregate are managed
keyed state. Buffered records retain only a copied entity key, status and exact
event-time milliseconds, not the full input row. Dimensions come from the current
outer key. Future buffered input survives lifecycle cleanup. With no future
activity and a sufficiently advanced watermark, all state and timers are removed.

There are three MapStates (`pcu-pending`, `pcu-active`, `pcu-expirations`) and one
ValueState (`pcu-aggregate`). The aggregate contains the six non-key output fields
plus an internal nullable cleanup deadline. Heap state reuses mutable rows and
buckets; non-heap state writes changes back explicitly.

No migration from earlier state layouts is provided. Keep `timer.interval`
unchanged when restoring checkpoints with the current aligned indexes.
