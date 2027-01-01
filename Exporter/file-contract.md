# Darling export file contract

This file says what `darling-export` writes and how a consumer should read it.
It describes contract version 2. Every manifest carries `contract_version`.
A manifest without the field counts as version 1.

The exporter reads the Darling store and writes Parquet files plus one JSON manifest per run.
It does not load the files anywhere. Loading is the consumer's job.

## 1. Layout and file names

Every run covers one store and one window `[from, to)` in UTC.
The exporter writes these files under the destination prefix:

```
<prefix>/<store>/<table>/<table>__<store>__<from>__<to>.parquet
<prefix>/<store>/<table>/<table>__<store>__<from>__<to>__<part>.parquet
<prefix>/<store>/_manifests/<store>__<from>__<to>.json
<prefix>/<store>/_manifests/<store>__<from>__<to>__t<hash>.json
```

- `<from>` and `<to>` use the format `yyyyMMddTHHmmZ`, for example `20260901T0000Z`.
- A table can have more than one file for the same window. The manifest lists every file. The `__<part>` suffix is one of these:
  - `p00000`, `p00001` and so on, five digits. An optional table that writes event rows names every file this way, so its only file is `__p00000`. A change-only optional table has no suffix when it writes one file and uses these labels when it writes more.
  - `qs`. The dimension and plan feature files of the Query Store family (`--dimension-origin query_store`).
  - `procedure`. The plan feature files that the `procedure_plan` export writes.
  - No suffix. A core table, an hourly rollup, and a dimension table of a `query_stats` or `both` run.
- A daily-grain optional table writes one file, `__p00000`. Its `<from>` and `<to>` are the range the exporter read, which is the `read_from` and `read_to` of its manifest entry, and not the window of the run. The manifest still carries the window of the run.
- The manifest of a run of every core table has no suffix.
- A run of a subset of tables, or a run with a different dimension origin, adds `__t` and eight hex digits. The digits are the start of the SHA-256 of the sorted table list. A subset run never replaces the manifest of a full run for the same window. Running the same subset again replaces its own manifest.
- The store folder is `<store>`. A destination option can change it to `store=<store>` for Hive-style paths.
- A local destination uses the same relative paths under its folder.

## 2. Delivery

1. The exporter writes every Parquet file first.
2. It writes the manifest last, and only when every table in the run succeeded.
3. A manifest means every file it lists is complete. Read the files that the manifest lists and no others.
4. A file with no manifest is an unfinished or failed run. Ignore it.
5. A re-export of the same store, window and table set overwrites the same file names and the same manifest name.
   A table that writes one part gets the same bytes and the same SHA-256 when the store holds the same rows, so a consumer can skip a file whose hash did not change.
   A table split across parts keeps the same rows and every part is sorted, but a row can land in a different part, so the part files of that table can differ.
6. Each manifest entry has `row_count`, `byte_size` and `sha256`. A consumer can check a file against them.

## 3. Manifest fields

A manifest is one JSON object.

| Field | Present | Meaning |
|---|---|---|
| `contract_version` | always | The contract version. First key in the file. |
| `store` | always | The store name from the config. |
| `window.from_utc`, `window.to_utc` | always | The window. `from_utc` is inclusive and `to_utc` is exclusive. |
| `exporter_version` | always | The exporter's version string. |
| `darling_schema_version` | always | The schema version of the store at export time. Can be null. |
| `straggler_warning` | always | The last count of open writing transactions that started before the window's cutoff. 0 means none. The exporter only records it. It never fails a run. |
| `straggler_wait_seconds` | always | Seconds the straggler guard waited. |
| `tables` | always | One entry per table. See below. |
| `skipped_optional` | optional manifests | Optional tables that were asked for and skipped, whatever their grain. Each has `table` and `reason`. The reason is `unknown`, `absent`, `denied`, a sentence starting with `blocked:` for a table the registry marks as blocked (the `blocked` field of `describe-tables --json`), or a sentence saying why the table did not run, such as its schema gate or a window that is not its own. |
| `failed_optional` | optional manifests | Optional tables that were attempted and failed. Each has `table` and `error`. |

Each entry in `tables` has these fields.

| Field | Present | Meaning |
|---|---|---|
| `table` | always | The table name. |
| `output_file` | always | The Parquet path relative to the store folder. It always uses `/`. |
| `row_count`, `byte_size`, `sha256` | always | Rows, bytes and SHA-256 of the file. |
| `columns` | always | The columns as `{ name, duckdb_type }`. |
| `store_query_elapsed_ms`, `write_elapsed_ms` | always | Time spent reading the store and writing the file. |
| `missing_content_count` | always | Keys whose plan or query text was empty because the content row was already purged. Zero for other tables. |
| `known_keys_skipped` | always | Dimension keys skipped because the local state already holds them. Zero for other tables. |
| `time_column` | always | The column the rows are filtered on. Null for a dimension with no time column of its own. |
| `kind` | always | `window`, `snapshot` or `dimension`. See section 6. |
| `key_columns` | always | The key columns of a dimension. Null for other kinds. |
| `unresolved_keys` | always | Set on `pg_statement_text` only. Keys whose server did not resolve and were dropped. Null for other tables. |
| `feature_digests_parsed`, `feature_digests_skipped`, `oversized_plan_rows`, `unparsed_plan_rows` | plan tables | Counters for plan parsing. |
| `below_threshold_deferred`, `deferred_now_fetched` | `plan_shape` | Counters for the plan fetch gate. Present only when the gate ran. |
| `procedure_plan_reuse_mode` and the `identity_*` counters | `procedure_plan` | Present when plan reuse is `shadow` or `on`. |
| `query_store_source_mode`, `query_store_source` and related fields | `query_store_stats` | Present when the read used the wide or compare source. |
| `policy_version` | optional tables with a column policy | The version of the column policy that was applied. |
| `grain`, `source_table`, `rollup_version` | hourly and daily optional tables | The grain, the source table and the rollup version. |
| `read_from`, `read_to` | tables with their own read window | The range actually read. A daily table's lookback range, or an hourly rollup's window plus the counter bridge lookback before it. |
| `daily_missing_servers` | daily grain | Servers missing from the expected set. |
| `change_key_columns`, `change_baseline`, `change_rows_suppressed` | change grain | The change key, whether this is a full baseline and the rows suppressed as unchanged. |
| `schema_fingerprint` | when computed | A fingerprint of the source schema, to detect drift. |
| `store_read_ms`, `store_connect_ms`, `window_cache_build_ms`, `pace_sleep_ms`, `parse_ms`, `content_fetch_calls`, `content_rows_fetched`, `content_bytes_fetched` | when measured | A split of the store time. A field that is not measured is left out. |
| `key_merge_ms`, `state_open_ms`, `state_filter_ms`, `plan_fetch_gate_ms`, `content_resolve_ms`, `content_loop_ms`, `row_append_ms`, `sha256_ms` | `plan_shape` and its companions, `query_text` (when measured) | Local phases of the dimension exporters, in ms: reading and merging the keys out of the window file, opening the state store, the state-store filters, the plan-fetch gate, resolving Query Store keys to digests or text, the content loop end to end (it contains `row_append_ms`, `parse_ms`, the pacing sleep and the content fetches), appending rows to the parquet writers, and hashing the file. A phase that did not run is left out. |
| `window_open_ms`, `wide_gate_ms`, `wide_validate_ms`, `wide_server_names_ms`, `wide_name_ms`, `compare_ms`, `window_build_ms` | `query_store_stats`, with `--query-store-source wide` or `compare` | Phases of the Query Store window build in ms, next to `wide_read_ms` and `raw_read_ms`. `window_build_ms` is the whole build and contains the others. |
| `upload_ms` | with `--upload` | Wall time to upload this entry's file. The exporter writes the manifest again with these times before it uploads the manifest. |

A field that does not apply to a table is left out or null. New fields can appear in any manifest without a version bump.

`columns` is read back from the written file, in the core manifest and in the optional manifest alike, so it matches what `DESCRIBE` of the file returns.

## 4. Rows can arrive twice

The same row can show up in more than one file. Causes:

- The fast and hourly families overlap on purpose.
- A window is exported again after a failure or a change in settings.
- A catch-up run covers windows that an earlier run already covered.

A consumer must dedupe on identity.

| Kind | Identity |
|---|---|
| window | The store, the table and the window. Replace every row of a (store, table, window) when a newer file for it arrives. |
| snapshot | The store, the table and the snapshot time. Replace by (store, table, snapshot time). |
| dimension | The key columns in the table below. Keep one row per key. |

The `source_store` column on a row is the store name. It matches the `store` field of the manifest.

## 5. Tables

The two tables below are generated from `darling-export describe-tables --json`.
Run that command for the list that matches your build.
The Exported column of the optional table says `blocked` for a table the registry lists but does not export.
Naming a blocked table in `--tables` writes a `skipped_optional` entry whose reason starts with `blocked:`.

Notes that apply to every table:

- Join rows across tables with `source_store` and `server_name`. Never join on `server_id`. The numeric id belongs to one store and does not match across stores.
- Timestamps are UTC and have no time zone, except `first_seen` and `last_seen` in `query_tag_sightings`, which are timestamps with a time zone (UTC).
- A column keeps the unit of the store column it comes from. The exporter does not convert units. Column names end in a unit when there is one, such as `_ms`, `_us`, `_mb`, `_bytes` or `_seconds`.
- A column that was added later in the store can be missing from older files. Treat a missing column as null.
- A column can have a wider type in newer files (see section 7). Read files of several versions together by column name, and let the wider type win. In DuckDB that is `read_parquet([...], union_by_name = true)`. Without it, DuckDB takes the types of the first file, and an older file listed first rounds the newer values.

### Core tables

| Table | Kind | Grain | Time column | Key columns |
|---|---|---|---|---|
| `perfmon_stats` | window | event | `collection_time` | none |
| `wait_stats` | window | event | `collection_time` | none |
| `file_io_stats` | window | event | `collection_time` | none |
| `memory_stats` | window | event | `collection_time` | none |
| `cpu_utilization_stats` | window | event | `collection_time` | none |
| `spinlock_stats` | window | event | `collection_time` | none |
| `latch_stats` | window | event | `collection_time` | none |
| `tempdb_stats` | window | event | `collection_time` | none |
| `deadlocks` | window | event | `collection_time` | none |
| `blocked_process_reports` | window | event | `collection_time` | none |
| `collection_log` | window | event | `collection_time` | none |
| `query_stats_hourly` | window | hourly | `hour` | none |
| `procedure_stats_hourly` | window | hourly | `hour` | none |
| `query_store_stats` | window | event | `interval_start_time_utc` | none |
| `plan_shape` | dimension | event | `last_seen` | `source_store`, `server_name`, `query_plan_hash` |
| `query_text` | dimension | event | `last_seen` | `source_store`, `server_name`, `database_name`, `query_hash` |
| `procedure_plan` | dimension | event | `last_seen` | `source_store`, `server_name`, `database_name`, `schema_name`, `object_name`, `shape_hash` |
| `system_health_cpu` | window | event | `collection_time` | none |
| `system_health_system` | window | event | `collection_time` | none |
| `system_health_memory` | window | event | `collection_time` | none |
| `system_health_query_processing` | window | event | `collection_time` | none |
| `system_health_io` | window | event | `collection_time` | none |
| `system_health_io_pending` | window | event | `collection_time` | none |
| `system_health_errors` | window | event | `collection_time` | none |
| `system_health_waits` | window | event | `collection_time` | none |
| `system_health_memory_broker` | window | event | `collection_time` | none |
| `system_health_memory_node_oom` | window | event | `collection_time` | none |
| `plan_features` | dimension | event | `collection_time` | `source_store`, `plan_digest`, `statement_ordinal`, `feature_version` |
| `plan_warnings` | dimension | event | `collection_time` | `source_store`, `plan_digest`, `statement_ordinal`, `feature_version`, `warning_seq` |
| `plan_missing_indexes` | dimension | event | `collection_time` | `source_store`, `plan_digest`, `statement_ordinal`, `feature_version`, `index_seq` |

The `_hourly` core tables hold one row per server and key per hour.
The `system_health_*` tables are parsed from the SQL Server `system_health` session.
`system_health_cpu` holds the periodic utilization samples and the scheduler problem events (deadlocked schedulers, a non-yielding scheduler, IOCP listener or resource monitor, and a stalled dispatcher). `problem` names the problem and is null on a sample, so filter on `problem IS NULL` to count or average samples. `opcode`, `node_id`, `scheduler` and `worker_utilization` are filled only on a problem row.
`system_health_errors` holds every `error_reported` event, whatever its severity or number.
`plan_features`, `plan_warnings` and `plan_missing_indexes` hold features that the exporter parses from the plan XML in `plan_shape` and `procedure_plan`.

### Optional tables

Optional tables are off unless the config or the command line names them.

An optional table is exported the same way wherever it is named: `--also`, `optional_tables` in the config, `--tables` on a manual run, or `families.fresh.tables`. It gets its column policy, its schema gate and its chunk guard, and its entry is in the optional manifest, never in the core manifest. A run whose `--tables` names only optional tables writes an optional manifest and no core manifest.

| Table | Kind | Grain | Time column | Key columns | Exported |
|---|---|---|---|---|---|
| `plan_correction` | window | change | `collection_time` | change key: `server_name`, `database_name`, `recommendation_name` | yes |
| `default_trace_events` | window | event | `collection_time` | none | yes |
| `memory_grant_stats` | window | hourly | `hour` | none | yes |
| `plan_cache_stats` | window | event | `collection_time` | none | yes |
| `session_stats` | window | event | `collection_time` | none | yes |
| `session_summary_stats` | window | hourly | `hour` | none | yes |
| `waiting_tasks` | window | event | `collection_time` | none | yes |
| `dmv_blocking_snapshots` | window | event | `collection_time` | none | yes |
| `memory_clerks` | window | event | `collection_time` | none | yes |
| `memory_pressure_events` | window | event | `collection_time` | none | yes |
| `cpu_scheduler_stats` | window | hourly | `hour` | none | yes |
| `job_history` | window | event | `collection_time` | none | yes |
| `index_object_stats` | window | daily | `collection_time` | none | yes |
| `database_size_stats` | window | daily | `collection_time` | none | yes |
| `database_states` | window | change | `collection_time` | change key: `server_name`, `database_name` | yes |
| `ag_database_replica_states` | window | change | `collection_time` | change key: `server_name`, `ag_name`, `database_name`, `replica_server_name`, `group_id` | yes |
| `ag_replica_states` | window | change | `collection_time` | change key: `server_name`, `ag_name`, `replica_server_name`, `group_id` | yes |
| `pvs_stats` | window | event | `collection_time` | none | yes |
| `query_store_health` | window | change | `capture_time` | change key: `server_name`, `database_name` | yes |
| `server_config` | window | change | `capture_time` | change key: `server_name`, `configuration_name` | yes |
| `server_properties` | window | change | `collection_time` | change key: `server_name` | yes |
| `database_config` | window | change | `capture_time` | change key: `server_name`, `database_name` | yes |
| `database_scoped_config` | window | change | `capture_time` | change key: `server_name`, `database_name`, `configuration_name` | yes |
| `trace_flags` | window | change | `capture_time` | change key: `server_name`, `trace_flag` | yes |
| `analysis_findings` | window | event | `analysis_time` | none | yes |
| `config_alert_log` | window | event | `alert_time` | none | yes |
| `incident_occurrences` | snapshot | event | `snapshot_time` | none | blocked |
| `servers` | snapshot | event | `snapshot_time` | none | yes |
| `attention_events` | window | event | `collection_time` | none | yes |
| `column_stats` | snapshot | event | `snapshot_time` | none | blocked |
| `column_stats_runs` | window | event | `collection_time` | none | yes |
| `query_store_hints` | window | event | `collection_time` | none | yes |
| `query_store_forced_plans` | window | event | `collection_time` | none | yes |
| `object_inventory` | window | event | `collection_time` | none | yes |
| `object_dependencies` | window | event | `collection_time` | none | yes |
| `identity_capacity` | window | event | `collection_time` | none | yes |
| `database_protection` | window | event | `collection_time` | none | yes |
| `resource_governor_stats` | window | event | `collection_time` | none | yes |
| `object_usage_snapshots` | window | event | `collection_time` | none | yes |
| `object_usage_deltas` | window | event | `collection_time` | none | yes |
| `query_tag_sightings` | window | event | `last_seen` | none | yes |
| `query_tags` | snapshot | event | `snapshot_time` | none | yes |
| `query_tag_assignments` | snapshot | event | `snapshot_time` | none | yes |
| `query_tag_rules` | snapshot | event | `snapshot_time` | none | yes |
| `query_tag_map` | snapshot | event | `snapshot_time` | none | yes |
| `long_query_completions` | window | event | `collection_time` | none | yes |
| `agent_alerts` | window | event | `collection_time` | none | yes |
| `schema_capture_passes` | window | event | `collection_time` | none | yes |
| `schema_objects` | window | event | `valid_from` | none | blocked |
| `schema_columns` | snapshot | event | `snapshot_time` | none | blocked |
| `schema_indexes` | snapshot | event | `snapshot_time` | none | blocked |
| `schema_constraints` | snapshot | event | `snapshot_time` | none | blocked |
| `schema_triggers` | snapshot | event | `snapshot_time` | none | blocked |
| `object_usage_runs` | window | event | `first_time` | none | blocked |
| `query_snapshots` | window | event | `collection_time` | none | yes |
| `pg_autovacuum_stats` | window | daily | `collection_time` | none | yes |
| `pg_blocking_edges` | window | event | `collection_time` | none | yes |
| `pg_buffer_usage` | window | event | `collection_time` | none | yes |
| `pg_column_stats` | window | daily | `collection_time` | none | yes |
| `pg_cpu_utilization` | window | hourly | `hour` | none | yes |
| `pg_database_size_stats` | window | daily | `collection_time` | none | yes |
| `pg_database_stats` | window | hourly | `hour` | none | yes |
| `pg_deadlocks` | window | event | `collection_time` | none | yes |
| `pg_extension_availability` | window | event | `collection_time` | none | yes |
| `pg_index_bloat` | window | daily | `collection_time` | none | yes |
| `pg_index_usage_stats` | window | daily | `collection_time` | none | yes |
| `pg_io_stats` | window | hourly | `hour` | none | yes |
| `pg_lock_stats` | window | event | `collection_time` | none | yes |
| `pg_log_events` | window | event | `collection_time` | none | yes |
| `pg_plan_capture_readiness` | window | event | `collection_time` | none | blocked |
| `pg_replication_slot_stats` | window | hourly | `hour` | none | yes |
| `pg_replication_stats` | window | hourly | `hour` | none | yes |
| `pg_server_config` | window | change | `collection_time` | change key: `server_name`, `name`, `database_name`, `role_name` | yes |
| `pg_session_states` | window | event | `collection_time` | none | yes |
| `pg_statement_stats` | window | hourly | `hour` | none | yes |
| `pg_table_bloat_stats` | window | daily | `collection_time` | none | yes |
| `pg_wait_stats` | window | hourly | `hour` | none | yes |
| `pg_wraparound_stats` | window | daily | `collection_time` | none | yes |
| `pg_write_stats` | window | hourly | `hour` | none | yes |
| `pg_xmin_horizon` | window | hourly | `hour` | none | yes |
| `pg_wait_sampling` | window | event | `collection_time` | none | yes |
| `pg_kernel_stats` | window | event | `collection_time` | none | yes |
| `pg_predicate_stats` | window | event | `collection_time` | none | yes |
| `pg_plan_capture` | window | event | `collection_time` | none | blocked |
| `pg_statement_text` | dimension | event | none | `source_store`, `server_name`, `queryid` | yes |

Some optional tables leave a column out, or add one the store table does not have:

- `query_snapshots` leaves out `query_plan` and `live_query_plan`. The plan XML reaches the files through `plan_shape`, `plan_features`, `plan_warnings` and `plan_missing_indexes`.
- `query_tag_sightings` leaves out `text_sample`, the query text sample kept with each sighting.
- `long_query_completions` leaves out `nt_username`, `server_principal_name` and its own `long_query_completion_id`. It keeps `client_app_name`, `statement_text` and `result`.
- `schema_objects` is blocked. Its column policy already leaves out `change_login` and `change_host`; `change_app` stays.
- `object_usage_snapshots`, `object_usage_deltas`, `query_tag_sightings`, `query_tag_assignments`, `query_tag_rules` and `query_tag_map` have no `server_name` in the store, only a `server_id`. The export adds `server_name` as the first column, read from `collect.servers`. It is NULL when the server is no longer registered. In `query_tag_assignments` and `query_tag_rules` a NULL `server_name` also means the row applies to every server.
- `query_tags`, `query_tag_assignments` and `query_tag_rules` keep their `id` column. Other tables name a row by it (`tag_id`, `rule_id`), so the `id` columns are the keys you join on. These ids belong to one store.
- `query_tag_sightings` has no `collection_time`. It is a table of state that is updated in place, so it is read on `last_seen`: each window holds the rows touched in that window, with their `first_seen` and `seen_count` as they stood at the read. `first_seen` and `last_seen` are timestamps with a time zone, in UTC. From store schema V327 a sighting that is seen again with nothing new leaves its row untouched and keeps its newer last-seen time in `collect.query_tag_sighting_stamps`, which this read does not export. Such a row is in the window of its first sighting, of a filled object name or text sample, and of the retention pass that carries the newer time into it, and its `last_seen` here can be older than the last time it was seen.
- `query_tags`, `query_tag_assignments`, `query_tag_rules` and `query_tag_map` are small and have no time column. They are read whole, once a day, like `servers`.

A table with grain `hourly` writes its rollup to `<table>_hourly` and no raw rows. The tables that do this are: `ag_database_replica_states`, `cpu_scheduler_stats`, `memory_grant_stats`, `pg_cpu_utilization`, `pg_database_stats`, `pg_io_stats`, `pg_replication_slot_stats`, `pg_replication_stats`, `pg_statement_stats`, `pg_wait_stats`, `pg_write_stats`, `pg_xmin_horizon`, `session_summary_stats`.

A table with grain `daily` writes the last complete collection cycle per server before 00:00 UTC. It is written in the run whose window starts at 00:00 UTC. If that run did not produce it, the first later run of the same UTC day produces it instead, with the same read range (`read_from`, `read_to`) and the same `snapshot_time`, and its manifest is that later window's. A `snapshot` table (`servers`) follows the same rule, stamped with the day's 00:00 UTC.

A table with grain `change` writes a row only when the tracked columns changed since the last exported row. The first export is a full baseline and its manifest entry has `change_baseline` set to true. The change keys are:

| Table | Change key columns |
|---|---|
| `plan_correction` | `server_name`, `database_name`, `recommendation_name` |
| `database_states` | `server_name`, `database_name` |
| `ag_database_replica_states` | `server_name`, `ag_name`, `database_name`, `replica_server_name`, `group_id` |
| `ag_replica_states` | `server_name`, `ag_name`, `replica_server_name`, `group_id` |
| `query_store_health` | `server_name`, `database_name` |
| `server_config` | `server_name`, `configuration_name` |
| `server_properties` | `server_name` |
| `database_config` | `server_name`, `database_name` |
| `database_scoped_config` | `server_name`, `database_name`, `configuration_name` |
| `trace_flags` | `server_name`, `trace_flag` |
| `pg_server_config` | `server_name`, `name`, `database_name`, `role_name` |

### Units of the main numeric columns

These are the units the store uses. The files keep them.

| Table | Column | Unit |
|---|---|---|
| `query_stats_hourly`, `procedure_stats_hourly` | `total_elapsed_time`, `total_worker_time` (and their rollups) | microseconds |
| `query_stats_hourly`, `procedure_stats_hourly` | `execution_count` | count |
| `query_store_stats` | `max_duration_us`, `max_cpu_time_us` | microseconds |
| `query_store_stats` | `execution_count` | count |
| `wait_stats` | `wait_time_ms`, `signal_wait_time_ms`, `delta_wait_time_ms` | milliseconds |
| `wait_stats` | `waiting_tasks_count` | count |
| `file_io_stats` | `read_bytes`, `write_bytes` | bytes |
| `file_io_stats` | `io_stall_read_ms`, `io_stall_write_ms` | milliseconds |
| `cpu_utilization_stats` | `sqlserver_cpu_utilization`, `other_process_cpu_utilization` | percent |
| `memory_stats` | columns ending in `_mb` | megabytes |
| `system_health_memory` | columns ending in `_gb` | gigabytes, with two decimals from contract version 2 |
| `tempdb_stats` | columns ending in `_mb` | megabytes |
| `latch_stats` | `wait_time_ms` | milliseconds |
| `blocked_process_reports` | `wait_time_ms` | milliseconds |
| `perfmon_stats` | `cntr_value`, `delta_cntr_value` | the unit of the counter. See `counter_name`. |
| `memory_grant_stats`, `memory_clerks`, `plan_cache_stats`, `database_size_stats` | columns ending in `_mb` | megabytes |
| `query_snapshots` | `cpu_time_ms`, `total_elapsed_time_ms` | milliseconds |
| `query_snapshots` | `granted_query_memory_gb` | gigabytes |
| `waiting_tasks` | `wait_duration_ms` | milliseconds |
| `job_history` | `run_duration_seconds` | seconds |
| `ag_database_replica_states` | `log_send_queue_size`, `redo_queue_size` | kilobytes |
| `ag_database_replica_states` | `log_send_rate`, `redo_rate` | kilobytes per second |
| `ag_database_replica_states` | `secondary_lag_seconds` | seconds |
| `pg_statement_stats` | `total_exec_time_ms` | milliseconds |
| `pg_wait_stats` | `wait_time_us` | microseconds |
| `pg_replication_stats` | `write_lag_ms`, `flush_lag_ms`, `replay_lag_ms` | milliseconds |
| `pg_io_stats`, `pg_table_bloat_stats`, `pg_index_bloat`, `pg_replication_slot_stats` | columns ending in `_bytes` | bytes |
| `pg_session_states` | `state_duration_ms`, `xact_duration_ms`, `query_duration_ms` | milliseconds |
| `pg_cpu_utilization` | `cpu_percent`, `acu_utilization_percent` | percent |

Counter columns in cumulative tables grow until the source restarts. Rows in a `*_hourly` rollup have `_first`, `_last`, `_delta_in_hour` and `_delta_hour_bridged` columns for a counter. A drop in a counter counts as a reset, and the delta then uses the value after the reset.

- `_delta_in_hour` sums the steps between the hour's own samples. The step from the previous hour's last sample into this hour belongs to no hour, so a day's sum of `_delta_in_hour` is a lower bound on the counter's growth.
- `_delta_hour_bridged` adds that step. The exporter reads each key's last sample before the window (`read_from` on the entry is the window start minus that lookback) and counts the step from it to the hour's first sample. A day's sum of `_delta_hour_bridged` is the counter's growth over the day. When no sample exists in the lookback, the two columns are equal.

The tables with counter columns are `pg_statement_stats_hourly`, `pg_database_stats_hourly`, `pg_io_stats_hourly`, `pg_write_stats_hourly` and `pg_replication_slot_stats_hourly`.

The Parquet types follow the store types. Exact numerics with a precision and scale stay `DECIMAL(p,s)`. Unconstrained numerics become `DOUBLE`. The manifest lists the DuckDB type of every column.

## 6. Kinds and grains

Kinds:

- **window**: rows with a time column, filtered to `[from, to)`.
- **snapshot**: a table with no time column of its own. The exporter stamps `snapshot_time` on each row with the day's 00:00 UTC. It is written once a day, in the window that starts at 00:00 UTC, or in the first later window of the day when that one did not produce it.
- **dimension**: a table that holds content or keys, such as `plan_shape` and `query_text`. The exporter writes a key once. It remembers the keys it already wrote in its local state, so a later run does not write them again. The `--ignore-state` flag writes them again.

Grains:

- **event**: every row in the window, unchanged.
- **hourly**: one aggregated row per server and key per hour.
- **daily**: the last complete cycle per server before 00:00 UTC.
- **change**: a row only when the tracked columns changed.

## 7. The schema-change rule and `contract_version`

The version is an integer. The current value is 2.

No bump:

- adding a column
- adding a table
- adding a manifest field

Bump:

- removing, renaming or retyping a column
- changing a column's units or meaning
- changing the key layout or the file names
- changing what a manifest field means

Versions:

- **2**: the ten `_gb` columns of `system_health_memory` are `DOUBLE` with two decimals. In version 1 they are `BIGINT` and hold whole gigabytes, rounded down. `system_health_cpu` also holds scheduler problem events, which have `problem` filled.
- **1**: the first version.

A consumer should check `contract_version`. If the value is higher than the consumer supports, it should stop and leave the manifest unread. It should not guess.

## 8. Cadence and retention

The contract does not say how often to run the exporter or how long to keep files. Both are your choice.

The `run` command has a scheduler for hourly use. See the README. It prunes only its own local output folder, logs and temporary files. It never deletes anything at the destination.
