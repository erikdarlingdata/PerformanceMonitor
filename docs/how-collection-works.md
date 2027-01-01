# How Collection Works

Audience: contributors.

A tour of the collection pipeline for people who know SQL but don't know this codebase. Read this, then read two or three collector definitions, and you'll understand 80% of what Performance Monitor is doing on your servers.

There is **one collection brain and two storage engines**. Every collector — the exact T-SQL sent to a monitored server, the result-row mapping, the delta rules, the default cadence, the retention horizon — is defined once in the shared `PerformanceMonitor.Collectors` library. **Lite** writes those rows to DuckDB; **Darling** writes the same rows to PostgreSQL. A collector change lands once and both editions get it.

> The **Full / Dashboard edition is deprecated** (SQL Agent jobs running T-SQL stored procedures into a `PerformanceMonitor` database). Existing installs keep working, but it does not share the collector library and is not described here. Its source is frozen in a zip (see [deprecated/README.md](../deprecated/README.md)). Its READMEs are inside the zip. The `install/*.sql` scripts at the repo root belong to it.

---

## The shared collector library

**Project**: [`PerformanceMonitor.Collectors`](../PerformanceMonitor.Collectors/)

This library is deliberately dependency-free — it has **zero PackageReferences**. No `Microsoft.Data.SqlClient`, no DuckDB, no Npgsql. Definitions emit SQL *text* and read results through `System.Data.Common.DbDataReader`; the host SKU supplies the connection and the row writer. That is what makes one definition serve both storage engines.

### What a collector definition looks like

Each collector is a sealed singleton deriving from `CollectorDefinitionBase<TRow>`:

```csharp
public sealed class WaitStatsCollector : CollectorDefinitionBase<WaitStatsRow>
{
    public static readonly WaitStatsCollector Instance = new();

    public override string Name => "wait_stats";
    public override string TargetTable => "wait_stats";
    public override IReadOnlyList<CollectorColumn> PayloadColumns => ...;

    public override CollectorQuery BuildQuery(CollectorContext context) => ...;   // the T-SQL
    public override ValueTask<List<WaitStatsRow>> ReadAsync(DbDataReader reader, ...);
    public override void WritePayload(WaitStatsRow row, ICollectorRowWriter writer, ...);
}
```

The four members that matter: **`BuildQuery`** returns the SQL text plus parameters, **`ReadAsync`** maps the reader into typed rows, **`WritePayload`** hands each row's columns to whichever writer the SKU supplied, and **`PayloadColumns`** declares the table shape that the storage layer generates DDL from. Definitions are stateless and thread-safe; per-cycle state rides on `CollectorContext`.

Optional behaviours a definition can opt into, all with sensible defaults on the base class:

| Member | Purpose |
| --- | --- |
| `AppliesTo(target)` | Skip the collector on targets that can't serve it (Azure SQL DB, missing msdb, version floors) |
| `RunsPerDatabase(target)` | Run once per database instead of once per server (Azure SQL DB has no cross-database DMV reach) |
| `WatermarkColumn` / `NumericWatermarkColumn` / `PerDatabaseWatermarkColumn` | Incremental collection — only pull rows newer than what's already stored |
| `BuildEnumerationQuery` / `BuildPerItemQuery` | Two-phase collection: list the items (usually databases), then query each one |
| `BuildSupplementalQuery` | A best-effort second result set that enriches the primary rows; failure never fails the collector |
| `EmitsProbeFailures` | The definition returns a trailing `(item, error)` result set so per-item failures get summarized instead of lost |
| `YieldsOnLockTimeout` | Treat a lock timeout as "come back later," not an error (only `query_snapshots`) |
| `StateKeys` | Persist a cursor the SQL can't derive — e.g. `default_trace_events` remembering its last trace file |
| `CommandTimeoutSecondsOverride` | Set the command timeout in place of its default (60 seconds in Darling, 30 in Lite). Ten definitions do: `index_object_stats` (300 s), `query_store` (500 s), `query_store_forced_plans` (120 s), `query_store_hints` (120 s), `database_protection` (120 s), `identity_capacity` (120 s), `agent_alerts` (30 s), `pg_buffer_usage` (120 s), `pg_wait_sampling` (120 s) and `pg_index_bloat` (60 s) |
| `PerItemTextByteBudget` | Stop a text-heavy drain mid-read and defer the backlog rather than ballooning memory |

### The three registration tables

There is **no DI container for collectors**. A new definition is wired up by adding it to three static tables, and a test pins them against each other so you can't add one and forget the others:

| Concern | File | Shape |
| --- | --- | --- |
| Schema catalog — drives DDL generation | [`CollectorCatalog.cs`](../PerformanceMonitor.Collectors/CollectorCatalog.cs) | `IReadOnlyList<ICollectorSchemaInfo> All` — one `XCollector.Instance` entry per collector (more than 40 SQL Server and more than 50 PostgreSQL) |
| Cadence, retention, default-enabled | [`CollectorScheduleDefaults.cs`](../PerformanceMonitor.Collectors/CollectorScheduleDefaults.cs) | `record Entry(int FrequencyMinutes, int RetentionDays, bool DefaultEnabled = true)` — more than 70 entries |
| Runtime dispatch (Darling) | [`DarlingWorker.cs`](../Darling/PerformanceMonitor.Darling.Service/DarlingWorker.cs) | `s_dispatch` — more than 70 typed lambdas |

The catalog is deliberately **engine-mixed**: the schema generator walks it to create tables and one
store can hold both engines' data, so splitting it per engine would fragment DDL generation. What keeps
dispatch honest is a separate gate — each definition declares a `TargetEngine`, and both SKUs drop
wrong-engine collectors before dispatch, so a PostgreSQL definition is never sent to a SQL Server target
or the reverse.

`FrequencyMinutes = 0` means **collect once on connect** — used for config snapshots (`server_config`, `database_config`, `database_scoped_config`, `trace_flags`, `server_properties`) that only change across restarts. `DefaultEnabled: false` ships a collector off; only `long_query_completions` does, because enabling it creates an Extended Events session on the target.

---

## Darling: the 24/7 service

**Project**: [`Darling/PerformanceMonitor.Darling.Service`](../Darling/PerformanceMonitor.Darling.Service/) · operator guide: [`Darling/README.md`](../Darling/README.md)

### The sweep loop

`DarlingWorker` is a `BackgroundService`. It ticks every **15 seconds** — that is the *scheduling* tick, not a collection interval. On each tick it walks every enabled server and runs whatever is due.

Per-server sweeps run concurrently behind a semaphore sized by `MaxConcurrentSweeps` (default 4, clamped 1–16, resizable at runtime). Within one server, a semaphore serializes the scheduled sweep against an on-demand `snapshot_now`, so a user-triggered snapshot never interleaves with the regular cadence.

`RunDueCollectorsAsync` iterates the collector names, resolves each one's effective schedule, and runs anything whose next-due time has passed, then sets `NextDue = now + FrequencyMinutes`. On reconnect, first-due times are seeded from the persisted `MAX(collection_time)` per collector plus a per-server jitter, so restarting the service resumes the real cadence instead of re-phasing every collector to the same instant.

### Running one collector

[`DarlingCollectorRunner.RunAsync`](../Darling/PerformanceMonitor.Darling.Service/DarlingCollectorRunner.cs) has three execution paths, chosen by what the definition declares:

1. **Plain** — one query, optional supplemental query, map rows, write.
2. **Per-database** — open a connection per database and run the same query in each (Azure SQL DB).
3. **Enumerate-then-iterate** — run the enumeration query to get an item list, optionally probe it, then run the per-item query for each.

Rows are written to PostgreSQL through `PgCollectorRowWriter` using **binary COPY**. Large text — query text and plan XML — is diverted to hash-keyed dimension tables (`query_text_dim`, `query_plan_dim`) instead of being stored inline, because inline payload was 94% of one 250 GB field store.

### Error isolation

Every run is wrapped so that one failure never stops the sweep. It writes exactly one row to `collect.collection_log` and returns zero rows. That row *is* the heartbeat — there is no separate heartbeat table.

| Status | Meaning |
| --- | --- |
| `SUCCESS` | Completed, including a legitimate zero rows |
| `PERMISSIONS` | A grant is missing — the collector is skipped, not broken |
| `EXTENSION_MISSING` | A PostgreSQL extension the collector declares isn't installed — the message names it; `CREATE EXTENSION` is the remedy, not a grant |
| `SESSION_MISSING` | An expected Extended Events session isn't there. The app creates its sessions at connect and ensures them again at least once an hour, so it creates a missing session and starts a stopped one within the hour, with no restart. The create needs `ALTER ANY EVENT SESSION` |
| `YIELDED` | Lock timeout on a collector that opted into yielding; excluded from error rates and health bands |
| `ERROR` | Anything else. Fatal or timeout additionally forces a reconnect and re-probe on the next tick |

Health is *derived* from that log by the shared `CollectorHealthClassifier` (`NEVER_RUN`, `NO_PERMISSIONS`, `EXTENSION_MISSING`, `FAILING`, `STALE`, `WARNING`, `HEALTHY`). Its thresholds are **relative to each collector's own cadence**, with the old flat values as floors — `FAILING` at `max(24h, 2 × interval)`, `STALE` at `max(4h, 1.5 × interval)` — so a 60-minute collector isn't judged like a 1-minute one. The on-connect collectors are exempt from staleness. One classifier is shared by Lite, the viewer, and the service so the three can't drift. One more word is not a health band: `NO_RECENT_RUN`, shown for an enabled collector with a set run time and no run in the last 7 days.

Observability writes are deliberately failure-isolated: they log at debug and never throw, because an observability write must never break the collection loop.

### The store

Schema is **generated from the catalog**, not hand-written — there is no migration framework and no `.sql` files. [`PgSchemaGenerator`](../Darling/PerformanceMonitor.Darling.Storage/PgSchemaGenerator.cs) walks `CollectorCatalog.All` to emit DDL, and [`PgMigrations`](../Darling/PerformanceMonitor.Darling.Storage/PgMigrations.cs) is an append-only ladder of versioned rungs applied once each under an advisory lock.

Two schemas: **`collect`** is service-written and user-read; **`config`** is the operator's write surface (server list, alert thresholds, schedule overrides, commands). Every fact table starts with the same four columns —

```sql
collection_id   bigint    NOT NULL,   -- or deadlock_id, config_id, … per collector
collection_time timestamp NOT NULL,   -- or capture_time on config snapshots; the partition column
server_id       integer   NOT NULL,
server_name     text      NOT NULL
```

— followed by nullable payload columns. Fact tables have **no primary key** (a hypertable's unique constraint must include the partition column, and COPY ingest doesn't want one) and are indexed `(server_id, <time column>)`. Timestamps are naive UTC `timestamp`, never `timestamptz`.

`server_id` is not a sequence. It is a deterministic FNV-1a hash of `host[:database][:pg][:port][:RO]`, computed client-side by `ServerIdHelper`. The `:pg` part is added for a PostgreSQL server only, and the `:port` part only when the entry gives a port. The `:RO` part is added for read-only intent, and always comes last. Both editions derive the same id for the same server, so collected rows join desired-state config without a lookup. `server_id = 0` is a reserved fleet sentinel used for run-records that aren't about one server.

**TimescaleDB is optional and auto-adopted.** If the extension is present, the service converts collector tables to hypertables that start with 1-day chunks. The service can narrow the heaviest raw tables to 12 or 6 hours (`RawChunkIntervalPlanner`). It adds compression after 1 day segmented by `server_id`, and continuous aggregates for hourly/daily rollups and baselines. Without it, the store runs in plain PostgreSQL mode, fully supported. There is no configuration flag either way. Compressed chunks stay queryable — compression *is* the archival tier.

### Schedules and overrides

Effective cadence and retention resolve per collector per server, **per column**, so a partial override falls through to the layer beneath it:

1. Per-server row in `config.config_collector_schedules`
2. Fleet-wide row in the same table (`server_id IS NULL`)
3. The code default in `CollectorScheduleDefaults`

That table is intentionally seeded empty — an absent row means "use the default," so deleting override rows is a clean reset. Any write to the control plane bumps `config_service.config_version` via a trigger, and the worker polls that one integer each sweep and hot-swaps its live config. There is no schedule knob in `darling.json`.

### When the daily collectors run

A collector that runs once a day or less often (1440 minutes, or a multiple of it) can have a **run time**. The run time is a fixed time of day, such as `02:00`. A heavy collector then runs in a quiet hour instead of whenever the service happened to start.

The run time is optional. It sits in a table of its own (`config.config_collector_run_times`, one row per collector), per server or fleet-wide. A server's own row wins. A run time of `-1` on a server's row means "no fixed time" and stops a fleet-wide time from applying there. A collector that runs more often than once a day cannot have one.

The run time is on the **monitored server's own clock**, not the service's and not UTC. A fleet in several time zones therefore runs each server at its own 02:00. The clock comes from the server's newest `server_properties` row. Until that row exists, the run time reads as UTC. Each day's slot is worked out from that day's local date, so it stays at the same local time across a daylight-saving change.

Each server has its own slot: the run time plus a fixed spread of under 60 minutes, taken from the server id. A fleet-wide run time therefore does not start every server in the same minute, and a server keeps its minute across restarts. A run can start from its slot until 60 minutes after it (the grace). Neither number is a setting. A collector that cannot start inside the grace **skips that day** and waits for the next slot. A missed day is never replayed. In Darling, a collector that runs less often than once a day and misses its slot gets the next day's slot. A restart of the service, or a change of the schedule, keeps the slot of the last run. A run asked for by hand counts as the last run too, so it moves the next one.

In Darling, every daily collector runs detached from its server's pass. A long daily run therefore does not hold the server's place in the sweep, and the server's one-minute collectors keep their cadence. At most 16 detached daily runs go at once across the fleet, and fewer when the store's connection pool is small. The cap is the smaller of 16 and the pool size minus the sweep width minus 8 kept free for reads. It is never below 1. A run past the cap waits for a free place and is never dropped. It starts when a place under the cap frees, which can be after the grace hour.

Lite runs a daily collector only while it is open, one collector at a time per server. With a run time, it does not catch up for a day it was closed. Without one, an overdue daily collector runs once when Lite reopens.

`get_collection_health` shows each collector's run time (`run_at`) and when it is next due (`next_run_utc`). A full row always carries both, empty for a collector with no run time. By default, both apps only name a healthy collector with nothing to report. A collector that needs a look gets a shorter row, which carries them only if the collector has a run time. To see the full row of one collector, pass `collector_name`. To see every full row, pass `full_detail=true`. The health bands stay on the collector's shipped cadence, and a run time does not change them.

A skipped day crosses the 36-hour stale line before the next slot. In both apps, the row says so in `run_time_note`. A full row always carries it (empty when no day was skipped). A shorter row carries it only when a day was skipped. Lite's note also says that Lite collects only while it is open.

A partial row leaves out every key whose value is null, false or 0, so a missing key means one of those. Only `collector`, `status`, `partial_detail`, `total_runs` and `errors` are always there. A partial row writes its times to the whole second. `full_detail=true` returns every field, with full precision.

### Retention

Three independent mechanisms:

- **Daily service purge** — horizons come from `CollectorScheduleDefaults` (7 days for snapshot-ish collectors, 30 for most, 90 for size/index/PVS, 365 for `job_history`, 396 for `server_properties`). With TimescaleDB this is `drop_chunks`, which is metadata-only; without it, a time-sliced `DELETE` that is safe against compressed chunks. Failure-isolated per table, with an auditable run-record under `server_id = 0`. `collection_log` rides the same sweep but is not a collector and carries its own horizon: 60 days, twice the base window, so a run-record outlives the metric rows it explains.
- **TimescaleDB retention policies** for the rollup tiers — raw `query_stats` at 4 days, hourly aggregates at 90, daily kept indefinitely. Every policy is created *paused* and arms itself only once it can prove each downstream consumer has already captured the range it would drop. The governing rule, stated in the code: never drop what your consumer has not captured yet.
- **Bounded deletes** for the non-hypertable tables (alert history at 90 days, terminal commands at 30 — a pending command is never purged at any age, and the force-plan bot's decision journal at 365, the longest horizon in the store because the record of what the bot would have forced has to outlive the metrics behind each decision).

Darling deliberately does not archive before deleting; compression is the archive.

### Schema tracking

Darling can keep a versioned history of the tables and views of the databases it monitors (#7643). It is the `schema_objects` collector, Darling only (Lite has no twin) and **off by default**. Enabling it creates this install's own `PerformanceMonitor_Darling_<id>_SchemaChanges` Extended Events session on the server; disabling it drops the session. A pass runs every 15 minutes by default (the collector's schedule; `set_collector_frequency` changes it), and `run_collectors_now` runs one at once. The history lives in the store's `schema_*` tables and is read through `get_object_definition`, `get_schema_changes` and `find_schema_objects`. Names, types and structure are returned at every `mcp.dataDetail` level; the expression texts (check, computed, default and filter definitions, and a view's text) are masked below `full`, and `find_schema_objects`' `definition_contains` needs `full`.

How a pass works, in the order it happens:

1. **Baseline.** The first pass over a database reads every user table and view (columns, indexes, constraints, triggers) and stores each as version 1, `change_kind = baseline`. A system database, a tool database in the identity-capacity skip list and a database outside the collector's database scope are not read.
2. **Events.** The session records committed DDL (`object_created`, `object_altered`, `object_deleted`, and the end of `sp_rename`, `sp_refreshview` and `sp_refreshsqlmodule`). Each later pass reads the new events and re-reads only the tables and views they name; an index event names its table, and DDL that names an object in three parts from another database is filed under the object's own database. A re-read that finds no difference in the canonical definition writes nothing, so a no-op `ALTER` leaves no version. Each version carries the login, application and host that the event named; the session records no statement text.
3. **Full reads.** Some events and every gap have the pass read the whole database and write only the differences, labelled `reconcile`. The pass log's `reason` says which: `session_started` (the session runs where no earlier pass had one, or a first pass stopped before it stored its position), `session_restarted` (a later create time, a counter that went back, or a reused event number), `events_lost` (a hole in the event sequence, events the full buffer pushed out, events the session itself dropped, or a cut XML read), `restored` (the database's `recovery_fork_guid` moved), `became_primary`, `returned_to_scope` (a database that a pass did not finish or did not see), `schema_transfer`, `renamed`, `module_refreshed` (a view refresh), `trigger_changed`, `periodic` (only when [`schemaFullReadDays`](darling/configuration.md#schemafullreaddays-integer-optional) is set: the database's last full read is that many days old) and `run_now`. A database that joins or leaves an Availability Group starts the history of its new key with a baseline (`history_key_changed`). Unless `schemaFullReadDays` is set, there is no periodic full re-read: with no gap and no event, a pass reads nothing and the pass log says so. With it set, the period counts from the latest of the database's baseline, last reconcile and last complete read, and a `periodic` read is planned even where the change-tracking session cannot run. A read that fails or runs out of the pass's budget leaves the times as they were and is tried again at the next pass.
4. **Drops.** An object is recorded as `dropped` only after a complete read. A read that hit the cap of 10,000 objects per database, that was denied `VIEW ANY DEFINITION`, or that was interrupted is marked incomplete and drops nothing. The permission check is per database (`HAS_PERMS_BY_NAME` on `VIEW DEFINITION` for the database): a `DENY VIEW DEFINITION` on one schema or object hides those rows from a read that still counts as complete, so their objects are recorded as dropped. No cheap exact check exists, so do not deny it to the monitoring login below the database level.

Each pass writes one row per database to `collect.schema_capture_passes` (what was read and written, whether it was complete, and a note), so "nothing changed" and "nothing was read" are different stored answers.

Limits worth knowing:

- The pass runs detached from the server's other collectors, as `query_store` does, so a long baseline or full read does not hold up the one-minute collectors. A pass that is still going when the next one comes due skips that tick, and the next pass reads the events from where the last one stopped.
- Only writable databases are tracked: a standalone database, an Availability Group primary or an Azure SQL Database. Secondaries, standby, restoring, read-only and snapshot databases are skipped. An Availability Group database keeps one history under the group, not one per replica.
- Whether a check or foreign key constraint is trusted (`is_not_trusted`) is stored and shown with each version but is not part of the definition a version is told apart by: a `BULK INSERT` or bcp run without `CHECK_CONSTRAINTS` changes it with no DDL. So a change of that flag alone, an `ALTER TABLE ... WITH CHECK CHECK CONSTRAINT` included, writes no new version.
- Trigger DDL reconciles its database, because the event names the trigger and not the table it belongs to. A rename reconciles its database too, so the old name is closed and the new one opened in one pass.
- The Azure SQL Database path (one session and one history per database) is covered by fakes only and has not been run against a real Azure instance.
- Closed versions are kept 30 days (the collector's retention). A current version stays while a pass still sees its database. When no pass has seen a database for the whole retention window (it was dropped or renamed, its server was removed, or it left the collector's scope), its whole history is removed, current versions too, with its state rows. A database that joins or leaves an Availability Group starts a new history under its new key with a baseline. The pass closes the old key's current versions at that time, so the old history is kept for the retention window and then ages out like any closed version. A group's history that another server of the group still writes is left open. See [Retention](#retention).
#### Column selectivity

Beside the definitions, Darling can keep how selective each column and column combination is (#8798). It is the `column_stats` collector, Darling only and **off by default**, and it reads only where `schema_objects` is on. It runs on its own hourly timer, outside the 15-minute pass above, and it never creates a schema version or a `get_schema_changes` row: statistics change on every update, so the numbers sit beside the versioned rows, as current rows only.

1. **Which databases.** The databases the scopes of both collectors cover, writable by the rules above (a secondary is skipped, an Availability Group database is kept under the group's key, and its rows are the group's: a new primary's reads replace the old primary's). A database where the login has no `SELECT` is skipped and counted; `precondition` is raised only when no database in scope has the grant, or when a database named in `column_stats`' own list lacks it.
2. **Candidates.** User tables and indexed views: index statistics and column statistics, auto-created ones included. Left out and counted: filtered statistics (their filter text can hold values), statistics on memory-optimized tables, XML, spatial and columnstore index statistics, and statistics never updated.
3. **Incremental read.** Each run lists the candidates with their `STATS_DATE`, compares with the stored rows, and reads with `DBCC SHOW_STATISTICS ... WITH STAT_HEADER` and `WITH DENSITY_VECTOR` only the statistics that are new, whose date differs, or whose stored schema, table, statistic or column names no longer match the catalog (a rename keeps `STATS_DATE`), one statistic at a time, so it also works on a server with memory-optimized tempdb metadata. The histogram is never read. Rows are stored in batches of 200 as they are read, so a first read that is cut by its budget continues on the next run. A restore (a new `recovery_fork_guid`), a new history key and `run_collectors_now` start from a fresh baseline.
4. **What is stored.** One row per statistic and leading column prefix in `collect.column_stats`: the column names (taken from `sys.stats_columns` by position, never by splitting DBCC's text), `all_density`, the statistic's row and sampled-row counts, its update time (`STATS_DATE` as the server gives it, compared on the next run, and the same instant in UTC, shown) and persisted sample percent. The clustering key columns that SQL Server appends to a nonclustered index's density vector are kept and marked `includes_clustering_key`. One row per database per run goes to `collect.column_stats_runs`; a database refused for no `SELECT` gets one row until the answer changes.
5. **What `get_object_definition` computes.** `distinct_estimate = 1 / all_density`, `rows_per_value = rows * all_density` and `selectivity = min(1, distinct_estimate / rows)` (1.0 is unique); all three are null for an empty table or a zero density. When several statistics give the same column list, the one with the most sampled rows wins, then the newest. `sampled_percent` is the sampled rows over the rows. The `unique` label needs a unique index or constraint over exactly those columns; `low selectivity` marks a single column over 100,000 rows per value.

The collector's setup, its permission and the status words are in [Turn on column selectivity](darling/collector-settings.md#turn-on-column-selectivity-column_stats), and the grant is in the [permissions guide](permissions.md#column-selectivity-per-database-select-optional).


---

## Lite: the desktop edition

**Project**: [`Lite`](../Lite/)

Lite is a standalone WPF app — no service, no central store. It runs the **same collector definitions**, and its `RemoteCollectorService.<Name>.cs` partials are thin delegations, one per collector:

```csharp
private Task<int> CollectCpuUtilizationAsync(ServerConnection server, CancellationToken cancellationToken)
    => RunCollectorDefinitionAsync(CpuUtilizationCollector.Instance, server, cancellationToken);
```

The SQL is not in those files — it is in the shared definition. That is the cross-SKU parity contract: engine quirks and dedup rules live in one place so Lite and Darling cannot disagree about what a collector means.

Storage is a local DuckDB file plus a Parquet archive. DuckDB is single-writer, so collectors for a given server run **sequentially**; multi-server parallelism still works, each server running its own serialized chain. The default schedules are `ScheduleManager.GetDefaultSchedules`, with 43 entries (one per Lite collector). A test checks them against the shared defaults. A per-user `collection_schedule.json` in Lite's config folder keeps changes. The repo file [`Lite/config/collection_schedule.json`](../Lite/config/collection_schedule.json) is an old seed that lists only 25 of them. Schedules are not in a table, and retention runs inline at the end of each cycle.

---

## Where to look next

**To understand a collector**, read its definition in `PerformanceMonitor.Collectors/<Name>Collector.cs`. The `BuildQuery` body is the exact SQL sent to your server — that is the whole story of what it touches.

**To understand what's stored**, read [`Darling/Darling.Tests/Fixtures/migration-ladder-*.sql`](../Darling/Darling.Tests/Fixtures/). It is the entire schema ladder as resolved SQL, regenerated per release, and it is the fastest way to see every table without reading a generator. Do not hand-edit it.

**To add a collector**, you need four edits: the definition itself, a `CollectorCatalog.All` entry, a `CollectorScheduleDefaults.All` entry, and — for Darling — an `s_dispatch` lambda plus an append-only migration rung spelling out the table in the generator's column order. Migration versions are never edited or reordered; the runner only applies versions above the store's current max. Pinned tests will tell you which of the four you forgot.

**To trace a UI element back to data**, follow the XAML binding to its `*.xaml.cs`, then the service call into the query layer (`LocalDataService.*` in Lite, `DarlingDataReader.*` in Darling).

If something feels genuinely undocumented rather than "read the code," open an issue. Gaps get prioritized based on what comes up.
