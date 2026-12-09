/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the V53 <c>collect.store_metrics</c> store surface (#2068): the migration's identity, the viewer
/// schema gate a StorageVersion bump obligates, the sweep SQL's dialect and shape, and the invariant the
/// whole design leans on — the table that MEASURES the compression/retention machinery is not in the
/// collector catalog, so that machinery can never recurse onto it (no hypertable conversion, no
/// compression policy, no catalog-driven purge; its retention is the sweep's own bounded DELETE).
///
/// <para><b>#1776 own-store</b> — the live tests here mint their own scratch databases via
/// ScratchPostgres (they apply compression policies and drive run_job, which the shared fixture must
/// never inherit), so they cannot race the shared store and serializing them would be pure slowdown.</para>
/// </summary>
public sealed class StoreSelfMetricsTests
{
    [Fact]
    public void V53_MigrationIdentity_AndStorageVersionTracksTheNewestRung()
    {
        var v53 = PgMigrations.Scripts.Single(m => m.Version == 53);

        Assert.Equal("store-self-metrics", v53.Name);

        /* collect.-qualified like V44/V47/V49, and idempotent so a re-run is a no-op. */
        Assert.Contains("CREATE TABLE IF NOT EXISTS collect.store_metrics (", v53.Sql, StringComparison.Ordinal);
        Assert.Contains(
            "CREATE INDEX IF NOT EXISTS idx_store_metrics_time ON collect.store_metrics(metric_time);",
            v53.Sql,
            StringComparison.Ordinal);

        /* A PLAIN table by design — the compression/retention machinery this table measures must never
           recurse onto it, and a tiny hourly series needs neither chunks nor compression. */
        Assert.DoesNotContain("create_hypertable", v53.Sql, StringComparison.OrdinalIgnoreCase);

        /* Every column the sweep writes must exist in the migration, or the first hourly run after an
           upgrade fails on a column fresh code writes and the upgraded store lacks. */
        foreach (var column in new[]
        {
            "metric_time", "object_name", "object_kind", "total_bytes", "compressed_before_bytes",
            "compressed_after_bytes", "chunk_count", "row_count", "enabled_server_count",
        })
        {
            Assert.Contains($"    {column} ", v53.Sql, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void V56_JobTelemetryColumns_MigrationAndSweepAgree_AndTheProbeKnowsTheRung()
    {
        /* #2136: every column the background-job sweep arm writes must exist in the V56 migration, or the
           first hourly run after an upgrade fails on a column fresh code writes and the store lacks —
           the exact failure class the V53 column pin above guards. */
        var v56 = PgMigrations.Scripts.Single(m => m.Version == 56);
        Assert.Equal("store-metrics-background-jobs", v56.Name);
        foreach (var column in new[]
        {
            "last_run_duration_ms", "schedule_interval_ms", "total_runs", "total_failures",
        })
        {
            Assert.Contains($"ADD COLUMN IF NOT EXISTS {column} bigint", v56.Sql, StringComparison.Ordinal);
            Assert.Contains(column, StoreSelfMetrics.BackgroundJobInsertSql, StringComparison.Ordinal);
        }

        /* The insert reads only TimescaleDB catalog surfaces, which is why the sweep gates it with the
           hypertable arm — a plain-PG store skips it silently. schedule_interval rides along so
           "duration vs cadence" — the tripwire that matters — is one division over the stored series. */
        Assert.Contains("FROM timescaledb_information.job_stats", StoreSelfMetrics.BackgroundJobInsertSql, StringComparison.Ordinal);
        Assert.Contains("JOIN timescaledb_information.jobs", StoreSelfMetrics.BackgroundJobInsertSql, StringComparison.Ordinal);
        Assert.Contains("'background_job'", StoreSelfMetrics.BackgroundJobInsertSql, StringComparison.Ordinal);

        /* The probe sentinel + arm: a fully-migrated V56 store maps to exactly the required version
           (the connect-time-gate trap), and a V55 store without the columns caps at 55. */
        Assert.Contains("column_name = 'last_run_duration_ms'", ViewerDataService.StoreSchemaProbeSql, StringComparison.Ordinal);
        Assert.Equal(56, ViewerDataService.MapProbedSchemaVersion(
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, hasJobMetricsColumns: true));
        Assert.Equal(55, ViewerDataService.MapProbedSchemaVersion(
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, hasJobMetricsColumns: false));
    }

    [Fact]
    public void V57_CadenceKnob_MigrationSettingsAndProbeAgree()
    {
        /* #2136 (the alert half): the knob column the settings surfaces name must exist in the V57
           migration — the same first-run-after-upgrade failure class the V53/V56 column pins guard. */
        var v57 = PgMigrations.Scripts.Single(m => m.Version == 57);
        Assert.Equal("store-job-cadence-knob", v57.Name);
        Assert.Contains(
            "ADD COLUMN IF NOT EXISTS store_job_cadence_warn_percent integer NOT NULL DEFAULT 25",
            v57.Sql, StringComparison.Ordinal);

        /* The probe sentinel + arm: a fully-migrated V57 store maps to exactly the required version,
           and a V56 store without the knob caps at 56. */
        Assert.Contains("column_name = 'store_job_cadence_warn_percent'", ViewerDataService.StoreSchemaProbeSql, StringComparison.Ordinal);
        Assert.Equal(57, ViewerDataService.MapProbedSchemaVersion(
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, hasJobMetricsColumns: true, hasJobCadenceKnob: true));
        Assert.Equal(56, ViewerDataService.MapProbedSchemaVersion(
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
            true, true, true, true, true, true, hasJobMetricsColumns: true, hasJobCadenceKnob: false));
    }

    [Fact]
    public void StoreMetrics_IsNotACollectorTable_SoTheMachineryItMeasuresCannotReachIt()
    {
        /* TimescaleSupport's hypertable conversion + compression policies and DarlingRetention's purge both
           enumerate the collector catalog. store_metrics must stay OUT of it: a catalog entry would convert
           the self-metrics table into a hypertable (recursing the machinery onto its own measurement) and
           hand its retention to the policy path instead of the sweep's own 400-day DELETE. */
        Assert.DoesNotContain(TimescaleSupport.HypertableTables, schema => schema.TargetTable == "store_metrics");
    }

    [Fact]
    public void ViewerSchemaGate_KnowsV53_SoAFullyMigratedStoreIsNotRefused()
    {
        /* The trap a StorageVersion bump sets: a probe that cannot SEE the newest migration maps every
           healthy store below RequiredStoreSchemaVersion and the connect-time gate refuses it permanently.
           Invariant form, no literal to go stale: the gate always requires exactly the build's version. */
        Assert.Equal(StorageVersion.SchemaVersion, ViewerDataService.RequiredStoreSchemaVersion);
        Assert.Contains("table_name = 'store_metrics'", ViewerDataService.StoreSchemaProbeSql, StringComparison.Ordinal);

        /* The V53 arm: store_metrics present (and everything below it, but NOT V54's gz column —
           hasPlanDimGzip defaults false) maps to exactly 53, the mid-ladder rung this feature added. */
        Assert.Equal(53, ViewerDataService.MapProbedSchemaVersion(
            hasConfigControlPlane: true, hasAlertDeliveryOverride: true, hasAnalysisState: true,
            hasAlertTuningKnobs: true, hasDefaultTraceEvents: true, hasIndexObjectStatsLatestIndex: true,
            hasCollectionLogHypertableOrPlainPg: true, hasJobHistory: true, hasAgentStatus: true,
            hasGenericWebhook: true, hasDeadlocksDatabaseName: true, hasQueryStoreReplicaRole: true,
            hasLongQueryCompletions: true, hasWebDashboardConfig: true, hasCustomViews: true,
            hasServerTags: true, hasConnectionRefireKnobs: true, hasAgCollectors: true,
            hasAgAlertKnobs: true, hasAgLatencyColumns: true, hasAgDisconnectRefire: true,
            hasPayloadDimensions: true, hasDimFloorIndexes: true, hasBlockingWaitThreshold: true,
            hasQueryStoreIntervalIdentity: true, hasPagerDutyWebhook: true, hasPagerDutyProxy: true,
            hasCollectorState: true, hasPlanCorrection: true, hasPvsStats: true,
            hasPvsPressureKnobs: true, hasDatabaseStateAlert: true, hasServerTagColour: true,
            hasQueryStatsHostObject: true, hasFindingDrillDown: true, hasStoreMetrics: true));
    }

    [Fact]
    public void HypertableInsertSql_ReadsTheThreeTimescaleCatalogSurfaces_TimescaleOnlyByConstruction()
    {
        var sql = StoreSelfMetrics.HypertableInsertSql;

        /* The enumeration is a TimescaleDB-only object, which is why the sweep gates this statement on the
           worker's cached TimescaleSupport detection and a plain-PG store skips it silently. The sizes
           (#5857) are read in one pass, not per hypertable: no source-text pin says so, the live
           oracle test below proves the bytes equal the size functions'. */
        Assert.Contains("FROM timescaledb_information.hypertables", sql, StringComparison.Ordinal);

        Assert.Contains("INSERT INTO collect.store_metrics", sql, StringComparison.Ordinal);
        Assert.Contains("'hypertable'", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void DimensionInsertSql_CoversBothPayloadDims_WithTotalRelationSizeAndTheEstimatedRowCount()
    {
        var sql = StoreSelfMetrics.DimensionInsertSql;

        /* The dims are the store's dominant payloads (measured: query_plan_dim alone was 101 GB of a
           147 GB store) and invisible to every hypertable surface — this is the row that makes the single
           biggest forecasting term a stored series. pg_total_relation_size because the plan XML lives in
           TOAST, which per-table heap sizes do not count. */
        Assert.Contains(PayloadDimensions.QueryTextDimTable, sql, StringComparison.Ordinal);
        Assert.Contains(PayloadDimensions.QueryPlanDimTable, sql, StringComparison.Ordinal);
        Assert.Contains("pg_total_relation_size", sql, StringComparison.Ordinal);
        Assert.Contains("'dimension'", sql, StringComparison.Ordinal);
        /* #5520: the planner's estimate, NULL where it is -1, never a count(*) over a table this size every hour. */
        Assert.Contains("CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("count(*)", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void StoreInsertSql_WholeStoreSize_PlusTheEnabledServerDenominator()
    {
        var sql = StoreSelfMetrics.StoreInsertSql;

        /* pg_database_size is the same read the disk-pressure check and the Viewer status bar use, and
           is_enabled is the fleet reader's own registry predicate — so the per-server rate divides by
           exactly the servers the fleet surfaces count. */
        Assert.Contains("pg_database_size(current_database())", sql, StringComparison.Ordinal);
        Assert.Contains("'store'", sql, StringComparison.Ordinal);
        Assert.Contains("FROM collect.servers WHERE is_enabled", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Retention_IsTheSweepsOwnBoundedDelete_At400Days()
    {
        /* One DELETE inside the sweep — deliberately no policy machinery on a plain ~30-rows/hour table. */
        Assert.Equal(400, StoreSelfMetrics.RetentionDays);
        Assert.Contains("DELETE FROM collect.store_metrics", StoreSelfMetrics.RetentionDeleteSql, StringComparison.Ordinal);
        Assert.Contains("WHERE metric_time < $1", StoreSelfMetrics.RetentionDeleteSql, StringComparison.Ordinal);
    }

    /* ---------------- #3582: the rows the inventory was blind to, and the reconciliation ---------------- */

    /// <summary>
    /// #3582: the aggregate rows are sized through the MATERIALIZATION and named by the VIEW. Pinned
    /// because the hypertable arm cannot be made to see them — <c>timescaledb_information.hypertables</c>
    /// ends <c>AND ca.mat_hypertable_id IS NULL</c> on 2.28.1 — so a second enumeration over the
    /// aggregates view is the only route, and it has to size the internal hypertable while reporting the
    /// name an operator knows. The chunk count comes from the <c>chunks</c> view and NOT from a count over
    /// <c>chunk_compression_stats</c>, which returns zero rows for a hypertable whose compression is off
    /// (measured: a two-chunk materialization yielded no rows until compression was enabled).
    /// </summary>
    [Fact]
    public void ContinuousAggregateInsertSql_SizesTheMaterialization_UnderTheViewName()
    {
        var sql = StoreSelfMetrics.ContinuousAggregateInsertSql;

        Assert.Contains("FROM timescaledb_information.continuous_aggregates ca", sql, StringComparison.Ordinal);
        Assert.Contains("ca.view_name,", sql, StringComparison.Ordinal);
        Assert.Contains($"'{StoreSelfMetrics.ContinuousAggregateObjectKind}'", sql, StringComparison.Ordinal);
        Assert.Equal("continuous_aggregate", StoreSelfMetrics.ContinuousAggregateObjectKind);

        /* The sizes (#5857) and the chunk count (from the chunks view, never the compression-stats row count,
           which is zero for a hypertable whose compression is off) are proven by behavior: the live oracle
           test below, with an uncompressed aggregate in it. */    }

    /// <summary>
    /// #3582, extended #4609 and #8817: the eight product-owned plain tables the walk used to lump are named,
    /// schema-qualified, sized with <c>pg_total_relation_size</c> and row-counted from the planner's
    /// estimate — and the census predicate that keeps them OUT of the catch-all names the same eight by
    /// <c>(schema, relation)</c>. The two halves are pinned against each other: a table named here and
    /// not there would be counted twice, one named there and not here would vanish from both.
    /// </summary>
    [Fact]
    public void TableInsertSql_NamesTheEightProductTables_AndTheCensusExcludesExactlyThose()
    {
        var sql = StoreSelfMetrics.TableInsertSql;
        Assert.Equal("table", StoreSelfMetrics.TableObjectKind);
        Assert.Contains($"'{StoreSelfMetrics.TableObjectKind}'", sql, StringComparison.Ordinal);

        var qualified = new[]
        {
            QueryStoreTextStore.TableName,
            QueryStorePlanMap.TableName,
            StoreSelfMetrics.AlertLogTable,
            "collect." + QueryStoreIntervalLatest.TableName,
            "collect." + QueryStoreIntervalLatest.PendingTableName,
            "collect." + QueryStoreIntervalWide.TableName,
            "collect." + QueryStoreIntervalWide.PendingTableName,
            OversizedPlanBacklog.TableName,
        };
        Assert.Equal(
            new[]
            {
                "collect.query_store_text",
                "collect.query_store_plan_map",
                "config.config_alert_log",
                "collect.query_store_interval_latest",
                "collect.query_store_interval_latest_pending",
                "collect.query_store_interval_wide",
                "collect.query_store_interval_wide_pending",
                "collect.oversized_plan_backlog",
            },
            qualified);

        foreach (var table in qualified)
        {
            Assert.Contains($"'{table}',", sql, StringComparison.Ordinal);
            if (table is "collect." + QueryStoreIntervalLatest.TableName or "collect." + QueryStoreIntervalWide.TableName)
            {
                /* #5571: a day-partitioned parent has no storage of its own (its size reads 0), so its row sums the
                   LEAF partitions through pg_partition_tree, bytes and the reltuples estimate alike. */
                Assert.Contains($"COALESCE((SELECT sum(pg_total_relation_size(t.relid)) FROM pg_partition_tree('{table}'::regclass) AS t WHERE t.isleaf), pg_total_relation_size('{table}'))::bigint", sql, StringComparison.Ordinal);
                Assert.Contains($"(SELECT sum(c.reltuples)::bigint FROM pg_class AS c WHERE c.reltuples >= 0 AND (c.oid IN (SELECT t.relid FROM pg_partition_tree('{table}'::regclass) AS t WHERE t.isleaf) OR", sql, StringComparison.Ordinal);
            }
            else
            {
                Assert.Contains($"pg_total_relation_size('{table}')", sql, StringComparison.Ordinal);
                /* The planner's estimate, NULL where it is -1 (never analysed) — never a 15 GiB count(*) an hour. */
                Assert.Contains($"(SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class c WHERE c.oid = '{table}'::regclass)", sql, StringComparison.Ordinal);
            }

            /* The census names the same table by the same compound constant, compared against the
               concatenated schema.relation — no hand-typed (schema, relation) tuple to drift (review catch). */
            Assert.Contains($"'{table}'", StoreSelfMetrics.NamedRelationPredicateSql, StringComparison.Ordinal);
        }

        Assert.Contains("(n.nspname || '.' || c.relname) IN (", StoreSelfMetrics.NamedRelationPredicateSql, StringComparison.Ordinal);
        /* The two payload dimensions are in the same predicate, so they leave the catch-all too. */
        Assert.Contains($"'collect.{PayloadDimensions.QueryTextDimTable}'", StoreSelfMetrics.NamedRelationPredicateSql, StringComparison.Ordinal);
        Assert.Contains($"'collect.{PayloadDimensions.QueryPlanDimTable}'", StoreSelfMetrics.NamedRelationPredicateSql, StringComparison.Ordinal);
        /* Exactly ten names, and none of them typed by hand: every quoted name in the predicate is one of
           the ten constants. */
        var quoted = System.Text.RegularExpressions.Regex.Matches(StoreSelfMetrics.NamedRelationPredicateSql, @"'([^']+)'").Select(m => m.Groups[1].Value).ToArray();
        Assert.Equal(11, quoted.Length); /* ten names plus the '.' separator literal */
        Assert.Equal(
            new[] { $"collect.{PayloadDimensions.QueryTextDimTable}", $"collect.{PayloadDimensions.QueryPlanDimTable}" }.Concat(qualified).OrderBy(x => x, StringComparer.Ordinal),
            quoted.Where(q => q != ".").OrderBy(x => x, StringComparer.Ordinal));
        Assert.Equal(8, sql.Split("UNION ALL").Length);
        Assert.DoesNotContain("count(*)", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The census (#4609): every plain (non-hypertable) <c>collect.*</c> table the migrations create is
    /// either one of <see cref="StoreSelfMetrics.NamedRelationPredicateSql"/>'s named tables or listed here
    /// with a one-line reason it deliberately stays in <see cref="StoreSelfMetrics.OtherObjectKind"/>. RED
    /// on the code before #4609 named only three: it would have found the four per-interval tables missing
    /// from both lists and failed.
    /// </summary>
    [Fact]
    public void PlainCollectTableCensus_EveryTableIsNamedOrDeliberatelyInOther()
    {
        /* The CREATE TABLE statements live inside SQL string literals, not code, so this reads their
           BODIES (CSharpSourceWalker.StringLiteralBodies) rather than the stripped-code text
           StripCommentsAndStrings produces — that would blank exactly the text this census needs. */
        var migrationsPath = Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Storage", "PgMigrations.cs");
        var rawText = File.ReadAllText(migrationsPath);
        var literalText = string.Join("\n", CSharpSourceWalker.StringLiteralBodies(rawText).Select(b => b.Text));

        var plainTables = Regex.Matches(literalText, @"CREATE TABLE IF NOT EXISTS collect\.([a-z0-9_]+)")
            .Select(m => "collect." + m.Groups[1].Value)
            .Distinct()
            .ToArray();
        Assert.NotEmpty(plainTables);

        var hypertableTables = PerformanceMonitor.Collectors.CollectorCatalog.All
            .Select(c => c.TargetTable.Contains('.', StringComparison.Ordinal) ? c.TargetTable : "collect." + c.TargetTable)
            .ToHashSet(StringComparer.Ordinal);

        var named = Regex.Matches(StoreSelfMetrics.NamedRelationPredicateSql, @"'([^']+)'")
            .Select(m => m.Groups[1].Value)
            .Where(q => q != "." && q.StartsWith("collect.", StringComparison.Ordinal))
            .ToHashSet(StringComparer.Ordinal);

        /* Every plain collect.* table the product creates that is neither a hypertable nor a named row must
           be one of these, with the one-line reason it is deliberately left in "other". Adding a plain table
           without updating one of the three lists fails here — the census's whole point. */
        var deliberatelyOther = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["collect.query_store_interval_latest_coverage"] = "one row per server, bytes too small to matter; the owning table's health already surfaces it",
            ["collect.query_store_interval_wide_coverage"] = "one row per server, bytes too small to matter; the owning table's health already surfaces it",
            ["collect.raw_chunk_interval_rung_history"] = "self-telemetry about the store's own tuning, not collected monitoring data (V144 doc)",
            ["collect.raw_chunk_interval_reconcile_runs"] = "self-telemetry about the store's own tuning, not collected monitoring data (V144 doc)",
            ["collect.store_metrics"] = "the inventory measuring itself would recurse; StoreMetrics_IsNotACollectorTable pins the exclusion",
            ["collect.collector_state"] = "per-server collector bookkeeping, bytes too small to matter",
            ["collect.collector_cost"] = "per-server collector telemetry, bytes too small to matter",
            ["collect.collector_stall_probes"] = "per-server collector telemetry, bytes too small to matter",
            ["collect.analysis_state"] = "per-server analysis bookkeeping, bytes too small to matter",
            ["collect.analysis_collection_caveats"] = "per-server analysis bookkeeping, bytes too small to matter",
            ["collect.managed_conf_verdicts"] = "per-server bookkeeping, bytes too small to matter",
            ["collect.default_trace_events"] = "a static reference table shipped by the product, not growth to watch",
            ["collect.job_history"] = "per-server bookkeeping, bytes too small to matter",
            ["collect.store_log_events"] = "self-telemetry about the store's own logging, not collected monitoring data",
            ["collect.store_log_captures"] = "self-telemetry about the store's own logging, not collected monitoring data",
            ["collect.read_latency"] = "internal self-telemetry (the read-path histogram), not collected monitoring data (V148 doc)",
            ["collect.pg_statement_text"] = "dimension-shaped content keyed to facts rather than collected as facts, pruned on last_seen (V73 doc)",
            ["collect.query_stats_hour_ledger"] = "the hourly row count of query_stats the count guard reads, one row per server per hour and pruned to the hourly rollup's horizon, not collected monitoring data (V164 doc)",
            ["collect.query_stats_hour_ledger_state"] = "one row saying from which hour the ledger is complete, bytes too small to matter (V164 doc)",
            ["collect.query_store_watermarks"] = "the per-batch Query Store watermark side table, one row per database per collection and pruned at two days, derived from query_store_stats rather than collected (V178 doc)",
            ["collect.query_store_watermarks_coverage"] = "one row saying from which collection time the watermark side table is complete, bytes too small to matter (V178 doc)",
            ["collect.store_statement_captures"] = "internal self-telemetry (the store's statement history captures), not collected monitoring data (V163 doc)",
            ["collect.store_statement_history"] = "internal self-telemetry (the store's statement history), pruned to 90 days by its own writer, not collected monitoring data (V163 doc)",
            ["collect.slow_reads"] = "internal self-telemetry (the slow-read record), not collected monitoring data (V162 doc)",
            ["collect.query_store_top_daily"] = "the daily summary the Query Store top read uses, approximate by design and rebuilt from the interval table (V161 doc)",
            ["collect.plan_regression_daily"] = "the per-day plan totals PLAN_REGRESSION reads for closed days, rebuilt from the interval table (V168 doc)",
            ["collect.plan_regression_block"] = "the sums of whole blocks of four days of plan_regression_daily the PLAN_REGRESSION read takes in place of the daily rows, rebuilt from them (V295 doc)",
            ["collect.plan_regression_block_built"] = "per-block build and validity bookkeeping for the plan regression blocks, bytes too small to matter (V295 doc)",
            ["collect.plan_regression_daily_built"] = "per-day build and validity bookkeeping for the per-day plan totals, bytes too small to matter (V168 doc)",
            ["collect.query_store_top_daily_built"] = "per-day build bookkeeping for the daily summary, bytes too small to matter (V161 doc)",
            ["collect.query_store_grid_daily"] = "the closed-day rollup the Query Store grid reads whole days from, rebuilt from the interval table (V283 doc)",
            ["collect.query_store_slicer_hourly"] = "the closed-day rollup the Query Store slicer reads whole days from, rebuilt from the interval table (V283 doc)",
            ["collect.query_store_slicer_hour_rollup"] = "the per-hour rollup the unfiltered 60 minute Query Store slicer reads whole days from, one row per server and hour, built from query_store_slicer_hourly (V351 doc)",
            ["collect.query_store_closed_day_built"] = "per-day build bookkeeping for the closed-day rollups, bytes too small to matter (V283 doc)",
            ["collect.query_stats_host_hourly"] = "the hourly rollup of query_stats the top-queries read ranks whole hours from, one row per server, hour, database, query hash and host object, pruned to query_stats retention and derived from query_stats rather than collected (V287 doc)",
            ["collect.query_stats_host_hourly_built"] = "per-hour build bookkeeping for the hourly host rollup, bytes too small to matter (V287 doc)",
            ["collect.query_heatmap_hourly"] = "the hourly cells of the Query Heatmap, one row per server, hour, metric, database, 5-minute bin and magnitude bucket, pruned to query_stats retention and derived from query_stats rather than collected (V325 doc)",
            ["collect.query_heatmap_hourly_built"] = "per-hour build bookkeeping for the hourly Query Heatmap cells, bytes too small to matter (V325 doc)",
            ["collect.query_store_closed_day_tick"] = "one heartbeat row per server for the closed-day rollups, bytes too small to matter (V283 doc)",
            ["collect.query_store_clutter_plan_daily"] = "the closed-day rollup the Query Store clutter read takes whole days of plan sightings from, rebuilt from raw (V285 doc)",
            ["collect.query_store_clutter_collections_daily"] = "the closed-day rollup the Query Store clutter read takes whole days of collection counts from, rebuilt from raw (V285 doc)",
            ["collect.query_stats_collection"] = "the per-collection sums of query_stats the duration trend reads for a Past day window, one row per server, collection and database, pruned with query_stats and derived from it rather than collected (V286 doc)",
            ["collect.query_stats_collection_floor"] = "one row per server saying from when the query_stats summary is whole, bytes too small to matter (V290 doc)",
            ["collect.query_store_clutter_plan_hourly"] = "the hourly rollup the Query Store clutter read takes whole hours of plan sightings from, pruned to query_store_stats retention and rebuilt from raw (V289 doc)",
            ["collect.query_store_clutter_collections_hourly"] = "the hourly rollup the Query Store clutter read takes whole hours of collection counts from, pruned to query_store_stats retention and rebuilt from raw (V289 doc)",
            ["collect.query_store_clutter_hour_built"] = "per-hour build bookkeeping for the hourly clutter rollups, bytes too small to matter (V289 doc)",
            ["collect.collection_log_hourly"] = "the hourly rollup get_collection_health reads for closed hours, one row per server, collector and hour, pruned to a little over 7 days and derived from collection_log rather than collected (V186 doc)",
            ["collect.job_history_category_hourly"] = "the hourly summary of job categories the Job History Category list reads, one row per server, run hour and category, pruned to job_history's retention and derived from job_history rather than collected (V265 doc)",
            ["collect.job_history_category_coverage"] = "one row saying which collection times the job category summary holds whole, bytes too small to matter (V265 doc)",
            ["collect.schema_objects"] = "the versioned table and view definitions schema tracking keeps, pruned 30 days after a version closes, not collected monitoring data (V256 doc)",
            ["collect.schema_columns"] = "the columns of a schema_objects version, a child of it and deleted with it (V256 doc)",
            ["collect.schema_indexes"] = "the indexes of a schema_objects version, a child of it and deleted with it (V256 doc)",
            ["collect.schema_constraints"] = "the check and foreign key constraints of a schema_objects version, a child of it and deleted with it (V256 doc)",
            ["collect.schema_triggers"] = "the triggers of a schema_objects version, a child of it and deleted with it (V256 doc)",
            ["collect.schema_capture_state"] = "the schema capture cursor, one row per server and database, bytes too small to matter (V256 doc)",
            ["collect.column_stats"] = "the current column statistics rows, replaced in place per statistic (V272 doc): a store table, not a catalogue table, purged by its own retention",
            ["collect.column_stats_state"] = "the column statistics cursor, one row per server and database, bytes too small to matter (V272 doc)",
            ["collect.plan_force_actions"] = "the force-plan bot's append-only audit ledger, not collected monitoring data (V107 doc)",
            ["collect.attention_events_legacy_copy"] = "the progress row of the one-time copy of the swapped-out attention table, bytes too small to matter (V277 doc)",
            ["collect.aggregate_compression_order_history"] = "self-telemetry about the store's own tuning, not collected monitoring data (V279 doc)",
        };

        var unaccounted = plainTables
            .Where(t => !hypertableTables.Contains(t))
            .Where(t => !named.Contains(t))
            .Where(t => !deliberatelyOther.ContainsKey(t))
            .ToArray();

        Assert.Empty(unaccounted);
    }

    /// <summary>
    /// #3582: the two catch-all rows, in both store shapes. The census is the same predicate three ways —
    /// which relations count, which are system, which are already named — and the TimescaleDB variant adds
    /// the three anti-joins that remove what the hypertable and aggregate rows already sized (their roots,
    /// and every chunk relation), while the plain variant names no TimescaleDB catalog at all, because on
    /// that store none exists and the statement would fail. <c>NOT c.relisshared</c> is pinned by itself:
    /// the shared catalogs are outside <c>pg_database_size</c>, and summing them made a rig census EXCEED
    /// the database — an over-100% reconciliation is wrong in the direction nobody checks.
    /// </summary>
    [Theory]
    [InlineData(nameof(StoreSelfMetrics.UnenumeratedInsertSql), true)]
    [InlineData(nameof(StoreSelfMetrics.UnenumeratedPlainInsertSql), false)]
    public void UnenumeratedInsertSql_WritesOtherAndSystem_OverTheSharedCensus(string sqlName, bool timescale)
    {
        var sql = (string)typeof(StoreSelfMetrics).GetField(sqlName, System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)!.GetValue(null)!;

        Assert.Equal("other", StoreSelfMetrics.OtherObjectKind);
        Assert.Equal("system", StoreSelfMetrics.SystemObjectKind);
        Assert.Contains($"'{StoreSelfMetrics.OtherObjectName}', '{StoreSelfMetrics.OtherObjectKind}'", sql, StringComparison.Ordinal);
        Assert.Contains($"'{StoreSelfMetrics.SystemObjectName}', '{StoreSelfMetrics.SystemObjectKind}'", sql, StringComparison.Ordinal);
        Assert.Contains("FROM census WHERE NOT is_system", sql, StringComparison.Ordinal);
        Assert.Contains("FROM census WHERE is_system", sql, StringComparison.Ordinal);

        /* The shared fragments, verbatim — the MCP reader's live top-N composes the same three. */
        Assert.Contains(StoreSelfMetrics.CensusRelationPredicateSql, sql, StringComparison.Ordinal);
        Assert.Contains(StoreSelfMetrics.SystemSchemaPredicateSql, sql, StringComparison.Ordinal);
        Assert.Contains("NOT " + StoreSelfMetrics.NamedRelationPredicateSql, sql, StringComparison.Ordinal);

        Assert.Contains("c.relkind IN ('r', 'm', 'p', 'S')", StoreSelfMetrics.CensusRelationPredicateSql, StringComparison.Ordinal);
        Assert.Contains("NOT c.relisshared", StoreSelfMetrics.CensusRelationPredicateSql, StringComparison.Ordinal);
        Assert.Contains("starts_with(n.nspname, '_timescaledb_')", StoreSelfMetrics.SystemSchemaPredicateSql, StringComparison.Ordinal);
        Assert.Contains("'pg_catalog', 'information_schema'", StoreSelfMetrics.SystemSchemaPredicateSql, StringComparison.Ordinal);

        /* An empty bucket is a ZERO row, never a missing one — the reconciliation reads absence as "the
           statement did not run". */
        Assert.Contains("coalesce(sum(pg_total_relation_size(oid)), 0)::bigint, count(*)::integer", sql, StringComparison.Ordinal);

        if (timescale)
        {
            Assert.Contains(StoreSelfMetrics.TimescaleInventoriedPredicateSql, sql, StringComparison.Ordinal);
            Assert.Contains("FROM timescaledb_information.hypertables h", sql, StringComparison.Ordinal);
            Assert.Contains("FROM timescaledb_information.continuous_aggregates ca", sql, StringComparison.Ordinal);
            /* #3918: chunks through the PUBLIC view, whose chunk_schema / chunk_name survive the 2.29 chunk
               catalog rewrite, and compressed data through compress_relid, the one catalog column that names
               it on every version (on 2.29+ it is in no chunk row at all). */
            Assert.Contains("FROM timescaledb_information.chunks ch", sql, StringComparison.Ordinal);
            Assert.Contains("WHERE ch.chunk_schema = n.nspname AND ch.chunk_name = c.relname", sql, StringComparison.Ordinal);
            Assert.Contains("FROM _timescaledb_catalog.compression_settings cs", sql, StringComparison.Ordinal);
            Assert.Contains("WHERE cs.compress_relid = c.oid", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("_timescaledb_catalog.chunk ", sql, StringComparison.Ordinal);
            /* Name joins and an OID comparison, never a regclass cast a vanished relation would make RAISE. */
            Assert.DoesNotContain("::regclass", StoreSelfMetrics.TimescaleInventoriedPredicateSql, StringComparison.Ordinal);
        }
        else
        {
            /* The plain variant READS no TimescaleDB catalog. It still NAMES timescaledb_information as a
               string literal inside the system-schema predicate, which is a different thing. */
            Assert.DoesNotContain("FROM timescaledb_information", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("FROM _timescaledb_catalog", sql, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// #3918: the census names only relations and columns that have the SAME shape on both TimescaleDB catalog
    /// generations, so one statement serves a 2.28.1 store and a 2.29+ store with no version branch. 2.29.0
    /// rebuilt <c>_timescaledb_catalog.chunk</c> (dropping <c>schema_name</c>, <c>table_name</c> and
    /// <c>compressed_chunk_id</c> for <c>relid regclass</c>), and a column a statement names that the catalog
    /// lacks fails at analysis, before a row is read: that is how the first cut of this fragment took the whole
    /// hourly sweep down with 42703. The allow-list is every <c>alias.column</c> the fragment may name, each
    /// checked on 2.28.1 and 2.30.1: the three public views' columns (each version's update script rebuilds
    /// them under the same names), <c>compression_settings.compress_relid</c> (identical in both install
    /// scripts), and <c>pg_class</c> / <c>pg_namespace</c>. A new reference fails here until someone has
    /// checked it against both shapes, and an allowed one that stops being used fails too, so the list cannot
    /// rot into a superset.
    /// </summary>
    [Fact]
    public void TimescaleInventoriedPredicate_NamesOnlyColumnsBothCatalogShapesHave()
    {
        var predicate = StoreSelfMetrics.TimescaleInventoriedPredicateSql;

        var relations = Regex.Matches(predicate, @"\bFROM\s+([a-z_]+\.[a-z_]+)\s+([a-z]+)\b")
            .Select(m => $"{m.Groups[1].Value} {m.Groups[2].Value}")
            .ToArray();
        Assert.Equal(
            new[]
            {
                "timescaledb_information.hypertables h",
                "timescaledb_information.continuous_aggregates ca",
                "timescaledb_information.chunks ch",
                "_timescaledb_catalog.compression_settings cs",
            },
            relations);

        var allowed = new Dictionary<string, string[]>(StringComparer.Ordinal)
        {
            ["h"] = new[] { "hypertable_schema", "hypertable_name" },
            ["ca"] = new[] { "materialization_hypertable_schema", "materialization_hypertable_name" },
            ["ch"] = new[] { "chunk_schema", "chunk_name" },
            ["cs"] = new[] { "compress_relid" },
            ["c"] = new[] { "relname", "oid" },
            ["n"] = new[] { "nspname" },
        };

        /* [a-z]+ before the dot, with no underscore, matches the aliases and never the schema-qualified
           relation names above (every one of those schemas has an underscore right before its last word). */
        var references = Regex.Matches(predicate, @"\b([a-z]+)\.([a-z_]+)\b")
            .Select(m => (Alias: m.Groups[1].Value, Column: m.Groups[2].Value))
            .ToArray();
        Assert.NotEmpty(references);
        Assert.All(references, r => Assert.True(
            allowed.TryGetValue(r.Alias, out var columns) && columns.Contains(r.Column, StringComparer.Ordinal),
            $"{r.Alias}.{r.Column} has not been checked against both TimescaleDB catalog shapes (2.28.1 and 2.29+)"));
        foreach (var (alias, columns) in allowed)
        {
            foreach (var column in columns)
            {
                Assert.Contains((alias, column), references);
            }
        }
    }

    /// <summary>
    /// #3918, tree-wide: no Darling product source reads <c>_timescaledb_catalog.chunk</c>. Its columns are
    /// TimescaleDB's private business and 2.29.0 rewrote them, so a read written against one shape fails at
    /// analysis on the other, and the bundled version, a bring-your-own store and a store whose extension update
    /// did not complete can each be on either. The public <c>timescaledb_information.chunks</c> view carries the
    /// same facts under names every version's update script preserves, and a chunk's compressed relation is
    /// <c>_timescaledb_catalog.compression_settings.compress_relid</c> on every version. Matches the SQL shape
    /// (<c>FROM</c> or <c>JOIN</c> the table), so prose that names the catalog, like the explanation on
    /// <see cref="StoreSelfMetrics.TimescaleInventoriedPredicateSql"/>, is not a hit.
    /// </summary>
    [Fact]
    public void NoDarlingProductSqlReadsTheChunkCatalog()
    {
        var root = RepoRoot();
        var offenders = new List<string>();
        var scanned = 0;

        foreach (var project in new[]
        {
            "PerformanceMonitor.Darling.Storage", "PerformanceMonitor.Darling.Service",
            "PerformanceMonitor.Darling.Analysis", "PerformanceMonitor.Darling.Viewer",
        })
        {
            var dir = Path.Combine(root, "Darling", project);
            Assert.True(Directory.Exists(dir), $"product project not found: {dir}");

            foreach (var path in Directory.EnumerateFiles(dir, "*.cs", SearchOption.AllDirectories))
            {
                var relative = Path.GetRelativePath(dir, path);
                var top = relative.Split(Path.DirectorySeparatorChar)[0];
                if (string.Equals(top, "bin", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(top, "obj", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                scanned++;
                var text = File.ReadAllText(path);
                foreach (Match match in Regex.Matches(text, @"\b(?:FROM|JOIN)\s+_timescaledb_catalog\.chunk\b", RegexOptions.IgnoreCase))
                {
                    offenders.Add($"{project}/{relative}:{text.AsSpan(0, match.Index).Count('\n') + 1}");
                }
            }
        }

        /* An empty scan is how a guard starts reporting clean, so a moved tree fails here rather than passing. */
        Assert.True(scanned >= 100, $"the product scan found only {scanned} source files; the projects have moved");
        Assert.Empty(offenders);
    }

    /// <summary>
    /// #5520: the dimension rows' <c>row_count</c> is the planner's estimate, and the comment on the dimension
    /// insert in <see cref="StoreSelfMetrics"/> says no reader computes from it. This pins that claim: in the
    /// product source, a use of a store-metrics row's <c>RowCount</c> is a record parameter, a verbatim pass
    /// through to the tool answer, or the owner-job-history evidence (a job row's own count, never a dimension's),
    /// and the only reader of the column from the store is the metrics reader. A new use that does arithmetic, a
    /// comparison or a threshold on it fails here, so the author decides whether an estimate that moves in steps
    /// is fit for it.
    /// </summary>
    [Fact]
    public void NoReaderComputesFromADimensionRowCount()
    {
        var root = RepoRoot();
        var offenders = new List<string>();
        var scanned = 0;
        var passThroughs = 0;
        var allowed = new[]
        {
            @"^long\? RowCount,$",
            @"^row_count = \w+\.RowCount,$",
            @"^var status = row\.RowCount is null \? OwnerJobHistoryEvidenceStatus\.Filtered$",
            @"^row\.RowCount,$",
        };

        foreach (var project in new[]
        {
            "PerformanceMonitor.Darling.Storage", "PerformanceMonitor.Darling.Service",
            "PerformanceMonitor.Darling.Analysis", "PerformanceMonitor.Darling.Viewer",
        })
        {
            var dir = Path.Combine(root, "Darling", project);
            Assert.True(Directory.Exists(dir), $"product project not found: {dir}");

            foreach (var path in Directory.EnumerateFiles(dir, "*.cs", SearchOption.AllDirectories))
            {
                var relative = Path.GetRelativePath(dir, path);
                var top = relative.Split(Path.DirectorySeparatorChar)[0];
                if (string.Equals(top, "bin", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(top, "obj", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                scanned++;
                var text = File.ReadAllText(path);
                var name = Path.GetFileName(path);

                /* The store's own column: read by the metrics reader, written by the self-metrics collector, created by a migration. */
                if (text.Contains("collect.store_metrics", StringComparison.Ordinal)
                    && Regex.IsMatch(text, @"\brow_count\b")
                    && name is not ("DarlingStoreMetricsReader.cs" or "StoreSelfMetrics.cs" or "PgMigrations.cs"))
                {
                    offenders.Add($"{project}/{relative}: reads store_metrics.row_count outside the metrics reader");
                }

                if (!text.Contains("StoreMetricRow", StringComparison.Ordinal)
                    && !text.Contains("StoreMetricDailyPoint", StringComparison.Ordinal))
                {
                    continue;
                }

                /* Comments are blanked by the shared walker, not a line-prefix filter, so a // note or a block comment that names RowCount is not read as a use. */
                var lines = CSharpSourceWalker.StripCommentsAndStrings(text).Split('\n');
                for (var i = 0; i < lines.Length; i++)
                {
                    var line = lines[i].Trim();
                    if (!Regex.IsMatch(line, @"\bRowCount\b"))
                    {
                        continue;
                    }

                    if (allowed.Any(a => Regex.IsMatch(line, a)))
                    {
                        if (line.StartsWith("row_count = ", StringComparison.Ordinal))
                        {
                            passThroughs++;
                        }

                        continue;
                    }

                    offenders.Add($"{project}/{relative}:{i + 1}: {line}");
                }
            }
        }

        /* An empty scan is how a guard starts reporting clean, so a moved tree or a renamed pass-through fails here. */
        Assert.True(scanned >= 100, $"the product scan found only {scanned} source files; the projects have moved");
        Assert.True(passThroughs >= 2, $"expected the two tool pass-throughs (the latest row and the daily point), found {passThroughs}");
        Assert.True(offenders.Count == 0, string.Join(Environment.NewLine, offenders));
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile);
        while (dir is not null && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);
        return dir!;
    }

    /// <summary>
    /// #3574 (managed-mode self-proof): the owner's evidence row embeds the SAME evidence SELECT the MCP
    /// reader runs — one string, two consumers — and maps its columns the way the class summary states.
    /// The count is written only where the view admits the sweep's role to every job's history (the two
    /// tests the reader's <c>Visibility</c> derives <c>All</c> from, in SQL), the newest row travels as its
    /// AGE at the sweep, and the window width is computed from the two binds rather than restated.
    /// </summary>
    [Fact]
    public void JobHistoryInsertSql_EmbedsTheSharedEvidenceRead_AndMapsTheOverloadedColumns()
    {
        var sql = StoreSelfMetrics.JobHistoryInsertSql;

        Assert.Equal("job_history", StoreSelfMetrics.JobHistoryObjectKind);
        Assert.Contains($"'{StoreSelfMetrics.JobHistoryObjectKind}'", sql, StringComparison.Ordinal);
        Assert.Contains(StoreSelfMetrics.JobHistoryEvidenceSql, sql, StringComparison.Ordinal);
        Assert.Contains("(metric_time, object_name, object_kind, row_count, total_runs, schedule_interval_ms, last_run_duration_ms)", sql, StringComparison.Ordinal);

        /* $2 is metric_time, $1 the window start the embedded SELECT already binds. */
        Assert.Matches(@"SELECT\s+\$2,\s+e\.reader_role,\s+'job_history',", sql);
        Assert.Contains("h.start_time >= $1", sql, StringComparison.Ordinal);

        /* The census-or-NULL rule for the count. */
        Assert.Matches(@"CASE\s+WHEN e\.reader_is_database_owner_member\s+OR \(e\.job_count > 0 AND e\.owner_member_job_count >= e\.job_count\)\s+THEN e\.rows_observed\s+END", sql);

        /* Population, window width from the binds, age of the newest row — in that column order. */
        Assert.Contains("e.jobs_run_in_window,", sql, StringComparison.Ordinal);
        Assert.Contains("(EXTRACT(EPOCH FROM (($2::timestamp AT TIME ZONE 'UTC') - $1)) * 1000)::bigint", sql, StringComparison.Ordinal);
        Assert.Contains("(EXTRACT(EPOCH FROM (($2::timestamp AT TIME ZONE 'UTC') - e.newest_row_at)) * 1000)::bigint", sql, StringComparison.Ordinal);
        Assert.Equal(24, StoreSelfMetrics.JobHistoryEvidenceWindowHours);
    }

    /// <summary>
    /// The kind vocabulary is the on-disk contract: every kind the sweep writes has a named constant, the
    /// constant appears quoted in the statement that writes it, and no two kinds share a spelling. A
    /// drifted kind returns zero rows to every reader rather than an error.
    /// </summary>
    [Fact]
    public void ObjectKinds_AreNamedOnce_DistinctAndWrittenByTheirArms()
    {
        var kinds = new (string Kind, string Sql)[]
        {
            (StoreSelfMetrics.HypertableObjectKind, StoreSelfMetrics.HypertableInsertSql),
            (StoreSelfMetrics.ContinuousAggregateObjectKind, StoreSelfMetrics.ContinuousAggregateInsertSql),
            (StoreSelfMetrics.BackgroundJobObjectKind, StoreSelfMetrics.BackgroundJobInsertSql),
            (StoreSelfMetrics.DimensionObjectKind, StoreSelfMetrics.DimensionInsertSql),
            (StoreSelfMetrics.TableObjectKind, StoreSelfMetrics.TableInsertSql),
            (StoreSelfMetrics.OtherObjectKind, StoreSelfMetrics.UnenumeratedInsertSql),
            (StoreSelfMetrics.SystemObjectKind, StoreSelfMetrics.UnenumeratedInsertSql),
            (StoreSelfMetrics.JobHistoryObjectKind, StoreSelfMetrics.JobHistoryInsertSql),
            /* #3783: the checkpointer row, both statements (17+ and the pre-17 bgwriter shape) under ONE kind. */
            (StoreSelfMetrics.CheckpointerObjectKind, StoreSelfMetrics.CheckpointerInsertSql),
            (StoreSelfMetrics.StoreObjectKind, StoreSelfMetrics.StoreInsertSql),
        };

        Assert.Equal(kinds.Length, kinds.Select(k => k.Kind).Distinct(StringComparer.Ordinal).Count());
        Assert.Contains($"'{StoreSelfMetrics.CheckpointerObjectKind}'", StoreSelfMetrics.CheckpointerBgwriterInsertSql, StringComparison.Ordinal);
        Assert.All(kinds, k => Assert.Contains($"'{k.Kind}'", k.Sql, StringComparison.Ordinal));

        /* The three pre-#3582 spellings the shipped stores already hold 400 days of. */
        Assert.Equal("hypertable", StoreSelfMetrics.HypertableObjectKind);
        Assert.Equal("dimension", StoreSelfMetrics.DimensionObjectKind);
        Assert.Equal("background_job", StoreSelfMetrics.BackgroundJobObjectKind);
    }

    /// <summary>
    /// #4834: the hour's longest single checkpoint sync rides on the checkpointer row, written by BOTH arms of the
    /// insert (17+ and the pre-17 bgwriter shape) from the sweep's two parameters, with the types stated because a
    /// parameter in a SELECT list is otherwise inferred as text.
    /// </summary>
    [Theory]
    [InlineData(nameof(StoreSelfMetrics.CheckpointerInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.CheckpointerBgwriterInsertSql))]
    public void TheCheckpointerInsertSql_WritesTheHoursLongestSync_FromParametersTwoAndThree(string sqlName)
    {
        var sql = ((string)typeof(StoreSelfMetrics)
            .GetField(sqlName, System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)!
            .GetValue(null)!).Replace("\r\n", "\n", StringComparison.Ordinal);

        Assert.Contains("checkpoints_timed, checkpoint_longest_sync_ms, checkpoint_longest_sync_at)", sql, StringComparison.Ordinal);
        Assert.Contains("$2::bigint,\n    $3::timestamp\nFROM ", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("$4", sql, StringComparison.Ordinal);
    }

    /// <summary>Every other kind leaves the two columns NULL: no other statement the sweep runs names them.</summary>
    [Fact]
    public void NoOtherKindsInsert_NamesTheLongestSyncColumns()
    {
        var others = typeof(StoreSelfMetrics)
            .GetFields(System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)
            .Where(f => f.IsLiteral && f.FieldType == typeof(string) && f.Name.EndsWith("Sql", StringComparison.Ordinal))
            .Where(f => f.Name is not nameof(StoreSelfMetrics.CheckpointerInsertSql) and not nameof(StoreSelfMetrics.CheckpointerBgwriterInsertSql))
            .Select(f => (f.Name, Sql: (string)f.GetRawConstantValue()!))
            .ToList();

        Assert.True(others.Count >= 10, "the census of the sweep's statements found too few to mean anything");
        Assert.All(others, o => Assert.False(
            o.Sql.Contains("checkpoint_longest_sync", StringComparison.Ordinal),
            $"{o.Name} names the checkpointer's longest-sync columns, but only the checkpointer row carries them"));
    }

    [Theory]
    [InlineData(nameof(StoreSelfMetrics.HypertableInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.ContinuousAggregateInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.DimensionInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.TableInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.UnenumeratedInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.UnenumeratedPlainInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.JobHistoryInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.CheckpointerInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.CheckpointerBgwriterInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.ExtensionInstalledSql))]
    [InlineData(nameof(StoreSelfMetrics.ToastLiveBytesUpdateSql))]
    [InlineData(nameof(StoreSelfMetrics.StoreInsertSql))]
    [InlineData(nameof(StoreSelfMetrics.RetentionDeleteSql))]
    public void SweepSql_IsPostgresDialect_PositionalParams_NoBareNow(string sqlName)
    {
        var sql = (string)typeof(StoreSelfMetrics)
            .GetField(sqlName, System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)!
            .GetValue(null)!;

        Assert.DoesNotContain("@", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("N'", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("getdate", sql.ToLowerInvariant());
        Assert.DoesNotContain("[", sql, StringComparison.Ordinal);
        /* No bare now(): every statement stamps the ONE caller-supplied $1 metric_time, which is what
           makes a run's rows join and keeps the timestamps naive UTC by the cross-store contract. */
        Assert.DoesNotContain("now()", sql, StringComparison.Ordinal);
        Assert.Contains("$1", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The sweep END TO END against a real TimescaleDB (#2136) — the drift-catcher the SQL pins alone
    /// cannot be: every INSERT the sweep runs must agree with the columns the migrations created, and the
    /// failure class this guards (sweep writes a column the upgraded store lacks) only surfaces when the
    /// statements actually execute. Mints its own scratch store (the #1776 own-store idiom), migrates it,
    /// converts + applies compression policies so real background jobs exist, then asserts one run writes
    /// hypertable, dimension, store, AND background_job rows — the job rows carrying a schedule interval,
    /// because "duration vs cadence" is the series' whole point.
    ///
    /// <para><b>#3582 extends it to the kinds the inventory was blind to, and to the reconciliation.</b>
    /// The aggregates are created first (<see cref="TimescaleSupport.EnsureContinuousAggregatesAsync"/>), so
    /// one run must also write one <c>continuous_aggregate</c> row per rollup view, one <c>table</c> row per
    /// name <see cref="StoreSelfMetrics.TableInsertSql"/> carries, exactly one <c>other</c> and one <c>system</c> row, and the owner's
    /// <c>job_history</c> row — and the rows of that one sweep, read back through the real MCP reader and
    /// its real reconciliation, must RECONCILE against the sweep's own <c>pg_database_size</c>: every byte
    /// attributed to some row, residual inside the bar, no object left over from an older sweep. On a rig
    /// the residual was exactly the database directory's non-relation files (161,471 bytes on 17 MiB);
    /// here only the bar is asserted, because refresh policies fire immediately on creation (#1788) and
    /// move the catalogs between the sweep's statements. The connection is the database owner, so the
    /// owner row must carry a COUNT (not the NULL a filtered role writes) and decode as <c>Observed</c>
    /// for the role that swept.</para>
    /// </summary>
    [Fact]
    public async Task Sweep_EndToEnd_WritesEveryObjectKind_IncludingBackgroundJobs_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live self-metrics sweep test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        /* #3582: the aggregates, so the materializations exist to be inventoried. */
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);

        var written = await StoreSelfMetrics.SweepAsync(
            connection, timescaleAvailable: true, DateTime.UtcNow, null, null, null, ct);
        Assert.True(written > 0, "the sweep wrote nothing");

        /* One table row per name TableInsertSql carries — the same source the census test
           (TableInsertSql_NamesTheEightProductTables_AndTheCensusExcludesExactlyThose) pins, so this
           count cannot drift from the product's own named-table list. */
        var expectedTableRows = StoreSelfMetrics.TableInsertSql.Split("UNION ALL").Length;

        await using var kinds = new NpgsqlCommand($@"
SELECT
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.HypertableObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.DimensionObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.StoreObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.BackgroundJobObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.BackgroundJobObjectKind}' AND schedule_interval_ms > 0),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.ContinuousAggregateObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.ContinuousAggregateObjectKind}' AND total_bytes > 0 AND chunk_count IS NOT NULL),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.TableObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.OtherObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.SystemObjectKind}'),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.JobHistoryObjectKind}'),
    (SELECT count(*) FROM timescaledb_information.continuous_aggregates),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.CheckpointerObjectKind}'
                     AND object_name = '{StoreSelfMetrics.CheckpointerObjectName}'
                     AND checkpoint_write_ms IS NOT NULL AND checkpoint_sync_ms IS NOT NULL AND checkpoints_requested IS NOT NULL
                     AND total_bytes IS NULL AND toast_bytes IS NULL),
    count(*) FILTER (WHERE object_kind <> '{StoreSelfMetrics.CheckpointerObjectKind}'
                     AND (checkpoint_write_ms IS NOT NULL OR checkpoint_sync_ms IS NOT NULL OR checkpoints_requested IS NOT NULL)),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.DimensionObjectKind}' AND toast_bytes IS NOT NULL),
    count(*) FILTER (WHERE object_kind = '{StoreSelfMetrics.DimensionObjectKind}' AND toast_live_bytes IS NOT NULL),
    (SELECT count(*) FROM pg_extension WHERE extname = '{StoreSelfMetrics.FreespacemapExtensionName}')
FROM collect.store_metrics", connection);
        await using var reader = await kinds.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));

        Assert.True(reader.GetInt64(0) > 0, "no hypertable rows");
        Assert.True(reader.GetInt64(1) > 0, "no dimension rows");
        Assert.Equal(1, reader.GetInt64(2));
        Assert.True(reader.GetInt64(3) > 0, "no background_job rows — the compression policies just applied guarantee jobs exist");
        Assert.True(reader.GetInt64(4) > 0, "background_job rows carry no schedule interval — duration-vs-cadence needs it");

        /* #3582: one aggregate row per aggregate the catalog knows — the population the hypertable arm
           cannot see — each sized (a materialization's root alone is non-zero) and chunk-counted. */
        var aggregatesInCatalog = reader.GetInt64(11);
        Assert.True(aggregatesInCatalog > 0, "EnsureContinuousAggregatesAsync left no aggregates to inventory");
        Assert.Equal(aggregatesInCatalog, reader.GetInt64(5));
        Assert.Equal(aggregatesInCatalog, reader.GetInt64(6));
        Assert.Equal(expectedTableRows, reader.GetInt64(7));
        Assert.Equal(1, reader.GetInt64(8));
        Assert.Equal(1, reader.GetInt64(9));
        Assert.Equal(1, reader.GetInt64(10));

        /* #3783: exactly one checkpointer row, under the one name, all three counters non-NULL and every other
           column NULL; no other kind's row carries a checkpointer column; both dimension rows carry a TOAST size;
           and toast_live_bytes is filled EXACTLY when the scratch store carries pg_freespacemap (the fresh scratch
           store does not, so this is the dormant NULL the fenced UPDATE must leave alone). */
        Assert.Equal(1, reader.GetInt64(12));
        Assert.Equal(0, reader.GetInt64(13));
        Assert.Equal(2, reader.GetInt64(14));
        var extensionInstalled = reader.GetInt64(16);
        Assert.Equal(extensionInstalled > 0 ? 2 : 0, reader.GetInt64(15));
        await reader.CloseAsync();

        /* And the READ path carries the new fields end to end (the review catch: written but never read
           back would leave get_store_metrics returning job rows with null metrics). */
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var latest = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetLatestAsync(dataSource, ct);
        var job = latest.FirstOrDefault(r => r.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind);
        Assert.NotNull(job);
        Assert.True(job!.ScheduleIntervalMs is > 0, "the reader dropped the job's schedule interval");

        /* #3582: the reconciliation, through the real reader over the real rows. One sweep, so no row is
           from an older one; both catch-all rows present; every byte attributed inside the bar; and the
           named rows are a non-trivial share even of an empty store (roots and indexes are real bytes). */
        /* #4619: one sweep, so no row is outside it and the existence check has nothing to ask. */
        Assert.Empty(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.RowsOutsideTheSweep(latest));
        var inventory = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.ComputeInventory(
            latest, new Dictionary<(string ObjectKind, string ObjectName), bool?>());
        Assert.NotNull(inventory);
        Assert.Equal(0, inventory!.StaleRowCount);
        Assert.Equal(0, inventory.UncheckedRowCount);
        Assert.Empty(inventory.DroppedObjects);
        Assert.True(inventory.CatchAllPresent, "a catch-all row is missing from the sweep");
        Assert.True(inventory.EnumeratedBytes > 0);
        Assert.True(inventory.DatabaseBytes > inventory.EnumeratedBytes);
        Assert.True(inventory.Reconciled,
            $"the inventory did not reconcile: database {inventory.DatabaseBytes}, attributed {inventory.AttributedBytes}, "
            + $"residual {inventory.ResidualBytes}, bar {inventory.ToleranceBytes}");
        Assert.Contains(StoreSelfMetrics.ContinuousAggregateObjectKind, inventory.BytesByKind.Keys);
        Assert.Contains(StoreSelfMetrics.TableObjectKind, inventory.BytesByKind.Keys);

        /* #3574: the owner's row. This connection is the database owner, so the sweep's role was admitted
           to every job's history and wrote a COUNT; decoded, that is an Observed reading for that role,
           over the 24-hour window, taken moments ago. */
        var history = Assert.Single(latest, r => r.ObjectKind == StoreSelfMetrics.JobHistoryObjectKind);
        Assert.NotNull(history.RowCount);
        Assert.NotNull(history.TotalRuns);
        Assert.Equal(StoreSelfMetrics.JobHistoryEvidenceWindowHours * 3_600_000L, history.ScheduleIntervalMs);

        var owner = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.OwnerJobHistoryEvidence.FromLatest(latest, DateTime.UtcNow);
        Assert.Equal(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.OwnerJobHistoryEvidenceStatus.Observed, owner.Status);
        Assert.Equal(history.ObjectName, owner.ReaderRole);
        Assert.Equal(history.RowCount, owner.RowsObserved);
        Assert.Equal(24.0, owner.WindowHours);
        Assert.True(owner.AgeHours is >= 0 and < 1);
        /* A row seen implies a newest-row instant that decodes to no later than the sweep itself. */
        if (owner.RowsObserved > 0)
        {
            Assert.NotNull(owner.NewestRowAt);
            Assert.True(owner.NewestRowAt <= owner.ObservedAt);
        }

        /* #3783: the TOAST pair rides the latest read on the dimension rows and nowhere else, and the reader's
           facts say 'not measured' on this extension-less scratch store rather than inventing a percentage. */
        var dims = latest.Where(r => r.ObjectKind == StoreSelfMetrics.DimensionObjectKind).ToList();
        Assert.Equal(2, dims.Count);
        Assert.All(dims, d => Assert.NotNull(d.ToastBytes));
        Assert.All(latest.Where(r => r.ObjectKind != StoreSelfMetrics.DimensionObjectKind), r => Assert.Null(r.ToastBytes));
        if (extensionInstalled == 0)
        {
            Assert.All(dims, d =>
            {
                Assert.Null(d.ToastLiveBytes);
                var facts = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.ToastFacts.For(d);
                Assert.NotNull(facts);
                Assert.Null(facts!.UtilisationPercent);
                /* A fresh scratch store's dimensions hold no rows, so their TOAST files are ZERO bytes and the
                   note says so; a file with bytes in it takes the 'not measured' arm that names the extension. */
                if (d.ToastBytes == 0)
                {
                    Assert.Contains("empty", facts.Note, StringComparison.Ordinal);
                }
                else
                {
                    Assert.Contains("not measured", facts.Note, StringComparison.Ordinal);
                    Assert.Contains(StoreSelfMetrics.FreespacemapExtensionName, facts.Note, StringComparison.Ordinal);
                }
            });
        }

        /* #3783: the checkpointer, through the real pair read. One sweep = one row = NoPrevious with the raw
           counters carried; a second sweep two seconds later = an Observed interval whose deltas are non-negative
           and whose span is the two stamps' difference, not an assumed hour. The interval's requested count is
           exactly the checkpoints this test forces in between, which is what makes the delta a MEASUREMENT of the
           store rather than a difference of two numbers that happened to be there. */
        var first = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetCheckpointerAsync(dataSource, ct);
        Assert.Equal(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.CheckpointerDeltaStatus.NoPrevious, first.Status);
        Assert.NotNull(first.CumulativeWriteMs);
        Assert.NotNull(first.CumulativeSyncMs);
        Assert.NotNull(first.CumulativeRequested);
        Assert.Null(first.SyncMs);

        /* CHECKPOINT is a REQUESTED checkpoint (num_requested increments; the write/sync phases add real ms). The
           scratch connection is the database owner, and CHECKPOINT needs superuser or pg_checkpoint (15+): the dev
           fixture's role is superuser, so this is the one write to the server's own counters the test makes. */
        await using (var checkpoint = new NpgsqlCommand("CHECKPOINT", connection) { CommandTimeout = 60 })
        {
            await checkpoint.ExecuteNonQueryAsync(ct);
        }

        var secondSweepAt = DateTime.UtcNow.AddSeconds(2);
        await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, secondSweepAt, null, null, null, ct);

        var second = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetCheckpointerAsync(dataSource, ct);
        Assert.Equal(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.CheckpointerDeltaStatus.Observed, second.Status);
        Assert.Equal(DateTime.SpecifyKind(first.ObservedAt!.Value, DateTimeKind.Utc), second.PreviousAt);
        Assert.True(second.IntervalSeconds is > 0, $"interval {second.IntervalSeconds} must be the two stamps' span");
        Assert.True(second.WriteMs is >= 0);
        Assert.True(second.SyncMs is >= 0);
        Assert.True(second.Requested is >= 1, $"the forced CHECKPOINT must land in the interval's requested count, not {second.Requested}");
        Assert.Equal(first.CumulativeRequested + second.Requested, second.CumulativeRequested);
        Assert.True(second.IsPressure, "one requested checkpoint in the interval IS the pressure arm");

        /* #4823: the one-column sync-time read the once-a-minute sampler takes, through the shipped statement for this
           server's major. A value in the same milliseconds the hourly row stores, and never behind the row the sweep
           just wrote from the same cumulative counter. */
        var sampledSyncMs = await StoreSelfMetrics.ReadCheckpointerSyncTimeMsAsync(connection, ct);
        Assert.NotNull(sampledSyncMs);
        Assert.True(sampledSyncMs >= second.CumulativeSyncMs,
            $"the sampled sync time {sampledSyncMs} ms cannot be behind the {second.CumulativeSyncMs} ms the sweep stored from the same counter");

        /* #4619: the existence check, through the shipped SQL, over the names THIS SWEEP WROTE. Every one must
           resolve back to its object: a kind whose lookup drifted from the sweep's name form (the job name, a
           schema-qualified table, the role) would call a live object dropped, and only the real sweep's own
           names prove they round-trip. */
        var logging = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetJobExecutionLoggingAsync(dataSource, ct);
        Assert.NotEqual(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.JobExecutionLoggingStatus.NotRegistered, logging.Status);
        var swept = (await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetLatestAsync(dataSource, ct))
            .Where(r => r.ObjectKind != StoreSelfMetrics.StoreObjectKind)
            .ToList();
        Assert.Contains(swept, r => r.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind);
        Assert.Contains(swept, r => r.ObjectKind == StoreSelfMetrics.TableObjectKind);
        Assert.Contains(swept, r => r.ObjectKind == StoreSelfMetrics.JobHistoryObjectKind);
        var everyName = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetObjectExistenceAsync(dataSource, logging, swept, ct);
        Assert.NotNull(everyName);
        Assert.Equal(swept.Count, everyName!.Count);
        foreach (var row in swept)
        {
            Assert.True(everyName.TryGetValue((row.ObjectKind, row.ObjectName), out var verdict) && verdict == true,
                $"{row.ObjectKind} '{row.ObjectName}' was just swept, but the existence check says {(verdict is null ? "no verdict" : verdict.ToString())}");
        }

        /* The negative control through the same string: a name per kind that nothing carries is gone, and the
           two shapes with no lookup (a table name without its schema, a kind the check does not know) get no
           verdict rather than a guess. */
        static PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.StoreMetricRow Named(string kind, string name)
            => new(kind, name, DateTime.UtcNow, null, null, null, null, null, null);
        var gone = new[]
        {
            Named(StoreSelfMetrics.HypertableObjectKind, "no_such_hypertable_4619"),
            Named(StoreSelfMetrics.ContinuousAggregateObjectKind, "no_such_view_4619"),
            Named(StoreSelfMetrics.BackgroundJobObjectKind, "policy_refresh_continuous_aggregate no_such_view_4619 [999999]"),
            Named(StoreSelfMetrics.DimensionObjectKind, "no_such_dimension_4619"),
            Named(StoreSelfMetrics.TableObjectKind, "collect.no_such_table_4619"),
            Named(StoreSelfMetrics.JobHistoryObjectKind, "no_such_role_4619"),
        };
        var noVerdict = new[] { Named(StoreSelfMetrics.TableObjectKind, "unqualified_4619"), Named("no_such_kind_4619", "x") };
        var negative = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetObjectExistenceAsync(
            dataSource, logging, gone.Concat(noVerdict).ToList(), ct);
        Assert.NotNull(negative);
        Assert.All(gone, r => Assert.False(negative![(r.ObjectKind, r.ObjectName)], $"{r.ObjectKind} '{r.ObjectName}' should be gone"));
        Assert.All(noVerdict, r => Assert.Null(negative![(r.ObjectKind, r.ObjectName)]));

        /* The plain-PostgreSQL variant, on the same names: the three TimescaleDB kinds get no verdict (their
           views do not exist on such a store), and every other kind is judged exactly as above. */
        var timescaleKinds = new[]
        {
            StoreSelfMetrics.HypertableObjectKind, StoreSelfMetrics.ContinuousAggregateObjectKind, StoreSelfMetrics.BackgroundJobObjectKind,
        };
        var plain = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetObjectExistenceAsync(
            dataSource,
            logging with { Status = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.JobExecutionLoggingStatus.NotRegistered },
            swept,
            ct);
        Assert.NotNull(plain);
        Assert.All(swept, r => Assert.Equal(timescaleKinds.Contains(r.ObjectKind) ? (bool?)null : true, plain![(r.ObjectKind, r.ObjectName)]));

        /* And the split end to end, with both retirements the issue found on production stores: a job
           deleted while its object stays (#3653's frozen rollups), and a view dropped (#4289's superseded
           baselines) along with any job the sweep had a row for. Sweep again, and the rows the newest sweep
           did not write are exactly those, all DROPPED, and nothing is a sweep gap. Then remove one live
           hypertable's row from the newest sweep, the shape of a sweep that missed it: that one is a gap.
           (The view's own refresh job usually has no row: the sweep lists jobs from job_stats, which shows
           a job only once the scheduler has run it.) The view is a LEAF — no other aggregate is built on
           its materialization — so dropping it retires exactly one aggregate row. */
        string retiredView;
        await using (var leaf = new NpgsqlCommand(@"
SELECT ca.view_name
FROM timescaledb_information.continuous_aggregates ca
WHERE ca.view_schema = 'collect'
AND   NOT EXISTS (
        SELECT 1 FROM timescaledb_information.continuous_aggregates child
        WHERE child.hypertable_schema = ca.materialization_hypertable_schema
        AND   child.hypertable_name = ca.materialization_hypertable_name)
ORDER BY ca.view_name
LIMIT 1", connection))
        {
            retiredView = (string)(await leaf.ExecuteScalarAsync(ct))!;
        }

        bool ServesTheView(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.StoreMetricRow r)
            => r.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind && r.ObjectName.Contains(" " + retiredView + " [", StringComparison.Ordinal);
        var retiredJob = swept.First(r => r.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind && !ServesTheView(r)).ObjectName;
        var retiredJobId = int.Parse(retiredJob[(retiredJob.LastIndexOf('[') + 1)..^1], CultureInfo.InvariantCulture);
        var retiredJobs = swept.Where(ServesTheView).Select(r => r.ObjectName).Append(retiredJob).ToList();
        Assert.True(swept.Any(r => r.ObjectKind == StoreSelfMetrics.ContinuousAggregateObjectKind && r.ObjectName == retiredView), $"the sweep wrote no continuous_aggregate row for {retiredView}");
        await ExecAsync(connection, $"SELECT delete_job({retiredJobId})", ct);
        await ExecAsync(connection, $"DROP MATERIALIZED VIEW collect.{retiredView} CASCADE", ct);

        var thirdSweepAt = secondSweepAt.AddSeconds(2);
        await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, thirdSweepAt, null, null, null, ct);

        async Task<PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.InventoryReconciliation> InventoryNowAsync()
        {
            var now = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetLatestAsync(dataSource, ct);
            var outside = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.RowsOutsideTheSweep(now);
            var existence = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetObjectExistenceAsync(dataSource, logging, outside, ct);
            Assert.NotNull(existence);
            return PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.ComputeInventory(now, existence)!;
        }

        var afterRetiring = await InventoryNowAsync();
        Assert.Equal(0, afterRetiring.StaleRowCount);
        Assert.Equal(0, afterRetiring.UncheckedRowCount);
        Assert.Equal(
            retiredJobs.Select(j => (StoreSelfMetrics.BackgroundJobObjectKind, j)).Append((StoreSelfMetrics.ContinuousAggregateObjectKind, retiredView)).OrderBy(k => k),
            afterRetiring.DroppedObjects.Select(d => (d.ObjectKind, d.ObjectName)).OrderBy(k => k));
        Assert.All(afterRetiring.DroppedObjects, d => Assert.Equal(DateTime.SpecifyKind(secondSweepAt, DateTimeKind.Unspecified), d.LastRowAt, TimeSpan.FromMilliseconds(1)));

        var missedHypertable = swept.First(r => r.ObjectKind == StoreSelfMetrics.HypertableObjectKind).ObjectName;
        await using (var miss = new NpgsqlCommand(
            "DELETE FROM collect.store_metrics WHERE object_kind = $1 AND object_name = $2 AND metric_time = $3", connection))
        {
            miss.Parameters.AddWithValue(StoreSelfMetrics.HypertableObjectKind);
            miss.Parameters.AddWithValue(missedHypertable);
            miss.Parameters.AddWithValue(DateTime.SpecifyKind(thirdSweepAt, DateTimeKind.Unspecified));
            Assert.Equal(1, await miss.ExecuteNonQueryAsync(ct));
        }

        var afterMissing = await InventoryNowAsync();
        Assert.Equal(1, afterMissing.StaleRowCount);
        Assert.Equal(afterRetiring.DroppedObjects.Count, afterMissing.DroppedObjects.Count);
        Assert.DoesNotContain(afterMissing.DroppedObjects, d => d.ObjectName == missedHypertable);
    }

    /// <summary>
    /// #3918: the sweep END TO END on a store that holds COMPRESSED data, on whatever TimescaleDB the rig runs
    /// (CI's darling-pg job: the bundled version). One hypertable with three of its four one-day chunks
    /// compressed, and a continuous aggregate over it with its materialization compressed, beside the product's
    /// own hypertables. No policies anywhere, and a VACUUM before measuring, so nothing moves while the test
    /// measures.
    ///
    /// <para><b>The load-bearing assertion is an EXACT partition identity.</b> The bytes the sweep put in its
    /// <c>hypertable</c> and <c>continuous_aggregate</c> rows (TimescaleDB's own
    /// <c>hypertable_detailed_size</c>: roots, chunks and compressed relations) must equal the bytes of exactly
    /// the relations the census removes from its catch-all rows (the production fragments, evaluated here).
    /// A compressed relation the census fails to remove is counted twice and makes the difference positive by
    /// its size: the #3918 hazard on 2.29+, where compressed data is no longer a chunk catalog row. A relation
    /// the census removes that no named row holds makes it negative. On 2.28.1 the identity pins the
    /// <c>compress_relid</c> arm too, because the public <c>chunks</c> view hides compressed chunks there, so
    /// the bundled version would double count them without it. Exact on seeded 2.28.1, fresh 2.30.1 and
    /// upgraded 2.30.1 stores (measured).</para>
    ///
    /// <para>It also runs the MCP top-N read over the same census, raw and through its wrapper, because the
    /// wrapper turns a failure into NULL and nothing else would notice: on 2.29+ before this fix it returned
    /// NULL on every call and <c>largest_unenumerated</c> silently vanished from <c>get_store_metrics</c>.</para>
    /// </summary>
    [Fact]
    public async Task Sweep_WithCompressedHypertableAndAggregate_AttributesEveryTimescaleByteExactlyOnce_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #3918 sweep test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        const string Table = "tick3918_compressed";
        const string Aggregate = "tick3918_compressed_hourly";

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        await CreateCompressedHypertableAndAggregateFixtureAsync(connection, Table, Aggregate, ct);

        /* Precondition: compressed data on BOTH sides, through the public stats function rather than the
           catalog column under test. */
        long compressedRelationBytes;
        await using (var precondition = new NpgsqlCommand($@"
SELECT
    (SELECT count(*) FROM chunk_compression_stats('collect.{Table}') WHERE compression_status = 'Compressed'),
    (SELECT count(*)
       FROM timescaledb_information.continuous_aggregates AS ca
       CROSS JOIN LATERAL chunk_compression_stats(format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)::regclass) AS s
      WHERE ca.view_schema = 'collect' AND ca.view_name = '{Aggregate}' AND s.compression_status = 'Compressed'),
    (SELECT coalesce(sum(pg_total_relation_size(cs.compress_relid)), 0)::bigint
       FROM _timescaledb_catalog.compression_settings AS cs
      WHERE cs.compress_relid IS NOT NULL)", connection))
        {
            await using var reader = await precondition.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(3, reader.GetInt64(0));
            Assert.True(reader.GetInt64(1) >= 1, "the aggregate's materialization holds no compressed chunk");
            compressedRelationBytes = reader.GetInt64(2);
            Assert.True(compressedRelationBytes > 0, "no compressed relation holds any bytes");
        }

        /* The sweep. On 2.29+ before #3918 this threw 42703 from the catch-all statement. */
        var written = await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, DateTime.UtcNow, null, null, null, ct);
        Assert.True(written > 0, "the sweep wrote nothing");

        await using (var identity = new NpgsqlCommand($@"
WITH sweep AS (
    SELECT max(metric_time) AS metric_time
    FROM collect.store_metrics
    WHERE object_kind = '{StoreSelfMetrics.StoreObjectKind}'
),
named AS (
    SELECT coalesce(sum(m.total_bytes), 0)::bigint AS bytes
    FROM collect.store_metrics AS m
    JOIN sweep ON m.metric_time = sweep.metric_time
    WHERE m.object_kind IN ('{StoreSelfMetrics.HypertableObjectKind}', '{StoreSelfMetrics.ContinuousAggregateObjectKind}')
),
removed AS (
    SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0)::bigint AS bytes, count(*) AS relations
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE {StoreSelfMetrics.CensusRelationPredicateSql}
    AND   NOT ({StoreSelfMetrics.TimescaleInventoriedPredicateSql})
)
SELECT named.bytes, removed.bytes, removed.relations
FROM named, removed", connection))
        {
            await using var reader = await identity.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            var namedBytes = reader.GetInt64(0);
            var removedBytes = reader.GetInt64(1);
            var removedRelations = reader.GetInt64(2);

            Assert.True(namedBytes > compressedRelationBytes, $"the TimescaleDB rows hold {namedBytes} bytes, no more than the compressed relations alone");
            Assert.True(
                namedBytes == removedBytes,
                $"the hypertable and aggregate rows hold {namedBytes} bytes but the census removed {removedBytes} bytes "
                + $"({removedRelations} relations) from its catch-all rows: a difference of {namedBytes - removedBytes}. "
                + "Positive is bytes the catch-all counts a SECOND time (the #3918 shape: compressed relations, "
                + $"{compressedRelationBytes} bytes here, that the census failed to remove); negative is bytes the "
                + "census removed that no named row holds.");
        }

        /* #5857: the one-pass sizing must equal the size functions it replaced, row for row, on a store
           with compressed chunks on both sides. */
        await AssertSweepRowsEqualTheSizeFunctionsAsync(connection, ct);

        /* The whole-store reconciliation through the real reader: one sweep, both catch-all rows, inside the bar. */
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var latest = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetLatestAsync(dataSource, ct);
        /* #4619: one sweep, so no row is outside it and the existence check has nothing to ask. */
        Assert.Empty(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.RowsOutsideTheSweep(latest));
        var inventory = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.ComputeInventory(
            latest, new Dictionary<(string ObjectKind, string ObjectName), bool?>());
        Assert.NotNull(inventory);
        Assert.Equal(0, inventory!.StaleRowCount);
        Assert.Equal(0, inventory.UncheckedRowCount);
        Assert.Empty(inventory.DroppedObjects);
        Assert.True(inventory.CatchAllPresent, "a catch-all row is missing from the sweep");
        Assert.True(inventory.Reconciled,
            $"the inventory did not reconcile: database {inventory.DatabaseBytes}, attributed {inventory.AttributedBytes}, "
            + $"residual {inventory.ResidualBytes}, bar {inventory.ToleranceBytes}");

        /* The MCP top-N over the same census, raw first so a failure carries the server's own error, then
           through the wrapper that turns one into NULL. */
        await using (var topN = new NpgsqlCommand(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.LargestUnenumeratedSql, connection))
        {
            topN.Parameters.AddWithValue(PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.LargestUnenumeratedLimit);
            var relations = new List<string>();
            await using var reader = await topN.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                relations.Add(reader.GetString(0));
            }

            Assert.InRange(relations.Count, 1, PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.LargestUnenumeratedLimit);
            Assert.DoesNotContain(relations, r => r.StartsWith("_timescaledb_", StringComparison.Ordinal) || r.Contains(Table, StringComparison.Ordinal));
        }

        var logging = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetJobExecutionLoggingAsync(dataSource, ct);
        Assert.NotNull(await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetLargestUnenumeratedAsync(dataSource, logging, ct));
    }

    /// <summary>
    /// The compressed fixture the #3918 and #5857 live tests share: a hypertable of four one-day chunks with its three
    /// oldest compressed, and a hand-materialized continuous aggregate over it with every chunk compressed, then settled
    /// by a VACUUM so no autovacuum fork appears between a sweep and the check.
    /// </summary>
    private static async Task CreateCompressedHypertableAndAggregateFixtureAsync(
        NpgsqlConnection connection, string Table, string Aggregate, CancellationToken ct)
    {
        /* The hypertable: four one-day chunks, each seed midday-anchored (#1972) so none straddles midnight. */
        await ExecAsync(connection,
            $"CREATE TABLE collect.{Table} (collection_time timestamp NOT NULL, server_id integer NOT NULL, value bigint)", ct);
        await ExecAsync(connection, TimescaleSupport.CreateHypertableSql($"collect.{Table}", "collection_time"), ct);
        await ExecAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{Table}"), ct);
        for (var day = 1; day <= 4; day++)
        {
            await SeedTickRowsAsync(connection, Table, daysBack: day, rows: 5_000, ct);
        }

        /* The aggregate over it, materialized by hand rather than by a refresh policy (a policy fires on
           creation, #1788, and would move the materialization while the test measures it), then compressed. */
        await ExecAsync(connection, $@"
CREATE MATERIALIZED VIEW collect.{Aggregate} WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', collection_time) AS bucket, server_id, count(*) AS samples, sum(value) AS total
FROM collect.{Table}
GROUP BY 1, 2
WITH NO DATA", ct);
        await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{Aggregate}', NULL, NULL)", ct);
        await ExecAsync(connection, $"ALTER MATERIALIZED VIEW collect.{Aggregate} SET (timescaledb.compress = true)", ct);

        /* The three OLDEST hypertable chunks, chosen by range rather than by age so the count cannot depend on
           the hour the test runs, and every materialization chunk. */
        await ExecAsync(connection, $@"
SELECT count(compress_chunk(format('%I.%I', s.chunk_schema, s.chunk_name)::regclass))
FROM (SELECT chunk_schema, chunk_name
      FROM timescaledb_information.chunks
      WHERE hypertable_schema = 'collect' AND hypertable_name = '{Table}'
      ORDER BY range_start
      LIMIT 3) AS s", ct);
        await ExecAsync(connection, $"SELECT count(compress_chunk(c)) FROM show_chunks('collect.{Aggregate}') AS c", ct);

        /* Settle before measuring: a relation's first VACUUM adds free-space and visibility-map forks, which
           pg_total_relation_size counts, so autovacuum must find nothing to do between the sweep and the check. */
        await ExecAsync(connection, "VACUUM (ANALYZE)", ct);
    }

    /* ---------------- #5857 one-pass sizing ---------------- */

    /// <summary>
    /// The aggregate and hypertable rows of an UNCOMPRESSED store (#5857). <c>chunk_compression_stats</c>
    /// has zero rows for a hypertable whose compression is off, so its pre/post-compression sums are NULL,
    /// while the totals and the chunk count (read from the <c>chunks</c> view) must still be there. The
    /// one-pass sizing must give the same answer as the size functions did, here on a hypertable with
    /// compression never enabled and an aggregate over it that was never compressed.
    /// </summary>
    [Fact]
    public async Task Sweep_WithCompressionOff_SizesEveryHypertableAndAggregateLikeTheSizeFunctions_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #5857 sweep test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        const string Table = "tick5857_plain";
        const string Aggregate = "tick5857_plain_hourly";

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        await ExecAsync(connection,
            $"CREATE TABLE collect.{Table} (collection_time timestamp NOT NULL, server_id integer NOT NULL, value bigint)", ct);
        await ExecAsync(connection, TimescaleSupport.CreateHypertableSql($"collect.{Table}", "collection_time"), ct);
        for (var day = 1; day <= 3; day++)
        {
            await SeedTickRowsAsync(connection, Table, daysBack: day, rows: 3_000, ct);
        }

        await ExecAsync(connection, $@"
CREATE MATERIALIZED VIEW collect.{Aggregate} WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', collection_time) AS bucket, server_id, count(*) AS samples, sum(value) AS total
FROM collect.{Table}
GROUP BY 1, 2
WITH NO DATA", ct);
        await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{Aggregate}', NULL, NULL)", ct);
        await ExecAsync(connection, "VACUUM (ANALYZE)", ct);

        var written = await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, DateTime.UtcNow, null, null, null, ct);
        Assert.True(written > 0, "the sweep wrote nothing");

        var checkedRows = await AssertSweepRowsEqualTheSizeFunctionsAsync(connection, ct);
        Assert.Contains((StoreSelfMetrics.HypertableObjectKind, Table), checkedRows);
        Assert.Contains((StoreSelfMetrics.ContinuousAggregateObjectKind, Aggregate), checkedRows);

        await using var uncompressed = new NpgsqlCommand($@"
SELECT m.compressed_before_bytes IS NULL AND m.compressed_after_bytes IS NULL, m.chunk_count, m.total_bytes
FROM collect.store_metrics AS m
WHERE m.object_kind = '{StoreSelfMetrics.ContinuousAggregateObjectKind}' AND m.object_name = '{Aggregate}'
ORDER BY m.metric_time DESC
LIMIT 1", connection);
        await using (var reader = await uncompressed.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            Assert.True(reader.GetBoolean(0), "an aggregate with compression off must carry NULL compression bytes");
            Assert.True(reader.GetInt32(1) >= 1, "an aggregate with compression off must still count its chunks");
            Assert.True(reader.GetInt64(2) > 0, "the aggregate holds bytes");
        }
    }

    /// <summary>
    /// The oracle for #5857: every hypertable and continuous-aggregate row of the latest sweep must equal
    /// what <c>hypertable_detailed_size</c> and <c>chunk_compression_stats</c> give for the same relation,
    /// column for column (total, pre- and post-compression bytes, chunk count), NULL for NULL. A mismatch
    /// names the row. Returns the (kind, name) pairs it compared, and fails on none.
    /// </summary>
    private static async Task<HashSet<(string Kind, string Name)>> AssertSweepRowsEqualTheSizeFunctionsAsync(
        NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
WITH sweep AS (
    SELECT max(metric_time) AS metric_time
    FROM collect.store_metrics
    WHERE object_kind = '{StoreSelfMetrics.StoreObjectKind}'
),
subjects AS (
    SELECT m.object_kind, m.object_name, m.total_bytes, m.compressed_before_bytes, m.compressed_after_bytes, m.chunk_count,
           format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass AS rel,
           h.num_chunks::integer AS expected_chunks
    FROM collect.store_metrics AS m
    JOIN sweep ON m.metric_time = sweep.metric_time
    JOIN timescaledb_information.hypertables AS h ON h.hypertable_name = m.object_name
    WHERE m.object_kind = '{StoreSelfMetrics.HypertableObjectKind}'
    UNION ALL
    SELECT m.object_kind, m.object_name, m.total_bytes, m.compressed_before_bytes, m.compressed_after_bytes, m.chunk_count,
           format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)::regclass,
           (SELECT count(*)::integer FROM timescaledb_information.chunks AS ch
             WHERE ch.hypertable_schema = ca.materialization_hypertable_schema
             AND   ch.hypertable_name = ca.materialization_hypertable_name)
    FROM collect.store_metrics AS m
    JOIN sweep ON m.metric_time = sweep.metric_time
    JOIN timescaledb_information.continuous_aggregates AS ca ON ca.view_name = m.object_name
    WHERE m.object_kind = '{StoreSelfMetrics.ContinuousAggregateObjectKind}'
)
SELECT s.object_kind, s.object_name,
       s.total_bytes, sz.total_bytes,
       s.compressed_before_bytes, cs.before_bytes,
       s.compressed_after_bytes, cs.after_bytes,
       s.chunk_count, s.expected_chunks
FROM subjects AS s
CROSS JOIN LATERAL (SELECT sum(total_bytes)::bigint AS total_bytes FROM hypertable_detailed_size(s.rel)) AS sz
CROSS JOIN LATERAL (
    SELECT sum(before_compression_total_bytes)::bigint AS before_bytes, sum(after_compression_total_bytes)::bigint AS after_bytes
    FROM chunk_compression_stats(s.rel)) AS cs", connection);
        var compared = new HashSet<(string Kind, string Name)>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        while (await reader.ReadAsync(ct))
        {
            var kind = reader.GetString(0);
            var name = reader.GetString(1);
            long? Get(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            Assert.True(Get(2) == Get(3), $"{kind} {name}: total_bytes {Get(2)} != hypertable_detailed_size {Get(3)}");
            Assert.True(Get(4) == Get(5), $"{kind} {name}: compressed_before_bytes {Get(4)} != chunk_compression_stats {Get(5)}");
            Assert.True(Get(6) == Get(7), $"{kind} {name}: compressed_after_bytes {Get(6)} != chunk_compression_stats {Get(7)}");
            Assert.True(reader.GetInt32(8) == reader.GetInt32(9), $"{kind} {name}: chunk_count {reader.GetInt32(8)} != {reader.GetInt32(9)}");
            compared.Add((kind, name));
        }

        Assert.NotEmpty(compared);

        /* #5857: this oracle is the EXACT form's, so the rows it just compared must say they are exact. The first sweep
           of a store (an empty table, or none with size_estimated = false in the last 23 hours) writes the exact form. */
        await using (var marked = new NpgsqlCommand($@"
SELECT count(*) FILTER (WHERE m.size_estimated IS DISTINCT FROM false), count(*)
FROM collect.store_metrics AS m
WHERE m.object_kind IN ('{StoreSelfMetrics.HypertableObjectKind}', '{StoreSelfMetrics.ContinuousAggregateObjectKind}')
AND   m.metric_time = (SELECT max(metric_time) FROM collect.store_metrics WHERE object_kind = '{StoreSelfMetrics.StoreObjectKind}')", connection))
        {
            await using var markedReader = await marked.ExecuteReaderAsync(ct);
            Assert.True(await markedReader.ReadAsync(ct));
            Assert.True(markedReader.GetInt64(1) > 0, "the sweep wrote no hypertable or aggregate rows");
            Assert.True(markedReader.GetInt64(0) == 0, $"{markedReader.GetInt64(0)} of {markedReader.GetInt64(1)} exact-form rows are not marked size_estimated = false");
        }

        /* The hypertable arm is UNFILTERED (the omission is the view's, not a predicate of ours): one row per
           hypertable and per aggregate the views list, none dropped by a size join. */
        await using var counts = new NpgsqlCommand($@"
SELECT
    (SELECT count(*) FROM timescaledb_information.hypertables),
    (SELECT count(*) FROM timescaledb_information.continuous_aggregates)", connection);
        await using var countReader = await counts.ExecuteReaderAsync(ct);
        Assert.True(await countReader.ReadAsync(ct));
        Assert.Equal(countReader.GetInt64(0), compared.Count(r => r.Kind == StoreSelfMetrics.HypertableObjectKind));
        Assert.Equal(countReader.GetInt64(1), compared.Count(r => r.Kind == StoreSelfMetrics.ContinuousAggregateObjectKind));
        return compared;
    }

    /// <summary>
    /// The hourly sweep sizes hypertables and aggregates from the compression catalog and one sweep a day is exact
    /// (#5857). On the compressed fixture: the first sweep (empty table) is exact and marked <c>size_estimated = false</c>;
    /// a sweep an hour later writes <c>size_estimated = true</c> rows whose <c>total_bytes</c> equal the estimate computed here
    /// from the catalogs (root + uncompressed chunks by page count, #6971, + <c>after_compression_total_bytes</c> of
    /// the compressed chunks) and whose compression bytes and chunk counts equal the exact rows'; a sweep 24 hours after the
    /// first is exact again. The two catch-all rows follow the same split (#6971): an exact row on the exact sweeps, a
    /// <c>size_estimated = true</c> row with the same relation count and a size near the exact one on the hourly sweep.
    /// The byte gap between the two forms is sent as a diagnostic message.
    /// </summary>
    [Fact]
    public async Task Sweep_HourlyWritesTheCatalogEstimate_AndTheDailySweepWritesExactAgain_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #5857 estimate test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        const string Table = "tick5857_estimate";
        const string Aggregate = "tick5857_estimate_hourly";

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await CreateCompressedHypertableAndAggregateFixtureAsync(connection, Table, Aggregate, ct);

        /* The catch-all estimate reads the page counts the last vacuum recorded, so settle them first. */
        await ExecAsync(connection, "VACUUM (ANALYZE)", ct);

        var first = DateTime.UtcNow;
        await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, first, null, null, null, ct);
        await AssertSweepRowsEqualTheSizeFunctionsAsync(connection, ct);

        /* An hour later: the estimate. */
        var hourly = first.AddHours(1);
        await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, hourly, null, null, null, ct);

        /* #6971: the catch-all rows are sized from the catalog on the hourly sweep, with no file call. */
        await CatchAllEstimateChecks.AssertHourlyRowsAgainstExactAsync(connection, first, hourly, ct);

        var exactRows = await ReadSizeRowsAsync(connection, first, ct);
        var estimateRows = await ReadSizeRowsAsync(connection, hourly, ct);
        Assert.NotEmpty(exactRows);
        Assert.Equal(exactRows.Keys.OrderBy(k => k).ToList(), estimateRows.Keys.OrderBy(k => k).ToList());
        Assert.All(exactRows, r => Assert.False(r.Value.SizeEstimated, $"{r.Key} first sweep is not marked exact"));
        Assert.All(estimateRows, r => Assert.True(r.Value.SizeEstimated, $"{r.Key} an hour later is not marked estimated"));

        var expected = await ReadCatalogEstimatesAsync(connection, ct);
        long gap = 0;
        long exactBytes = 0;
        foreach (var (key, estimate) in estimateRows)
        {
            var exact = exactRows[key];
            Assert.True(expected.TryGetValue(key, out var oracle), $"{key} has no catalog estimate");
            Assert.True(estimate.TotalBytes == oracle, $"{key}: estimate total_bytes {estimate.TotalBytes} != the catalog estimate {oracle}");
            Assert.True(estimate.CompressedBefore == exact.CompressedBefore && estimate.CompressedAfter == exact.CompressedAfter,
                $"{key}: compressed bytes differ between the two forms");
            Assert.True(estimate.ChunkCount == exact.ChunkCount, $"{key}: chunk_count {estimate.ChunkCount} != {exact.ChunkCount}");
            Assert.True(estimate.TotalBytes <= exact.TotalBytes, $"{key}: the estimate {estimate.TotalBytes} is above the exact {exact.TotalBytes}");
            gap += exact.TotalBytes!.Value - estimate.TotalBytes!.Value;
            exactBytes += exact.TotalBytes.Value;
        }

        Assert.True(gap > 0, "the compressed fixture should read lower in the estimate (the compressed chunks' own relations are not sized)");
        TestContext.Current.SendDiagnosticMessage(
            $"#5857 byte gap on the compressed fixture: estimate is {gap} bytes ({100.0 * gap / exactBytes:F1}%) below the exact {exactBytes} bytes");

        /* #6971: a catch-all relation that is mostly TOAST is counted, TOAST table and indexes included. */
        await CatchAllEstimateChecks.AssertEstimateCountsTheToastedRelationAsync(connection, timescale: true, hourly, ct);

        /* 24 hours after the first sweep: no exact row in the last 23 hours, so exact again. */
        var daily = first.AddHours(24);
        await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, daily, null, null, null, ct);
        await AssertSweepRowsEqualTheSizeFunctionsAsync(connection, ct);
        var dailyRows = await ReadSizeRowsAsync(connection, daily, ct);
        Assert.Equal(exactRows.Count, dailyRows.Count);
        Assert.All(dailyRows, r => Assert.False(r.Value.SizeEstimated, $"{r.Key} 24 hours later is not marked exact"));
        await CatchAllEstimateChecks.AssertDailyRowsAreExactAsync(connection, daily, ct);
    }

    /// <summary>
    /// The readers over <c>collect.store_metrics</c> carry the estimate marker and never grow an exact size by an estimate
    /// (#5857). A hypertable's daily point is its newest EXACT row when the day holds one, so the window growth subtracts
    /// exact from exact (the estimate reads lower by the compressed chunks' own relations, and a day-end estimate minus a
    /// day-start exact would show a shrink that did not happen); a kind with no estimate flag keeps its newest row; the
    /// latest row is the newest whichever form wrote it, with the flag.
    /// </summary>
    [Fact]
    public async Task StoreMetricReaders_SurfaceSizeEstimated_AndTheDailyPointPrefersTheExactRow_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5857 reader test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await ExecAsync(connection, $@"
INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes, size_estimated) VALUES
    ('2026-03-01 02:00', 'h1', '{StoreSelfMetrics.HypertableObjectKind}', 1000, false),
    ('2026-03-01 23:00', 'h1', '{StoreSelfMetrics.HypertableObjectKind}',  900, true),
    ('2026-03-02 02:00', 'h1', '{StoreSelfMetrics.HypertableObjectKind}', 1100, false),
    ('2026-03-02 12:00', 'h1', '{StoreSelfMetrics.HypertableObjectKind}', 1050, true),
    ('2026-03-03 02:00', 'h1', '{StoreSelfMetrics.HypertableObjectKind}', 1070, false),
    ('2026-03-03 12:00', 'h1', '{StoreSelfMetrics.HypertableObjectKind}', 1040, true),
    ('2026-03-01 02:00', 'd1', '{StoreSelfMetrics.DimensionObjectKind}', 5, NULL),
    ('2026-03-01 23:00', 'd1', '{StoreSelfMetrics.DimensionObjectKind}', 6, NULL)", ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var daily = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetDailyAsync(dataSource, new DateTime(2026, 2, 28), ct);
        var h1 = daily.Where(p => p.ObjectName == "h1").OrderBy(p => p.Day).ToList();
        Assert.Equal(new long?[] { 1000, 1100, 1070 }, h1.Select(p => p.TotalBytes).ToArray());
        Assert.Equal(new bool?[] { false, false, false }, h1.Select(p => p.SizeEstimated).ToArray());
        var d1 = Assert.Single(daily, p => p.ObjectName == "d1");
        Assert.Equal(6, d1.TotalBytes);
        Assert.Null(d1.SizeEstimated);

        /* Window growth never subtracts across forms (#5857 round 1): it ends on the NEWEST row (the estimate of 03-03 12:00, 1040)
           and starts from the first day's newest row of the SAME form (the estimate of 03-01 23:00, 900), so 140, not the 40 an
           exact start would give. Both ends are estimates, so the pair is like for like. */
        var deltas = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.ComputeWindowDeltas(daily);
        Assert.Equal(140, deltas[(StoreSelfMetrics.HypertableObjectKind, "h1")].GrowthBytes);
        Assert.False(deltas[(StoreSelfMetrics.HypertableObjectKind, "h1")].GrowthMixedForms);

        var latest = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetLatestAsync(dataSource, ct);
        var latestH1 = Assert.Single(latest, r => r.ObjectName == "h1");
        Assert.Equal(1040, latestH1.TotalBytes);
        Assert.True(latestH1.SizeEstimated);
        Assert.Null(Assert.Single(latest, r => r.ObjectName == "d1").SizeEstimated);
    }

    /// <summary>
    /// A growth never subtracts an estimate from an exact size (#5857 round 1). The window ends on the newest row; its start
    /// is the first day's newest row of the SAME form, and when that day has no row of the end's form the start is the
    /// day's newest row of any form and the growth says so (<c>GrowthMixedForms</c>). A kind with no flag (NULL) counts as
    /// exact on both ends, so its growth is unchanged.
    /// </summary>
    [Fact]
    public async Task WindowGrowth_SubtractsLikeFromLike_AndSaysWhenItCouldNot_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5857 growth test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* like: both days hold both forms; the window ends on the 03-02 estimate, so it starts from the 03-01 estimate (90), not
           the 03-01 exact row (a subtraction across forms would read 20).
           mixed: the first day holds only an exact row, the last day ends on an estimate: no like start exists.
           flat: no flag at all (a dimension row), the plain newest-to-newest difference. */
        await ExecAsync(connection, $@"
INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes, size_estimated) VALUES
    ('2026-03-01 02:00', 'like',  '{StoreSelfMetrics.HypertableObjectKind}', 100, false),
    ('2026-03-01 20:00', 'like',  '{StoreSelfMetrics.HypertableObjectKind}',  90, true),
    ('2026-03-02 02:00', 'like',  '{StoreSelfMetrics.HypertableObjectKind}', 130, false),
    ('2026-03-02 20:00', 'like',  '{StoreSelfMetrics.HypertableObjectKind}', 120, true),
    ('2026-03-01 02:00', 'mixed', '{StoreSelfMetrics.HypertableObjectKind}', 100, false),
    ('2026-03-02 02:00', 'mixed', '{StoreSelfMetrics.HypertableObjectKind}', 130, false),
    ('2026-03-02 20:00', 'mixed', '{StoreSelfMetrics.HypertableObjectKind}', 120, true),
    ('2026-03-01 02:00', 'flat',  '{StoreSelfMetrics.DimensionObjectKind}', 5, NULL),
    ('2026-03-02 02:00', 'flat',  '{StoreSelfMetrics.DimensionObjectKind}', 9, NULL)", ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var daily = await PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.GetDailyAsync(dataSource, new DateTime(2026, 2, 28), ct);
        var deltas = PerformanceMonitor.Darling.Service.Mcp.DarlingStoreMetricsReader.ComputeWindowDeltas(daily);

        var like = deltas[(StoreSelfMetrics.HypertableObjectKind, "like")];
        Assert.Equal(30, like.GrowthBytes);
        Assert.False(like.GrowthMixedForms);

        var mixed = deltas[(StoreSelfMetrics.HypertableObjectKind, "mixed")];
        Assert.Equal(20, mixed.GrowthBytes);
        Assert.True(mixed.GrowthMixedForms);

        var flat = deltas[(StoreSelfMetrics.DimensionObjectKind, "flat")];
        Assert.Equal(4, flat.GrowthBytes);
        Assert.False(flat.GrowthMixedForms);
    }

    /// <summary>
    /// The inventory attributes <c>pg_database_size</c> from the newest EXACTLY sized sweep, never from the hourly estimate
    /// rows (#5857 round 1). Here the newest sweep sized the hypertable from the catalog and read it far low; the older sweep
    /// sized it exactly and reconciles with its store row. The residual is the exact sweep's, and <c>sized_at</c> names it.
    /// </summary>
    [Fact]
    public async Task Inventory_AttributesFromTheNewestExactSweep_NotFromEstimateRows_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5857 inventory test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var exactAt = DateTime.UtcNow.AddHours(-30);
        var estimateAt = DateTime.UtcNow.AddHours(-2);
        const long gib = 1024L * 1024 * 1024;
        await using (var insert = new NpgsqlCommand($@"
INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes, size_estimated) VALUES
    ($1, 'store', '{StoreSelfMetrics.StoreObjectKind}',          {10 * gib}, NULL),
    ($1, 'h1',    '{StoreSelfMetrics.HypertableObjectKind}',     {6 * gib},  false),
    ($1, 'dim1',  '{StoreSelfMetrics.DimensionObjectKind}',      {3 * gib},  NULL),
    ($1, 'other', '{StoreSelfMetrics.OtherObjectKind}',          {1 * gib - 1024},  NULL),
    ($1, 'system', '{StoreSelfMetrics.SystemObjectKind}',          1024,  NULL),
    ($2, 'store', '{StoreSelfMetrics.StoreObjectKind}',          {10 * gib}, NULL),
    ($2, 'h1',    '{StoreSelfMetrics.HypertableObjectKind}',     {1 * gib},  true),
    ($2, 'dim1',  '{StoreSelfMetrics.DimensionObjectKind}',      {3 * gib},  NULL),
    ($2, 'other', '{StoreSelfMetrics.OtherObjectKind}',          {1 * gib - 1024},  NULL),
    ($2, 'system', '{StoreSelfMetrics.SystemObjectKind}',          1024,  NULL)", connection))
        {
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(exactAt, DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(estimateAt, DateTimeKind.Unspecified));
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var document = System.Text.Json.JsonDocument.Parse(
            await PerformanceMonitor.Darling.Service.Mcp.DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource));
        var inventory = document.RootElement.GetProperty("inventory");
        Assert.Equal(0, inventory.GetProperty("residual_bytes").GetInt64());
        Assert.True(inventory.GetProperty("reconciled").GetBoolean());
        Assert.Equal(exactAt, inventory.GetProperty("sized_at").GetDateTime(), TimeSpan.FromSeconds(1));
    }

    /// <summary>A store with no exactly sized sweep (every sweep carries an estimate row) returns the inventory block empty,
    /// with one status word, and not a residual finding (#5857 round 1).</summary>
    [Fact]
    public async Task Inventory_IsEmptyWithAStatus_WhenNoSweepWasSizedExactly_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5857 inventory test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using (var insert = new NpgsqlCommand($@"
INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes, size_estimated) VALUES
    ($1, 'store', '{StoreSelfMetrics.StoreObjectKind}',       10000000000, NULL),
    ($1, 'h1',    '{StoreSelfMetrics.HypertableObjectKind}', 1000, true)", connection))
        {
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-2), DateTimeKind.Unspecified));
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var document = System.Text.Json.JsonDocument.Parse(
            await PerformanceMonitor.Darling.Service.Mcp.DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource));
        var inventory = document.RootElement.GetProperty("inventory");
        Assert.Equal("empty", inventory.GetProperty("status").GetString());
        Assert.False(inventory.TryGetProperty("residual_bytes", out _));
    }

    private sealed record SizeRow(long? TotalBytes, long? CompressedBefore, long? CompressedAfter, int? ChunkCount, bool? SizeEstimated);

    /// <summary>The hypertable and aggregate rows one sweep wrote, by kind and name.</summary>
    private static async Task<Dictionary<string, SizeRow>> ReadSizeRowsAsync(NpgsqlConnection connection, DateTime metricTime, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
SELECT object_kind || '/' || object_name, total_bytes, compressed_before_bytes, compressed_after_bytes, chunk_count, size_estimated
FROM collect.store_metrics
WHERE metric_time = $1
AND   object_kind IN ('{StoreSelfMetrics.HypertableObjectKind}', '{StoreSelfMetrics.ContinuousAggregateObjectKind}')", connection);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(metricTime, DateTimeKind.Unspecified));
        var rows = new Dictionary<string, SizeRow>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetString(0)] = new SizeRow(
                reader.IsDBNull(1) ? null : reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.IsDBNull(5) ? null : reader.GetBoolean(5));
        }

        return rows;
    }

    /// <summary>
    /// The estimate the way the issue words it, computed here from the catalogs and the public stats function rather than by
    /// the statement under test: the pages (<c>relpages</c> times the block size, #6971) of the root and of every chunk that is
    /// NOT compressed, each counted with its TOAST table and every index of either, plus <c>after_compression_total_bytes</c>
    /// of the compressed chunks. Keyed like <see cref="ReadSizeRowsAsync"/>.
    /// </summary>
    private static async Task<Dictionary<string, long?>> ReadCatalogEstimatesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
WITH subjects AS (
    SELECT '{StoreSelfMetrics.HypertableObjectKind}/' || h.hypertable_name AS key,
           format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass AS rel
    FROM timescaledb_information.hypertables AS h
    UNION ALL
    SELECT '{StoreSelfMetrics.ContinuousAggregateObjectKind}/' || ca.view_name,
           format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)::regclass
    FROM timescaledb_information.continuous_aggregates AS ca
),
paged AS (
    SELECT s.key, s.rel AS r FROM subjects AS s
    UNION ALL
    SELECT s.key, c::oid
    FROM subjects AS s
    CROSS JOIN LATERAL show_chunks(s.rel) AS c
    WHERE c NOT IN (SELECT format('%I.%I', st.chunk_schema, st.chunk_name)::regclass
                      FROM chunk_compression_stats(s.rel) AS st
                     WHERE st.compression_status = 'Compressed')
)
SELECT s.key,
       coalesce((SELECT sum(greatest(p.relpages, 0))
                   FROM paged AS g
                   JOIN pg_class AS p
                     ON  p.oid = g.r
                     OR  p.oid = (SELECT t.reltoastrelid FROM pg_class AS t WHERE t.oid = g.r)
                     OR  p.oid IN (SELECT i.indexrelid FROM pg_index AS i
                                    WHERE i.indrelid = g.r
                                       OR i.indrelid = (SELECT t.reltoastrelid FROM pg_class AS t WHERE t.oid = g.r))
                  WHERE g.key = s.key), 0) * current_setting('block_size')::bigint
       + coalesce((SELECT sum(st.after_compression_total_bytes)
                     FROM chunk_compression_stats(s.rel) AS st
                    WHERE st.compression_status = 'Compressed'), 0)
FROM subjects AS s", connection);
        var rows = new Dictionary<string, long?>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetString(0)] = reader.IsDBNull(1) ? null : (long?)Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
        }

        return rows;
    }

    /* ---------------- #2136 synthetic scale test ---------------- */

    /// <summary>
    /// The #2136 capacity claim, proven end to end rather than asserted from one production observation.
    /// One throwaway hypertable with a compression policy that is PARKED except when a measurement
    /// deliberately arms it (created parked in one transaction — the #1888 discipline — so no background
    /// tick ever races a measurement, the #2143 class), driven at 1x and then 10x row volume:
    /// <list type="number">
    /// <item>a scheduler-driven run at each scale (arm, poll last_successful_finish, park — foreground
    /// run_job does NOT update this accounting, CI-proved). Each run must COMPRESS THE CHUNK ITS SEED
    /// CREATED, and that chunk must hold exactly the seeded row count, so the escalation is real work at
    /// two genuinely different scales rather than two no-ops; and job_stats.last_run_duration must be
    /// measurable at BOTH scales — the premise the whole telemetry stands on;</item>
    /// <item>a self-metrics sweep after each run; the store_metrics series must carry both readings, in
    /// order — this is the series an operator (and the cadence alert's detail text) trends;</item>
    /// <item>alter_job shrinks the schedule interval to half the measured 10x duration, and the REAL
    /// evaluator, fed by the REAL <see cref="TimescaleSupport.ReadJobCadenceReadingsAsync"/> against this
    /// store, must fire the Critical tier under the storejob: key.</item>
    /// </list>
    /// Seeds are midday-anchored (#1972) so a run near midnight cannot split a chunk. Ordering the
    /// per-day counts ascending is safe across a midnight rollover too: the anchors are re-evaluated per
    /// seed, so warm-up stays the oldest day and 10x the newest whichever side of midnight each lands on.
    ///
    /// <para><b>#2266: there is deliberately NO assertion that the 10x run took LONGER than the 1x run,
    /// and one must not be reintroduced.</b> That assertion was the flake, and it is unfixable by tuning
    /// because it is a benchmark of TimescaleDB's compression throughput on shared CI hardware, not a
    /// claim about this product. Measured on a rig (TimescaleDB 2.29 / PG17, 15 consecutive runs of this
    /// exact sequence): d1 lands at 24–39 ms and d10 at 109–167 ms, so a 10x volume increase buys only
    /// ~3.2x the duration — about <b>85 ms</b> of absolute signal, because compression cost is largely
    /// fixed per run. CI's observed baseline for the same pair is 690–970 ms, i.e. roughly twenty times
    /// that fixed cost, so the volume-dependent component there is ~10% of the measurement's own
    /// magnitude and sits comfortably inside the run-to-run variance of launching a background worker on
    /// Windows. Both reported failures are exactly that: d1=970/d10=863 and then d1=689/d10=689. The
    /// earlier reading of the byte-identical pair as proof of a mechanism (both runs compressing nothing)
    /// is refuted by the rig — chunk counts go 1, 2, 3 and the per-day counts are exactly
    /// 2000/50000/500000 on all 15 runs — and it was never as improbable as it looked, because the pair
    /// is only ever read when the test FAILS, which selects for differences already near zero.
    /// Raising the volumes cannot rescue it either: at ~0.19 ms per thousand rows it would take millions
    /// of rows per chunk to clear a variance nobody has measured on the platform that actually fails.
    /// What the product owns is that a real duration is measured, recorded in order, and drives the
    /// cadence alert — all three asserted below, deterministically. What TimescaleDB owns is how long
    /// compressing a chunk takes, and this suite is not the place to police it. #2160's 4x-was-not-enough
    /// finding (d1=279ms, d4=217ms) was the same signal being read as a volume problem; 10x did not fix
    /// it and no multiple would have.</para>
    /// </summary>
    [Fact]
    public async Task ScaleTest_EachRunCompressesItsOwnChunk_TelemetryRecordsBothRuns_AndTheAlertFires_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #2136 scale test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        const string Table = "tick2136_scale";

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        /* Throwaway hypertable + compression, policy created PARKED in one transaction (#1888): the
           scheduler is a separate backend and must never see an armed job, or a background run races the
           deterministic run_job calls below and the durations stop being ours. */
        await ExecAsync(connection,
            $"CREATE TABLE collect.{Table} (collection_time timestamp NOT NULL, server_id integer NOT NULL, value bigint)", ct);
        await ExecAsync(connection, TimescaleSupport.CreateHypertableSql($"collect.{Table}", "collection_time"), ct);
        await ExecAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{Table}"), ct);
        await using (var tx = await connection.BeginTransactionAsync(ct))
        {
            await using (var create = new NpgsqlCommand(TimescaleSupport.AddCompressionPolicySql($"collect.{Table}"), connection, tx))
            {
                await create.ExecuteNonQueryAsync(ct);
            }
            await using (var park = new NpgsqlCommand($@"
SELECT alter_job(job_id, scheduled => false)
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{Table}'
AND   (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection, tx))
            {
                await park.ExecuteNonQueryAsync(ct);
            }
            await tx.CommitAsync(ct);
        }

        var jobId = Convert.ToInt64((await new NpgsqlCommand($@"
SELECT job_id
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{Table}'
AND   (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection).ExecuteScalarAsync(ct))!);

        /* Warm-up: the first run of a policy pays one-time costs (worker spin-up, catalog warm-up) that
           would swamp d1. Run once on a token chunk and discard the measurement. Doubles as the canary
           that this scratch database HAS a scheduler: if it never runs, the arm-and-poll below fails with
           its own diagnosis rather than a mystery. It also establishes the compressed-chunk baseline the
           two measured runs are counted against, so a warm-up that silently compressed nothing shows up
           as a wrong count after 1x rather than as a mystery duration. */
        await SeedTickRowsAsync(connection, Table, daysBack: 12, rows: 2_000, ct);
        await RunJobViaSchedulerAsync(connection, jobId, ct);

        /* 1x: one closed chunk, 50k rows. */
        await SeedTickRowsAsync(connection, Table, daysBack: 10, rows: 50_000, ct);
        await RunJobViaSchedulerAsync(connection, jobId, ct);
        long d1 = await ReadJobDurationMsAsync(connection, jobId, ct);
        var work1 = await ReadCompressionWorkAsync(connection, Table, ct);
        /* Branch rather than pass the describe call into Assert.True's message: that argument is a plain
           string, so it is evaluated eagerly and would spend two live catalog queries on every PASSING run
           to build a message nobody reads (review catch). The helper exists to explain a failure, so it
           should only run when there is one. */
        if (d1 <= 0)
        {
            Assert.Fail(
                "a scheduler-driven run left job_stats.last_run_duration unmeasurable — the premise the " +
                "V56 telemetry and the #2141 alert both stand on. (Foreground run_job is already known " +
                "not to update this accounting — CI proved that on this test's first version — which is " +
                "why the runs go through the real scheduler.)" +
                $"\n  what the job did: {await DescribeJobWorkAsync(connection, Table, jobId, ct)}");
        }

        await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, DateTime.UtcNow, null, null, null, ct);

        /* 10x: one closed chunk, 500k rows. */
        await SeedTickRowsAsync(connection, Table, daysBack: 8, rows: 500_000, ct);
        await RunJobViaSchedulerAsync(connection, jobId, ct);
        long d10 = await ReadJobDurationMsAsync(connection, jobId, ct);
        var work10 = await ReadCompressionWorkAsync(connection, Table, ct);
        if (d10 <= 0)
        {
            /* Same eager-evaluation reason as the d1 branch above. */
            Assert.Fail(
                "the 10x run left job_stats.last_run_duration unmeasurable. Asserted separately from d1 " +
                "(#2266): ReadJobDurationMsAsync maps a NULL duration to 0, and the telemetry check below " +
                "compares the series against these same variables, so an unmeasurable 10x run used to " +
                "satisfy 0 == 0 and pass." +
                $"\n  what the job did: {await DescribeJobWorkAsync(connection, Table, jobId, ct)}");
        }

        await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, DateTime.UtcNow.AddSeconds(2), null, null, null, ct);

        /* 1. The escalation is REAL WORK at two different scales — asserted on rows and chunks, which are
           exact, instead of on the two durations, which are a benchmark of somebody else's compression
           engine (see the #2266 block in the summary for the measurements that settle that). Each measured
           run must have compressed the chunk its own seed created, and that chunk must hold exactly the
           seeded row count. Per-day counts double as the "one chunk per seed" check: 1-day chunks make day
           groups and chunks the same thing, so a seed that straddled midnight would show up as an extra
           group rather than as a quietly halved workload.

           This is the assertion the durations were standing in for, and it is strictly stronger: the
           hypothesis the intermittent failures raised — that both runs compressed nothing and the whole
           cost was fixed overhead — is a hard failure here, at the step where it happens, instead of
           being invisible behind a timing comparison that fails for two unrelated reasons. */
        Assert.Equal(new long[] { 2_000, 50_000 }, work1.RowsPerDay);
        Assert.Equal(2, work1.ChunksTotal);
        Assert.True(work1.ChunksCompressed == 2,
            $"the 1x run did not leave both chunks compressed ({work1}) — the 50k seed did not become " +
            "compressible work, so this test would be measuring fixed overhead twice rather than the " +
            $"#2136 capacity model (#2266). d1={d1}ms.");

        Assert.Equal(new long[] { 2_000, 50_000, 500_000 }, work10.RowsPerDay);
        Assert.Equal(3, work10.ChunksTotal);
        Assert.True(work10.ChunksCompressed == 3,
            $"the 10x run did not leave all three chunks compressed ({work10}) — the 500k seed did not " +
            $"become compressible work (#2266). d1={d1}ms, d10={d10}ms.");

        /* 2. The telemetry recorded both runs: two series points for this job, in order, carrying the
           durations the job actually reported. This is the product's half of #2136 — whatever duration
           TimescaleDB took, the V56 series has it, in order, ready for the cadence comparison in step 3. */
        await using (var series = new NpgsqlCommand(@"
SELECT last_run_duration_ms
FROM collect.store_metrics
WHERE object_kind = 'background_job' AND object_name LIKE '%' || $1 || '%'
ORDER BY metric_time", connection))
        {
            series.Parameters.AddWithValue(Table);
            var points = new List<long>();
            await using var reader = await series.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                points.Add(reader.GetInt64(0));
            }

            Assert.Equal(2, points.Count);
            Assert.Equal(d1, points[0]);
            Assert.Equal(d10, points[1]);
        }

        /* 3. The alert fires from REAL readings: shrink the schedule interval to half the measured 10x
           duration (percent ≈ 200), then run the real reader into the real evaluator. */
        await ExecAsync(connection, $@"
SELECT alter_job({jobId}::integer, schedule_interval => (
    SELECT last_run_duration / 2 FROM timescaledb_information.job_stats WHERE job_id = {jobId}))", ct);

        var readings = await TimescaleSupport.ReadJobCadenceReadingsAsync(connection, null, ct);
        var tickReading = Assert.Single(readings, r => r.JobId == jobId);
        Assert.True(tickReading.LastRunDurationMs is > 0 && tickReading.ScheduleIntervalMs > 0,
            "the cadence reader dropped the duration or interval for the tick job");

        var deliverer = new CadenceRecordingDeliverer();
        var evaluator = new DarlingSelfAlertEvaluator(
            new CadenceFakeSettings(), deliverer, new CadenceFakeHistoryStore(), _ => false);
        await evaluator.EvaluateStoreJobCadenceAsync(new[] { tickReading }, ct);

        var fired = Assert.Single(deliverer.Outcomes);
        Assert.Equal(DarlingSelfAlertEvaluator.JobCadenceMetric, fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal($"storejob:{jobId}", fired.ServerKey);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Seeds one closed, compression-eligible chunk: midday-anchored (#1972) N days back,
    /// spreading rows across seconds inside the day so they stay in ONE chunk.</summary>
    private static Task SeedTickRowsAsync(
        NpgsqlConnection connection, string table, int daysBack, int rows, CancellationToken ct) =>
        ExecAsync(connection, $@"
INSERT INTO collect.{table}
SELECT date_trunc('day', now()::timestamp) - INTERVAL '{daysBack} days' + INTERVAL '12 hours'
       + ((g % 40000) || ' milliseconds')::interval,
       {8850},
       g
FROM generate_series(1, {rows}) AS g", ct);

    /// <summary>
    /// Runs the job through the REAL scheduler — arm with <c>next_start => now()</c>, poll
    /// <c>total_runs</c> until it increments, park again. Foreground <c>run_job</c> deliberately NOT
    /// used: CI proved it does not update <c>job_stats.last_run_duration</c> (that accounting lives in
    /// the scheduler path), and the scheduler path is the one production's telemetry actually reads —
    /// so this is both the working mechanism and the honest one. Parking between measurements keeps
    /// each run's chunks OURS (the #1888 concern, inverted: armed on purpose, once, per measurement;
    /// the next background tick is an hour out, far beyond the test's lifetime).
    /// </summary>
    private static async Task RunJobViaSchedulerAsync(NpgsqlConnection connection, long jobId, CancellationToken ct)
    {
        /* Poll on last_successful_finish, NOT total_runs: total_runs increments when a run STARTS, and
           job_stats reports last_run_duration as NULL while the run is in flight — CI proved it, by
           catching the larger run mid-flight and reading 0ms (the 1x run had merely finished inside one
           poll tick). last_successful_finish only advances at COMPLETION, so a read after it moves is
           a read of a finished run's accounting. */
        var before = await ReadLastSuccessfulFinishAsync(connection, jobId, ct);
        await ExecAsync(connection, $"SELECT alter_job({jobId}::integer, scheduled => true, next_start => now())", ct);

        var deadline = DateTime.UtcNow.AddSeconds(90);
        while (await ReadLastSuccessfulFinishAsync(connection, jobId, ct) <= before)
        {
            Assert.True(DateTime.UtcNow < deadline,
                $"the scheduler did not COMPLETE a run of job {jobId} within 90s of next_start => now() — " +
                "either this scratch database has no scheduler, the cluster is out of background workers " +
                "(see CiClusterWorkerSizingTests for the sizing this suite depends on), or the run failed " +
                "(last_successful_finish never advances for a failed run — check job_stats.last_run_status)");
            await Task.Delay(500, ct);
        }

        await ExecAsync(connection, $"SELECT alter_job({jobId}::integer, scheduled => false)", ct);
    }

    /// <summary>
    /// What the compression job measurably ACHIEVED, as exact counts the scale test asserts on (#2266) —
    /// as opposed to <see cref="DescribeJobWorkAsync"/>, which is a best-effort string for explaining a
    /// failure and deliberately swallows its own faults. This one THROWS, because a Timescale view that
    /// stopped answering is a real failure of the thing being asserted rather than a cosmetic gap in a
    /// message.
    ///
    /// <para><c>RowsPerDay</c> is ordered by day ascending, which — with the 1-day chunk interval this
    /// hypertable is created at — makes it both the per-chunk row census and the "each seed produced
    /// exactly one chunk" check. Counting rows through the hypertable rather than reading a compression
    /// stats view is deliberate: compressed chunks stay transparently queryable, so a plain
    /// <c>count(*)</c> is exact and needs none of the pre/post-2.18 columnstore-vs-compression view
    /// vocabulary the rest of this file has to hedge on.</para>
    /// </summary>
    private sealed record CompressionWork(long ChunksTotal, long ChunksCompressed, long[] RowsPerDay)
    {
        public override string ToString() =>
            $"chunks={ChunksTotal} compressed={ChunksCompressed} rowsPerDay=[{string.Join(", ", RowsPerDay)}]";
    }

    private static async Task<CompressionWork> ReadCompressionWorkAsync(
        NpgsqlConnection connection, string table, CancellationToken ct)
    {
        long total;
        long compressed;
        await using (var chunks = new NpgsqlCommand(@"
SELECT
    count(*) AS chunks_total,
    count(*) FILTER (WHERE is_compressed) AS chunks_compressed
FROM timescaledb_information.chunks
WHERE hypertable_schema = 'collect' AND hypertable_name = $1", connection))
        {
            chunks.Parameters.AddWithValue(table);
            await using var reader = await chunks.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), "timescaledb_information.chunks returned no row");
            total = reader.GetInt64(0);
            compressed = reader.GetInt64(1);
        }

        var rowsPerDay = new List<long>();
        await using (var perDay = new NpgsqlCommand($@"
SELECT count(*) AS row_count
FROM collect.{table}
GROUP BY date_trunc('day', collection_time)
ORDER BY date_trunc('day', collection_time)", connection))
        {
            await using var reader = await perDay.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rowsPerDay.Add(reader.GetInt64(0));
            }
        }

        return new CompressionWork(total, compressed, rowsPerDay.ToArray());
    }

    private static async Task<DateTime> ReadLastSuccessfulFinishAsync(NpgsqlConnection connection, long jobId, CancellationToken ct)
    {
        /* -infinity (never finished) maps to DateTime.MinValue via Npgsql, which orders below every real
           finish — exactly the "before" baseline a first run needs. */
        await using var command = new NpgsqlCommand(
            "SELECT coalesce(last_successful_finish, '-infinity'::timestamptz) FROM timescaledb_information.job_stats WHERE job_id = $1",
            connection);
        command.Parameters.AddWithValue(jobId);
        var value = await command.ExecuteScalarAsync(ct);
        return value is DateTime finish ? finish : DateTime.MinValue;
    }

    /// <summary>
    /// What the compression job actually DID, as one line for a failure message (#2266) — the job-side
    /// context (<c>total_runs</c>, <c>last_run_status</c>, <c>last_successful_finish</c>) that says whether a
    /// run happened at all and whether it succeeded. Attached to the two duration-measurability assertions,
    /// which are the ones where "did the run even complete" is the question a reader has next.
    ///
    /// <para>Distinct from <see cref="ReadCompressionWorkAsync"/>, which returns exact counts the test
    /// ASSERTS on. The split is the point: this one is prose for a human reading a failure, so it must never
    /// throw, and that same property makes it unfit to assert against.</para>
    ///
    /// <para>Deliberately best-effort and never throwing: it exists to explain a failure, so a fault here must
    /// not replace the assertion's own message with its own — that is the #1902 mistake in miniature. A missing
    /// Timescale view or a renamed column degrades to a note saying so.</para>
    /// </summary>
    private static async Task<string> DescribeJobWorkAsync(
        NpgsqlConnection connection, string table, long jobId, CancellationToken ct)
    {
        try
        {
            await using var command = new NpgsqlCommand(@"
SELECT
    (SELECT count(*) FROM timescaledb_information.chunks
     WHERE hypertable_schema = 'collect' AND hypertable_name = $1) AS chunks_total,
    (SELECT count(*) FROM timescaledb_information.chunks
     WHERE hypertable_schema = 'collect' AND hypertable_name = $1 AND is_compressed) AS chunks_compressed,
    (SELECT total_runs::bigint FROM timescaledb_information.job_stats WHERE job_id = $2) AS total_runs,
    (SELECT last_run_status::text FROM timescaledb_information.job_stats WHERE job_id = $2) AS last_run_status,
    (SELECT last_successful_finish::text FROM timescaledb_information.job_stats
     WHERE job_id = $2) AS last_successful_finish",
                connection);
            command.Parameters.AddWithValue(table);
            command.Parameters.AddWithValue(jobId);

            await using var reader = await command.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                return "(job_stats returned no row)";
            }

            return $"chunks={reader.GetInt64(0)} compressed={reader.GetInt64(1)} " +
                   $"total_runs={(reader.IsDBNull(2) ? "?" : reader.GetInt64(2).ToString(CultureInfo.InvariantCulture))} " +
                   $"last_run_status={(reader.IsDBNull(3) ? "?" : reader.GetString(3))} " +
                   $"last_successful_finish={(reader.IsDBNull(4) ? "?" : reader.GetString(4))}";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Broad on purpose: see the summary. An explanation that throws is worse than no explanation,
               because it replaces the failure being explained. */
            return $"(could not describe the job's work: {ex.GetType().Name}: {ex.Message})";
        }
    }

    private static async Task<long> ReadJobDurationMsAsync(NpgsqlConnection connection, long jobId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT (EXTRACT(EPOCH FROM last_run_duration) * 1000)::bigint FROM timescaledb_information.job_stats WHERE job_id = $1",
            connection);
        command.Parameters.AddWithValue(jobId);
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? 0L : Convert.ToInt64(value);
    }

    /* Minimal local fakes: only AlertsEnabled + CooldownMinutes matter to the cadence path; the rest
       satisfy the interface at inert defaults. Local copies rather than sharing DarlingSelfAlertTests'
       private harness — the coupling worth having is the READING record, not the test scaffolding. */

    private sealed class CadenceRecordingDeliverer : IAlertDeliverer
    {
        public List<AlertOutcome> Outcomes { get; } = new();

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Outcomes.Add(outcome);
            return Task.CompletedTask;
        }

        /* #3580: DeliverAndReportAsync is REQUIRED on the seam rather than defaulted (CONTRIBUTING, Two-Store
           Parity), so every fake answers it by hand. This one reports nothing: null is "unreported", which the
           two daily documents treat as delivered, exactly as every fire before #3580 was. */
        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return null;
        }
    }

    private sealed class CadenceFakeHistoryStore : IAlertHistoryStore
    {
        public Task RecordAlertAsync(AlertHistoryRecord record) => Task.CompletedTask;
        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);
    }

    private sealed class CadenceFakeSettings : IAlertEngineSettings
    {
        public bool AlertsEnabled { get; set; } = true;
        public bool CpuEnabled { get; set; }
        public bool BlockingEnabled { get; set; }
        public bool DeadlockEnabled { get; set; }
        public bool PoisonWaitEnabled { get; set; }
        public bool RunnableQueueEnabled { get; set; }
        public int RunnableQueueWarningPerScheduler { get; set; } = 8;
        public int RunnableQueueCriticalPerScheduler { get; set; } = 16;
        /* #10153: off, the shipped default; bars and window at their shipped defaults. */
        public bool WaitPileupEnabled { get; set; }
        public int WaitPileupWarningRequests { get; set; } = WaitPileupEvaluator.DefaultWarningRequests;
        public int WaitPileupCriticalRequests { get; set; } = WaitPileupEvaluator.DefaultCriticalRequests;
        public int WaitPileupWindowMinutes { get; set; } = WaitPileupEvaluator.DefaultWindowMinutes;
        public bool ClientTimeoutsEnabled { get; set; }
        public int ClientTimeoutsWarningPerMinute { get; set; } = 10;
        public int ClientTimeoutsCriticalPerMinute { get; set; } = 60;
        public int ClientTimeoutsWarningMultiple { get; set; } = 3;
        public int ClientTimeoutsCriticalMultiple { get; set; } = 10;
        public bool LongRunningQueryEnabled { get; set; }
        public bool TempDbSpaceEnabled { get; set; }
        public bool TempDbGrowthFitEnabled { get; set; } = true;
        public bool LowDiskEnabled { get; set; }
        public bool LongRunningJobEnabled { get; set; }
        public bool FailedJobEnabled { get; set; }
        public bool PvsEnabled { get; set; }
        public bool DatabaseStateEnabled { get; set; }
        public bool ForcePlanFailureEnabled { get; set; } = true;
        public int CpuThresholdPercent { get; set; } = 80;
        public int BlockingCountThreshold { get; set; } = 1;
        public int BlockingWaitSecondsThreshold { get; set; }
        public int DeadlockCountThreshold { get; set; } = 1;
        public DeadlockRateThresholds DeadlockRateThresholds => DeadlockRateThresholds.Default;
        public int PoisonWaitThresholdMs { get; set; } = 500;
        public int LongRunningQueryThresholdMinutes { get; set; } = 30;
        public int LongRunningQueryMaxResults { get; set; } = 5;
        public bool LongRunningQueryExcludeSpServerDiagnostics { get; set; } = true;
        public bool LongRunningQueryExcludeWaitFor { get; set; } = true;
        public bool LongRunningQueryExcludeBackups { get; set; } = true;
        public bool LongRunningQueryExcludeMiscWaits { get; set; } = true;
        public bool LongRunningQueryExcludeCdc { get; set; } = true;
        /* #3653 (A5, Q5): the opt-out knob, empty in the fakes — every session evaluated; the hosts seed it, the engine does not. */
        public IReadOnlyList<string> LongRunningQueryExcludedProgramNamePrefixes { get; set; } = Array.Empty<string>();
        public IReadOnlyList<string> LongRunningQueryExcludedLogins { get; set; } = Array.Empty<string>();
        public int TempDbSpaceThresholdPercent { get; set; } = 80;
        public int LowDiskThresholdPercent { get; set; } = 10;
        public int LowDiskThresholdGb { get; set; } = 5;
        public int DiskCriticalFreePercent { get; set; } = 3;
        public int DiskCriticalFreeGb { get; set; } = 2;
        public int SelfDiskFreeWarnPercent { get; set; } = 10;
        public int SelfDiskFreeWarnGb { get; set; } = 50;
        public int CollectionStaleMinutes { get; set; } = 30;
        public int CollectionFailureThreshold { get; set; } = 10;
        public int PvsThresholdPercent { get; set; } = 40;
        public int PvsFloorGb { get; set; } = 1;

        /* #2349: OFF in the fakes so existing expectations are untouched. */
        public bool FileGrowthEnabled { get; set; }
        public int FileGrowthRiseMb { get; set; } = 10240;
        public int FileGrowthVolumePercent { get; set; } = 60;
        public int FileGrowthLookbackMinutes { get; set; } = 60;
        public int LongRunningJobMultiplier { get; set; } = 3;
        public int LongRunningJobMaxMinutes { get; set; }
        public int FailedJobLookbackMinutes { get; set; } = 60;
        public int CooldownMinutes { get; set; } = 5;
        public IReadOnlyList<string> ExcludedDatabases { get; } = new List<string>();
        public IReadOnlyList<string> ExcludedVolumes { get; } = new List<string>();
        public CpuAlertMode CpuAlertMode { get; set; } = CpuAlertMode.TotalServer;
    }
}
