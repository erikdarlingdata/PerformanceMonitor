/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// Live checks of the migrated store's catalog that used to read the migration source text (#12489 split that file):
/// the plain <c>collect.*</c> table census (#4609) and the <c>collection_log</c> indexes.
/// </summary>
public sealed class StoreMetricsPlainTableCensusLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// The census (#4609): every plain (non-hypertable) <c>collect.*</c> table the migrations create is
    /// either one of <see cref="StoreSelfMetrics.NamedRelationPredicateSql"/>'s named tables or listed here
    /// with a one-line reason it deliberately stays in <see cref="StoreSelfMetrics.OtherObjectKind"/>. RED
    /// on the code before #4609 named only three: it would have found the four per-interval tables missing
    /// from both lists and failed.
    /// </summary>
    [Fact]
    public async Task PlainCollectTableCensus_EveryTableIsNamedOrDeliberatelyInOther_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #4609 census (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        /* The tables a migrated store holds, read from its catalog: a plain table (relkind r) in the collect schema that is
           not a partition. A hypertable is a plain table here too and drops out below with the collector catalog's targets. */
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var plainTables = new List<string>();
        await using (var command = new NpgsqlCommand(
            "SELECT 'collect.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            + "WHERE n.nspname = 'collect' AND c.relkind IN ('r', 'p') AND NOT c.relispartition ORDER BY 1", connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                plainTables.Add(reader.GetString(0));
            }
        }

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
    /// The indexes <c>CollectorLastRunSql</c> orders by (the Viewer's collector last-run read) exist on a migrated store: the
    /// time index and the watermark index on <c>collect.collection_log</c>. This replaces a check that read the migration
    /// source text for their DDL.
    /// </summary>
    [Fact]
    public async Task CollectionLog_HasTheTimeAndWatermarkIndexes_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run this live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var indexes = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var command = new NpgsqlCommand(
            "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'collection_log' AND schemaname IN ('collect', 'public')", connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                indexes[reader.GetString(0)] = reader.GetString(1);
            }
        }

        Assert.Contains("(server_id, collection_time)", indexes["idx_collection_log_time"], StringComparison.Ordinal);
        Assert.Contains("(server_id, collector_name, collection_time DESC)", indexes["idx_collection_log_watermark"], StringComparison.Ordinal);
    }
}
