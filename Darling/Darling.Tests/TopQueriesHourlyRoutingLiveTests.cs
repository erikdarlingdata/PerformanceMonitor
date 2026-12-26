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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4231 stage 3a live pins: <c>DarlingDataReader.GetTopQueriesByCpuRoutedAsync</c> actually routes to the
/// hourly rollup once raw's floor ages past the window, THROUGH the product's own routed read (never by
/// running the rollup SQL directly — the standing rule, #4382/#4341-family). Raw and hourly must agree on
/// the (database_name, query_hash) totals for the same window, once rolled up.
///
/// <para><b>#1776 own-store</b> — mints a scratch database (it materializes a continuous aggregate the
/// shared fixture must never inherit), so it is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class TopQueriesHourlyRoutingLiveTests
{
    private const int ServerId = -943821;
    private const string ServerName = "a4231-3a-topn-hourly-routing";
    private const string Db = "TopNHourlyDb";

    /// <summary>Fixed anchor, never wall-clock relative (per the family's DailyStitchLiveTests precedent):
    /// a Monday, three whole days before "now" for this test's purposes — the window ages past raw's floor
    /// once we delete raw's rows for it, which is what actually drives the router, not calendar time.</summary>
    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>#4966: <c>effective_start</c> prints in UTC with the trailing Z on every path, a floor read off the
    /// store included. The floors these tests plant are naive store instants, so the text expected names the same
    /// instant as UTC (written out here, not through the product's formatter).</summary>
    private static string UtcText(DateTime naive) => DateTime.SpecifyKind(naive, DateTimeKind.Utc).ToString("o");

    [Fact]
    public async Task GetTopQueriesByCpuRoutedAsync_RoutesToHourlyOnceRawIsPurged_AndTotalsAgree()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4231 stage-3a routing test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #4231 stage-3a routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var bodySucceeded = false;
        try
        {
            /* ── seed (a): the clean population — three query_hash groups, two "hosts" per group's raw rows
               (host_object_name varies) so the raw-vs-hourly rollup collapse is exercised, and every row has a
               real (nonzero) sample_interval_seconds. ── */
            await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600);
            await PlantAsync(connection, ct, WindowStart.AddHours(1).AddMinutes(20), "0xTOPQ1", "usp_HostB", 300_000L, 250_000L, 6L, 3600);
            await PlantAsync(connection, ct, WindowStart.AddHours(2), "0xTOPQ2", "usp_HostA", 200_000L, 180_000L, 5L, 3600);
            await PlantAsync(connection, ct, WindowStart.AddHours(3), "0xTOPQ3", "usp_HostB", 50_000L, 40_000L, 2L, 3600);

            /* ── seed (b'): #4394's own case — a planted zero-interval row with a nonzero delta, for a
               group that ALSO has ordinary, nonzero-interval rows (0xTOPQ1, already seeded above). The
               collector doesn't write this shape (a zero interval comes with zero deltas — see #2235
               CollectorDeltaCalculator), but planting it is what makes the filter observable: before #4394,
               TopQueriesSql summed this row's delta_worker_time into raw's total for 0xTOPQ1, while the
               hourly successor's CREATE already excludes it via IntervalHonestSourceFilter — the two tiers
               ranked the same window differently. #4394 adds the same filter to raw's read, so raw and
               hourly now agree on 0xTOPQ1's total. RED on dev: raw's 0xTOPQ1 total exceeds hourly's by
               exactly this row's 700,000 CPU-us / 1 execution. ── */
            await PlantAsync(connection, ct, WindowStart.AddHours(1).AddMinutes(40), "0xTOPQ1", "usp_HostA", 700_000L, 650_000L, 1L, 0);

            /* ── seed (b): one raw row for a query_hash that appears ONLY as a zero-interval first-collection
               row. The hourly successor's CREATE bakes in IntervalHonestSourceFilter
               (sample_interval_seconds IS DISTINCT FROM 0), and #4394 now excludes it from raw's read too, so
               a hash whose ONLY rows are zero-interval is absent from BOTH tiers. ── */
            await PlantAsync(connection, ct, WindowStart.AddHours(4), "0xZEROINTERVAL", "usp_HostA", 900_000L, 900_000L, 1L, 0);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* ── call 1: raw still covers the window (nothing purged yet) — must report tier_used = raw. ── */
            var rawResult = await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
                dataSource, ServerId, WindowStart, windowEnd, top: 10, databaseName: null, cancellationToken: ct);
            Assert.Equal(RetentionTier.Raw, rawResult.Tier);

            var rawTotalsByKey = RollUpByHash(rawResult.Rows);
            Assert.True(rawTotalsByKey.ContainsKey("0xTOPQ1"), "seed (a) group 1 must be present in the raw read");
            /* #4394: 0xZEROINTERVAL's only row is zero-interval, so raw's own read now excludes it too —
               the fix, not a regression; see the finding assertion below for the equivalent hourly check. */
            Assert.False(rawTotalsByKey.ContainsKey("0xZEROINTERVAL"),
                "a hash whose only rows are zero-interval is excluded from raw's own read by #4394's fix");

            /* Refresh the hourly successor over the window BEFORE deleting raw — the product's own
               backfill/refresh path, not a hand-built rollup row. */
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, windowEnd.AddHours(1), ct);

            /* ── RED-on-dev checkpoint: before raw is purged, the routed call at dev's pre-fix shape would
               have gone raw-only regardless of age (no router existed) — this call proves nothing about dev,
               it establishes the successor now HOLDS the window's data before we take raw away. ── */
            var floors = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            Assert.Equal(WindowStart.AddHours(1), floors.FloorOf(TimescaleSupport.QueryStatsIntervalHourlyView));

            /* ── move raw's floor past the window: delete W's raw rows, as retention would. ── */
            await using (var purge = new NpgsqlCommand(
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", connection))
            {
                purge.Parameters.AddWithValue(ServerId);
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(windowEnd);
                await purge.ExecuteNonQueryAsync(ct);
            }

            /* ── call 2: raw no longer covers the window — must route to hourly. A FRESH data source, not
               the one call 1 used: #4231 3a finding — ComposeStoreAvailability caches coverage per
               NpgsqlDataSource instance for ReprobeInterval (5 minutes), unconditionally, including the null
               hourly floor call 1's probe measured before RefreshAsync ran above. Reusing dataSource here
               replays that stale null floor and the router's ReachesFurtherBack fallback lands back on Raw —
               not a router bug, a cache-freshness gap in the composer that a real 5-minute-old probe would
               also hit on a production store the instant a backfill finishes. See PR body Deviations. ── */
            await using var hourlyDataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var hourlyResult = await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
                hourlyDataSource, ServerId, WindowStart, windowEnd, top: 10, databaseName: null, cancellationToken: ct);
            Assert.Equal(RetentionTier.Hourly, hourlyResult.Tier);
            Assert.NotEmpty(hourlyResult.Rows);

            var hourlyTotalsByKey = RollUpByHash(hourlyResult.Rows);

            /* ── the equality assertion, over the (database_name, query_hash) totals for the population BOTH
               tiers can answer — seed (a)'s three groups, now INCLUDING 0xTOPQ1 which also carries seed (b')'s
               zero-interval row (#4394's pin): before the fix raw's 0xTOPQ1 total exceeded hourly's by
               that row's 700,000 CPU-us / 1 execution; after the fix both tiers exclude it and agree. ── */
            foreach (var hash in new[] { "0xTOPQ1", "0xTOPQ2", "0xTOPQ3" })
            {
                Assert.True(rawTotalsByKey.TryGetValue(hash, out var rawTotal), $"{hash} missing from raw's totals");
                Assert.True(hourlyTotalsByKey.TryGetValue(hash, out var hourlyTotal), $"{hash} missing from the hourly-routed totals");
                Assert.Equal(rawTotal.CpuUs, hourlyTotal.CpuUs);
                Assert.Equal(rawTotal.Executions, hourlyTotal.Executions);
            }

            /* ── 0xZEROINTERVAL's only row is zero-interval, so #4394 excludes it from BOTH tiers — it is
               absent from the hourly rollup exactly as it was before this fix (that half was never broken),
               and now also absent from raw's own read (checked above), which is this fix. ── */
            Assert.False(hourlyTotalsByKey.ContainsKey("0xZEROINTERVAL"),
                "the zero-interval seed row is excluded from the hourly rollup by IntervalHonestSourceFilter");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }

    /// <summary>With <c>min_dop</c> or <c>group_by=host_object</c> on a window the age alone would send to the rollup, the read stays on raw and reports the window floor raw actually holds; the filter is never dropped.</summary>
    [Fact]
    public async Task GetTopQueriesByCpu_AgedWindow_WithMinDopOrRollUp_ReadsRaw_AndDisclosesTheFloor()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4231 stage-3a routing test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #4231 stage-3a routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var bodySucceeded = false;
        try
        {
            await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2);
            await PlantAsync(connection, ct, WindowStart.AddHours(2), "0xTOPQ2", "usp_HostA", 200_000L, 180_000L, 5L, 3600, maxDop: 2);
            var survivor = WindowStart.AddHours(5);
            await PlantAsync(connection, ct, survivor, "0xTOPQ3", "usp_HostA", 300_000L, 250_000L, 7L, 3600, maxDop: 2);

            var hoursBack = (int)Math.Ceiling((windowEnd - WindowStart).TotalHours);
            var asOf = windowEnd.ToString("o");

            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, windowEnd.AddHours(1), ct);
            await using (var purge = new NpgsqlCommand(
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", connection))
            {
                purge.Parameters.AddWithValue(ServerId);
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(WindowStart.AddHours(3));
                await purge.ExecuteNonQueryAsync(ct);
            }

            /* A fresh data source: coverage is cached per data source, so it must be read after the refresh. */
            await using var hourlyDataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            foreach (var call in new Func<Task<string>>[]
            {
                () => DarlingMcpDataTools.GetTopQueriesByCpu(hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, min_dop: 2, as_of: asOf),
                () => DarlingMcpDataTools.GetTopQueriesByCpu(hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, group_by: "host_object", as_of: asOf),
            })
            {
                using var doc = System.Text.Json.JsonDocument.Parse(await call());
                var root = doc.RootElement;
                Assert.Equal("raw", root.GetProperty("tier_used").GetString());
                Assert.True(root.GetProperty("window_truncated").GetBoolean());
                Assert.Equal(UtcText(DarlingMcpTestData.TruncateToSeconds(survivor)), root.GetProperty("effective_start").GetString());
                Assert.Contains("stayed on raw", root.GetProperty("precision_note").GetString());
            }

            using (var dopDoc = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, min_dop: 2, as_of: asOf)))
            {
                Assert.NotEqual(System.Text.Json.JsonValueKind.Null, dopDoc.RootElement.GetProperty("filter_applied").ValueKind);
            }

            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_stats", WindowStart.AddHours(-1), windowEnd, ct);
            /* An empty forced-raw page says what part of the window it covered. */
            using var emptyDoc = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, min_dop: 5, as_of: asOf));
            Assert.Contains("still holds (from", emptyDoc.RootElement.GetProperty("message").GetString() ?? emptyDoc.RootElement.ToString());

            /* #4966: the miss message names the floor in the text effective_start prints beside it (UTC, with the Z). */
            var missStart = emptyDoc.RootElement.GetProperty("hints").GetProperty("effective_start").GetString()!;
            Assert.EndsWith("Z", missStart, StringComparison.Ordinal);
            Assert.Contains("still holds (from " + missStart + ";", emptyDoc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.True(emptyDoc.RootElement.ToString().Contains("window_truncated", StringComparison.Ordinal));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }


    /// <summary>On the hourly tier the columns the rollup does not carry are JSON null (not 0, false or empty), <c>sql_handle</c> is returned, and a hash whose raw text is gone has a null <c>query_text</c> with a <c>text_note</c>.</summary>
    [Fact]
    public async Task HourlyRouted_MissingColumnsAreNull_AndSqlHandleIsCarried()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4231 stage-3a routing test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #4231 stage-3a routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var bodySucceeded = false;
        try
        {
            await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2);
            var hoursBack = (int)Math.Ceiling((windowEnd - WindowStart).TotalHours);
            var asOf = windowEnd.ToString("o");

            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, windowEnd.AddHours(1), ct);
            await using (var purge = new NpgsqlCommand(
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", connection))
            {
                purge.Parameters.AddWithValue(ServerId);
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(windowEnd);
                await purge.ExecuteNonQueryAsync(ct);
            }

            await using var hourlyDataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var doc = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.Equal("hourly", doc.RootElement.GetProperty("tier_used").GetString());
            var row = doc.RootElement.GetProperty("queries")[0];
            foreach (var column in new[]
            {
                "total_logical_reads", "total_logical_writes", "total_physical_reads", "total_rows", "total_spills", "avg_reads",
                "min_dop", "max_dop", "is_parallel", "query_plan_hash", "plan_handle", "min_cpu_ms", "max_cpu_ms",
                "min_elapsed_ms", "max_elapsed_ms", "distinct_texts", "query_text",
            })
            {
                Assert.Equal(System.Text.Json.JsonValueKind.Null, row.GetProperty(column).ValueKind);
            }

            Assert.Equal("0xTOPQ1", row.GetProperty("sql_handle").GetString());

            /* detail=full on the rollup: no detail field exists there, and the note says so. */
            using var fullDoc = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, as_of: asOf, detail: "full"));
            Assert.Equal("hourly", fullDoc.RootElement.GetProperty("tier_used").GetString());
            Assert.Contains("detail=full was asked", fullDoc.RootElement.GetProperty("precision_note").GetString()!, StringComparison.Ordinal);
            Assert.False(fullDoc.RootElement.GetProperty("queries")[0].TryGetProperty("max_grant_kb", out _));
            Assert.DoesNotContain("detail=full was asked", doc.RootElement.GetProperty("precision_note").GetString()!, StringComparison.Ordinal);
            Assert.Equal(System.Text.Json.JsonValueKind.String, row.GetProperty("text_note").ValueKind);
            Assert.Contains("may be a WAITFOR shell", row.GetProperty("text_note").GetString(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }


    /// <summary>Coverage on the hourly tier is checked per server: a server whose first bucket is later than the window start reports <c>window_truncated</c> with the first bucket as <c>effective_start</c>; a server covering the window does not.</summary>
    [Fact]
    public async Task HourlyRouted_YoungServer_ReportsWindowTruncated()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4231 stage-3a routing test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #4231 stage-3a routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var bodySucceeded = false;
        try
        {
            const int youngServerId = ServerId + 1;
            await DarlingMcpTestData.RegisterServerAsync(connection, youngServerId, ServerName + "-young", ct);
            await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2);
            await PlantAsync(connection, ct, WindowStart.AddHours(10), "0xTOPQ2", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2, serverId: youngServerId, serverName: ServerName + "-young");
            var hoursBack = (int)Math.Ceiling((windowEnd - WindowStart).TotalHours);
            var asOf = windowEnd.ToString("o");

            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, windowEnd.AddHours(1), ct);
            await using (var purge = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2", connection))
            {
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(windowEnd);
                await purge.ExecuteNonQueryAsync(ct);
            }

            await using var hourlyDataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var young = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName + "-young", hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.Equal("hourly", young.RootElement.GetProperty("tier_used").GetString());
            Assert.True(young.RootElement.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(UtcText(WindowStart.AddHours(10)), young.RootElement.GetProperty("effective_start").GetString());
            Assert.Contains("hourly rollup", young.RootElement.GetProperty("truncation_note").GetString());

            using var covered = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.False(covered.RootElement.GetProperty("window_truncated").GetBoolean());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }


    [Fact]
    public async Task HourlyRouted_StitchedWindow_CoverageProbeSplitsAtTheFloor()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4231 stage-3a routing test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #4231 stage-3a routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var bodySucceeded = false;
        try
        {
            /* A stitched window: the legacy hourly holds the whole window, the successor only from +8h. Server A
               has a legacy bucket at +1h AND a successor-era bucket at +10h, so its first bucket (the least of the
               two probe halves) is the legacy one. Server B has rows only in the successor's era (+12h), so
               its first bucket is the successor half's. */
            const int successorOnlyServerId = ServerId + 1;
            await DarlingMcpTestData.RegisterServerAsync(connection, successorOnlyServerId, ServerName + "-successor", ct);
            await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2);
            await PlantAsync(connection, ct, WindowStart.AddHours(10), "0xTOPQ2", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2);
            await PlantAsync(connection, ct, WindowStart.AddHours(12), "0xTOPQ3", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2, serverId: successorOnlyServerId, serverName: ServerName + "-successor");
            /* Server D: a zero-interval row at +11h (the legacy rollup buckets it, the successor's filter drops it)
               and an ordinary row at +13h. Its first bucket at or after the stitch floor must come from the
               successor (+13h): a legacy probe without the `< F` bound would answer +11h. */
            const int legacyOnlyServerId = ServerId + 2;
            await DarlingMcpTestData.RegisterServerAsync(connection, legacyOnlyServerId, ServerName + "-legacyonly", ct);
            await PlantAsync(connection, ct, WindowStart.AddHours(11), "0xTOPQ4", "usp_HostA", 500_000L, 400_000L, 10L, 0, maxDop: 2, serverId: legacyOnlyServerId, serverName: ServerName + "-legacyonly");
            await PlantAsync(connection, ct, WindowStart.AddHours(13), "0xTOPQ4", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2, serverId: legacyOnlyServerId, serverName: ServerName + "-legacyonly");
            var hoursBack = (int)Math.Ceiling((windowEnd - WindowStart).TotalHours);
            var asOf = windowEnd.ToString("o");

            await RefreshAsync(connection, TimescaleSupport.QueryStatsHourlyView, WindowStart, windowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart.AddHours(8), windowEnd.AddHours(1), ct);
            await using (var purge = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2", connection))
            {
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(windowEnd);
                await purge.ExecuteNonQueryAsync(ct);
            }

            await using var hourlyDataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rollups = await TimescaleSupport.DetectRollupsAsync(hourlyDataSource, ct);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(hourlyDataSource, rollups, ct);
            Assert.NotNull(coverage.StitchFloor(TimescaleSupport.QueryStatsHourlyView, RollupCoverage.StitchTier.Hourly, WindowStart));

            using var both = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.Equal("hourly", both.RootElement.GetProperty("tier_used").GetString());
            Assert.Equal(UtcText(WindowStart.AddHours(1)), both.RootElement.GetProperty("effective_start").GetString());

            using var successorOnly = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName + "-successor", hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.Equal("hourly", successorOnly.RootElement.GetProperty("tier_used").GetString());
            Assert.Equal(UtcText(WindowStart.AddHours(12)), successorOnly.RootElement.GetProperty("effective_start").GetString());

            using var legacyOnly = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName + "-legacyonly", hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.Equal(UtcText(WindowStart.AddHours(13)), legacyOnly.RootElement.GetProperty("effective_start").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }


    [Fact]
    public async Task HourlyRouted_EndBeyondTheMaterializationCeiling_SaysNothingAfterItWasRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live hourly routing test.");

        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: a scratch database, materializing continuous aggregates. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live hourly routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var hoursBack = (int)Math.Ceiling((windowEnd - WindowStart).TotalHours);
        var asOf = windowEnd.ToString("o");
        var bodySucceeded = false;
        try
        {
            await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 2);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, windowEnd.AddHours(-3), ct);
            await using (var purge = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2", connection))
            {
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(windowEnd);
                await purge.ExecuteNonQueryAsync(ct);
            }
            await using var hourlyDataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var doc = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.Equal("hourly", doc.RootElement.GetProperty("tier_used").GetString());
            var note = doc.RootElement.GetProperty("precision_note").GetString()!;
            /* #4966: the instants the note names are UTC with the Z, as effective_start is. */
            Assert.Contains("the hourly rollup is materialized only to " + PerformanceMonitor.Common.McpHelpers.FormatEffectiveStart(WindowStart.AddHours(2)) + "; nothing after it was read", note, StringComparison.Ordinal);
            Assert.DoesNotContain("included whole", note, StringComparison.Ordinal);
            /* An end cut is not a start cut: the window flag stays about the start. */
            Assert.False(doc.RootElement.GetProperty("window_truncated").GetBoolean());

            /* The cpu attribution reads samples over the served span (first bucket to the ceiling), not the requested
               day: samples sit only inside +1h..+2h, 50% busy on 4 cores = 0.5 * 4 * 3600 s. A sample is placed by the
               instant it was taken, so the span counts the samples after its start up to and including its end: they are
               a minute apart from +1h01 to +2h, as the collector takes them. */
            await using (var props = new NpgsqlCommand(@"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, socket_count, cores_per_socket, is_hadr_enabled, is_clustered)
VALUES ($1,$2,$3,$4,'Enterprise Edition (64-bit)','15.0.4322.2','RTM',3,4,16,65536,2,8,false,false)", connection))
            {
                props.Parameters.AddWithValue(CollectionIdGenerator.Next());
                props.Parameters.AddWithValue(WindowStart.AddHours(2));
                props.Parameters.AddWithValue(ServerId);
                props.Parameters.AddWithValue(ServerName);
                await props.ExecuteNonQueryAsync(ct);
            }

            /* Busy samples OUTSIDE the served span: a read over the requested day would average them in. */
            for (var extra = 0; extra < 7; extra++)
            {
                await using var busy = new NpgsqlCommand(
                    "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) VALUES ($1, $2, $3, $4, $2, 100, 0)", connection);
                busy.Parameters.AddWithValue(CollectionIdGenerator.Next());
                busy.Parameters.AddWithValue(WindowStart.AddHours(8 + extra));
                busy.Parameters.AddWithValue(ServerId);
                busy.Parameters.AddWithValue(ServerName);
                await busy.ExecuteNonQueryAsync(ct);
            }

            for (var minute = 1; minute <= 60; minute++)
            {
                await using var cpu = new NpgsqlCommand(
                    "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) VALUES ($1, $2, $3, $4, $2, 50, 0)", connection);
                cpu.Parameters.AddWithValue(CollectionIdGenerator.Next());
                cpu.Parameters.AddWithValue(WindowStart.AddHours(1).AddMinutes(minute));
                cpu.Parameters.AddWithValue(ServerId);
                cpu.Parameters.AddWithValue(ServerName);
                await cpu.ExecuteNonQueryAsync(ct);
            }

            /* A bucket materializes AFTER the coverage snapshot measured its ceiling (the snapshot is cached): the
               view now holds a bucket at +5h, and neither the ranked read nor the first-bucket probes may see it. */
            await PlantAsync(connection, ct, WindowStart.AddHours(5), "0xTOPQ2", "usp_HostB", 900_000L, 800_000L, 20L, 3600, maxDop: 2);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart.AddHours(5), WindowStart.AddHours(6), ct);
            await using (var purge2 = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2", connection))
            {
                purge2.Parameters.AddWithValue(WindowStart);
                purge2.Parameters.AddWithValue(windowEnd);
                await purge2.ExecuteNonQueryAsync(ct);
            }

            using var ceilingDoc = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, as_of: asOf));
            Assert.True(ceilingDoc.RootElement.TryGetProperty("queries", out _), ceilingDoc.RootElement.ToString());
            var ceilingRows = ceilingDoc.RootElement.GetProperty("queries").EnumerateArray().ToList();
            Assert.Single(ceilingRows);
            Assert.Equal("0xTOPQ1", ceilingRows[0].GetProperty("query_hash").GetString());
            Assert.Contains("nothing after it was read", ceilingDoc.RootElement.GetProperty("precision_note").GetString()!, StringComparison.Ordinal);
            Assert.Equal(7200.0, ceilingDoc.RootElement.GetProperty("cpu_attribution").GetProperty("sql_cpu_seconds_in_window").GetDouble());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }

    [Fact]
    public async Task ForcedRaw_OverAWindowRawNoLongerHolds_SaysNothingWasRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live hourly routing test.");

        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: a scratch database, materializing continuous aggregates. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live hourly routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var hoursBack = (int)Math.Ceiling((windowEnd - WindowStart).TotalHours);
        var asOf = windowEnd.ToString("o");
        var bodySucceeded = false;
        try
        {
            await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600, maxDop: 4);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, windowEnd.AddHours(1), ct);
            await using (var purge = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2", connection))
            {
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(windowEnd);
                await purge.ExecuteNonQueryAsync(ct);
            }
            await using var hourlyDataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var doc = System.Text.Json.JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(
                hourlyDataSource, ServerName, hours_back: hoursBack, top: 10, parallel_only: true, as_of: asOf));
            Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
            Assert.Equal("not_held", doc.RootElement.GetProperty("hints").GetProperty("window_state").GetString());
            Assert.Contains("raw query_stats holds nothing in this window", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.True(doc.RootElement.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.Equal(System.Text.Json.JsonValueKind.Null, doc.RootElement.GetProperty("hints").GetProperty("effective_start").ValueKind);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }

    /// <summary>
    /// #13308: both top reads over windows the hourly rollup serves, whose raw rows are gone. A window with no bucket is quiet only when the collector's
    /// runs stored nothing in it. Rows that are not in the rollup, and hours nobody watched, are not an all-clear.
    /// </summary>
    [Fact]
    public async Task AnEmptyWindowOfTheRollup_SaysWhetherItWasQuiet()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live hourly routing test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live hourly routing test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");

        /* Inside the run history the store keeps, so a range without a run is known to have none. */
        var day = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddDays(-20), DateTimeKind.Unspecified);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, day.AddDays(-30));
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        /* The rollups hold 01:00, 05:00 and 10:00 and are built to 11:00. */
        foreach (var hour in new[] { 1, 5, 10 })
        {
            await PlantAsync(connection, ct, day.AddHours(hour), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                      delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
                  VALUES ($1, $2, $3, $4, $5, 'dbo', 'usp_HostA', '0xA', 500000, 400000, 10, 3600)",
                CollectionIdGenerator.Next(), day.AddHours(hour), ServerId, ServerName, Db);
        }

        await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, day, day.AddHours(11), ct);
        await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, day, day.AddHours(11), ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.procedure_stats WHERE server_id = $1", ServerId);

        /* cpu_utilization runs all day, so the server is never offline. */
        await RunsAsync("cpu_utilization", 0, 24, "SUCCESS", 1);
        foreach (var collector in new[] { "query_stats", "procedure_stats" })
        {
            await RunsAsync(collector, 0, 8, "SUCCESS", 0);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"UPDATE collection_log SET rows_collected = 40 WHERE server_id = $1 AND collector_name = $2
                  AND extract(minute FROM collection_time) > 0 AND extract(hour FROM collection_time) IN (1, 3, 5)", ServerId, collector);
            await RunsAsync(collector, 12, 13, "SUCCESS", 40);
            await RunsAsync(collector, 14, 15, "ERROR", 0);
        }

        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        foreach (var read in new[] { "queries", "procedures" })
        {
            var ranked = await AskAsync(read, 2, 1);
            Assert.True(ranked.TryGetProperty("tier_used", out var tier) && tier.GetString() == "hourly", ranked.ToString());

            await SaysAsync(read, "quiet", 3, 1, "empty", "all_clear");
            await SaysAsync(read, "stopped partway", 9, 3, "empty", "partly_watched");
            await SaysAsync(read, "no run", 10, 1, "unavailable", "not_watched");
            await SaysAsync(read, "failed runs", 15, 1, "unavailable", "every_run_failed");
            await SaysAsync(read, "another database", 2, 1, "empty", "all_clear", database: "OtherDb");
            await SaysAsync(read, "rows the rollup lacks", 4, 1, "unavailable", "not_held");
            await SaysAsync(read, "rows the rollup lacks, tag", 4, 1, "unavailable", "not_held", tag: "untagged");
            await SaysAsync(read, "rows the rollup lacks, tag, stopped partway", 16, 4, "unavailable", "not_held", tag: "untagged");
            await SaysAsync(read, "rows of a partial first hour", 6.5, 1, "unavailable", "not_held", names: day.AddHours(6));
            await SaysAsync(read, "not rolled up yet", 13, 1, "unavailable", "not_held", names: day.AddHours(11));
        }

        async Task RunsAsync(string collector, int fromHour, int toHour, string status, int rows) =>
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
                  SELECT row_number() OVER () + (SELECT COALESCE(MAX(log_id), 0) FROM collection_log), $1, $2, $3, t, 10, $6, NULL, $7
                  FROM generate_series($4::timestamp, $5::timestamp, interval '5 minutes') AS t",
                ServerId, ServerName, collector, day.AddHours(fromHour), day.AddHours(toHour), status, rows);

        async Task<System.Text.Json.JsonElement> AskAsync(string read, double endHour, int hours, string? database = null, string? tag = null)
        {
            var asOf = DateTime.SpecifyKind(day.AddHours(endHour), DateTimeKind.Utc).ToString("o");
            return System.Text.Json.JsonDocument.Parse(read == "queries"
                ? await DarlingMcpDataTools.GetTopQueriesByCpu(source, ServerName, hours, 10, database_name: database, tag: tag, as_of: asOf, cancellationToken: ct)
                : await DarlingMcpDataTools.GetTopProceduresByCpu(source, ServerName, hours, 10, database_name: database, tag: tag, as_of: asOf, cancellationToken: ct)).RootElement;
        }

        async Task SaysAsync(string read, string what, double endHour, int hours, string status, string state, string? database = null, string? tag = null, DateTime? names = null)
        {
            var reply = await AskAsync(read, endHour, hours, database, tag);
            var hints = reply.GetProperty("hints");
            var told = $"{read}, {what}: {reply}";
            Assert.True(reply.GetProperty("status").GetString() == status, told);
            Assert.True(hints.TryGetProperty("window_state", out var said) && said.GetString() == state, told);
            if (names is { } instant)
            {
                /* The web page shows the note for such an answer, so the note carries the reason too. */
                Assert.Contains(instant.ToString("yyyy-MM-dd HH:mm:ss"), hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
                Assert.Contains(instant.ToString("yyyy-MM-dd HH:mm:ss"), reply.GetProperty("message").GetString(), StringComparison.Ordinal);
            }
        }
    }

    /// <summary>
    /// #13305: a quiet hour the hourly rollup serves has no bucket. The Compare notice then says what an empty panel says and claims no outage: the
    /// collector ran through that hour.
    /// </summary>
    [Fact]
    public async Task ComparePage_OverAQuietHourOfTheRollup_SaysWhatAnEmptyPanelSays()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live hourly Compare test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live hourly Compare test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, WindowStart.AddDays(-30));
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        /* Statements ran at 01:00 and 05:00, and the collector ran all day. The rollup holds both hours, and raw is gone. */
        await PlantAsync(connection, ct, WindowStart.AddHours(1), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600);
        await PlantAsync(connection, ct, WindowStart.AddHours(5), "0xTOPQ1", "usp_HostA", 500_000L, 400_000L, 10L, 3600);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowStart.AddDays(1), ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1", ServerId);
        for (var minutes = 0; minutes <= 360; minutes += 5)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
                  VALUES ($1, $2, $3, 'query_stats', $4, 120, 'SUCCESS', NULL, 0, 90, 30)",
                CollectionIdGenerator.Next(), ServerId, ServerName, WindowStart.AddMinutes(minutes));
        }

        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (pages, replies) = await TopReadsCollectorRanEmptyLiveTests.ComparePagesAsync(source, ServerName, [("quiet", "queries", "get_top_queries_by_cpu", WindowStart.AddHours(4))], ct);

        using var reply = System.Text.Json.JsonDocument.Parse(replies["quiet"]);
        Assert.True(reply.RootElement.GetProperty("status").GetString() == "empty", replies["quiet"]);
        Assert.Equal("all_clear", reply.RootElement.GetProperty("hints").GetProperty("window_state").GetString());

        var page = pages.GetProperty("quiet");
        var panel = page.GetProperty("panel").GetString()!;
        Assert.True(page.GetProperty("notice").GetString()!.Contains(panel.TrimEnd('.'), StringComparison.Ordinal), page.ToString());
        Assert.Contains(panel, page.GetProperty("more").GetString(), StringComparison.Ordinal);
        Assert.Empty(page.GetProperty("cells").EnumerateArray());
    }

    private static Dictionary<string, (long CpuUs, long Executions)> RollUpByHash(IEnumerable<DarlingDataReader.TopQueryRow> rows)
    {
        var totals = new Dictionary<string, (long CpuUs, long Executions)>(StringComparer.Ordinal);
        foreach (var row in rows)
        {
            totals.TryGetValue(row.QueryHash, out var running);
            totals[row.QueryHash] = (running.CpuUs + row.TotalCpuUs, running.Executions + row.TotalExecutions);
        }
        return totals;
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string queryHash, string hostObjectName,
        long cpuUs, long elapsedUs, long executions, int intervalSeconds, int maxDop = 0, int serverId = ServerId, string? serverName = null)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     host_object_name, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds,
     min_dop, max_dop)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $13)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(DarlingMcpTestData.TruncateToSeconds(at));
        insert.Parameters.AddWithValue(serverId);
        insert.Parameters.AddWithValue(serverName ?? ServerName);
        insert.Parameters.AddWithValue(Db);
        insert.Parameters.AddWithValue(queryHash);
        insert.Parameters.AddWithValue("0x" + queryHash.TrimStart('0', 'x'));
        insert.Parameters.AddWithValue(hostObjectName);
        insert.Parameters.AddWithValue(cpuUs);
        insert.Parameters.AddWithValue(elapsedUs);
        insert.Parameters.AddWithValue(executions);
        insert.Parameters.AddWithValue(intervalSeconds);
        insert.Parameters.AddWithValue((long)maxDop);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }
}
