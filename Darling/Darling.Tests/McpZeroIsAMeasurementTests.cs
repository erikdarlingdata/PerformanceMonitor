/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #3541 A12 — contract rule 5, "zero is a measurement": a zero the product publishes must have been measured,
/// and an absence must be null / unknown WITH its reason. Six sites published a 0, an <c>empty</c>, or a
/// nominal-window label where nothing had been measured:
///
/// <list type="number">
/// <item>eight of the nine <c>get_health_parser_*</c> tools answered a dead <c>system_health</c> session (or a
/// collector that never ran) with the same <c>empty</c> a healthy quiet hour earns;</item>
/// <item><c>get_query_store_regressions</c> coerced a NULL percent (baseline side 0 → no denominator) to 0,
/// publishing the largest possible I/O regression as "no change";</item>
/// <item>the LAG-differenced duration trends rated the window's first collection 0.0 — a fabricated quiet
/// instant — on both SKUs and on the Query Store rollup route (#3540 A8's "first point of every differenced
/// series");</item>
/// <item><c>get_pg_xmin_horizon</c> divided a holder's wins by its OWN rows, so 2 wins in 2 holder-bearing
/// collections out of 288 captures read as 100% chronic;</item>
/// <item><c>get_pvs_stats</c> published a measured 0 MB and an unmeasured NULL identically (both
/// <c>pct_of_database: null</c>);</item>
/// <item><c>get_table_index_sizes</c> folded a missing 30-day baseline onto the 7-day one (and that onto the
/// oldest, and that onto <c>current</c> → growth 0) and labelled the result with the window asked for.</item>
/// </list>
///
/// <para>This file is the census: the discriminators are witnessed against the defect shapes as literals (a
/// matcher that quietly stopped matching reports a clean bill), the fixed shapes are pinned on BOTH SKUs from
/// source (Lite's assembly is not referenced here, the <see cref="McpPageContractTests"/> arrangement), the
/// SQL consts are pinned for the new columns, and the pure derivations (growth, PVS reasons) are executed.
/// <see cref="McpZeroIsAMeasurementLivePostgresTests"/> runs the tools against live Postgres.</para>
/// </summary>
public sealed class McpZeroIsAMeasurementTests
{
    /* ───────────────────────── 1. the health-parser source witness ───────────────────────── */

    /* ───────────────────────── 2. NULL percents stay NULL ───────────────────────── */

    /* ───────────────────────── 3. differenced trends: the first point is unrated ───────────────────────── */

    /* ───────────────────────── 4. xmin: the window's denominator ───────────────────────── */

    /* ───────────────────────── 5. PVS: a measured zero is a measurement ───────────────────────── */

    [Fact]
    public void ThePvsReason_IsNullOnlyWhenTheShareIsDefined_IncludingADefinedZero()
    {
        Assert.Null(DarlingMcpPvsTools.PctReason(pvsMeasured: true, databaseDataSizeMb: 1280));
        Assert.Contains("unknown, not zero", DarlingMcpPvsTools.PctReason(pvsMeasured: false, databaseDataSizeMb: 1280), StringComparison.Ordinal);
        Assert.Contains("no denominator", DarlingMcpPvsTools.PctReason(pvsMeasured: true, databaseDataSizeMb: null), StringComparison.Ordinal);
        Assert.Contains("no denominator", DarlingMcpPvsTools.PctReason(pvsMeasured: true, databaseDataSizeMb: 0), StringComparison.Ordinal);
    }

    /* ───────────────────────── 6. growth: only over history the store holds ───────────────────────── */

    /// <summary>The derivations, executed: each figure comes from exactly the baseline it names or is null.</summary>
    [Fact]
    public void TheGrowthRow_RefusesEveryFigureItsBaselineCannotSupport()
    {
        var earliest = new DateTime(2026, 3, 1, 3, 0, 0);
        var latest = new DateTime(2026, 3, 4, 3, 0, 0);

        /* Three days of history: no 7-day or 30-day snapshot; the oldest holds the table at 100 MB. */
        var threeDays = new TableSizeGrowthRow(
            "db", "dbo", "Posts", CurrentReservedMb: 160, CurrentUsedMb: 150, TotalRows: 10, IndexCount: 2,
            ReservedMb7dAgo: null, ReservedMb30dAgo: null, ReservedMbOldest: 100,
            Snapshot7dTime: null, Snapshot30dTime: null, EarliestSnapshotTime: earliest, LatestSnapshotTime: latest, DaysOfData: 3);
        Assert.Null(threeDays.Growth7dMb);
        Assert.Null(threeDays.Growth30dMb);
        Assert.Null(threeDays.GrowthPct30d);
        Assert.Equal(60, threeDays.GrowthOverAvailableHistoryMb);
        Assert.Equal(60.0, threeDays.GrowthOverAvailableHistoryPct!.Value, 9);
        Assert.Equal(20.0, threeDays.DailyGrowthRateMb!.Value, 9);
        var note = DarlingMcpObjectStatsTools.GrowthNote(threeDays)!;
        Assert.Contains("no snapshot is 7+ days older than the newest", note, StringComparison.Ordinal);
        Assert.Contains("no snapshot is 30+ days older than the newest", note, StringComparison.Ordinal);

        /* The shipped chain would have said growth_30d = 60 (labelled 30d, measured over 3). Now the 30-day
           figure is null and the 3-day figure carries its own name and span. */

        /* A table created since the earliest snapshot: nothing but growth, and the shipped chain said 0. */
        var newTable = threeDays with { ReservedMbOldest = null };
        Assert.Null(newTable.GrowthOverAvailableHistoryMb);
        Assert.Null(newTable.DailyGrowthRateMb);
        Assert.Contains("not in the earliest snapshot", DarlingMcpObjectStatsTools.GrowthNote(newTable)!, StringComparison.Ordinal);

        /* A single day of snapshots: no span, so no growth is knowable — every figure null. */
        var oneDay = threeDays with { DaysOfData = 0, EarliestSnapshotTime = latest };
        Assert.Null(oneDay.GrowthOverAvailableHistoryMb);
        Assert.Null(oneDay.DailyGrowthRateMb);
        Assert.Contains("no growth is knowable yet", DarlingMcpObjectStatsTools.GrowthNote(oneDay)!, StringComparison.Ordinal);

        /* Full history, every baseline present: every figure defined and NO note. */
        var full = threeDays with
        {
            ReservedMb7dAgo = 140, ReservedMb30dAgo = 80, ReservedMbOldest = 50,
            Snapshot7dTime = latest.AddDays(-7), Snapshot30dTime = latest.AddDays(-30), EarliestSnapshotTime = latest.AddDays(-40), DaysOfData = 40,
        };
        Assert.Equal(20, full.Growth7dMb);
        Assert.Equal(80, full.Growth30dMb);
        Assert.Equal(100.0, full.GrowthPct30d!.Value, 9);
        Assert.Equal(110, full.GrowthOverAvailableHistoryMb);
        Assert.Null(DarlingMcpObjectStatsTools.GrowthNote(full));

        /* A 0 baseline has no ratio — the absolute stands, the percent is null with its reason. */
        var wasEmpty = full with { ReservedMb30dAgo = 0 };
        Assert.Equal(160, wasEmpty.Growth30dMb);
        Assert.Null(wasEmpty.GrowthPct30d);
        Assert.Contains("no denominator", DarlingMcpObjectStatsTools.GrowthNote(wasEmpty)!, StringComparison.Ordinal);
    }

    /* ───────────────────────── helpers ───────────────────────── */
}

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for #3541 A12, through the real tool methods: the Query Store
/// regression whose baseline read nothing, the xmin holder that won 2 of 6 captures, the PVS row measured at
/// 0 MB beside one not measured at all, and the growth read over three days of history.
/// </summary>
[Collection("live-postgres")]
public sealed class McpZeroIsAMeasurementLivePostgresTests
{
    private const string ServerName = "zero-is-a-measurement-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "ZeroDb";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ARegressionWithNoBaselineDuration_StaysNull_AndSaysWhy()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #3541 A12 regression test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* Query 1: baseline duration 0, recent 1.5 ms - a duration regression with no denominator, the row the shipped
               reader published as 0 ("no change"). CPU regressed 100% so it passes the gate. Query 2: every side defined.
               The 30-hours-ago rows sit in the baseline whichever hour the test runs (#5506: the split is by
               last_execution_time, which the seed sets to the collection time). */
            await SeedQueryStoreAsync(connection, ct, HoursAgo(30), queryId: 1, intervalId: 1, executions: 10, avgDurationUs: 0, avgCpuUs: 500, avgReads: 0);
            /* #6781: 3,000 recent runs, so the 0.5 ms CPU rise adds 1.5 s of CPU (QueryStoreRegressionRules.CostMinAddedCpuMs). */
            await SeedQueryStoreAsync(connection, ct, MinutesAgo(30), queryId: 1, intervalId: 2, executions: 3_000, avgDurationUs: 1_500, avgCpuUs: 1_000, avgReads: 0);
            await SeedQueryStoreAsync(connection, ct, HoursAgo(30), queryId: 2, intervalId: 3, executions: 10, avgDurationUs: 1_000, avgCpuUs: 500, avgReads: 0);
            await SeedQueryStoreAsync(connection, ct, MinutesAgo(30), queryId: 2, intervalId: 4, executions: 3_000, avgDurationUs: 3_000, avgCpuUs: 1_000, avgReads: 0);

            var root = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(postgres, ServerName, hours_back: 24)).RootElement;
            Assert.Equal(2, root.GetProperty("regression_count").GetInt32());

            var rows = root.GetProperty("regressions").EnumerateArray().ToDictionary(r => r.GetProperty("query_id").GetInt64());

            var noBaselineDuration = rows[1];
            Assert.Equal(JsonValueKind.Null, noBaselineDuration.GetProperty("duration_regression_percent").ValueKind);
            Assert.Equal(0, noBaselineDuration.GetProperty("baseline_duration_ms").GetDouble());
            Assert.Equal(1.5, noBaselineDuration.GetProperty("recent_duration_ms").GetDouble());
            var notes = noBaselineDuration.GetProperty("undefined_percents").EnumerateArray().Select(n => n.GetString()!).ToArray();
            Assert.Single(notes);
            Assert.Contains("duration_regression_percent is null: no_baseline", notes[0], StringComparison.Ordinal);
            Assert.Contains("NOT 0% change", notes[0], StringComparison.Ordinal);
            /* The CPU ratio exists and is unaffected; severity is banded from the duration ratio, so it is null too. */
            Assert.Equal(100.0, noBaselineDuration.GetProperty("cpu_regression_percent").GetDouble(), 6);
            Assert.Equal(JsonValueKind.Null, noBaselineDuration.GetProperty("severity").ValueKind);

            var defined = rows[2];
            Assert.Equal(200.0, defined.GetProperty("duration_regression_percent").GetDouble(), 6);
            Assert.Equal(JsonValueKind.Null, defined.GetProperty("undefined_percents").ValueKind);
            /* #5506: logical reads are no longer part of the answer. */
            Assert.False(defined.TryGetProperty("io_regression_percent", out _));
            Assert.False(defined.TryGetProperty("baseline_reads", out _));
            Assert.False(defined.TryGetProperty("recent_reads", out _));

            /* The ranking key is the absolute delta, defined for both — query 2's 2 ms × 3,000 outranks
               query 1's 1.5 ms × 3,000, whatever their ratios. */
            var order = root.GetProperty("regressions").EnumerateArray().Select(r => r.GetProperty("query_id").GetInt64()).ToArray();
            Assert.Equal(new long[] { 2, 1 }, order);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheXminShare_IsOverEveryCapture_AndAgreesWithTheAlertAdapter()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #3541 A12 xmin test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.AuroraPostgres);

            /* No holders and no captures: the collector did not look, so this is NOT "nothing holds the
               horizon". */
            var blind = JsonDocument.Parse(await DarlingMcpPgXminTools.GetPgXminHorizon(postgres, ServerName, hours_back: 4)).RootElement;
            Assert.Equal("unavailable", blind.GetProperty("status").GetString());
            Assert.Equal(0, blind.GetProperty("captures_in_window").GetInt32());

            /* Six successful captures, one failed one (does not count), two of which recorded pid 104 as the
               winner. The shipped payload divided 2 by the source's OWN 2 rows: 100%, "chronic". */
            for (var i = 1; i <= 6; i++)
                await SeedLogAsync(connection, ct, MinutesAgo(i * 10), "SUCCESS");
            await SeedLogAsync(connection, ct, MinutesAgo(70), "ERROR");

            /* Captures only, no holder: the healthy answer, and it names the denominator it rests on. */
            var clear = JsonDocument.Parse(await DarlingMcpPgXminTools.GetPgXminHorizon(postgres, ServerName, hours_back: 4)).RootElement;
            Assert.Equal("empty", clear.GetProperty("status").GetString());
            Assert.Equal(6, clear.GetProperty("captures_in_window").GetInt32());
            Assert.Contains("captured 6 times", clear.GetProperty("finding").GetString()!, StringComparison.Ordinal);

            await SeedHolderAsync(connection, ct, MinutesAgo(20), "session", 80_000_000, "104", "state=idle in transaction", isWinner: true);
            await SeedHolderAsync(connection, ct, MinutesAgo(10), "session", 81_000_000, "104", "state=idle in transaction", isWinner: true);

            var held = JsonDocument.Parse(await DarlingMcpPgXminTools.GetPgXminHorizon(postgres, ServerName, hours_back: 4)).RootElement;
            Assert.Equal("holder_present", held.GetProperty("status").GetString());
            Assert.Equal(6, held.GetProperty("captures_in_window").GetInt32());
            var session = held.GetProperty("holders").EnumerateArray().Single(h => h.GetProperty("source").GetString() == "session");
            Assert.Equal(2, session.GetProperty("samples_as_winner").GetInt32());
            Assert.Equal(2, session.GetProperty("captures_recording_this_source").GetInt32());
            Assert.Equal(33.3, session.GetProperty("pct_of_window_winning").GetDouble(), 1);

            /* The alert evaluator's horizon arm counts the same six captures — one denominator, two surfaces. */
            var adapter = new DarlingPostgresAlertReadAdapter(postgres);
            var info = await adapter.GetXminHorizonAsync(ServerId, ct);
            Assert.NotNull(info);
            Assert.Equal(6, info!.CapturesInWindow);
            Assert.Equal(6L, await DarlingPgXminReader.GetXminCapturesInWindowAsync(postgres, ServerId, HoursAgo(4), DateTime.UtcNow, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task AMeasuredZeroPvs_IsAMeasurement_AndAnUnmeasuredOneSaysSo()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #3541 A12 PVS test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = MinutesAgo(5);
            /* #3653: an EARLIER pass on which BusyDb's size was not read. The old trend shape published it as
               pvs_size_mb: 0 beside the newest 912.82 — a cliff in a series that had none. */
            var earlier = MinutesAgo(65);
            await SeedPvsAsync(connection, ct, earlier, "CleanDb", pvsSizeMb: 0m, dataSizeMb: 1280m);
            await SeedPvsAsync(connection, ct, earlier, "UnreadDb", pvsSizeMb: null, dataSizeMb: 1280m);
            await SeedPvsAsync(connection, ct, earlier, "BusyDb", pvsSizeMb: null, dataSizeMb: 1280m);
            await SeedPvsAsync(connection, ct, t, "CleanDb", pvsSizeMb: 0m, dataSizeMb: 1280m);
            await SeedPvsAsync(connection, ct, t, "UnreadDb", pvsSizeMb: null, dataSizeMb: 1280m);
            await SeedPvsAsync(connection, ct, t, "BusyDb", pvsSizeMb: 912.82m, dataSizeMb: 1280m);

            var root = JsonDocument.Parse(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName)).RootElement;
            var byDb = root.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database_name").GetString()!);

            /* 0 MB of 1,280 MB is 0.00% — measured, and said so. Before: pct_of_database null, same as unread. */
            var clean = byDb["CleanDb"];
            Assert.True(clean.GetProperty("pvs_measured").GetBoolean());
            Assert.Equal(0, clean.GetProperty("pvs_size_mb").GetDouble());
            Assert.Equal(0.0, clean.GetProperty("pct_of_database").GetDouble());
            Assert.Equal(JsonValueKind.Null, clean.GetProperty("pct_of_database_reason").ValueKind);

            var unread = byDb["UnreadDb"];
            Assert.False(unread.GetProperty("pvs_measured").GetBoolean());
            Assert.Equal(JsonValueKind.Null, unread.GetProperty("pvs_size_mb").ValueKind);
            Assert.Equal(JsonValueKind.Null, unread.GetProperty("pct_of_database").ValueKind);
            Assert.Contains("not zero", unread.GetProperty("pct_of_database_reason").GetString()!, StringComparison.Ordinal);

            var busy = byDb["BusyDb"];
            Assert.True(busy.GetProperty("pvs_measured").GetBoolean());
            Assert.Equal(71.31, busy.GetProperty("pct_of_database").GetDouble(), 2);

            /* The trend (#3653): the same three verdicts per POINT. BusyDb's unmeasured earlier pass is null
               and flagged, not 0; CleanDb's measured zeros are 0 and flagged measured; UnreadDb is null on
               both. The payload's keys are Lite's (#3666) byte for byte. */
            var withTrend = JsonDocument.Parse(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, trend_hours_back: 24)).RootElement;
            Assert.Equal(24, withTrend.GetProperty("trend_hours_back").GetInt32());
            var series = withTrend.GetProperty("trend").EnumerateArray().ToDictionary(s => s.GetProperty("database_name").GetString()!);

            var busyPoints = series["BusyDb"].GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(2, busyPoints.Length);
            Assert.Equal(JsonValueKind.Null, busyPoints[0].GetProperty("pvs_size_mb").ValueKind);
            Assert.False(busyPoints[0].GetProperty("pvs_measured").GetBoolean());
            Assert.Equal(JsonValueKind.Null, busyPoints[0].GetProperty("pct_of_database").ValueKind);
            Assert.Equal(912.82, busyPoints[1].GetProperty("pvs_size_mb").GetDouble(), 2);
            Assert.True(busyPoints[1].GetProperty("pvs_measured").GetBoolean());
            Assert.Equal(71.31, busyPoints[1].GetProperty("pct_of_database").GetDouble(), 2);

            var cleanPoints = series["CleanDb"].GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(2, cleanPoints.Length);
            Assert.All(cleanPoints, p =>
            {
                Assert.Equal(0, p.GetProperty("pvs_size_mb").GetDouble());
                Assert.True(p.GetProperty("pvs_measured").GetBoolean());
                Assert.Equal(0.0, p.GetProperty("pct_of_database").GetDouble());
            });

            var unreadPoints = series["UnreadDb"].GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(2, unreadPoints.Length);
            Assert.All(unreadPoints, p =>
            {
                Assert.Equal(JsonValueKind.Null, p.GetProperty("pvs_size_mb").ValueKind);
                Assert.False(p.GetProperty("pvs_measured").GetBoolean());
            });

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task GrowthOverThreeDaysOfHistory_IsLabelledAsThreeDays_NotThirty()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #3541 A12 growth test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = MinutesAgo(5);
            var threeDaysAgo = now.AddDays(-3);

            /* Posts: 100 MB three days ago, 160 MB now. Comments: created since — only in the latest snapshot. */
            await SeedIndexAsync(connection, ct, threeDaysAgo, "Posts", reservedMb: 100m);
            await SeedIndexAsync(connection, ct, now, "Posts", reservedMb: 160m);
            await SeedIndexAsync(connection, ct, now, "Comments", reservedMb: 40m);

            var root = JsonDocument.Parse(await DarlingMcpObjectStatsTools.GetTableIndexSizes(postgres, ServerName)).RootElement;

            var history = root.GetProperty("history");
            Assert.Equal(3, history.GetProperty("history_days_available").GetInt32());
            Assert.False(history.GetProperty("covers_7d").GetBoolean());
            Assert.False(history.GetProperty("covers_30d").GetBoolean());
            Assert.Contains("3 days of index snapshots", history.GetProperty("note").GetString()!, StringComparison.Ordinal);
            Assert.Equal(2, root.GetProperty("tables_returned").GetInt32());
            Assert.False(root.GetProperty("truncated").GetBoolean());

            var byTable = root.GetProperty("tables").EnumerateArray().ToDictionary(t => t.GetProperty("table_name").GetString()!);

            /* The shipped read said growth_30d_mb = 60 for Posts — measured over three days, labelled thirty. */
            var posts = byTable["Posts"];
            Assert.Equal(JsonValueKind.Null, posts.GetProperty("growth_7d_mb").ValueKind);
            Assert.Equal(JsonValueKind.Null, posts.GetProperty("growth_30d_mb").ValueKind);
            Assert.Equal(JsonValueKind.Null, posts.GetProperty("growth_pct_30d").ValueKind);
            Assert.Equal(60, posts.GetProperty("growth_over_available_history_mb").GetDouble());
            Assert.Equal(60.0, posts.GetProperty("growth_over_available_history_pct").GetDouble(), 6);
            Assert.Equal(3, posts.GetProperty("growth_window_days").GetInt32());
            Assert.Equal(20.0, posts.GetProperty("daily_growth_rate_mb").GetDouble(), 6);
            Assert.Contains("no snapshot is 30+ days older than the newest", posts.GetProperty("growth_note").GetString()!, StringComparison.Ordinal);

            /* And the shipped read said Comments grew 0 MB — for a table that is nothing but growth. */
            var comments = byTable["Comments"];
            Assert.Equal(JsonValueKind.Null, comments.GetProperty("growth_over_available_history_mb").ValueKind);
            Assert.Equal(JsonValueKind.Null, comments.GetProperty("daily_growth_rate_mb").ValueKind);
            Assert.Contains("not in the earliest snapshot", comments.GetProperty("growth_note").GetString()!, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* ───────────────────────── seeds ───────────────────────── */

    private static DateTime MinutesAgo(int minutes) => DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-minutes));
    private static DateTime HoursAgo(int hours) => DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddHours(-hours));

    private static Task SeedQueryStoreAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, long queryId, long intervalId,
        long executions, long avgDurationUs, long avgCpuUs, long avgReads) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, last_execution_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
            CollectionIdGenerator.Next(), collectionTime, ServerId, ServerName, Db, queryId, 9L, "Regular",
            executions, avgDurationUs, avgCpuUs, avgReads, intervalId, $"SELECT {queryId}", collectionTime);

    private static Task SeedHolderAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, string source, long xminAge, string holder, string? detail, bool isWinner) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_xmin_horizon
    (collection_id, collection_time, server_id, server_name, source, xmin_age, holder, detail, is_winner)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            CollectionIdGenerator.Next(), collectionTime, ServerId, ServerName, source, xminAge, holder, detail, isWinner);

    private static Task SeedLogAsync(NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, string status) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, 'pg_xmin_horizon', $4, 50, $5, NULL, 0, 40, 10)",
            CollectionIdGenerator.Next(), ServerId, ServerName, collectionTime, status);

    private static Task SeedPvsAsync(NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, string database, decimal? pvsSizeMb, decimal dataSizeMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.pvs_stats
    (collection_id, collection_time, server_id, server_name, database_name, database_id, is_accelerated_database_recovery_on,
     persistent_version_store_size_mb, online_index_version_store_size_mb, database_data_size_mb, current_aborted_transaction_count)
VALUES ($1, $2, $3, $4, $5, $6, TRUE, $7, 0, $8, 0)",
            CollectionIdGenerator.Next(), collectionTime, ServerId, ServerName, database, 7, pvsSizeMb, dataSizeMb);

    private static Task SeedIndexAsync(NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, string table, decimal reservedMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO index_object_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows)
VALUES ($1, $2, $3, $4, $5, 'dbo', $6, $7, 1, $8, 'CLUSTERED', $9, $9, 1000)",
            CollectionIdGenerator.Next(), collectionTime, ServerId, ServerName, Db, table.GetHashCode(StringComparison.Ordinal), table, "PK_" + table, reservedMb);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM query_store_stats WHERE server_id = {ServerId}; DELETE FROM pg_xmin_horizon WHERE server_id = {ServerId}; "
            + $"DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM collect.pvs_stats WHERE server_id = {ServerId}; "
            + $"DELETE FROM index_object_stats WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
