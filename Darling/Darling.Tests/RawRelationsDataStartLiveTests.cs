/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12963: a window whose rows were purged while the collector's runs are still logged is not held, and the reads say so. A window
/// in which the collector stored nothing keeps its answer.
/// </summary>
/* #1776 own-store: the fixture mints one scratch database through ScratchPostgres and each case seeds its own server in it. */
public sealed class RawRelationsDataStartLiveTests : IClassFixture<ScheduleFloorStore>
{
    private const int TimeoutSeconds = 30;
    private static readonly DateTime Now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
    private static int s_nextServerId = -1296300;

    private readonly ScheduleFloorStore _store;

    public RawRelationsDataStartLiveTests(ScheduleFloorStore store) => _store = store;

    [Theory]
    [InlineData("query_stats", true)]
    [InlineData("procedure_stats", true)]
    [InlineData("query_store_stats", true)]
    /* A stopped server: every raw row is purged, so no later row shows that the server ever had any. */
    [InlineData("query_stats", false)]
    public async Task APurgedWindowWhoseRunsStoredRows_IsNotHeld_AgainstDevPostgres(string table, bool keepsLaterRows)
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        await RunAsync(c, id, name, table, Now.AddDays(-10), rows: 5);
        if (keepsLaterRows)
        {
            await RowAsync(c, id, name, table, Now.AddDays(-2));
        }

        /* A live read's end carries ticks that PostgreSQL does not keep. */
        Assert.Null(await ProbeAsync(table, id, Now.AddDays(-11), Now.AddDays(-9).AddTicks(7)));
    }

    [Theory]
    [InlineData("query_stats", "SUCCESS", false)]
    [InlineData("query_store_stats", "SUCCESS", true)]
    [InlineData("query_stats", "ERROR", true)]
    public async Task AWindowInWhichTheCollectorStoredNothing_IsCoveredByAGoodRunOnly_AgainstDevPostgres(string table, string runStatus, bool firstRowLater)
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        await RunAsync(c, id, name, table, Now.AddDays(-10), rows: 0, runStatus);
        if (firstRowLater)
        {
            await RunAsync(c, id, name, table, Now.AddDays(-2), rows: 1);
            await RowAsync(c, id, name, table, Now.AddDays(-2));
        }

        var start = Now.AddDays(-11);
        var floor = await ProbeAsync(table, id, start, Now.AddDays(-9));

        /* A failed run looked at nothing, so its window holds no coverage (#14583). */
        Assert.Equal(runStatus == "SUCCESS", floor is not null);
        Assert.False(RawWindowFloor.IsTruncated(floor, start));
    }

    [Fact]
    public async Task AWindowPartlyBeforeTheOldestRow_StartsAtThatRow_AgainstDevPostgres()
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        await RunAsync(c, id, name, "query_stats", Now.AddDays(-10), rows: 5);
        await RowAsync(c, id, name, "query_stats", Now.AddDays(-3));
        await RowAsync(c, id, name, "query_stats", Now.AddDays(-2));

        Assert.Equal(Now.AddDays(-3), await ProbeAsync("query_stats", id, Now.AddDays(-11), Now.AddDays(-1)));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheHeatmap_ForAPurgedDay_SaysTheWindowIsCut_AgainstDevPostgres(bool keepsLaterRows)
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-10);
        await RunAsync(c, id, name, "query_stats", end.AddHours(-3), rows: 5);
        await RunAsync(c, id, name, "query_stats", end, rows: 5);
        if (keepsLaterRows)
        {
            await RowAsync(c, id, name, "query_stats", Now.AddDays(-2));
        }

        AssertNotHeld(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
            _store.DataSource!, name, hours_back: 24, metric: "logical_reads", as_of: AsOf(end), cancellationToken: Ct));
    }

    [Fact]
    public async Task ThePostgresReads_ForAPurgedWindow_SayItIsCut_AndNotThatSetupIsMissing_AgainstDevPostgres()
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-45);
        foreach (var collector in new[] { "pg_wait_stats", "pg_statement_stats", "pg_index_gaps", "pg_predicate_stats" })
        {
            await RunAsync(c, id, name, collector, end.AddHours(-3), rows: 5);
            await RunAsync(c, id, name, collector, end, rows: 5);
        }

        AssertNotHeld(await DarlingMcpPgWaitTools.GetPgWaitStats(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));
        AssertNotHeld(await DarlingMcpPgStatementTools.GetPgTopQueries(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));

        var candidates = await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct);
        AssertNotHeld(candidates);
        using var doc = JsonDocument.Parse(candidates);
        Assert.All(doc.RootElement.GetProperty("sources").EnumerateArray(), s => Assert.Equal("unavailable", s.GetProperty("state").GetString()));
    }

    [Fact]
    public async Task ThePostgresReads_ForAServerThatNeverHadRows_KeepTheirAnswer_AgainstDevPostgres()
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-45);
        await RunAsync(c, id, name, "pg_wait_stats", end, rows: 0);
        /* The whole day was watched, so the candidates read claims it (#13018). */
        for (var hoursBack = 25; hoursBack >= 0; hoursBack--)
        {
            await RunAsync(c, id, name, "pg_index_gaps", end.AddHours(-hoursBack), rows: 0);
            await RunAsync(c, id, name, "pg_predicate_stats", end.AddHours(-hoursBack), rows: 0);
        }

        Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(
            await DarlingMcpPgWaitTools.GetPgWaitStats(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct)));

        using var doc = JsonDocument.Parse(
            await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));
        Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.TryGetProperty("hints", out _));
        Assert.All(doc.RootElement.GetProperty("sources").EnumerateArray(), s => Assert.Equal("empty", s.GetProperty("state").GetString()));
    }

    /// <summary>The newest run lies hours before the window's end, so the server counts as offline there. Its rows were still recorded.</summary>
    [Fact]
    public async Task AServerThatStoppedInsideThePurgedWindow_IsNotHeld_AndNotCalledUnrecorded_AgainstDevPostgres()
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-45);
        foreach (var collector in new[] { "pg_wait_stats", "pg_statement_stats", "pg_blocking", "pg_xmin_horizon", "pg_session_states", "query_stats" })
        {
            await RunAsync(c, id, name, collector, end.AddHours(-9), rows: 5);
            await RunAsync(c, id, name, collector, end.AddHours(-8), rows: 5);
        }

        var source = _store.DataSource!;
        AssertNotHeld(await DarlingMcpPgWaitTools.GetPgWaitStats(source, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));
        AssertNotHeld(await DarlingMcpPgStatementTools.GetPgTopQueries(source, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));
        AssertNotHeld(await DarlingMcpPgBlockingTools.GetPgBlocking(source, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));
        AssertNotHeld(await DarlingMcpPgXminTools.GetPgXminHorizon(source, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));
        AssertNotHeld(await DarlingMcpPgSessionStatesTools.GetPgSessionStates(source, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));
        AssertNotHeld(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
            source, name, hours_back: 24, metric: "logical_reads", as_of: AsOf(end), cancellationToken: Ct));
    }

    [Theory]
    [InlineData("query_stats", 0)]
    [InlineData("query_stats", 8)]
    [InlineData("procedure_stats", 0)]
    [InlineData("procedure_stats", 8)]
    [InlineData("query_store_stats", 0)]
    [InlineData("query_store_stats", 8)]
    public async Task TheTopReads_ForAPurgedWindow_SayItIsNotHeld_AgainstDevPostgres(string table, int stoppedHoursBeforeTheEnd)
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-10);
        await RunAsync(c, id, name, table, end.AddHours(-9), rows: 5);
        await RunAsync(c, id, name, table, end.AddHours(-stoppedHoursBeforeTheEnd), rows: 5);

        var (json, rowsName, unknown) = table switch
        {
            "query_stats" => (await DarlingMcpDataTools.GetTopQueriesByCpu(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct),
                "query stats", "no query can be ranked"),
            "procedure_stats" => (await DarlingMcpDataTools.GetTopProceduresByCpu(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct),
                "procedure stats", "no procedure can be ranked"),
            _ => (await DarlingMcpDataTools.GetQueryStoreTop(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct),
                "Query Store", "no query can be ranked"),
        };

        AssertNotHeld(json);
        Assert.Equal(DarlingMcpWindowNotice.NotHeldFinding(rowsName, unknown, 2), MessageOf(json));
    }

    /// <summary>A run stamped just inside the window stored the rows of its start, just before the window. Those are kept, so nothing was purged.</summary>
    [Fact]
    public async Task ATopRead_WhoseOnlyStoredRowsLieJustBeforeTheWindow_IsNotCalledPurged_AgainstDevPostgres()
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var start = Now.AddDays(-2);
        await RowAsync(c, id, name, "query_stats", start.AddSeconds(-2));
        await RunAsync(c, id, name, "query_stats", start.AddSeconds(2), rows: 1);
        await RunAsync(c, id, name, "query_stats", start.AddHours(24), rows: 0);

        var json = await DarlingMcpDataTools.GetTopQueriesByCpu(_store.DataSource!, name, hours_back: 24, as_of: AsOf(start.AddHours(24)), cancellationToken: Ct);

        Assert.Equal("empty", DarlingMcpTestData.StatusOf(json));
        Assert.NotEqual(DarlingMcpWindowNotice.NotHeldFinding("query stats", "no query can be ranked", 2), MessageOf(json));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(8)]
    public async Task QueryStoreRegressions_WithEveryRawRowPurged_IsNotHeld_AgainstDevPostgres(int stoppedHoursBeforeTheEnd)
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-10);
        await RunAsync(c, id, name, "query_store_stats", end.AddDays(-3), rows: 5);
        await RunAsync(c, id, name, "query_store_stats", end.AddHours(-stoppedHoursBeforeTheEnd), rows: 5);

        var json = await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct);

        AssertNotHeld(json);
        Assert.Equal(DarlingMcpWindowNotice.NotHeldFinding("Query Store", "there is nothing to compare", 2), MessageOf(json));
    }

    [Theory]
    [InlineData("EXTENSION_MISSING", "precondition")]
    [InlineData(null, "unavailable")]
    public async Task IndexCandidates_WithOneSourcePurged_KeepTheOtherSourcesStatusOnTop_AgainstDevPostgres(string? otherRunStatus, string expected)
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-45);
        await RunAsync(c, id, name, "pg_index_gaps", end, rows: 5);
        if (otherRunStatus is not null)
        {
            await RunAsync(c, id, name, "pg_predicate_stats", end, rows: 0, otherRunStatus);
        }

        using var doc = JsonDocument.Parse(
            await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(_store.DataSource!, name, hours_back: 24, as_of: AsOf(end), cancellationToken: Ct));

        Assert.Equal(expected, doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.TryGetProperty("hints", out _));
        Assert.Contains(doc.RootElement.GetProperty("sources").EnumerateArray(), s => s.GetProperty("state").GetString() == expected);
    }

    [Fact]
    public async Task HighImpact_WithTheWindowPurged_SaysSo_AsItsHintsDo_AgainstDevPostgres()
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        await RunAsync(c, id, name, "query_stats", Now.AddDays(-5), rows: 5);
        await RunAsync(c, id, name, "wait_stats", Now, rows: 5);

        var json = await DarlingMcpFinOpsTools.GetFinOps(_store.DataSource!, "high_impact", name, hours_back: 168, cancellationToken: Ct);

        AssertNotHeld(json);
        Assert.Equal(DarlingMcpWindowNotice.NotHeldFinding("query stats", "no query can be ranked", 1), MessageOf(json));
    }

    /// <summary>A live read of a server that stopped days ago: its rows of the window are purged, and the answer opens with the offline sentence.</summary>
    [Fact]
    public async Task TheHeatmap_OfAnOfflineServer_SaysSoBeforeTheFinding_AgainstDevPostgres()
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var last = Now.AddDays(-5);
        await RunAsync(c, id, name, "query_stats", last, rows: 5);

        var json = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(_store.DataSource!, name, hours_back: 168, metric: "logical_reads", cancellationToken: Ct);

        AssertNotHeld(json);
        Assert.Equal(
            DarlingServerOfflineNote.LeadFor(name, last, Now.AddDays(-100), Now) + " " + DarlingMcpWindowNotice.NotHeldFinding("query stats", "the grid cannot be drawn", 1),
            MessageOf(json));
    }

    [Theory]
    [InlineData("query_stats")]
    [InlineData("procedure_stats")]
    [InlineData("query_store_stats")]
    public async Task ATopRead_OfAPastWindowInWhichNothingRan_NamesThatWindow_AgainstDevPostgres(string table)
    {
        await using var c = await OpenAsync();
        var (id, name) = await ServerAsync(c, createdDaysAgo: 100);
        var end = Now.AddDays(-6);
        await RunAsync(c, id, name, table, end.AddHours(-2), rows: 0);
        await RunAsync(c, id, name, table, end, rows: 0);

        var source = _store.DataSource!;
        var message = MessageOf(table switch
        {
            "query_stats" => await DarlingMcpDataTools.GetTopQueriesByCpu(source, name, hours_back: 6, as_of: AsOf(end), cancellationToken: Ct),
            "procedure_stats" => await DarlingMcpDataTools.GetTopProceduresByCpu(source, name, hours_back: 6, as_of: AsOf(end), cancellationToken: Ct),
            _ => await DarlingMcpDataTools.GetQueryStoreTop(source, name, hours_back: 6, as_of: AsOf(end), cancellationToken: Ct),
        });

        Assert.Contains(end.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture), message, StringComparison.Ordinal);
    }

    private static string? MessageOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.GetProperty("message").GetString();
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string AsOf(DateTime naiveUtc) => WebDataStartNote.FormatWindowEnd(DateTime.SpecifyKind(naiveUtc, DateTimeKind.Utc));

    private static void AssertNotHeld(string json)
    {
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.GetProperty("status").GetString() == "unavailable", json);
        Assert.True(doc.RootElement.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object, json);
        Assert.True(hints.GetProperty("window_truncated").GetBoolean(), json);
        Assert.True(hints.GetProperty("window_state").GetString() == "not_held", json);
        Assert.True(hints.GetProperty("effective_start").ValueKind == JsonValueKind.Null, json);
    }

    private async Task<NpgsqlConnection> OpenAsync()
    {
        Assert.SkipWhen(_store.DataSource is null, "Set DARLING_TEST_PG to a Postgres connection string to run the live data-start tests.");
        return await _store.DataSource!.OpenConnectionAsync(Ct);
    }

    private static async Task<(int Id, string Name)> ServerAsync(NpgsqlConnection c, int createdDaysAgo)
    {
        var id = Interlocked.Decrement(ref s_nextServerId);
        var name = "raw-start" + id;
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, Ct);
        await DarlingMcpTestData.ExecAsync(c, Ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", id, Now.AddDays(-createdDaysAgo));
        return (id, name);
    }

    private static Task RunAsync(NpgsqlConnection c, int id, string name, string table, DateTime at, int rows, string status = "SUCCESS") =>
        DarlingMcpTestData.ExecAsync(c, Ct,
            "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) "
            + "VALUES ($1, $2, $3, $4, $5, 12, $6, $7)",
            CollectionIdGenerator.Next(), id, name,
            CollectorCatalog.All.Single(s => s.TargetTable == table || s.Name == table).Name, at, status, rows);

    private static Task RowAsync(NpgsqlConnection c, int id, string name, string table, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, Ct, table switch
        {
            "query_stats" => @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, min_dop, max_dop, query_plan_hash, sample_interval_seconds)
                VALUES ($1, $2, $3, $4, 'app', '0xQ', '0xH', 1, 1, 1, 1, 1, 1, 1, '0xP', 60)",
            "procedure_stats" => @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                    delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds)
                VALUES ($1, $2, $3, $4, 'app', 'dbo', 'usp_Work', '0xH', 1, 1, 1, 0, 60)",
            _ => @"INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash, query_id, plan_id,
                    execution_type_desc, replica_role, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, last_execution_time,
                    execution_count, avg_duration_us, avg_cpu_time_us, min_duration_us, max_duration_us)
                VALUES ($1, $2, $3, $4, 'app', 'dbo.GetOrders', '0xQ', 91, 111, 'Regular', 'Primary', 1, $2, $2, $2, 1, 100, 100, 100, 100)",
        }, CollectionIdGenerator.Next(), at, id, name);

    private Task<DateTime?> ProbeAsync(string table, int id, DateTime start, DateTime end) =>
        DataWindowFloor.GetForServerAsync(_store.DataSource!, DataWindowFloor.Source.ForCollectorTable(table), id, start, end, TimeoutSeconds, Ct);
}
