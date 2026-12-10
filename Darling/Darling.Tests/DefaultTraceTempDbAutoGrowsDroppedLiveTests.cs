/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres, so a window read sees no other class's rows. */

/// <summary>
/// #10366, against a real store: the collector keeps the newest 50 sub-second tempdb auto-grows of a cycle and counts the rest only in
/// that cycle's <c>collection_log</c> note, so <c>get_default_trace_events</c> must sum the note over the window and return it beside the
/// stored rows. A cycle that saw 60 grows stores 50 and drops 10, and the answer says 50 stored and 10 dropped.
/// </summary>
public sealed class DefaultTraceTempDbAutoGrowsDroppedLiveTests
{
    private const string ServerName = "darling-tempdb-autogrows-dropped";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string OtherServerName = "darling-tempdb-autogrows-dropped-other";
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static readonly DateTime AsOf = new(2026, 9, 9, 06, 00, 00, DateTimeKind.Utc);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task SixtySubSecondTempDbGrowsInOneCycle_ReportsFiftyStoredAndTenDropped()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-1), stored: 50, dropped: 10, ct);

            var json = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, hours_back: 4, limit: 100, as_of: AsOf.ToString("o", CultureInfo.InvariantCulture));

            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            Assert.Equal(50, root.GetProperty("total_events").GetInt32());
            var byEvent = root.GetProperty("by_event").EnumerateArray().Single();
            Assert.Equal("Data File Auto Grow", byEvent.GetProperty("event_name").GetString());
            Assert.Equal(50, byEvent.GetProperty("count").GetInt32());
            Assert.Equal(10, root.GetProperty("tempdb_autogrows_dropped").GetInt64());
            Assert.Contains("capped at 50 per collection cycle", root.GetProperty("tempdb_autogrows_note").GetString());
        });
    }

    [Fact]
    public async Task TheDroppedCount_SumsCyclesInTheWindow_AndLeavesOutAnotherServerAndAnOlderCycle()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-1), stored: 50, dropped: 10, ct);
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddMinutes(-30), stored: 0, dropped: 7, ct);
            /* Outside the 4 hour window, and another server's: neither is this answer's. */
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-9), stored: 0, dropped: 100, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            await SeedCycleAsync(connection, OtherServerId, OtherServerName, AsOf.AddHours(-1), stored: 0, dropped: 1000, ct);

            var json = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, hours_back: 4, limit: 100, as_of: AsOf.ToString("o", CultureInfo.InvariantCulture));

            using var doc = JsonDocument.Parse(json);
            Assert.Equal(17, doc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
        });
    }

    [Fact]
    public async Task ACycleThatDroppedNothing_ReportsZeroAndNoNote()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-1), stored: 3, dropped: 0, ct);

            var json = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, hours_back: 4, limit: 100, as_of: AsOf.ToString("o", CultureInfo.InvariantCulture));

            using var doc = JsonDocument.Parse(json);
            Assert.Equal(3, doc.RootElement.GetProperty("total_events").GetInt32());
            Assert.Equal(0, doc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
            Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("tempdb_autogrows_note").ValueKind);
        });
    }

    [Fact]
    public async Task ADatabaseSelection_CountsTheDroppedGrowsOnlyWhenItReachesTempdb()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-1), stored: 50, dropped: 10, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, database_name, duration_us, event_sequence)
VALUES ($1, $2, $3, $4, $5, 'Data File Auto Grow', 'AppDb', 2000000, 9001)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddHours(-1)), ServerId, ServerName, DarlingMcpTestData.Naive(AsOf.AddHours(-1)));

            var asOf = AsOf.ToString("o", CultureInfo.InvariantCulture);
            var appDb = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, 4, 100, DatabaseFilter.One("AppDb"), asOf);
            var tempDb = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, 4, 100, DatabaseFilter.One("tempdb"), asOf);

            using var appDoc = JsonDocument.Parse(appDb);
            using var tempDoc = JsonDocument.Parse(tempDb);
            Assert.Equal(0, appDoc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
            Assert.Equal(10, tempDoc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
        });
    }

    [Fact]
    public async Task ASelectionThatExcludesTempdb_CountsNoDroppedGrows_AndOneThatExcludesAnotherDatabaseCountsThem()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-1), stored: 50, dropped: 10, ct);
            /* An AppDb event, so excluding tempdb (which now reaches SQL, #10378) leaves a stored row and the answer is not the empty one that carries no count. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, database_name, duration_us, event_sequence)
VALUES ($1, $2, $3, $4, $5, 'Data File Auto Grow', 'AppDb', 2000000, 9001)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddHours(-1)), ServerId, ServerName, DarlingMcpTestData.Naive(AsOf.AddHours(-1)));

            var asOf = AsOf.ToString("o", CultureInfo.InvariantCulture);
            var withoutTempDb = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, 4, 100, DatabaseFilter.Excluding(new[] { "tempdb" }), asOf);
            var withoutAppDb = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, 4, 100, DatabaseFilter.Excluding(new[] { "AppDb" }), asOf);

            using var withoutTempDbDoc = JsonDocument.Parse(withoutTempDb);
            using var withoutAppDbDoc = JsonDocument.Parse(withoutAppDb);
            Assert.Equal(0, withoutTempDbDoc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
            Assert.Equal(JsonValueKind.Null, withoutTempDbDoc.RootElement.GetProperty("tempdb_autogrows_note").ValueKind);
            Assert.Equal(10, withoutAppDbDoc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
        });
    }

    /// <summary>
    /// The window is start exclusive and end inclusive, like every instant-row read here: a cycle stamped exactly on the start belongs to
    /// the window before it, and one stamped exactly on the end belongs to this one. The window is pinned through the tool's own
    /// <c>as_of</c>, so no clock read moves its edges.
    /// </summary>
    [Fact]
    public async Task ACycleOnTheWindowStart_IsLeftOut_AndOneOnTheWindowEnd_IsCounted()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-4), stored: 0, dropped: 1000, ct);
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf, stored: 0, dropped: 10, ct);
            /* Stored rows inside the window, so the answer is not the empty one that carries no count. */
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-1), stored: 3, dropped: 0, ct);

            var json = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, hours_back: 4, limit: 100, as_of: AsOf.ToString("o", CultureInfo.InvariantCulture));

            using var doc = JsonDocument.Parse(json);
            Assert.Equal(10, doc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
        });
    }

    /// <summary>
    /// #10520: <c>analyze_window</c> with area tempdb reads the stored growth rows too, so its coverage carries the same dropped count and
    /// note as <c>get_default_trace_events</c>. A cycle that saw 60 grows stores 50 and drops 10, and the coverage says 50 stored and 10
    /// dropped. A cycle outside the window, and another server's, are not in the count.
    /// </summary>
    [Fact]
    public async Task AnalyzeWindowTempDb_ReportsTheDroppedCountAndNote_InCoverage()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddMinutes(-30), stored: 50, dropped: 10, ct);
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddHours(-9), stored: 0, dropped: 100, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            await SeedCycleAsync(connection, OtherServerId, OtherServerName, AsOf.AddMinutes(-30), stored: 0, dropped: 1000, ct);

            var json = await DarlingMcpHotspotTools.AnalyzeWindow(
                postgres, area: "tempdb",
                start_utc: HotspotPayloads.FormatUtc(AsOf.AddHours(-1)),
                end_utc: HotspotPayloads.FormatUtc(AsOf),
                server_name: ServerName, cancellationToken: ct);

            using var doc = JsonDocument.Parse(json);
            var coverage = doc.RootElement.GetProperty("coverage");
            Assert.Equal(50, coverage.GetProperty("default_trace_growth_events").GetInt32());
            Assert.Equal(10, coverage.GetProperty("default_trace_growth_events_dropped").GetInt64());
            var note = coverage.GetProperty("default_trace_growth_events_note").GetString();
            Assert.Contains("default_trace_growth_events_dropped", note);
            Assert.DoesNotContain("by_event", note);
        });
    }

    [Fact]
    public async Task AnalyzeWindowTempDb_ACycleThatDroppedNothing_ReportsZeroAndNoNote()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await SeedCycleAsync(connection, ServerId, ServerName, AsOf.AddMinutes(-30), stored: 3, dropped: 0, ct);

            var json = await DarlingMcpHotspotTools.AnalyzeWindow(
                postgres, area: "tempdb",
                start_utc: HotspotPayloads.FormatUtc(AsOf.AddHours(-1)),
                end_utc: HotspotPayloads.FormatUtc(AsOf),
                server_name: ServerName, cancellationToken: ct);

            using var doc = JsonDocument.Parse(json);
            var coverage = doc.RootElement.GetProperty("coverage");
            Assert.Equal(0, coverage.GetProperty("default_trace_growth_events_dropped").GetInt64());
            Assert.Equal(JsonValueKind.Null, coverage.GetProperty("default_trace_growth_events_note").ValueKind);
        });
    }

    /// <summary>One collection cycle: <paramref name="stored"/> tempdb auto-grow rows the cap kept, and the cycle's log row carrying the
    /// collector's own measurement for <paramref name="dropped"/> (none when 0), rendered by the same note grammar the runner writes.</summary>
    private static async Task SeedCycleAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime cycleUtc, int stored, int dropped, CancellationToken ct)
    {
        if (serverId == ServerId)
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
        }

        for (var i = 0; i < stored; i++)
        {
            /* Distinct instants and sequences: the read collapses stored copies of one event. */
            var eventTime = DarlingMcpTestData.Naive(cycleUtc.AddMilliseconds(i * 10));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, database_name, duration_us, event_sequence)
VALUES ($1, $2, $3, $4, $5, 'Data File Auto Grow', 92, 'tempdb', 25000, $6)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(cycleUtc), serverId, serverName, eventTime, 1000L + i + (long)cycleUtc.Minute * 100);
        }

        var note = dropped > 0
            ? CollectorMeasurementNote.Render(new[]
            {
                new CollectorMeasurement(DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement, dropped),
            })
            : null;

        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 100, 'SUCCESS', $6, $7, 80, 20)",
            CollectionIdGenerator.Next(), serverId, serverName, DefaultTraceEventsCollector.Instance.Name,
            DarlingMcpTestData.Naive(cycleUtc), (object?)note ?? DBNull.Value, stored);
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the tempdb auto-grows dropped test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
