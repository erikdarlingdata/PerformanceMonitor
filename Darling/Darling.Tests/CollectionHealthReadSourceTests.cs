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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6254: collection health shows where the Query Store collector's newest run read its rows from (<c>read_source</c>),
/// and only when it has one. With NULL everywhere, which is every server until an operator sets the Query Store replica,
/// the tool's reply, the Viewer's Note column and the web table are exactly what they were.
/// </summary>
public sealed class CollectionHealthReadSourceTests
{
    private const string Replica = "replica 12, primary 2 (redo_behind: Sales)";

    [Fact]
    public void TheToolReply_WithNoReadSource_IsReturnedAsItIs()
    {
        var reply = """{"server":"s","collectors":[{"collector":"query_store","status":"HEALTHY"}]}""";
        Assert.Same(reply, McpHelpers.WithCollectorReadSource(reply, new Dictionary<string, string>()));
    }

    [Fact]
    public void TheToolReply_PutsTheReadSourceOnTheCollectorThatHasOne_AndNoKeyOnTheOthers()
    {
        var reply = """{"server":"s","collectors":[{"collector":"wait_stats","status":"HEALTHY"},{"collector":"query_store","status":"HEALTHY"}]}""";
        var patched = JsonDocument.Parse(McpHelpers.WithCollectorReadSource(reply, new Dictionary<string, string> { ["query_store"] = Replica })).RootElement;
        var rows = patched.GetProperty("collectors").EnumerateArray().ToList();
        Assert.False(rows[0].TryGetProperty("read_source", out _));
        Assert.Equal(Replica, rows[1].GetProperty("read_source").GetString());
        Assert.Equal("s", patched.GetProperty("server").GetString());
    }

    [Fact]
    public void TheViewerNote_IsUnchangedWithNoReadSource_AndCarriesItWhenTheQueryStoreRowHasOne()
    {
        var queryStore = new CollectorHealthRow { CollectorName = "query_store", TotalRuns = 10, SuccessCount = 10 };
        var waitStats = new CollectorHealthRow { CollectorName = "wait_stats", TotalRuns = 10, SuccessCount = 10 };
        var rows = new List<CollectorHealthRow> { queryStore, waitStats };
        var before = rows.Select(r => r.NoteFormatted).ToList();

        ViewerDataService.ApplyReadSource(rows, null);
        ViewerDataService.ApplyReadSource(rows, "   ");
        Assert.Equal(before, rows.Select(r => r.NoteFormatted).ToList());

        ViewerDataService.ApplyReadSource(rows, Replica);
        Assert.Equal("read source: " + Replica, queryStore.NoteFormatted);
        Assert.Equal(before[1], waitStats.NoteFormatted);
    }

    [Fact]
    public void TheNote_JoinsTheReadSourceToAnExistingNote()
    {
        var plain = CollectorHealthClassifier.FormatCollectionNote("a note", 1, 1);
        Assert.Equal(plain + "; read source: replica 3",
            CollectorHealthClassifier.FormatCollectionNote("a note", 1, 1, readSource: "replica 3"));
        Assert.Equal(CollectorHealthClassifier.FormatCollectionNote("a note", 1, 1),
            CollectorHealthClassifier.FormatCollectionNote("a note", 1, 1, readSource: null));
    }

    /// <summary>The per-run Collection Log grids' message cell: the run's own message untouched with no read source, and the source after it with one.</summary>
    [Fact]
    public void TheCollectionLogGridMessage_IsUnchangedWithNoReadSource_AndCarriesItWhenTheRunHasOne()
    {
        Assert.Equal("a note", new CollectionLogRow { ErrorMessage = "a note" }.MessageFormatted);
        Assert.Equal("", new CollectionLogRow().MessageFormatted);
        Assert.Equal("a note", new CollectionLogRow { ErrorMessage = "a note", ReadSource = "  " }.MessageFormatted);

        Assert.Equal("a note; read source: " + Replica, new CollectionLogRow { ErrorMessage = "a note", ReadSource = Replica }.MessageFormatted);
        Assert.Equal("read source: " + Replica, new CollectionLogRow { ReadSource = Replica }.MessageFormatted);
    }

    /// <summary>#7416: the store keeps one message column. On a SUCCESS run it is a note ("shred gated: 1"), so the Error cell is blank and the Note cell carries it, with the read source. A failed run keeps its error.</summary>
    [Fact]
    public void ASuccessRunsMessage_IsANote_NotAnError_InTheGridCells_AndTheToolSplit()
    {
        var ok = new CollectionLogRow { Status = "SUCCESS", ErrorMessage = "shred gated: 1", ReadSource = Replica };
        Assert.Equal("", ok.ErrorFormatted);
        Assert.Equal("shred gated: 1; read source: " + Replica, ok.NoteFormatted);

        var failed = new CollectionLogRow { Status = "ERROR", ErrorMessage = "login failed", ReadSource = Replica };
        Assert.Equal("login failed", failed.ErrorFormatted);
        Assert.Equal("read source: " + Replica, failed.NoteFormatted);

        Assert.Null(CollectorHealthClassifier.RunError("success", "plans rendered: 0"));
        Assert.Equal("plans rendered: 0", CollectorHealthClassifier.RunNote("success", "plans rendered: 0"));
        Assert.Equal("boom", CollectorHealthClassifier.RunError("PERMISSIONS", "boom"));
        Assert.Null(CollectorHealthClassifier.RunNote("PERMISSIONS", "boom"));
        Assert.Null(CollectorHealthClassifier.RunNote("SUCCESS", ""));

        // #7690: a finished analysis pass's sentence is a note, not an error. An abandoned or failed pass keeps its text under Error.
        var analyzed = new CollectionLogRow { Status = "ANALYZED", ErrorMessage = "Scheduled analysis pass ran in 4.3s, 2 finding(s)." };
        Assert.Equal("", analyzed.ErrorFormatted);
        Assert.Equal("Scheduled analysis pass ran in 4.3s, 2 finding(s).", analyzed.NoteFormatted);
        foreach (var status in new[] { "ABANDONED", "ERROR" })
        {
            var row = new CollectionLogRow { Status = status, ErrorMessage = "pass text" };
            Assert.Equal("pass text", row.ErrorFormatted);
        }
    }
}

/// <summary>The same, end to end against a store: the tool reads the newest Query Store run's <c>read_source</c>.</summary>
[Collection("live-postgres")]
public sealed class CollectionHealthReadSourceLiveTests
{
    private const string ServerName = "collection-health-read-source-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task CleanAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }

    private static async Task InsertRunAsync(
        NpgsqlConnection connection, string collector, DateTime at, string? readSource, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, read_source)
VALUES ($1,$2,$3,$4,$5,'SUCCESS',100,5,$6)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(collector);
        command.Parameters.AddWithValue((object?)readSource ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live collection health read source tests.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(cs!);
            using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 15;", connection))
            {
                register.Parameters.AddWithValue(ServerId);
                register.Parameters.AddWithValue(ServerName);
                register.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
                await register.ExecuteNonQueryAsync(ct);
            }

            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, CleanAsync);
        }
    }

    private static async Task<JsonElement> HealthAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true, cancellationToken: ct);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static JsonElement Row(JsonElement health, string collector) =>
        health.GetProperty("collectors").EnumerateArray().Single(r => r.GetProperty("collector").GetString() == collector);

    /// <summary>The newest run's source is the one shown, on the Query Store row only.</summary>
    [Fact]
    public Task Health_ShowsTheNewestQueryStoreRunsReadSource_OnThatRowOnly() => RunAsync(async (connection, postgres, ct) =>
    {
        var now = DateTime.UtcNow;
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-20), "replica 3, primary 1", ct);
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-5), "replica 12, primary 2", ct);
        await InsertRunAsync(connection, "wait_stats", now.AddMinutes(-2), null, ct);

        var health = await HealthAsync(postgres, ct);
        Assert.Equal("replica 12, primary 2", Row(health, "query_store").GetProperty("read_source").GetString());
        Assert.False(Row(health, "wait_stats").TryGetProperty("read_source", out _));
    });

    /// <summary>The default answer keeps the row of a healthy collector that has a read source, and only names one that has none.</summary>
    [Fact]
    public Task Health_DefaultAnswer_KeepsTheRowThatHasAReadSource() => RunAsync(async (connection, postgres, ct) =>
    {
        var now = DateTime.UtcNow;
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-5), "replica 12, primary 2", ct);
        await InsertRunAsync(connection, "wait_stats", now.AddMinutes(-2), null, ct);

        var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, cancellationToken: ct);
        var health = JsonDocument.Parse(json).RootElement;
        Assert.Equal("replica 12, primary 2", Row(health, "query_store").GetProperty("read_source").GetString());
        var names = health.GetProperty("healthy_collectors").EnumerateArray().Select(n => n.GetString()!).ToArray();
        Assert.Contains("wait_stats", names);
        Assert.DoesNotContain("query_store", names);
    });

    /// <summary>A server whose setting was turned off stops showing a source as soon as its runs stop writing one.</summary>
    [Fact]
    public Task Health_NewestRunWithNoSource_ShowsNoSource() => RunAsync(async (connection, postgres, ct) =>
    {
        var now = DateTime.UtcNow;
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-20), "replica 3, primary 1", ct);
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-5), null, ct);

        var health = await HealthAsync(postgres, ct);
        Assert.False(Row(health, "query_store").TryGetProperty("read_source", out _));
    });

    /// <summary>With NULL on every run, which is every server with the setting off, the reply names no read_source anywhere.</summary>
    [Fact]
    public Task Health_WithNoReadSourceAnywhere_CarriesNoReadSourceKey() => RunAsync(async (connection, postgres, ct) =>
    {
        await InsertRunAsync(connection, "query_store", DateTime.UtcNow.AddMinutes(-5), null, ct);
        await InsertRunAsync(connection, "wait_stats", DateTime.UtcNow.AddMinutes(-2), null, ct);

        var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true, cancellationToken: ct);
        Assert.DoesNotContain("read_source", json, StringComparison.Ordinal);
    });

    private static JsonElement[] Runs(string json) =>
        JsonDocument.Parse(json).RootElement.GetProperty("runs").EnumerateArray().Select(r => r.Clone()).ToArray();

    /// <summary>get_collection_log carries the key on the run that has one, for one server and fleet-wide, and on no other run.</summary>
    [Fact]
    public Task Log_CarriesTheReadSourceOnTheRunsThatHaveOne_PerServerAndFleetWide() => RunAsync(async (connection, postgres, ct) =>
    {
        const string marker = "replica 987654, primary 3";
        var now = DateTime.UtcNow;
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-5), marker, ct);
        await InsertRunAsync(connection, "wait_stats", now.AddMinutes(-2), null, ct);

        var perServer = Runs(await DarlingMcpDataTools.GetCollectionLog(postgres, ServerName, 24, 200, cancellationToken: ct));
        Assert.Equal(marker, perServer.Single(r => r.GetProperty("collector").GetString() == "query_store").GetProperty("read_source").GetString());
        Assert.All(perServer.Where(r => r.GetProperty("collector").GetString() == "wait_stats"), r => Assert.False(r.TryGetProperty("read_source", out _)));

        var fleet = Runs(await DarlingMcpDataTools.GetCollectionLog(postgres, "*", 24, 200, cancellationToken: ct));
        Assert.Equal(marker, fleet.Single(r => r.TryGetProperty("read_source", out var source) && source.GetString() == marker).GetProperty("read_source").GetString());
        Assert.All(fleet.Where(r => r.GetProperty("collector").GetString() == "wait_stats"), r => Assert.False(r.TryGetProperty("read_source", out _)));
    });

    /// <summary>With NULL on every run, which is every server with the setting off, get_collection_log names no read_source anywhere.</summary>
    [Fact]
    public Task Log_WithNoReadSourceAnywhere_CarriesNoReadSourceKey() => RunAsync(async (connection, postgres, ct) =>
    {
        await InsertRunAsync(connection, "query_store", DateTime.UtcNow.AddMinutes(-5), null, ct);

        var json = await DarlingMcpDataTools.GetCollectionLog(postgres, ServerName, 24, 200, cancellationToken: ct);
        Assert.DoesNotContain("read_source", json, StringComparison.Ordinal);
    });

    /// <summary>The Viewer's two per-run Collection Log grid reads fill the run's read source, and the grid's message cell shows it only on that run.</summary>
    [Fact]
    public Task ViewerCollectionLogGrids_ShowTheReadSourceOnTheRunThatHasOne() => RunAsync(async (connection, postgres, ct) =>
    {
        var now = DateTime.UtcNow;
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-5), "replica 12, primary 2", ct);
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-9), null, ct);
        await InsertRunAsync(connection, "wait_stats", now.AddMinutes(-2), null, ct);

        await using var viewer = new ViewerDataService(ConnectionString!);
        var grid = await viewer.GetRecentCollectionLogAsync(ServerId, now.AddHours(-1), now.AddMinutes(1), cancellationToken: ct);
        var drill = await viewer.GetCollectionLogByCollectorAsync(ServerId, "query_store", now.AddHours(-1), now.AddMinutes(1), ct);

        Assert.Equal(3, grid.Count);
        Assert.Equal("read source: replica 12, primary 2", grid.Single(r => r.ReadSource != null).MessageFormatted);
        Assert.All(grid.Where(r => r.ReadSource == null), r => Assert.Equal("", r.MessageFormatted));
        Assert.Equal(2, drill.Count);
        Assert.Equal("read source: replica 12, primary 2", drill.Single(r => r.ReadSource != null).MessageFormatted);
        Assert.Equal("", drill.Single(r => r.ReadSource == null).MessageFormatted);
    });

    /// <summary>#13614: a run that succeeded without looking is no run for a time strip, so its stretch can show as a gap.</summary>
    [Fact]
    public Task ATimeStripsRuns_LeaveOutTheRunsThatDidNotLook() => RunAsync(async (connection, postgres, ct) =>
    {
        var now = DateTime.UtcNow;
        foreach (var minutes in new[] { 40, 30, 20, 10 })
        {
            await InsertRunAsync(connection, "blocked_process_report", now.AddMinutes(-minutes), null, ct);
        }

        await InsertRunAsync(connection, "deadlocks", now.AddMinutes(-5), null, ct);
        await using var viewer = new ViewerDataService(ConnectionString!);
        var log = await viewer.GetCollectionLogByCollectorAsync(ServerId, "blocked_process_report", now.AddHours(-1), now, ct);
        foreach (var (run, note) in new[] { (2, "blocked_process_threshold_off=1"), (1, "No source - this cycle did not look") })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collection_log SET rows_collected = 0, error_message = $3 WHERE server_id = $1 AND collection_time = $2", ServerId, log[run].CollectionTime, note);
        }

        var runs = await viewer.GetStripRunsAsync(ServerId, "blocked_process_report", now.AddHours(-1), now, ct);

        Assert.Equal([log[3].CollectionTime, log[0].CollectionTime], runs.Looked.Order());
        Assert.Equal(4, runs.All.Count);

        /* #13798: one run does not say that the range was watched, so an event chart draws no line at 0. */
        var one = await viewer.GetStripRunsAsync(ServerId, "deadlocks", now.AddHours(-1), now, ct);
        Assert.Single(one.All);
        Assert.Equal(new[] { (double.NegativeInfinity, double.PositiveInfinity) }, PerformanceMonitor.Ui.EventSeries.UnwatchedSpans([one], now.AddHours(-1), now));
    });

    /// <summary>#12805: the viewer's grid reads the web's p95, rows and runs with rows, and the Collection Log its in-SQL store time.</summary>
    [Fact]
    public Task ViewerReadsCarryTheCollectorCostAndTheStoreTimeInsideSql() => RunAsync(async (connection, postgres, ct) =>
    {
        var now = DateTime.UtcNow;
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-5), null, ct);
        await InsertRunAsync(connection, "query_store", now.AddMinutes(-9), null, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collection_log SET plan_fetch_probe_ms = 7, plan_fetch_write_ms = 4 WHERE server_id = $1 AND collection_time > (now() AT TIME ZONE 'utc') - INTERVAL '7 minutes'",
            ServerId);

        await using var viewer = new ViewerDataService(ConnectionString!);
        var rows = await viewer.GetCollectionHealthAsync(ServerId, ct);
        var before = rows.Single(r => r.CollectorName == "query_store");
        Assert.Equal("--", before.P95DurationFormatted);
        Assert.Null(before.RowsStored);

        await viewer.ApplyCollectorCostAsync(ServerId, rows, ct);
        Assert.Equal(10, before.RowsStored);
        Assert.Equal(2, before.RunsWithRows);
        Assert.NotNull(before.P95DurationMs);
        Assert.Null(before.OutputFinding);

        var log = await viewer.GetCollectionLogByCollectorAsync(ServerId, "query_store", now.AddHours(-1), now.AddMinutes(1), ct);
        Assert.Equal(new long?[] { 11, null }, log.Select(r => r.SqlStoreMs).ToArray());
    });
}
