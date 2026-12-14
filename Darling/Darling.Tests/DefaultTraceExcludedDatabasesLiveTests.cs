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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10378 LIVE: the Default Trace read takes a <see cref="DatabaseFilter"/> and used to bind only its chosen names, so a filter built
/// with <see cref="DatabaseFilter.Excluding"/> read every database, the excluded ones included. The seed is one server with a tempdb
/// event, an AppDb event and a server-level event with no database name. Excluding tempdb leaves AppDb and the server-level event
/// (a row with no database is not a dropped database, the NULL rule of the exclusion predicate #7725 gave the other readers), at the
/// reader and through the MCP tool, whose answer then carries no tempdb event.
/// </summary>
/* #1776 own-store: every test here boots its own database through ScratchPostgres and works entirely inside
   it, so it cannot race the shared store's live collection and is left out of [Collection("live-postgres")]
   deliberately (the next sweep should not "fix" that). */
public sealed class DefaultTraceExcludedDatabasesLiveTests
{
    private const int ServerId = 103780;
    private const string ServerName = "darling-dt-exclusion-10378";
    private const string AppDb = "AppDb";

    [Fact]
    public async Task ExcludingTempdb_DropsTheTempdbEvent_KeepsAppDbAndTheServerLevelEvent_AtTheReaderAndTheTool()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #10378 default trace exclusion test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5);

            /* Three autogrow stalls (significant for the tool), a second apart so the reader's duplicate collapse keeps each. */
            await PlantAsync(connection, 1, t, "tempdb", ct);
            await PlantAsync(connection, 2, t.AddSeconds(1), AppDb, ct);
            await PlantAsync(connection, 3, t.AddSeconds(2), null, ct);
            /* One cycle note inside the window: the cap dropped 10 tempdb auto-grows, which only tempdb's answer may carry (#10366). */
            await PlantDroppedNoteAsync(connection, t, 10, ct);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var end = DateTime.UtcNow;
            var start = end.AddHours(-1);

            /* Reader: the exclusion reaches SQL. On dev the tempdb row came back. */
            var excluding = await DarlingDefaultTraceReader.ReadEventsAsync(postgres, ServerId, start, end, DatabaseFilter.Excluding(["tempdb"]), ct);
            Assert.DoesNotContain(excluding, r => r.DatabaseName == "tempdb");
            Assert.Equal(2, excluding.Count);
            Assert.Contains(excluding, r => r.DatabaseName == AppDb);
            Assert.Contains(excluding, r => r.DatabaseName is null);

            /* No exclusion leaves everything. */
            var all = await DarlingDefaultTraceReader.ReadEventsAsync(postgres, ServerId, start, end, DatabaseFilter.All, ct);
            Assert.Equal(3, all.Count);
            Assert.Contains(all, r => r.DatabaseName == "tempdb");
            Assert.Contains(all, r => r.DatabaseName == AppDb);
            Assert.Contains(all, r => r.DatabaseName is null);

            /* Tool: the same filter through the internal overload, whose answer carries no tempdb event. */
            var json = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, 24, 100, DatabaseFilter.Excluding(["tempdb"]), null, null, ct);
            using var answer = JsonDocument.Parse(json);
            var events = answer.RootElement.GetProperty("events").EnumerateArray().ToList();
            Assert.Equal(2, answer.RootElement.GetProperty("total_events").GetInt32());
            Assert.DoesNotContain(events, e => e.GetProperty("database_name").ValueKind == JsonValueKind.String
                && e.GetProperty("database_name").GetString() == "tempdb");
            Assert.Contains(events, e => e.GetProperty("database_name").ValueKind == JsonValueKind.String
                && e.GetProperty("database_name").GetString() == AppDb);
            Assert.Contains(events, e => e.GetProperty("database_name").ValueKind == JsonValueKind.Null);
            /* The dropped tempdb grows are tempdb's too: excluding tempdb leaves no count to report. */
            Assert.Equal(0, answer.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());

            /* Unfiltered, the same seeded note is reported, so the 0 above means excluded and not nothing seeded. */
            var allJson = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(
                postgres, ServerName, 24, 100, DatabaseFilter.All, null, null, ct);
            using var allAnswer = JsonDocument.Parse(allJson);
            Assert.Equal(3, allAnswer.RootElement.GetProperty("total_events").GetInt32());
            Assert.Equal(10, allAnswer.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task PlantDroppedNoteAsync(NpgsqlConnection connection, DateTime cycleUtc, long dropped, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log
(log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 100, 'SUCCESS', $6, 3, 80, 20)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DefaultTraceEventsCollector.Instance.Name, cycleUtc,
            CollectorMeasurementNote.Render(new[]
            {
                new CollectorMeasurement(DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement, dropped),
            }));

    private static Task PlantAsync(NpgsqlConnection connection, long id, DateTime eventTime, string? databaseName, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.default_trace_events
(default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, database_name, integer_data, duration_us)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            id, eventTime, ServerId, ServerName, eventTime, "Data File Auto Grow", databaseName, 256L, 1500000L);
}
