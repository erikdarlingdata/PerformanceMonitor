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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres, so a window read sees no other class's rows. */

/// <summary>
/// #11243, against a real store: <c>get_memory_pressure_events</c> and <c>get_default_trace_events</c> cap their events by count
/// (<c>limit</c>), not by bytes, so a default call over a week answered past the 32,768-byte response budget with no word of it. Each
/// read now keeps whole events that fit, says so in <c>budget_truncated</c> and <c>budget_note</c>, and keeps its own row-limit
/// statement beside it. Lite's twins are <c>McpEventListResponseBudgetTests</c>. Gated on DARLING_TEST_PG.
/// </summary>
public sealed class DarlingEventListResponseBudgetLiveTests
{
    private const string ServerName = "darling-event-list-budget";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly DateTime AsOf = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);

    private static DateTime ParseUtc(string text) =>
        DateTime.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

    [Fact]
    public async Task MemoryPressureEvents_AWeekAtTheDefaultLimit_StaysInTheBudget_KeepsTheNewestEvents_AndSaysSo()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* 250 samples a minute apart, newest at the as_of less one minute: more than the default 200 rows, and 200 of these rows are wider than the budget. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system, memory_node_id)
SELECT $1 + g, $2, $3, $4, $2 - (g * INTERVAL '1 minute'), 'RESOURCE_MEMPHYSICAL_LOW', 3, 2, 64
FROM generate_series(1, 250) AS s(g)",
                1_000_000L, DarlingMcpTestData.Naive(AsOf), ServerId, ServerName);

            var text = await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(postgres, ServerName, 168, as_of: AsOfText, cancellationToken: ct);

            Assert.True(Encoding.UTF8.GetByteCount(text) <= McpResponseBudget.DefaultBytes, $"reply was {Encoding.UTF8.GetByteCount(text)} bytes");
            var root = JsonDocument.Parse(text).RootElement;
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains("hours_back", note, StringComparison.Ordinal);
            Assert.Contains("limit", note, StringComparison.Ordinal);

            var events = root.GetProperty("events").EnumerateArray().ToList();
            Assert.InRange(events.Count, 1, 199);
            /* The newest event is kept and the list is still oldest first, so it is the last one. */
            Assert.Equal(AsOf.AddMinutes(-1), ParseUtc(events[^1].GetProperty("sample_time").GetString()!));
            Assert.Equal(events.Count, root.GetProperty("rows_returned").GetInt32());
            Assert.Equal(events.Count, root.GetProperty("events_returned").GetInt32());
            Assert.Equal(AsOf.AddMinutes(-1), ParseUtc(root.GetProperty("newest_returned_at").GetString()!));
            Assert.Equal(ParseUtc(events[0].GetProperty("sample_time").GetString()!), ParseUtc(root.GetProperty("oldest_returned_at").GetString()!));
            /* The row cap is its own statement and is still made, but once the budget cut the page it names the events kept, not the limit. */
            Assert.True(root.GetProperty("truncated").GetBoolean());
            Assert.Contains($"newest {events.Count} of 250", root.GetProperty("limit_note").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// #11243: at the default limit the page is already over the budget, so raising <c>limit</c> cannot return more rows. The
    /// <c>limit_note</c> must not tell the reader to, and must not name the requested limit as the page size.
    /// </summary>
    [Fact]
    public async Task MemoryPressureEvents_AnOverBudgetPageAtTheDefaultLimit_DoesNotTellTheReaderToRaiseTheLimit()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system, memory_node_id)
SELECT $1 + g, $2, $3, $4, $2 - (g * INTERVAL '1 minute'), 'RESOURCE_MEMPHYSICAL_LOW', 3, 2, 64
FROM generate_series(1, 250) AS s(g)",
                1_000_000L, DarlingMcpTestData.Naive(AsOf), ServerId, ServerName);

            var text = await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(postgres, ServerName, 168, as_of: AsOfText, cancellationToken: ct);

            var root = JsonDocument.Parse(text).RootElement;
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var limitNote = root.GetProperty("limit_note").GetString()!;
            Assert.DoesNotContain("Raise limit", limitNote, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("limit 200", limitNote, StringComparison.Ordinal);
            Assert.Contains($"newest {root.GetProperty("events_returned").GetInt32()} of 250", limitNote, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task DefaultTraceEvents_AWeekAtTheDefaultLimit_StaysInTheBudget_KeepsTheNewestEvents_AndSaysSo()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* 150 events a minute apart, each with 600 characters of statement text: the default 100 are wider than the budget. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, database_name, duration_us, text_data, event_sequence)
SELECT $1 + g, $2, $3, $4, $2 - (g * INTERVAL '1 minute'), 'Data File Auto Grow', 92, 'AppDb', 2000000, repeat('x', 600), g
FROM generate_series(1, 150) AS s(g)",
                1_000_000L, DarlingMcpTestData.Naive(AsOf), ServerId, ServerName);

            var text = await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(postgres, ServerName, 168, as_of: AsOfText, cancellationToken: ct);

            Assert.True(Encoding.UTF8.GetByteCount(text) <= McpResponseBudget.DefaultBytes, $"reply was {Encoding.UTF8.GetByteCount(text)} bytes");
            var root = JsonDocument.Parse(text).RootElement;
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains("hours_back", note, StringComparison.Ordinal);
            Assert.Contains("limit", note, StringComparison.Ordinal);

            var events = root.GetProperty("events").EnumerateArray().ToList();
            Assert.InRange(events.Count, 1, 99);
            /* Newest first: the newest event is still the first one, and the oldest of the page are the ones left off. */
            Assert.Equal(AsOf.AddMinutes(-1), ParseUtc(events[0].GetProperty("event_time").GetString()!));
            Assert.Equal(events.Count, root.GetProperty("shown").GetInt32());
            /* The window's own counts are not the page's. */
            Assert.Equal(150, root.GetProperty("total_events").GetInt32());
        });
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the event list budget test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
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
