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
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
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
/// #12930: get_deadlock_detail holds a page to the response budget, following each cut note reads every deadlock once in order,
/// and a deadlock has the same process rows on a later page as on the page read from the start.
/// </summary>
[Collection("live-postgres")]
public sealed class McpDeadlockDetailPage12930LiveTests
{
    private const string ServerName = "mcp-deadlock-page-12930";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static async Task WithStoreAsync(int deadlocks, int graphPadding, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #12930 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        var newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10);
        for (var i = 0; i < deadlocks; i++)
        {
            /* Pairs share one deadlock_time, so only collection_time orders them. */
            var at = newest.AddMinutes(-(i / 2));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(newest.AddSeconds(-i)), ServerId, ServerName,
                DarlingMcpTestData.Naive(at), Victim(i), "DELETE FROM Posts", Graph(i, graphPadding));
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    private static string Victim(int i) => "victim" + i.ToString(CultureInfo.InvariantCulture);

    private static string Graph(int i, int padding)
    {
        var sb = new StringBuilder();
        sb.Append(CultureInfo.InvariantCulture, $"<deadlock><victim-list><victimProcess id=\"{Victim(i)}\"/></victim-list><process-list>");
        for (var p = 0; p < 6; p++)
        {
            sb.Append(CultureInfo.InvariantCulture, $"<process id=\"p{i}x{p}\" spid=\"{60 + p}\"><inputbuf>UPDATE dbo.Posts SET Score = {p};</inputbuf></process>");
        }

        sb.Append("</process-list><resource-list><keylock objectname=\"db.dbo.Posts\"/></resource-list><!--").Append('x', padding).Append("--></deadlock>");
        return sb.ToString();
    }

    private static JsonElement Parse(string json)
    {
        Assert.False(McpHelpers.IsErrorEnvelope(json), json[..Math.Min(json.Length, 400)]);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static List<JsonElement> Rows(JsonElement root) => root.GetProperty("deadlocks").EnumerateArray().ToList();

    /// <summary>Reads the page, then every page its notes name, holding each to the budget unless it is one deadlock.</summary>
    private static async Task<List<JsonElement>> ReadAllAsync(NpgsqlDataSource postgres, CancellationToken ct, int limit, int offset, bool fullGraph)
    {
        var seen = new List<JsonElement>();
        string? asOf = null;
        for (var calls = 0; calls < 60; calls++)
        {
            var json = await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, limit: limit, full_graph: fullGraph, as_of: asOf, cancellationToken: ct, offset: offset);
            var page = Parse(json);
            var rows = Rows(page);
            Assert.NotEmpty(rows);
            if (rows.Count > 1)
            {
                Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, McpResponseBudget.DefaultBytes);
            }

            Assert.Equal(rows.Count, page.GetProperty("deadlocks_returned").GetInt32());
            Assert.Equal(rows[^1].GetProperty("deadlock_time").GetString(), page.GetProperty("oldest_returned_deadlock_time").GetString());
            seen.AddRange(rows);
            if (!page.TryGetProperty("budget_truncated", out var cut) || !cut.GetBoolean())
            {
                return seen;
            }

            Assert.True(page.GetProperty("truncated").GetBoolean());
            var note = page.GetProperty("budget_note").GetString()!;
            var next = Regex.Match(note, @"offset (\d+), limit (\d+), as_of (\S+Z)");
            Assert.True(next.Success, note);
            Assert.Equal(offset + rows.Count, int.Parse(next.Groups[1].Value, CultureInfo.InvariantCulture));
            offset = int.Parse(next.Groups[1].Value, CultureInfo.InvariantCulture);
            limit = int.Parse(next.Groups[2].Value, CultureInfo.InvariantCulture);
            asOf = next.Groups[3].Value;
        }

        Assert.Fail("the notes did not end");
        return seen;
    }

    private static async Task<List<JsonElement>> UnbudgetedAsync(NpgsqlDataSource postgres, CancellationToken ct, int limit, bool fullGraph = false) =>
        Rows(Parse(await DarlingMcpBlockingTools.GetDeadlockDetailPage(postgres, ServerName, limit: limit, full_graph: fullGraph, cancellationToken: ct)));

    private static string[] Raw(IEnumerable<JsonElement> rows) => rows.Select(r => r.GetRawText()).ToArray();

    [Fact]
    public async Task APageOverTheBudget_IsReadWholeThroughItsNotes_FromTheStartAndFromAnOffset()
    {
        await WithStoreAsync(40, 3000, async (postgres, ct) =>
        {
            var whole = await UnbudgetedAsync(postgres, ct, 40);
            Assert.Equal(Enumerable.Range(0, 40).Select(Victim), whole.Select(r => r.GetProperty("victim_process_id").GetString()!));

            var seen = await ReadAllAsync(postgres, ct, limit: 40, offset: 0, fullGraph: false);
            Assert.Equal(Raw(whole), Raw(seen));

            var later = await ReadAllAsync(postgres, ct, limit: 35, offset: 5, fullGraph: false);
            Assert.Equal(Raw(whole.Skip(5)), Raw(later));
        });
    }

    [Fact]
    public async Task APageAtAnOffset_HasTheProcessRowsThePageFromTheStartGaveThem()
    {
        await WithStoreAsync(10, 0, async (postgres, ct) =>
        {
            var whole = await UnbudgetedAsync(postgres, ct, 6);
            var page = Rows(Parse(await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, limit: 3, cancellationToken: ct, offset: 3)));
            Assert.Equal(Raw(whole.Skip(3)), Raw(page));
        });
    }

    [Fact]
    public async Task AGraphOverTheBudget_ComesBackWholeAndAlone_AndTheNoteReadsTheRest()
    {
        await WithStoreAsync(3, 40_000, async (postgres, ct) =>
        {
            var whole = await UnbudgetedAsync(postgres, ct, 3, fullGraph: true);
            var first = Rows(Parse(await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, limit: 3, full_graph: true, cancellationToken: ct)));
            Assert.Single(first);
            Assert.Equal(Raw(whole), Raw(await ReadAllAsync(postgres, ct, limit: 3, offset: 0, fullGraph: true)));
        });
    }

    [Fact]
    public async Task AnOffsetPastTheWindow_IsEmptyAndSaysSo()
    {
        await WithStoreAsync(3, 0, async (postgres, ct) =>
        {
            var past = Parse(await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, cancellationToken: ct, offset: 3));
            Assert.Equal("empty", past.GetProperty("status").GetString());
            Assert.Contains("past offset 3: the window holds 3", past.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }
}
