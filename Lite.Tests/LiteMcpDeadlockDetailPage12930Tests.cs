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
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12930: Lite's <c>get_deadlock_detail</c> holds a page to the response budget, and following each cut note reads every
/// deadlock once, in order.
/// </summary>
public sealed class LiteMcpDeadlockDetailPage12930Tests : IDisposable
{
    private const string ServerName = "DeadlockPageServer";

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public LiteMcpDeadlockDetailPage12930Tests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "DeadlockPage_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "tool.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
        _serverManager = new ServerManager(_tempDir);
        var connection = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(connection);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(connection));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static string Victim(int i) => "victim" + i.ToString(CultureInfo.InvariantCulture);

    private async Task SeedAsync(int deadlocks)
    {
        var newest = new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond).AddMinutes(-10);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        for (var i = 0; i < deadlocks; i++)
        {
            using var command = connection.CreateCommand();
            command.CommandText = @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1, $2, $3, $4, $5, $6, 'DELETE FROM Posts', $7)";
            /* Pairs share one deadlock_time, so only collection_time orders them. */
            foreach (var value in new object[] { (long)(i + 1), newest.AddSeconds(-i), _serverId, ServerName, newest.AddMinutes(-(i / 2)), Victim(i), $"<deadlock id=\"{i}\"><!--{new string('x', 3000)}--></deadlock>" })
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    private static JsonElement Parse(string json)
    {
        Assert.False(McpHelpers.IsErrorEnvelope(json), json[..Math.Min(json.Length, 400)]);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private async Task<List<string>> ReadAllAsync(int limit, int offset)
    {
        var seen = new List<string>();
        string? asOf = null;
        for (var calls = 0; calls < 60; calls++)
        {
            var json = await McpBlockingTools.GetDeadlockDetail(_service, _serverManager, ServerName, limit: limit, as_of: asOf, offset: offset);
            Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, McpResponseBudget.DefaultBytes);
            var page = Parse(json);
            var rows = page.GetProperty("deadlocks").EnumerateArray().ToList();
            Assert.NotEmpty(rows);
            Assert.Equal(rows.Count, page.GetProperty("deadlocks_returned").GetInt32());
            seen.AddRange(rows.Select(r => r.GetProperty("victim_process_id").GetString()!));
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

    [Fact]
    public async Task APageOverTheBudget_IsReadWholeThroughItsNotes_FromTheStartAndFromAnOffset()
    {
        await SeedAsync(40);
        Assert.Equal(Enumerable.Range(0, 40).Select(Victim), await ReadAllAsync(40, 0));
        Assert.Equal(Enumerable.Range(5, 35).Select(Victim), await ReadAllAsync(35, 5));
    }

    [Fact]
    public async Task AnOffsetPastTheWindow_IsEmptyAndSaysSo()
    {
        await SeedAsync(3);
        var past = Parse(await McpBlockingTools.GetDeadlockDetail(_service, _serverManager, ServerName, offset: 3));
        Assert.Equal("empty", past.GetProperty("status").GetString());
        Assert.Contains("past offset 3: the window holds 3", past.GetProperty("message").GetString(), StringComparison.Ordinal);
    }
}
