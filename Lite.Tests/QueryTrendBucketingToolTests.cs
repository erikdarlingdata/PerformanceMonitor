/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #7907: Lite's <c>get_query_trend</c> is bucketed and capped like the other trends. Lite collects query_stats every
/// minute, so one point per collection is about 1,440 points over the default day and about 10,000 over a week; the
/// points are gathered into buckets sized to the shared point budget, each summing the collections it holds, with
/// <c>bucket_minutes</c> naming a width. Run through the real tool over a real DuckDB.
/// </summary>
public sealed class QueryTrendBucketingToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "QueryTrendBucketSrv";
    private const string Database = "AppDb";
    private const string Hash = "0xBUCKETHASH";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;
    private long _nextId = 910000;

    public QueryTrendBucketingToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-querytrend-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(),
            ServerName = ServerName,
            IsEnabled = true,
        };
        _serverManager.AddServer(server);

        /* Derived, not stored -- seeding under a hardcoded id would write rows the tool looks past. */
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task ADayOfMinuteCollections_IsBucketedWithinTheBudget_AndEachPointSumsItsCollections()
    {
        var service = new LocalDataService(_duckDb);
        var asOf = new DateTime(2026, 11, 5, 12, 0, 0, DateTimeKind.Utc);
        /* One collection a minute for the whole 24-hour window, every one 10 executions and 10 ms of CPU. */
        var first = asOf.AddHours(-24).AddSeconds(30);
        await SeedQueriesAsync(first, count: 1440, stepMinutes: 1, executions: 10, cpuUs: 10_000);

        var root = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
            service, _serverManager, Hash, Database, ServerName, 24, asOf.ToString("o"))).RootElement;

        Assert.False(root.TryGetProperty("status", out _), root.GetRawText());
        Assert.True(root.TryGetProperty("bucket_minutes", out var width) && width.ValueKind == JsonValueKind.Number,
            "the answer names no bucket width: " + root.GetProperty("bucket").GetRawText());
        Assert.True(width.GetInt32() > 1, "a day of one-minute collections cannot be served one point per collection");
        var points = root.GetProperty("trend").EnumerateArray().ToList();
        Assert.True(points.Count <= 200, $"{points.Count} points is over the 200-point target");
        Assert.Equal(points.Count, root.GetProperty("data_points").GetInt32());

        /* The deltas are summed per bucket and the averages weighted by executions, so every point reads 1 ms a run. */
        Assert.Equal(14_400, points.Sum(p => p.GetProperty("execution_count").GetInt64()));
        Assert.Equal(1440, points.Sum(p => p.GetProperty("collection_count").GetInt64()));
        Assert.All(points, p =>
        {
            Assert.Equal(p.GetProperty("collection_count").GetInt64() * 10, p.GetProperty("execution_count").GetInt64());
            Assert.Equal(p.GetProperty("collection_count").GetInt64() * 10.0, p.GetProperty("cpu_ms").GetDouble(), 3);
            Assert.Equal(1.0, p.GetProperty("avg_cpu_ms").GetDouble(), 3);
            Assert.Equal("0xPLAN", p.GetProperty("query_plan_hash").GetString());
            Assert.Equal(1, p.GetProperty("plan_count").GetInt32());
        });

        /* The first point sits at the window's start, and effective_start is the first collection the store held. */
        Assert.Equal(DateTime.SpecifyKind(asOf.AddHours(-24), DateTimeKind.Utc).ToString("o"), points[0].GetProperty("collection_time").GetString());
        Assert.Equal(DateTime.SpecifyKind(first, DateTimeKind.Utc).ToString("o"), root.GetProperty("effective_start").GetString());
        Assert.Contains("bucket", root.GetProperty("aggregate_note").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnHourOfMinuteCollections_KeepsOnePointPerCollection()
    {
        var service = new LocalDataService(_duckDb);
        var asOf = new DateTime(2026, 11, 5, 12, 0, 0, DateTimeKind.Utc);
        var first = asOf.AddHours(-1).AddSeconds(30);
        await SeedQueriesAsync(first, count: 60, stepMinutes: 1, executions: 2, cpuUs: 4_000);

        var root = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
            service, _serverManager, Hash, Database, ServerName, 1, asOf.ToString("o"))).RootElement;

        Assert.False(root.TryGetProperty("status", out _), root.GetRawText());
        Assert.True(root.TryGetProperty("bucket_minutes", out var width) && width.ValueKind == JsonValueKind.Number,
            "the answer names no bucket width: " + root.GetProperty("bucket").GetRawText());
        Assert.Equal(1, width.GetInt32());
        Assert.Equal("1 minute", root.GetProperty("bucket").GetString());
        var points = root.GetProperty("trend").EnumerateArray().ToList();
        Assert.Equal(60, points.Count);
        Assert.All(points, p =>
        {
            Assert.Equal(1, p.GetProperty("collection_count").GetInt64());
            Assert.Equal(2, p.GetProperty("execution_count").GetInt64());
            Assert.Equal(2.0, p.GetProperty("avg_cpu_ms").GetDouble(), 3);
        });
    }

    /// <summary>#13856: a point of a few microseconds is not sent as 0.</summary>
    [Fact]
    public async Task APointOfAFewMicroseconds_IsNotZero()
    {
        var asOf = new DateTime(2026, 11, 5, 12, 0, 0, DateTimeKind.Utc);
        await SeedQueriesAsync(asOf.AddMinutes(-30), count: 1, stepMinutes: 1, executions: 1, cpuUs: 2);

        var root = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
            new LocalDataService(_duckDb), _serverManager, Hash, Database, ServerName, 1, asOf.ToString("o"))).RootElement;
        var point = Assert.Single(root.GetProperty("trend").EnumerateArray());
        Assert.Equal(0.002, point.GetProperty("cpu_ms").GetDouble(), 9);
        Assert.Equal(0.004, point.GetProperty("elapsed_ms").GetDouble(), 9);
        Assert.Equal(0.002, point.GetProperty("avg_cpu_ms").GetDouble(), 9);
        Assert.Equal(0.004, point.GetProperty("avg_elapsed_ms").GetDouble(), 9);
    }

    /// <summary>
    /// <c>bucket_minutes</c> names a width the way the sibling trends take it, and a width that would put the answer over
    /// the read's cap is refused with the narrowest width that fits. Reached by reflection so this test builds against a
    /// tool that does not have the parameter yet, and fails there by assertion.
    /// </summary>
    [Fact]
    public async Task ANamedWidth_IsServed_AndOneOverTheCapIsRefused()
    {
        var service = new LocalDataService(_duckDb);
        var asOf = new DateTime(2026, 11, 5, 12, 0, 0, DateTimeKind.Utc);
        var first = asOf.AddHours(-24).AddSeconds(30);
        await SeedQueriesAsync(first, count: 288, stepMinutes: 5, executions: 5, cpuUs: 5_000);

        var method = typeof(McpQueryTools).GetMethod(nameof(McpQueryTools.GetQueryTrend), BindingFlags.Public | BindingFlags.Static)!;
        var parameters = method.GetParameters();
        Assert.True(parameters.Any(p => p.Name == "bucket_minutes"),
            "get_query_trend takes no bucket_minutes; it has: " + string.Join(", ", parameters.Select(p => p.Name)));

        var hourly = JsonDocument.Parse(await Invoke(method, service, 24, asOf, bucketMinutes: 60)).RootElement;
        Assert.False(hourly.TryGetProperty("status", out _), hourly.GetRawText());
        Assert.Equal(60, hourly.GetProperty("bucket_minutes").GetInt32());
        Assert.Equal("1 hour", hourly.GetProperty("bucket").GetString());
        var points = hourly.GetProperty("trend").EnumerateArray().ToList();
        Assert.InRange(points.Count, 24, 25);
        Assert.Equal(288, points.Sum(p => p.GetProperty("collection_count").GetInt64()));
        Assert.Equal(1440, points.Sum(p => p.GetProperty("execution_count").GetInt64()));

        /* One-minute points over a week are about 10,000: over the cap, so the width is refused, never widened. */
        var refused = JsonDocument.Parse(await Invoke(method, service, 168, asOf, bucketMinutes: 1)).RootElement;
        Assert.Equal("invalid", refused.GetProperty("status").GetString());
        Assert.Contains("bucket_minutes", refused.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #8812: a week at the default width stays inside the 32,768-byte response budget (the shared 200-point target put 169 hourly
    /// points, about 56 KB, on the wire), and a width the caller names that is still over it is cut to the newest whole points that fit (the
    /// oldest are left off, the rest stay oldest first), with <c>budget_truncated</c> and a <c>budget_note</c> that names the width that reads the whole window.
    /// </summary>
    [Fact]
    public async Task AWeekAtTheDefaultWidth_FitsTheResponseBudget_AndANamedWidthOverItIsCutAndSaysSo()
    {
        var service = new LocalDataService(_duckDb);
        var asOf = new DateTime(2026, 11, 5, 12, 0, 0, DateTimeKind.Utc);
        var first = asOf.AddHours(-168).AddSeconds(30);
        await SeedQueriesAsync(first, count: 168 * 12, stepMinutes: 5, executions: 10, cpuUs: 10_000);

        var whole = await McpQueryTools.GetQueryTrend(service, _serverManager, Hash, Database, ServerName, 168, asOf.ToString("o"));
        var wholeRoot = JsonDocument.Parse(whole).RootElement;
        Assert.False(wholeRoot.TryGetProperty("status", out _), whole);
        Assert.True(System.Text.Encoding.UTF8.GetByteCount(whole) <= PerformanceMonitor.Common.McpResponseBudget.DefaultBytes,
            $"a week at the default width answered {System.Text.Encoding.UTF8.GetByteCount(whole):N0} bytes");
        Assert.False(wholeRoot.TryGetProperty("budget_truncated", out var wholeCut) && wholeCut.ValueKind == JsonValueKind.True, whole);
        Assert.Equal(168 * 12, wholeRoot.GetProperty("trend").EnumerateArray().Sum(p => p.GetProperty("collection_count").GetInt64()));

        /* Hourly points over a week are 169, inside the 750-point cap and over the byte budget. */
        var cut = await McpQueryTools.GetQueryTrend(service, _serverManager, Hash, Database, ServerName, 168, asOf.ToString("o"), bucket_minutes: 60);
        var cutRoot = JsonDocument.Parse(cut).RootElement;
        Assert.False(cutRoot.TryGetProperty("status", out _), cut);
        Assert.True(System.Text.Encoding.UTF8.GetByteCount(cut) <= PerformanceMonitor.Common.McpResponseBudget.DefaultBytes,
            $"a named hourly width over a week answered {System.Text.Encoding.UTF8.GetByteCount(cut):N0} bytes");
        Assert.True(cutRoot.GetProperty("budget_truncated").GetBoolean(), cut);
        var points = cutRoot.GetProperty("trend").EnumerateArray().ToList();
        Assert.InRange(points.Count, 20, 168);
        Assert.Equal(points.Count, cutRoot.GetProperty("data_points").GetInt32());

        /* The newest point of the window (its last hour) is in the reply, and the window's oldest (its start) is the one left off. */
        var oldestStamp = DateTime.SpecifyKind(asOf.AddHours(-168), DateTimeKind.Utc).ToString("o");
        Assert.Equal(DateTime.SpecifyKind(asOf.AddHours(-1), DateTimeKind.Utc).ToString("o"), points[^1].GetProperty("collection_time").GetString());
        Assert.NotEqual(oldestStamp, points[0].GetProperty("collection_time").GetString());

        var note = cutRoot.GetProperty("budget_note").GetString()!;
        Assert.Contains("response budget", note, StringComparison.Ordinal);
        Assert.Contains($"only {points.Count:N0} fit", note, StringComparison.Ordinal);
        var firstStamp = DateTime.Parse(points[0].GetProperty("collection_time").GetString()!, null, System.Globalization.DateTimeStyles.RoundtripKind);
        Assert.Contains($"first point returned is at {firstStamp:yyyy-MM-dd'T'HH:mm:ss}Z", note, StringComparison.Ordinal);
        var named = int.Parse(System.Text.RegularExpressions.Regex.Match(note, @"bucket_minutes (\d+)").Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture);
        Assert.True(PerformanceMonitor.Common.TrendBuckets.PointsFor(168 * 60, named, 1) <= points.Count, note);

        /* Following the note's as_of reads the points before the first one returned, and repeating it reaches the window's oldest point. */
        var reachedOldest = false;
        var asOfToRead = asOf.ToString("o");
        for (var page = 0; page < 12 && !reachedOldest; page++)
        {
            var pageRoot = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
                service, _serverManager, Hash, Database, ServerName, 168, asOfToRead, bucket_minutes: 60)).RootElement;
            var pageStamps = pageRoot.GetProperty("trend").EnumerateArray().Select(p => p.GetProperty("collection_time").GetString()!).ToList();
            if (pageStamps.Contains(oldestStamp, StringComparer.Ordinal))
            {
                reachedOldest = true;
                break;
            }

            var next = System.Text.RegularExpressions.Regex.Match(pageRoot.GetProperty("budget_note").GetString()!, @"set as_of to (\S+Z) to read the points before it");
            Assert.True(next.Success, pageRoot.GetRawText());
            asOfToRead = next.Groups[1].Value;
        }

        Assert.True(reachedOldest, "following the note's as_of never reached the window's oldest point");
    }

    /// <summary>
    /// The buckets are cut on the shared grid from <see cref="PerformanceMonitor.Common.TrendBuckets.OriginSql"/>, and
    /// only the first point is moved: an <c>as_of</c> off a boundary puts the window's start inside a grid bucket, and
    /// that bucket is stamped at the window's start, as every bucketed trend stamps its first point, while the rest
    /// stay on the grid. Without the clamp the first point would be stamped before the window it answers for.
    /// </summary>
    [Fact]
    public async Task AnAsOfOffTheGrid_StampsTheFirstPointAtTheWindowStart_AndTheRestOnTheGrid()
    {
        var service = new LocalDataService(_duckDb);
        /* 12:17, so a 4-hour window starts at 08:17: inside the 08:00 hourly bucket, 43 minutes before 09:00. */
        var asOf = new DateTime(2026, 11, 5, 12, 17, 0, DateTimeKind.Utc);
        var windowStart = asOf.AddHours(-4);
        var first = windowStart.AddSeconds(30);
        await SeedQueriesAsync(first, count: 240, stepMinutes: 1, executions: 3, cpuUs: 3_000);

        var root = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
            service, _serverManager, Hash, Database, ServerName, 4, asOf.ToString("o"), bucket_minutes: 60)).RootElement;

        Assert.False(root.TryGetProperty("status", out _), root.GetRawText());
        Assert.Equal(60, root.GetProperty("bucket_minutes").GetInt32());
        var points = root.GetProperty("trend").EnumerateArray().ToList();
        var stamps = points.Select(p => DateTime.Parse(p.GetProperty("collection_time").GetString()!, null, System.Globalization.DateTimeStyles.RoundtripKind)).ToList();

        /* 08:17 (clamped from the 08:00 grid line), then 09:00, 10:00, 11:00 and 12:00 on the grid. */
        Assert.Equal(DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified), stamps[0]);
        Assert.Equal(new DateTime(2026, 11, 5, 9, 0, 0), stamps[1]);
        Assert.Equal(new DateTime(2026, 11, 5, 12, 0, 0), stamps[^1]);
        Assert.Equal(5, points.Count);
        Assert.All(stamps, s => Assert.True(s >= DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified), $"{s:o} is stamped before the window's start"));

        /* The cut is on the grid: the clamped first bucket holds the 43 collections from 08:17 to 08:59, the second a full hour. */
        Assert.Equal(43, points[0].GetProperty("collection_count").GetInt64());
        Assert.Equal(60, points[1].GetProperty("collection_count").GetInt64());
        Assert.Equal(17, points[^1].GetProperty("collection_count").GetInt64());
        Assert.Equal(DateTime.SpecifyKind(first, DateTimeKind.Utc).ToString("o"), root.GetProperty("effective_start").GetString());
    }

    private async Task<string> Invoke(MethodInfo method, LocalDataService service, int hoursBack, DateTime asOf, int bucketMinutes)
    {
        var args = method.GetParameters().Select(p => p.Name switch
        {
            "dataService" => (object?)service,
            "serverManager" => _serverManager,
            "query_hash" => Hash,
            "database_name" => Database,
            "server_name" => ServerName,
            "hours_back" => hoursBack,
            "as_of" => asOf.ToString("o"),
            "bucket_minutes" => bucketMinutes,
            _ => p.HasDefaultValue ? p.DefaultValue : null,
        }).ToArray();
        return await (Task<string>)method.Invoke(null, args)!;
    }

    /// <summary>
    /// <paramref name="count"/> <c>query_stats</c> rows, one every <paramref name="stepMinutes"/> from <paramref name="firstUtc"/>, in ONE
    /// statement (#8754). One INSERT per row cost a commit each: 1,440 of them took 118 s in the release run for a read that takes
    /// milliseconds. The rows are the same ones, so the tool reads the same store.
    /// </summary>
    private async Task SeedQueriesAsync(DateTime firstUtc, int count, int stepMinutes, long executions, long cpuUs)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_hash, sql_handle, query_plan_hash, last_execution_time, delta_execution_count,
     delta_worker_time, delta_elapsed_time, min_dop, max_dop, query_text)
SELECT CAST($1 AS BIGINT) + i, CAST($2 AS TIMESTAMP) + to_minutes(CAST(i * $3 AS BIGINT)), $4, $5, $6, $7, '0xSQLH', '0xPLAN',
       CAST($2 AS TIMESTAMP) + to_minutes(CAST(i * $3 AS BIGINT)), $8, $9, $10, 1, 1, 'SELECT * FROM Orders'
FROM range(CAST($11 AS BIGINT)) t(i)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId);
        P(DateTime.SpecifyKind(firstUtc, DateTimeKind.Unspecified));
        P((long)stepMinutes);
        P(_serverId);
        P(ServerName);
        P(Database);
        P(Hash);
        P(executions);
        P(cpuUs);
        P(cpuUs * 2);
        P((long)count);
        await cmd.ExecuteNonQueryAsync();
        _nextId += count;
    }
}
