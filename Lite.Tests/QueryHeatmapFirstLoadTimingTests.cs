/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11264: lab timing of the server tab's Query Heatmap first load on a seeded store at two sizes. It prints labelled test data and asserts no
/// time. The tab calls <c>GetQueryHeatmapAsync</c> (the columns-start probe, then one aggregate over the window) and then the "Showing since"
/// banner probe, <c>GetQueryWindowFloorAsync</c>. It does not call the newest-bins read of #9965 (<c>GetQueryHeatmapCellsAsync</c>, the MCP read),
/// which is printed beside it so the two are told apart. Both tests run only when <c>PM_TIMING_HARNESS</c> is <c>1</c>: they seed a few
/// hundred thousand rows to be measured, and print through the test output.
/// </summary>
[Collection("timing")]
public sealed class QueryHeatmapFirstLoadTimingTests : IDisposable
{
    private const int ServerId = 11264;
    private const string ServerName = "FirstLoadServer";
    private static readonly DateTime End = new(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);

    private readonly ITestOutputHelper _output;
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly PendingSeedSession _seed;
    private long _nextId = 1;

    public QueryHeatmapFirstLoadTimingTests(ITestOutputHelper output)
    {
        _output = output;
        _tempDir = Path.Combine(Path.GetTempPath(), "HeatmapFirstLoad_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _seed = new PendingSeedSession(_duckDb);
    }

    public void Dispose()
    {
        _seed.Dispose();
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    /// <summary>Hours of data, with <paramref name="hashes"/> queries in every 5-minute step, each with a query text of about 600 characters.</summary>
    private async Task SeedAsync(DateTime from, DateTime to, int hashes)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var connection = await _seed.ConnectionAsync();
        using var readLock = _duckDb.AcquireReadLock();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, last_execution_time,
     delta_execution_count, delta_worker_time, delta_elapsed_time, query_text)
SELECT $6 + row_number() OVER (), g.t + INTERVAL 1 MINUTE, $1, $2, 'Alpha',
       '0xHM' || lpad(CAST(k AS VARCHAR), 5, '0'), '0xSH' || lpad(CAST(k AS VARCHAR), 5, '0'), g.t - INTERVAL 30 DAY,
       1 + (k % 50),
       (1 + (k % 50)) * CAST(2 * pow(10, k % 4) * 1000 AS BIGINT),
       (1 + (k % 50)) * CAST(2 * pow(10, k % 4) * 1000 AS BIGINT),
       'SELECT ' || CAST(k AS VARCHAR) || ' ' || repeat('/* padding for the text column */ ', 18)
FROM generate_series($3::TIMESTAMP, $4::TIMESTAMP - INTERVAL 5 MINUTE, INTERVAL 5 MINUTE) AS g(t)
CROSS JOIN generate_series(0, $5::BIGINT - 1) AS h(k)";
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = from });
        cmd.Parameters.Add(new DuckDBParameter { Value = to });
        cmd.Parameters.Add(new DuckDBParameter { Value = (long)hashes });
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId });
        _nextId += 10_000_000;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<List<double>> TimeAsync(int runs, Func<Task> body)
    {
        var times = new List<double>();
        for (var i = 0; i < runs; i++)
        {
            var sw = Stopwatch.StartNew();
            await body();
            times.Add(sw.Elapsed.TotalMilliseconds);
        }

        return times;
    }

    private static string Describe(List<double> times) =>
        $"first {times[0]:F0} ms, then min {times.Skip(1).Min():F0} / median {times.Skip(1).OrderBy(t => t).ElementAt((times.Count - 1) / 2):F0} ms";

    [Theory]
    [InlineData(250)]
    [InlineData(1000)]
    public async Task TabFirstLoadReads_AtTwoSizes_PrintTheirTimes(int hashesPerStep)
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11264: set PM_TIMING_HARNESS=1 to run it.");
        var from = End.AddHours(-24);
        await SeedAsync(from, End, hashesPerStep);
        _seed.Flush();
        var service = new LocalDataService(_duckDb);
        const int Runs = 6;

        long rows;
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync();
            using var count = connection.CreateCommand();
            count.CommandText = "SELECT COUNT(*) FROM query_stats";
            rows = Convert.ToInt64(await count.ExecuteScalarAsync());
        }

        var tab = await TimeAsync(Runs, () => service.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, 24, from, End, null));
        var banner = await TimeAsync(Runs, () => service.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStats, ServerId, from, End));
        var cells = await TimeAsync(Runs, () => service.GetQueryHeatmapCellsAsync(ServerId, HeatmapMetric.Duration, 24, asOfUtc: End));

        _output.WriteLine($"query_stats rows: {rows:N0}, hashes per 5-minute step: {hashesPerStep}");
        _output.WriteLine($"  tab read GetQueryHeatmapAsync (columns-start probe + aggregate): {Describe(tab)}");
        _output.WriteLine($"  banner probe GetQueryWindowFloorAsync(QueryStats):               {Describe(banner)}");
        _output.WriteLine($"  MCP read GetQueryHeatmapCellsAsync (not on the tab):            {Describe(cells)}");
    }

    /// <summary>
    /// #11264: the same tab read under DuckDB's JSON profiler at the two sizes: each operator's name, its time and the rows it returns, so the
    /// output says where the read's time goes and whether that grows with the stored rows. A read that runs several statements on one connection
    /// reports its last one, so the columns-start probe and the aggregate each print on their own connection.
    /// </summary>
    [Theory]
    [InlineData(250, 0)]
    [InlineData(250, 6)]
    [InlineData(1000, 0)]
    public async Task TabRead_AtTwoSizes_PrintsItsOperatorTimes(int hashesPerStep, int olderDays)
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11264: set PM_TIMING_HARNESS=1 to run it.");
        var from = End.AddHours(-24);
        await SeedAsync(from, End, hashesPerStep);
        if (olderDays > 0)
        {
            /* The same 24-hour window, with older days beside it that the read must not scan. */
            await SeedAsync(from.AddDays(-olderDays), from, hashesPerStep);
        }

        _seed.Flush();
        var service = new LocalDataService(_duckDb);
        await service.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, 24, from, End, null);

        var profileDir = Path.Combine(_tempDir, "profile");
        Directory.CreateDirectory(profileDir);
        var opened = 0;
        service.ConnectionOpened = connection =>
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"PRAGMA enable_profiling = 'json'; PRAGMA profiling_output = '{Path.Combine(profileDir, $"p{++opened}.json").Replace('\\', '/')}'";
            cmd.ExecuteNonQuery();
        };
        try
        {
            await service.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, 24, from, End, null);
        }
        finally
        {
            service.ConnectionOpened = null;
        }

        _output.WriteLine($"hashes per 5-minute step: {hashesPerStep}, older days stored beside the window: {olderDays}");
        foreach (var file in Directory.GetFiles(profileDir, "p*.json").OrderBy(f => f))
        {
            using var profile = System.Text.Json.JsonDocument.Parse(await File.ReadAllTextAsync(file, TestContext.Current.CancellationToken));
            _output.WriteLine($"  connection {Path.GetFileName(file)}: total {profile.RootElement.GetProperty("latency").GetDouble() * 1000:F0} ms");
            PrintOperators(profile.RootElement, 2);
        }
    }

    private void PrintOperators(System.Text.Json.JsonElement node, int depth)
    {
        if (node.TryGetProperty("operator_type", out var type) && type.GetString() is { Length: > 0 } name)
        {
            var time = node.TryGetProperty("operator_timing", out var t) ? t.GetDouble() * 1000 : 0;
            var rows = node.TryGetProperty("operator_cardinality", out var c) ? c.GetInt64() : 0;
            var scanned = node.TryGetProperty("operator_rows_scanned", out var s) ? s.GetInt64() : 0;
            _output.WriteLine($"{new string(' ', depth * 2)}{name}: {time:F0} ms, {rows:N0} rows out, {scanned:N0} scanned");
        }

        if (node.TryGetProperty("children", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                PrintOperators(child, depth + 1);
            }
        }
    }

    /// <summary>
    /// #11264: the post-collection CHECKPOINT used to hold the write lock for the whole statement, so every read that started inside it waited it
    /// out. Times the OLD lock (the write lock around the same statement, written inline here) and the NEW one (the product's
    /// <c>RunPostCollectionCheckpointAsync</c>, which takes the checkpoint lock) in alternating rounds on one store, each after one 5-minute step of
    /// new rows. Two reads start the moment the lock is held: Running Jobs (a table the step did not write) and the Query Heatmap (the table it
    /// did). Prints each round and the median and range of each mode, and asserts no time. With PM_TIMING_OUT set, the lines also go to that file.
    /// </summary>
    [Theory]
    [InlineData(250)]
    [InlineData(1000)]
    public async Task PostCollectionCheckpoint_OldWriteLockAgainstNewCheckpointLock_HoldAndTheReadsStartedInsideIt(int hashesPerStep)
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11264: set PM_TIMING_HARNESS=1 to run it.");
        var from = End.AddHours(-24);
        await SeedAsync(from, End, hashesPerStep);
        _seed.Flush();
        var service = new LocalDataService(_duckDb);
        var collector = new RemoteCollectorService(_duckDb, new ServerManager(_tempDir), new ScheduleManager(_tempDir));
        long rows;
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync();
            using var count = connection.CreateCommand();
            count.CommandText = "SELECT COUNT(*) FROM query_stats";
            rows = Convert.ToInt64(await count.ExecuteScalarAsync());
        }

        /* The first checkpoint after the seed writes the whole seed, so it is not a round. */
        Assert.True(await collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(60), CancellationToken.None));
        var soloJobs = await TimeAsync(4, () => service.ReadRunningJobsAsync(ServerId));
        var soloHeatmap = await TimeAsync(4, () => service.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, 24, from, End.AddHours(8), null));

        var report = new List<string>
        {
            $"KEEP: query_stats rows {rows:N0} (hashes per 5-minute step {hashesPerStep}), reads with no CHECKPOINT: Running Jobs {Describe(soloJobs)}, Query Heatmap {Describe(soloHeatmap)}",
        };
        var holds = new Dictionary<string, List<double>> { ["old"] = [], ["new"] = [] };
        var jobs = new Dictionary<string, List<double>> { ["old"] = [], ["new"] = [] };
        var heat = new Dictionary<string, List<double>> { ["old"] = [], ["new"] = [] };
        var jobsInside = new Dictionary<string, int> { ["old"] = 0, ["new"] = 0 };
        var heatInside = new Dictionary<string, int> { ["old"] = 0, ["new"] = 0 };
        const int RoundsPerMode = 4;
        for (var round = 0; round < 2 * RoundsPerMode; round++)
        {
            var mode = round % 2 == 0 ? "old" : "new";
            await SeedAsync(End.AddHours(1 + round), End.AddHours(1 + round).AddMinutes(5), hashesPerStep);
            _seed.Flush();

            var inside = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            long insideAt = 0, statementEnd = 0;
            Task checkpoint;
            if (mode == "old")
            {
                checkpoint = Task.Run(() =>
                {
                    using var writeLock = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(30));
                    insideAt = Stopwatch.GetTimestamp();
                    inside.SetResult();
                    using var conn = _duckDb.CreateConnection();
                    conn.Open();
                    using var cmd = conn.CreateCommand();
                    cmd.CommandText = "CHECKPOINT";
                    cmd.ExecuteNonQuery();
                    statementEnd = Stopwatch.GetTimestamp();
                });
            }
            else
            {
                collector.InsideCheckpointHoldForTests = () => { insideAt = Stopwatch.GetTimestamp(); inside.SetResult(); };
                checkpoint = Task.Run(async () =>
                {
                    Assert.True(await collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(60), CancellationToken.None));
                    statementEnd = Stopwatch.GetTimestamp();
                });
            }

            await inside.Task;
            long jobsEnd = 0, heatEnd = 0;
            var jobsRead = Task.Run(async () => { await service.ReadRunningJobsAsync(ServerId); jobsEnd = Stopwatch.GetTimestamp(); });
            var heatRead = Task.Run(async () => { await service.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, 24, from, End.AddHours(8), null); heatEnd = Stopwatch.GetTimestamp(); });
            await Task.WhenAll(jobsRead, heatRead, checkpoint);

            var hold = Stopwatch.GetElapsedTime(insideAt, statementEnd).TotalMilliseconds;
            var jobsMs = Stopwatch.GetElapsedTime(insideAt, jobsEnd).TotalMilliseconds;
            var heatMs = Stopwatch.GetElapsedTime(insideAt, heatEnd).TotalMilliseconds;
            holds[mode].Add(hold);
            jobs[mode].Add(jobsMs);
            heat[mode].Add(heatMs);
            if (jobsEnd < statementEnd) jobsInside[mode]++;
            if (heatEnd < statementEnd) heatInside[mode]++;
            report.Add($"KEEP:   round {round + 1} {mode}: hold {hold:F0} ms, Running Jobs read done {jobsMs:F0} ms after the lock was taken, Query Heatmap read done {heatMs:F0} ms after it");
        }

        collector.InsideCheckpointHoldForTests = null;
        foreach (var mode in new[] { "old", "new" })
        {
            report.Add($"KEEP: {mode} lock, {RoundsPerMode} rounds: hold {Spread(holds[mode])}, Running Jobs read finished {Spread(jobs[mode])} after the lock was taken ({jobsInside[mode]} of {RoundsPerMode} done before the hold ended), Query Heatmap read finished {Spread(heat[mode])} ({heatInside[mode]} of {RoundsPerMode} before the hold ended)");
        }

        foreach (var line in report)
        {
            _output.WriteLine(line);
        }

        if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } path)
        {
            File.AppendAllLines(path, report);
        }
    }

    private static string Spread(IEnumerable<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return $"median {sorted[(sorted.Count - 1) / 2]:F0} (range {sorted[0]:F0} to {sorted[^1]:F0})";
    }
}
