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
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: the timing harness for the query facts read of the hourly host rollup's middle hours, on dev's narrow unique index against the widened one.
/// It seeds one server's rollup (a month of hours), builds the wide index beside the narrow one, vacuums, and interleaves the two: each run takes a fresh
/// connection, hides the index it is not measuring from the planner (a flag in the catalog, flipped between runs), and reads the statement once timed and once
/// under EXPLAIN (ANALYZE, BUFFERS). It prints the median and range of the wall clock and of the blocks each statement touched, the plan each variant takes
/// when nothing is turned off, then drops the wide index and runs the swap with a log that holds each step's time. It asserts nothing about time, and does
/// nothing unless PM_TIMING_HARNESS=1. The reading goes to the test output and, when PM_TIMING_OUT names a file, to it.
/// </summary>
/* #1776 own-store: this class mints its own scratch database through ScratchPostgres. It runs in the timing collection, alone, and only when PM_TIMING_HARNESS=1. */
[Collection("timing")]
public sealed class QueryStatsHostHourlyWideIndexTimingHarness
{
    private static string Env(string name, string fallback) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } v ? v : fallback;

    private sealed class ListLogger : ILogger
    {
        public List<string> Lines { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add(logLevel + ": " + formatter(state, exception));
    }

    private static readonly Regex RootBuffers = new(@"Buffers: shared hit=(\d+)(?: read=(\d+))?", RegexOptions.CultureInvariant);
    private static readonly Regex Execution = new(@"Execution Time: ([\d.]+) ms", RegexOptions.CultureInvariant);

    private static string Summary(IReadOnlyList<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        var median = sorted.Count % 2 == 1 ? sorted[sorted.Count / 2] : (sorted[(sorted.Count / 2) - 1] + sorted[sorted.Count / 2]) / 2;
        return string.Create(CultureInfo.InvariantCulture, $"median {median:F1}, range {sorted[0]:F1} to {sorted[^1]:F1}");
    }

    [Fact]
    public async Task TheQueryFactsRead_OnTheNarrowIndexAndTheWideOne_InterleavedOnAFreshConnection()
    {
        Assert.SkipUnless(Env("PM_TIMING_HARNESS", "") == "1", "Set PM_TIMING_HARNESS=1 (and DARLING_TEST_PG) to run the #11356 timing harness.");
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        void Say(string line)
        {
            report.AppendLine(line);
            Console.WriteLine(line);
        }

        var hours = int.Parse(Env("PM_HARNESS_HOURS", "720"), CultureInfo.InvariantCulture);
        var keys = int.Parse(Env("PM_HARNESS_KEYS", "3000"), CultureInfo.InvariantCulture);
        var runs = int.Parse(Env("PM_HARNESS_RUNS", "9"), CultureInfo.InvariantCulture);
        var (scratch, c) = await QueryStatsHostHourlyWideIndexLiveTests.OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;

        var watch = Stopwatch.StartNew();
        await QueryStatsHostHourlyWideIndexLiveTests.SeedRollupAsync(c, hours, keys, ct);
        Say($"seeded {hours} hours x {keys} keys in {watch.ElapsedMilliseconds} ms");
        var spec = QueryStoreBackgroundIndexes.HostHourlyUnique;
        watch.Restart();
        await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(c, spec.PlainCreateSql, ct);
        Say($"wide index built beside the narrow one in {watch.ElapsedMilliseconds} ms");
        await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(c, "VACUUM (ANALYZE) collect.query_stats_host_hourly", ct);
        await using (var sizes = new NpgsqlCommand(@"
SELECT pg_relation_size('collect.query_stats_host_hourly'), pg_relation_size('collect.ux_query_stats_host_hourly'), pg_relation_size('collect.ux_query_stats_host_hourly_wide'),
       (SELECT count(*) FROM collect.query_stats_host_hourly)", c))
        await using (var reader = await sizes.ExecuteReaderAsync(ct))
        {
            await reader.ReadAsync(ct);
            Say($"heap {reader.GetInt64(0) / 1048576} MB, narrow index {reader.GetInt64(1) / 1048576} MB, wide index {reader.GetInt64(2) / 1048576} MB, {reader.GetInt64(3)} rows");
        }

        /* The index the first widening built (five INCLUDE columns), built and dropped for its size alone, so the planned list's cost is read against it. */
        watch.Restart();
        await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(c, @"
CREATE UNIQUE INDEX CONCURRENTLY ux_query_stats_host_hourly_five ON collect.query_stats_host_hourly (server_id, bucket, database_name, query_hash, host_object_name)
INCLUDE (total_spills, max_dop, total_executions, total_cpu_us, raw_rows) NULLS NOT DISTINCT", ct);
        var fiveBuildMs = watch.ElapsedMilliseconds;
        await using (var fiveSize = new NpgsqlCommand("SELECT pg_relation_size('collect.ux_query_stats_host_hourly_five')", c))
        {
            Say($"five-column index {Convert.ToInt64(await fiveSize.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) / 1048576} MB, built beside the narrow one in {fiveBuildMs} ms");
        }

        await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(c, "DROP INDEX collect.ux_query_stats_host_hourly_five", ct);

        var statements = new[]
        {
            ("query facts", PgFactCollector.QueryStatsHostHourlySql),
            ("bad actor", PgFactCollector.BadActorHostHourlySql),
        };
        var pooled = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = false }.ConnectionString;
        var results = new Dictionary<string, (List<double> Wall, List<double> Blocks, List<double> Execute)>();
        foreach (var (name, _) in statements)
        {
            results[name + " narrow"] = ([], [], []);
            results[name + " wide"] = ([], [], []);
        }

        async Task OnlyAsync(string variant)
        {
            var hide = variant == "narrow" ? "collect.ux_query_stats_host_hourly_wide" : "collect.ux_query_stats_host_hourly";
            var show = variant == "narrow" ? "collect.ux_query_stats_host_hourly" : "collect.ux_query_stats_host_hourly_wide";
            await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(c, $"UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{hide}'::regclass; UPDATE pg_index SET indisvalid = true WHERE indexrelid = '{show}'::regclass", ct);
        }

        for (var run = 0; run < runs; run++)
        {
            foreach (var variant in run % 2 == 0 ? new[] { "narrow", "wide" } : new[] { "wide", "narrow" })
            {
                await OnlyAsync(variant);
                await using var fresh = new NpgsqlConnection(pooled);
                await fresh.OpenAsync(ct);
                await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(fresh, "SET search_path = " + PgSchemaGenerator.SearchPath, ct);
                /* The collector's own setting (FactReadParallelSettingsSql), taken for the session because the timed read runs outside a transaction. */
                await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(fresh, "SET parallel_tuple_cost = 0.02", ct);

                foreach (var (name, statement) in statements)
                {
                    var clock = Stopwatch.StartNew();
                    await using (var command = new NpgsqlCommand(statement, fresh) { CommandTimeout = 600 })
                    {
                        command.Parameters.AddRange(QueryStatsHostHourlyWideIndexLiveTests.WindowParameters(statement));
                        await using var reader = await command.ExecuteReaderAsync(ct);
                        while (await reader.ReadAsync(ct))
                        {
                        }
                    }

                    var wall = clock.Elapsed.TotalMilliseconds;
                    var plan = await QueryStatsHostHourlyWideIndexLiveTests.PlanAsync(fresh, statement, onlyTheIndexScans: false, ct);
                    var buffers = RootBuffers.Match(plan);
                    var blocks = long.Parse(buffers.Groups[1].Value, CultureInfo.InvariantCulture) + (buffers.Groups[2].Success ? long.Parse(buffers.Groups[2].Value, CultureInfo.InvariantCulture) : 0);
                    var execute = double.Parse(Execution.Match(plan).Groups[1].Value, CultureInfo.InvariantCulture);
                    var key = name + " " + variant;
                    results[key].Wall.Add(wall);
                    results[key].Blocks.Add(blocks);
                    results[key].Execute.Add(execute);
                    Say(string.Create(CultureInfo.InvariantCulture, $"run {run + 1} {key}: wall {wall:F1} ms, explain execution {execute:F1} ms, blocks {blocks}"));
                }
            }
        }

        foreach (var (variant, r) in results)
        {
            Say($"{variant}, {runs} runs: wall ms {Summary(r.Wall)}; explain execution ms {Summary(r.Execute)}; blocks {Summary(r.Blocks)}");
        }

        foreach (var variant in new[] { "narrow", "wide" })
        {
            await OnlyAsync(variant);
            foreach (var (name, statement) in statements)
            {
                var plan = await QueryStatsHostHourlyWideIndexLiveTests.PlanAsync(c, statement, onlyTheIndexScans: false, ct);
                foreach (var line in plan.Split('\n').Where(l => l.Contains("Scan", StringComparison.Ordinal) && l.Contains("query_stats_host_hourly", StringComparison.Ordinal)).Take(4))
                {
                    Say($"{name} {variant} plan: {line.Trim()}");
                }
            }
        }

        /* Back to the state before the swap: the narrow index alone, valid. Then the swap runs as the service runs it, with a log. */
        await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(c, $"UPDATE pg_index SET indisvalid = true WHERE indexrelid = 'collect.ux_query_stats_host_hourly'::regclass", ct);
        await QueryStatsHostHourlyWideIndexLiveTests.ExecAsync(c, spec.PlainDropSql, ct);
        var logger = new ListLogger();
        watch.Restart();
        await QueryStoreBackgroundIndexes.EnsureAsync(c, spec, logger, ct);
        Say($"swap total (wall) {watch.ElapsedMilliseconds} ms");
        foreach (var line in logger.Lines)
        {
            Say("swap log: " + line);
        }

        if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outPath)
        {
            await File.WriteAllTextAsync(outPath, report.ToString(), ct);
        }
    }
}
