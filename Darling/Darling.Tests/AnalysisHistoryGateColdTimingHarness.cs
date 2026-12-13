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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: the cold cost of the analysis history gate. It seeds a store with many chunks (the old ones compressed), then times the
/// gate's statement on a brand new backend each run, interleaved: the unbounded statement the gate ran before, the bounded probe as
/// the gate runs it, and the bounded probe without its plan-mode setting. Each run is an EXPLAIN ANALYZE, so planning and execution
/// come out apart. It seeds a large store, so it does nothing unless PM_TIMING_HARNESS=1. The reading goes to the test output and,
/// when PM_TIMING_OUT names a file, to it.
/// </summary>
/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
   It runs in the timing collection, alone, and only when PM_TIMING_HARNESS=1. */
[Collection("timing")]
public sealed class AnalysisHistoryGateColdTimingHarness
{
    private const int Runs = 9;
    private const int HistoryDays = 60;

    [Fact]
    public async Task TheGateStatement_OnAColdBackend_PlansAndRunsFasterBounded_OnAStoreOfManyChunks()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 (and DARLING_TEST_PG) to run the #11356 timing harness.");
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        void Say(string line)
        {
            report.AppendLine(line);
            Console.WriteLine(line);
        }

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await GateStore.BuildAsync(scratch, ct);
        var now = LiveClock.Now();

        var tables = new[] { ("wait_stats", 11356100, MonitoredEngineKind.SqlServer), ("pg_database_stats", 11356101, MonitoredEngineKind.Postgres) };
        foreach (var (table, serverId, _) in tables)
        {
            /* Two servers' rows, so the server filter has something to skip, at the collectors' one-minute cadence. */
            await GateStore.SeedAsync(connection, table, serverId, now.AddDays(-HistoryDays), now, 1, ct);
            await GateStore.SeedAsync(connection, table, serverId + 1000, now.AddDays(-HistoryDays), now, 1, ct);
        }

        await GateStore.CompressOlderThanAsync(connection, now.AddDays(-2), ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var service = new DarlingAnalysisService(postgres);
        var lower = now - DarlingAnalysisService.HistoryGateRange(service.MinimumDataHours, TimeSpan.FromHours(4));
        var freshCs = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = false }.ConnectionString;

        foreach (var (table, serverId, kind) in tables)
        {
            var engine = service.EngineFor(kind);
            var chunks = await GateStore.ChunksAsync(connection, table, ct);
            Say($"{table}: {chunks.Count} chunks, {chunks.Count(c => c.Compressed)} compressed");

            var variants = new (string Name, string Sql, bool Bounded, bool SetMode)[]
            {
                ("unbounded (before)", engine.DataSpanSql, false, false),
                ("bounded + plan mode (shipped)", engine.BoundedDataSpanSql, true, true),
                ("bounded, no plan mode", engine.BoundedDataSpanSql, true, false),
            };
            var planning = variants.ToDictionary(v => v.Name, _ => new List<double>());
            var execution = variants.ToDictionary(v => v.Name, _ => new List<double>());
            var wall = variants.ToDictionary(v => v.Name, _ => new List<double>());

            for (var run = 0; run < Runs; run++)
            {
                foreach (var variant in variants)
                {
                    await using var fresh = new NpgsqlConnection(freshCs);
                    await fresh.OpenAsync(ct);
                    var watch = Stopwatch.StartNew();
                    var (planMs, execMs) = await ExplainAnalyzeAsync(fresh, variant.Sql, serverId, now, variant.Bounded ? lower : null, variant.SetMode, ct);
                    watch.Stop();
                    planning[variant.Name].Add(planMs);
                    execution[variant.Name].Add(execMs);
                    wall[variant.Name].Add(watch.Elapsed.TotalMilliseconds);
                }
            }

            foreach (var variant in variants)
            {
                Say($"  {variant.Name}: planning {Describe(planning[variant.Name])} ms, execution {Describe(execution[variant.Name])} ms, round trip {Describe(wall[variant.Name])} ms");
            }
        }

        if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outPath)
            await File.WriteAllTextAsync(outPath, report.ToString(), ct);
    }

    private static string Describe(List<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return string.Create(CultureInfo.InvariantCulture, $"median {sorted[sorted.Count / 2]:F1} (range {sorted[0]:F1} to {sorted[^1]:F1})");
    }

    private static async Task<(double Planning, double Execution)> ExplainAnalyzeAsync(
        NpgsqlConnection connection, string sql, int serverId, DateTime windowEnd, DateTime? lower, bool setMode, CancellationToken ct)
    {
        await using var batch = new NpgsqlBatch(connection) { Timeout = 300 };
        if (setMode)
        {
            batch.BatchCommands.Add(new NpgsqlBatchCommand(DarlingAnalysisService.BoundedProbePlanModeSql));
        }

        var explain = new NpgsqlBatchCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql);
        explain.Parameters.AddWithValue(serverId);
        explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
        if (lower is { } bound)
        {
            explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(bound, DateTimeKind.Unspecified));
        }

        batch.BatchCommands.Add(explain);
        await using var reader = await batch.ExecuteReaderAsync(ct);
        if (reader.FieldCount == 0)
        {
            await reader.NextResultAsync(ct);
        }

        await reader.ReadAsync(ct);
        using var plan = JsonDocument.Parse(reader.GetString(0));
        var root = plan.RootElement[0];
        return (root.GetProperty("Planning Time").GetDouble(), root.GetProperty("Execution Time").GetDouble());
    }
}
