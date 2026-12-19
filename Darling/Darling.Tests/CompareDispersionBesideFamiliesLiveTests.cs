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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10454: an on-demand <c>compare_analysis</c> starts its baseline lookups beside the family stage, one per metric the
/// engine has a baseline in, and ends them with the family stage's deadline. The baselines are real: 31 days of the raw
/// series the CPU, read latency and write latency baselines read, seeded on a scratch store. The session-count baseline
/// reads a continuous aggregate a migrated store does not build, so no fact here is measured in it, and its lookup is
/// dropped whatever it answers. The facts come from a stand-in collector, so each window's keys are known. A compute is held by <see cref="PgBaselineProvider.BeforeCompute"/>, and the budget's end is
/// a token the test fires by hand. No assert waits on a clock: <see cref="Limit"/> only bounds a run that hangs.
/// </summary>
[Collection("live-postgres")]
public sealed class CompareDispersionBesideFamiliesLiveTests
{
    private const int ServerId = -1045401;
    private const string ServerName = "cd10454-sql-server-target";

    /* #12070: the comparison with no budget reads three 31-day baselines after scoring. It takes 3 to 4 seconds on an idle 32-core machine
       and 5.6 seconds with eight copies of this class running at once, and it ran past 30 seconds on a shared CI worker that was
       also running other test processes. The bound is for a run that hangs, so it sits well above a slow worker. */
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(3);
    private static readonly TimeSpan Generous = TimeSpan.FromMinutes(10);

    /// <summary>The metrics whose raw series the store holds, and the keys measured in them.</summary>
    private static readonly string[] SeededMetrics = [MetricNames.Cpu, MetricNames.IoLatency, MetricNames.IoWriteLatency];
    private static readonly string[] SeededKeys = ["CPU_SQL_PERCENT", "IO_READ_LATENCY_MS", "IO_WRITE_LATENCY_MS"];

    /// <summary>
    /// The CPU compute is held past the budget's end. The call answers once the budget ends, CPU_SQL_PERCENT is banded
    /// by the absolute rule and band_rules names the cpu metric, while IO_READ_LATENCY_MS, whose baseline was read, is
    /// banded by sigma. Once the hook releases, the compute the call left running is stored, and the next call bands
    /// CPU_SQL_PERCENT by sigma without computing it again.
    /// </summary>
    [Fact]
    public async Task ABaselineReadStillRunningWhenTheBudgetEnds_BandsItsKeysAbsolute_NamesTheMetric_AndTheNextCallFindsItCached()
    {
        await OnASeededStoreAsync(async (postgres, ct) =>
        {
            var (asOf, asOfText) = TimeBudgetStore.SixHoursBack();
            var comparisonStart = asOf.AddHours(-4);
            var shared = new BaselineCache();

            /* The read latency baseline is in the shared tier before the call, so its lookup is a hit and never waits. */
            var ioBucket = await new PgBaselineProvider(postgres, null, shared).GetBaselineAsync(ServerId, MetricNames.IoLatency, comparisonStart, ct);
            Assert.True(ioBucket.IsTrustworthy && ioBucket.EffectiveRobustSigma > 0, "the seeded read latency bucket is not one the band uses");

            var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var collector = new DispersionFacts(cpuAndReadLatencyOnly: true, waitForComputes: null);
            var (first, firstBaselines) = ServiceOver(postgres, shared, collector, Generous);
            using var budgetEnds = new CancellationTokenSource();
            first.OnDemandFamilyBudgetEndsWith = budgetEnds.Token;
            firstBaselines.BeforeCompute = async (metric, token) =>
            {
                if (metric != MetricNames.Cpu)
                    return;
                started.TrySetResult();
                await release.Task.WaitAsync(token);
            };

            var reply = DarlingMcpTools.CompareAnalysis(first, postgres, ServerName, as_of: asOfText, cancellationToken: ct);
            try
            {
                await Task.WhenAll(started.Task, collector.BothWindowsRead.Task).WaitAsync(Limit, ct);
                Assert.False(reply.IsCompleted);

                budgetEnds.Cancel();

                using var doc = JsonDocument.Parse(await reply.WaitAsync(Limit, ct));
                var root = doc.RootElement;
                Assert.False(root.TryGetProperty("families_left_out", out _));

                var leftOut = Assert.Single(root.GetProperty("band_rules").GetProperty("baselines_left_out").EnumerateArray().ToList());
                Assert.Equal(MetricNames.Cpu, leftOut.GetProperty("metric").GetString());
                Assert.Equal(FamilyTimeBudget.Reason, leftOut.GetProperty("reason").GetString());
                Assert.Equal(Generous.TotalSeconds, leftOut.GetProperty("budget_seconds").GetDouble());

                var cpu = Row(root, "CPU_SQL_PERCENT");
                Assert.Equal(ComparisonBanding.BandSourceAbsolute, cpu.GetProperty("band_source").GetString());
                Assert.Equal(MetricNames.Cpu, cpu.GetProperty("baseline_metric").GetString());
                Assert.Equal(ComparisonBanding.BandSourceBaseline, Row(root, "IO_READ_LATENCY_MS").GetProperty("band_source").GetString());
            }
            finally
            {
                release.TrySetResult();
                await reply.WaitAsync(Limit, ct);
                await Task.WhenAll(shared.KeptComputes.Running()).WaitAsync(Limit, ct);
                firstBaselines.BeforeCompute = null;
            }

            Assert.Equal(0, shared.KeptComputes.InFlight);

            /* The same call again from a new service over the same shared tier, with a budget that does not end. */
            var (second, secondBaselines) = ServiceOver(postgres, shared, new DispersionFacts(cpuAndReadLatencyOnly: true, waitForComputes: null), Generous);
            var cpuComputes = 0;
            secondBaselines.BeforeCompute = (metric, _) =>
            {
                if (metric == MetricNames.Cpu)
                    Interlocked.Increment(ref cpuComputes);
                return Task.CompletedTask;
            };
            try
            {
                using var again = JsonDocument.Parse(await DarlingMcpTools.CompareAnalysis(second, postgres, ServerName, as_of: asOfText, cancellationToken: ct).WaitAsync(Limit, ct));
                Assert.Equal(0, cpuComputes);
                Assert.False(again.RootElement.GetProperty("band_rules").TryGetProperty("baselines_left_out", out _));
                var cpuAgain = Row(again.RootElement, "CPU_SQL_PERCENT");
                Assert.Equal(ComparisonBanding.BandSourceBaseline, cpuAgain.GetProperty("band_source").GetString());
                Assert.Equal(ComparisonBanding.StatusWorse, cpuAgain.GetProperty("status").GetString());
            }
            finally
            {
                secondBaselines.BeforeCompute = null;
            }
        });
    }

    /// <summary>
    /// Nothing is held and the budget never ends. The stand-in collector does not answer either window until the compute
    /// of every seeded metric has started, so the call answers only when the lookups run beside the family stage.
    /// Its rows, verdicts and band_source equal those of the same comparison with no budget, where the lookups run after
    /// scoring, and every baselined key is banded by sigma.
    /// </summary>
    [Fact]
    public async Task WithNothingHeld_TheLookupsStartBesideTheFamilyStage_AndTheRowsEqualTheComparisonWithNoBudget()
    {
        await OnASeededStoreAsync(async (postgres, ct) =>
        {
            var (_, asOfText) = TimeBudgetStore.SixHoursBack();
            var computesStarted = new HashSet<string>(StringComparer.Ordinal);
            var everyComputeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var (beside, besideBaselines) = ServiceOver(postgres, new BaselineCache(), new DispersionFacts(cpuAndReadLatencyOnly: false, waitForComputes: everyComputeStarted.Task), Generous);
            besideBaselines.BeforeCompute = (metric, _) =>
            {
                lock (computesStarted)
                {
                    computesStarted.Add(metric);
                    if (SeededMetrics.All(computesStarted.Contains))
                        everyComputeStarted.TrySetResult();
                }
                return Task.CompletedTask;
            };

            string besideJson;
            try
            {
                besideJson = await DarlingMcpTools.CompareAnalysis(beside, postgres, ServerName, as_of: asOfText, cancellationToken: ct).WaitAsync(Limit, ct);
            }
            finally
            {
                besideBaselines.BeforeCompute = null;
            }

            var (after, _) = ServiceOver(postgres, new BaselineCache(), new DispersionFacts(cpuAndReadLatencyOnly: false, waitForComputes: null), familyBudget: null);
            var afterJson = await DarlingMcpTools.CompareAnalysis(after, postgres, ServerName, as_of: asOfText, cancellationToken: ct).WaitAsync(Limit, ct);

            using var besideDoc = JsonDocument.Parse(besideJson);
            using var afterDoc = JsonDocument.Parse(afterJson);
            Assert.True(besideDoc.RootElement.TryGetProperty("facts", out _), $"the comparison with a budget returned no rows:\n{besideJson}");
            Assert.Equal(Rows(afterDoc.RootElement), Rows(besideDoc.RootElement));
            Assert.Equal(afterDoc.RootElement.GetProperty("summary").GetRawText(), besideDoc.RootElement.GetProperty("summary").GetRawText());
            Assert.False(besideDoc.RootElement.GetProperty("band_rules").TryGetProperty("baselines_left_out", out _));
            Assert.Equal(
                SeededKeys.Select(key => $"{key}|{ComparisonBanding.BandSourceBaseline}"),
                SeededKeys.Select(key => $"{key}|{Row(besideDoc.RootElement, key).GetProperty("band_source").GetString()}"));
        });
    }

    [Fact]
    public void EveryBaselinedKey_MapsToItsMetric_IsItsEnginesKey_AndItsMetricIsStartedForThatEngineOnly()
    {
        Assert.NotEmpty(ComparisonBanding.BaselinedKeys);
        foreach (var row in ComparisonBanding.BaselinedKeys)
        {
            Assert.Equal(row.Metric, ComparisonBanding.BaselinedMetricFor(row.Key));
            Assert.Equal(PgTargetFactKeys.IsPgKey(row.Key), row.PostgresTarget);
            Assert.Contains(row.Metric, ComparisonBanding.BaselinedMetricsFor(row.PostgresTarget));
            Assert.DoesNotContain(row.Metric, ComparisonBanding.BaselinedMetricsFor(!row.PostgresTarget));
        }

        foreach (var postgresTarget in new[] { false, true })
        {
            var started = ComparisonBanding.BaselinedMetricsFor(postgresTarget);
            Assert.Equal(started.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal), started);
            Assert.All(started, metric => Assert.Contains(ComparisonBanding.BaselinedKeys,
                row => row.PostgresTarget == postgresTarget && row.Metric == metric));
        }
    }

    [Fact]
    public void BandRules_WithNoBaselineLeftOut_AreTheRulesThemselves_AndOtherwiseNameEachMetric()
    {
        Assert.Equal(
            JsonSerializer.Serialize(ComparisonBanding.BandRulesPayload, McpHelpers.JsonOptions),
            JsonSerializer.Serialize(ComparisonBanding.BandRulesPayloadFor([], Generous, McpHelpers.JsonOptions), McpHelpers.JsonOptions));

        using var doc = JsonDocument.Parse(JsonSerializer.Serialize(
            ComparisonBanding.BandRulesPayloadFor([MetricNames.Cpu, MetricNames.SessionCount], budget: null, McpHelpers.JsonOptions), McpHelpers.JsonOptions));
        var entries = doc.RootElement.GetProperty("baselines_left_out").EnumerateArray().ToList();
        Assert.Equal(new[] { MetricNames.Cpu, MetricNames.SessionCount }, entries.Select(e => e.GetProperty("metric").GetString()));
        Assert.All(entries, e => Assert.Equal(FamilyTimeBudget.Reason, e.GetProperty("reason").GetString()));
        Assert.All(entries, e => Assert.Equal(FamilyTimeBudget.OnDemand.TotalSeconds, e.GetProperty("budget_seconds").GetDouble()));
        Assert.True(doc.RootElement.TryGetProperty("baseline", out _));
    }

    private static (DarlingAnalysisService Service, PgBaselineProvider Baselines) ServiceOver(
        NpgsqlDataSource postgres, BaselineCache shared, DispersionFacts collector, TimeSpan? familyBudget)
    {
        PgBaselineProvider? baselines = null;
        var service = new DarlingAnalysisService(postgres, baselineCache: shared, sqlServerCollectorWrapper: _ => collector, sqlServerDetectorWrapper: inner =>
        {
            baselines = ((PgAnomalyDetector)inner).Baselines;
            return new NoAnomalies();
        })
        {
            OnDemandFamilyBudget = familyBudget,
            OnDemandDetectorBudget = null
        };
        return (service, baselines!);
    }

    private static JsonElement Row(JsonElement reply, string key) =>
        Assert.Single(reply.GetProperty("facts").EnumerateArray().ToList(), row => row.GetProperty("key").GetString() == key);

    /// <summary>Each row's key, status, band_source and delta_sigma, in key order.</summary>
    private static string[] Rows(JsonElement reply) =>
        reply.GetProperty("facts").EnumerateArray()
            .Select(row => string.Join("|",
                row.GetProperty("key").GetString(),
                row.GetProperty("status").GetString(),
                row.GetProperty("band_source").GetString(),
                row.TryGetProperty("delta_sigma", out var sigma) ? sigma.GetRawText() : "-"))
            .Order(StringComparer.Ordinal)
            .ToArray();

    /// <summary>
    /// Mints a migrated scratch store with the SQL Server target registered and 31 days of one-minute samples ending a
    /// minute ago in the raw series the CPU and file latency baselines read: CPU, and a data file and a log file. Each
    /// carries a small deterministic ripple, so every bucket is trustworthy with a sigma above 0.
    /// </summary>
    private static async Task OnASeededStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live compare dispersion tests (they mint their own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DateTime.UtcNow;
        var end = DateTime.SpecifyKind(new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
        const int minutes = 31 * 24 * 60;
        var start = end.AddMinutes(-minutes);

        await ExecuteAsync(connection, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)", ct, ServerId, ServerName, end);

        await ExecuteAsync(connection, @"
INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT $4 + m, $1 + m * INTERVAL '1 minute', $2, $3, $1 + m * INTERVAL '1 minute', round(30 + 3 * sin(m))::int, 2
FROM generate_series(0, $5) m", ct, start, ServerId, ServerName, CollectionIdGenerator.Next() + 1_000_000L, minutes);

        await ExecuteAsync(connection, @"
INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
                           delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT $4 + m * 2 + f, $1 + m * INTERVAL '1 minute', $2, $3, 'appdb',
       CASE WHEN f = 0 THEN 'appdb_data' ELSE 'appdb_log' END, CASE WHEN f = 0 THEN 'ROWS' ELSE 'LOG' END, 'x:\appdb' || f, 10240,
       100, 50, 100 * 65536, 50 * 8192, round(400 + 40 * sin(m))::bigint, round(50 + 5 * sin(m))::bigint, 60
FROM generate_series(0, $5) m CROSS JOIN generate_series(0, 1) f", ct, start, ServerId, ServerName, CollectionIdGenerator.Next() + 3_000_000L, minutes);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] values)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        foreach (var value in values)
            command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Stands in for the SQL Server fact collector: the same keys every window, the comparison window's CPU three times
    /// the baseline window's and its read latency five times. With <c>waitForComputes</c> set, neither window answers until that task is done.
    /// </summary>
    private sealed class DispersionFacts(bool cpuAndReadLatencyOnly, Task? waitForComputes) : IFactCollector
    {
        private int _windowsRead;

        /// <summary>Set when both windows have answered.</summary>
        public TaskCompletionSource BothWindowsRead { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
        {
            if (waitForComputes is not null)
                await waitForComputes.WaitAsync(Limit, context.CancellationToken);

            var windowMs = (context.TimeRangeEnd - context.TimeRangeStart).TotalMilliseconds;
            context.Coverage = new WindowCoverage { NominalMs = windowMs, ObservedMs = windowMs, SampleCount = 16 };
            /* The comparison window ends six hours back (as_of) and the baseline window a day before it. */
            var comparison = context.TimeRangeEnd > DateTime.UtcNow.AddHours(-12);
            var facts = new List<Fact>
            {
                new() { Source = "cpu", Key = "CPU_SQL_PERCENT", Value = comparison ? 90 : 30, ServerId = context.ServerId },
                new() { Source = "io", Key = "IO_READ_LATENCY_MS", Value = comparison ? 20 : 4, ServerId = context.ServerId }
            };
            if (!cpuAndReadLatencyOnly)
                facts.Add(new() { Source = "io", Key = "IO_WRITE_LATENCY_MS", Value = comparison ? 1.1 : 1, ServerId = context.ServerId });

            if (Interlocked.Increment(ref _windowsRead) == 2)
                BothWindowsRead.TrySetResult();
            return facts;
        }
    }
}
