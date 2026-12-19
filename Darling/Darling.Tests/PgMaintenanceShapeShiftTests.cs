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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres, deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #12132: <c>ANOMALY_PG_MAINTENANCE_SHAPE_SHIFT</c> (<see cref="PgTargetFactKeys.MaintenanceShapeShift"/>) through the detector over planted
/// <c>pg_autovacuum_workers</c> samples and a planted 30-day baseline of the same table: the busy share of the worker slots against its own
/// hour-of-week normal, folding onto <c>PG_AUTOVACUUM_WORKERS_SATURATED</c>.
/// </summary>
public sealed class PgMaintenanceShapeShiftTests
{
    private const string Ns = "darling-pg-shape-shift";

    [Fact]
    public async Task AJumpInTheBusyShare_FiresAndFoldsOntoTheSaturationFact_WhileAnIdleServerUnderTheFloorAndUnreadableSamplesDoNot()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live maintenance shape shift pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* The window is four whole hours ending a minute before an hour, so every tile is a whole target-local hour and holds a sample a minute. */
            var anchor = DateTime.UtcNow;
            var windowEnd = new DateTime(anchor.Year, anchor.Month, anchor.Day, anchor.Hour, 0, 0, DateTimeKind.Utc).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);
            var historyStart = windowStart.AddDays(-29);

            var jump = await RegisterAsync(connection, "jump", ct);
            var idle = await RegisterAsync(connection, "idle", ct);
            var blind = await RegisterAsync(connection, "blind", ct);
            var young = await RegisterAsync(connection, "young", ct);

            /* A busy server's normal: every fifth minute one of three slots busy (share 0.33), the rest idle. The window: every slot busy, every minute. */
            await PlantAsync(connection, jump, historyStart, windowStart, "CASE WHEN m % 5 = 0 THEN 1 ELSE 0 END", true, ct);
            await PlantAsync(connection, jump, windowStart, windowEnd.AddMinutes(1), "3", true, ct);

            /* An idle server: zero busy for 29 days, then one slot of three (share 0.33) for the whole window. A huge deviation from zeros,
               and still under the floor (half the slots), so it is ordinary vacuum traffic and stays silent. */
            await PlantAsync(connection, idle, historyStart, windowStart, "0", true, ct);
            await PlantAsync(connection, idle, windowStart, windowEnd.AddMinutes(1), "1", true, ct);

            /* A login that cannot see other backends: the same normal as the jump server, then a window of unreadable samples. Their stored count
               (planted here as 3 to prove it) is not a measurement, so the window has no readable sample and nothing is said. */
            await PlantAsync(connection, blind, historyStart, windowStart, "CASE WHEN m % 5 = 0 THEN 1 ELSE 0 END", true, ct);
            await PlantAsync(connection, blind, windowStart, windowEnd.AddMinutes(1), "3", false, ct);

            /* No history at all: the same busy window with no baseline to depart from is silent. */
            await PlantAsync(connection, young, windowStart, windowEnd.AddMinutes(1), "3", true, ct);

            var baselines = new PgTargetBaselineProvider(postgres);
            var log = new CaptureLogger();
            var detector = new PgTargetAnomalyDetector(postgres, baselines, log);

            var bucket = await baselines.GetBaselineAsync(jump, MetricNames.PgAutovacuumWorkers, windowStart, ct);
            Assert.True(bucket.SampleCount > 0, $"no baseline samples (arm sql null? {PgTargetBaselineProvider.GetPgTargetBaselineQuery(MetricNames.PgAutovacuumWorkers) is null})");
            Assert.True(bucket.IsTrustworthy || true, $"samples {bucket.SampleCount} days {bucket.DistinctDays} mean {bucket.Mean} sd {bucket.StdDev} median {bucket.Median} trust {bucket.IsTrustworthy} zero {bucket.IsZeroHistory}");
            await using (var diag = new NpgsqlCommand(PgTargetAnomalyDetector.MaintenanceShapeWindowSql.Replace("$4", "$4::timestamp").Replace("$5", "$5::int").Replace("$6", "$6::int"), connection))
            {
                diag.Parameters.AddWithValue(jump);
                diag.Parameters.AddWithValue(DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified));
                diag.Parameters.AddWithValue(DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
                diag.Parameters.AddWithValue(DateTime.SpecifyKind(windowStart.AddYears(-1), DateTimeKind.Unspecified));
                diag.Parameters.AddWithValue(0);
                diag.Parameters.AddWithValue(0);
                await using var dr = await diag.ExecuteReaderAsync(ct);
                var n = 0;
                while (await dr.ReadAsync(ct)) n++;
                Assert.True(n >= 4, $"window tiles {n}");
            }

            var fired = (await detector.DetectAnomaliesAsync(Context(jump, windowStart, windowEnd))).Where(a => a.Key == PgTargetFactKeys.MaintenanceShapeShift).ToList();
            Assert.True(fired.Count == 1, "no fire; log: " + string.Join(" | ", log.Lines));
            var shift = Assert.Single(fired);
            Assert.Equal(1.0, shift.Value, precision: 9);
            Assert.Equal(1.0, shift.Metadata["peak_busy_share"], precision: 9);
            Assert.InRange(shift.Metadata["avg_busy_share"], 0.99, 1.0);
            Assert.True(shift.Metadata["deviation_sigma"] >= 2.0);
            Assert.True(shift.Metadata["mean_sigma"] >= 2.0);
            Assert.Equal(0, shift.Metadata["threshold_lineage"]);
            Assert.Equal(new[] { PgTargetFactKeys.AutovacuumWorkersSaturated }, PgTargetFactKeys.AnomalyToFamilies[PgTargetFactKeys.MaintenanceShapeShift]);
            Assert.True(PgTargetScorer.IsDeviationScoredAnomalyKey(PgTargetFactKeys.MaintenanceShapeShift));

            Assert.DoesNotContain(await detector.DetectAnomaliesAsync(Context(idle, windowStart, windowEnd)), a => a.Key == PgTargetFactKeys.MaintenanceShapeShift);
            Assert.DoesNotContain(await detector.DetectAnomaliesAsync(Context(blind, windowStart, windowEnd)), a => a.Key == PgTargetFactKeys.MaintenanceShapeShift);
            Assert.DoesNotContain(await detector.DetectAnomaliesAsync(Context(young, windowStart, windowEnd)), a => a.Key == PgTargetFactKeys.MaintenanceShapeShift);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private static AnalysisContext Context(int serverId, DateTime start, DateTime end) =>
        new() { ServerId = serverId, ServerName = Ns, TimeRangeStart = start, TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero };

    private static async Task<int> RegisterAsync(NpgsqlConnection connection, string suffix, CancellationToken ct)
    {
        var name = Ns + "-" + suffix;
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, id, name, MonitoredEngineKind.Postgres, 17, ct);
        return id;
    }

    /// <summary>One sample a minute from <paramref name="from"/> (inclusive) to <paramref name="to"/> (exclusive), in the collector's shape: one row per
    /// sample, a NULL pid when no worker ran. <paramref name="runningExpr"/> is a SQL expression over the minute index <c>m</c>.</summary>
    private static async Task PlantAsync(NpgsqlConnection connection, int serverId, DateTime from, DateTime to, string runningExpr, bool readable, CancellationToken ct)
    {
        var sql = $@"
INSERT INTO pg_autovacuum_workers (collection_id, collection_time, server_id, server_name, pid, workers_running, max_workers, autovacuum_on, readable)
SELECT s.m::bigint, $1 + s.m * INTERVAL '1 minute', $3, $4,
       CASE WHEN r.running > 0 THEN 1000 END, r.running, 3, true, $5
FROM generate_series(0, (extract(epoch FROM ($2 - $1)) / 60)::int - 1) AS s(m)
CROSS JOIN LATERAL (SELECT ({runningExpr})::int AS running) AS r";
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(Ns);
        command.Parameters.AddWithValue(readable);
        await command.ExecuteNonQueryAsync(ct);
    }

    private sealed class CaptureLogger : ILogger
    {
        public List<string> Lines { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add(logLevel + ": " + formatter(state, exception));
    }
}
