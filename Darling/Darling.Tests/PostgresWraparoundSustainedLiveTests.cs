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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10136 against a real store: the run over the line the two wraparound reads compute in SQL, and the verdicts the
/// alert and the server analysis reach from it. Rows are what the collector writes, one every five minutes.
///
/// <para>The alert read is checked on one server with six databases, each a different shape: a sawtooth that has
/// only just crossed, a run that stayed over the line past the sustained time, a database whose every sample in the
/// window is over the line, one with a single sample over the line, one still over the line but falling, and one
/// that is back under it. The run start each counter reports is asserted to the instant, and the alert is run over
/// the rows. The scorer path runs the fact collector over a stuck run and a just-crossed run and asserts the arm,
/// the run length in the fact and the scored severity. A one-hour analysis window is run over four more shapes to show
/// the scorer reads the run back before the window start.</para>
///
/// <para>Each test runs for two pairs of settings: both at the defaults, and both tuned, so each counter's Warning
/// is judged against its own setting.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PostgresWraparoundSustainedLiveTests
{
    private const long OneMillion = 1_000_000L;

    public static IEnumerable<object[]> SettingPairs() => new[]
    {
        new object[] { 200_000_000L, 400_000_000L },
        new object[] { 500_000_000L, 600_000_000L },
    };

    /// <summary>One database's planted series: its name, how many samples (the oldest is <c>samples - 1</c> steps back), and the two ages at a step back.</summary>
    private sealed record Shape(string Database, int Samples, Func<int, long> XidAt, Func<int, long> MultiAt);

    private static IReadOnlyList<Shape> Shapes(long xidSetting, long multiSetting) => new[]
    {
        /* Climbing 500,000 a step, the newest sample just over the line and every earlier one under it. */
        new Shape("crossing", 12,
            k => xidSetting + 100_000L - k * 500_000L,
            k => multiSetting + 100_000L - k * 500_000L),

        /* Under the line for the six oldest samples, then over it and climbing for the newest seventeen (80 minutes). The MultiXact never gets there. */
        new Shape("stuck", 23,
            k => k >= 17 ? xidSetting - OneMillion - (k - 17) * 100_000L : xidSetting + OneMillion + (16 - k) * 100_000L,
            _ => 1_000L),

        /* The MultiXact counter is over the line in every sample of the window and climbing. The XID counter is nowhere near. */
        new Shape("all_over", 23,
            _ => 1_000L,
            k => multiSetting + OneMillion + (22 - k) * 100_000L),

        /* One sample in the window, over the line. */
        new Shape("single_over", 1,
            _ => xidSetting + OneMillion,
            _ => 1_000L),

        /* Over the line in every sample, climbing until three steps back, then coming down while still over it. */
        new Shape("falling", 23,
            k => k >= 3
                ? xidSetting + OneMillion + (22 - k) * 100_000L
                : xidSetting + OneMillion + 19 * 100_000L - (3 - k) * 50_000L,
            _ => 1_000L),

        /* Over the line for the oldest nineteen samples, back under it for the newest four. */
        new Shape("recovered", 23,
            k => k >= 4 ? xidSetting + OneMillion + (22 - k) * 100_000L : xidSetting - OneMillion,
            _ => 1_000L),
    };

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public async Task TheAlertRead_ReportsWhenEachCounterRunOverTheLineBegan_AndOnlyASustainedRunWarns(long xidSetting, long multiSetting)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the wraparound read test.");

        var serverName = $"darling-pg-wraparound-sustained-read-{xidSetting}";
        var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PostgresWraparoundFirstCrossingTests.DeleteRowsAsync(connection, serverId, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PostgresWraparoundFirstCrossingTests.RegisterAsync(connection, serverId, serverName, ct);

            var newest = PostgresWraparoundFirstCrossingTests.NewestSample();
            foreach (var shape in Shapes(xidSetting, multiSetting))
            {
                for (var k = shape.Samples - 1; k >= 0; k--)
                {
                    await PostgresWraparoundFirstCrossingTests.PlantAsync(
                        connection, serverId, serverName, newest.AddMinutes(-5 * k), shape.Database,
                        shape.XidAt(k), shape.MultiAt(k), xidSetting, multiSetting, ct);
                }
            }

            var adapter = new DarlingPostgresAlertReadAdapter(postgres);
            var rows = (await adapter.GetWraparoundRiskAsync(serverId, ct)).ToDictionary(r => r.DatabaseName);
            Assert.Equal(6, rows.Count);

            /* The run start each counter reports, to the instant. null: the counter is not in a run now. */
            AssertRunStart(newest, rows["crossing"].XidOverLineSinceUtc, 0);
            AssertRunStart(newest, rows["crossing"].MultiXactOverLineSinceUtc, 0);
            AssertRunStart(newest, rows["stuck"].XidOverLineSinceUtc, 80);
            Assert.Null(rows["stuck"].MultiXactOverLineSinceUtc);
            Assert.Null(rows["all_over"].XidOverLineSinceUtc);
            AssertRunStart(newest, rows["all_over"].MultiXactOverLineSinceUtc, 110);
            AssertRunStart(newest, rows["single_over"].XidOverLineSinceUtc, 0);
            Assert.Null(rows["single_over"].MultiXactOverLineSinceUtc);
            AssertRunStart(newest, rows["falling"].XidOverLineSinceUtc, 110);
            Assert.Null(rows["falling"].MultiXactOverLineSinceUtc);
            Assert.Null(rows["recovered"].XidOverLineSinceUtc);
            Assert.Null(rows["recovered"].MultiXactOverLineSinceUtc);

            /* The alert over those rows: only the two runs that stayed over the line, and are not falling, warn. */
            var findings = PostgresAlertEvaluator.Evaluate(rows.Values.ToList(), null, null);
            Assert.Equal(new[] { "all_over", "stuck" }, findings.Select(f => f.Subject).OrderBy(s => s, StringComparer.Ordinal).ToArray());
            Assert.All(findings, f => Assert.Equal(AlertSeverityLevel.Warning, f.Severity));

            var stuck = findings.Single(f => f.Subject == "stuck");
            Assert.StartsWith("XID age", stuck.CurrentValue, StringComparison.Ordinal);
            Assert.Contains("over it for 1h 20m and not recovering", stuck.ThresholdValue, StringComparison.Ordinal);
            Assert.Contains("autovacuum_freeze_max_age " + xidSetting.ToString("N0"), stuck.ThresholdValue, StringComparison.Ordinal);

            var allOver = findings.Single(f => f.Subject == "all_over");
            Assert.StartsWith("MultiXact age", allOver.CurrentValue, StringComparison.Ordinal);
            Assert.Contains("over it for 1h 50m and not recovering", allOver.ThresholdValue, StringComparison.Ordinal);
            Assert.Contains("autovacuum_multixact_freeze_max_age " + multiSetting.ToString("N0"), allOver.ThresholdValue, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await PostgresWraparoundFirstCrossingTests.DeleteRowsAsync(cleanup, serverId, cleanupCt));
        }
    }

    [Theory]
    [InlineData(true, 200_000_000L, 400_000_000L)]
    [InlineData(false, 200_000_000L, 400_000_000L)]
    [InlineData(true, 500_000_000L, 600_000_000L)]
    [InlineData(false, 500_000_000L, 600_000_000L)]
    public async Task TheServerAnalysis_GradesTheSameRun_AsTheAlert(bool stuck, long xidSetting, long multiSetting)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the wraparound analysis test.");

        var serverName = $"darling-pg-wraparound-sustained-fact-{(stuck ? "stuck" : "crossing")}-{xidSetting}";
        var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAnalysisRowsAsync(connection, serverId, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, serverName, MonitoredEngineKind.Postgres, 18, ct);

            var windowEnd = PostgresWraparoundFirstCrossingTests.NewestSample();
            var windowStart = windowEnd.AddHours(-4);

            /* The gate and the coverage witness the plumbing pass reads: 25 h of span, one row a minute across the window. */
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, serverId, serverName, windowEnd.AddHours(-25), ct);
            for (var minute = 0; minute <= 4 * 60 + 1; minute++)
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, serverId, serverName, windowStart.AddMinutes(minute - 1), ct);

            var shape = Shapes(xidSetting, multiSetting).Single(s => s.Database == (stuck ? "stuck" : "crossing"));
            for (var k = shape.Samples - 1; k >= 0; k--)
            {
                await PostgresWraparoundFirstCrossingTests.PlantAsync(
                    connection, serverId, serverName, windowEnd.AddMinutes(-5 * k), "appdb",
                    shape.XidAt(k), shape.MultiAt(k), xidSetting, multiSetting, ct);
            }

            var context = new AnalysisContext
            {
                ServerId = serverId,
                ServerName = serverName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };
            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

            var wraparound = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WraparoundTrend);
            Assert.Equal("appdb", wraparound.DatabaseName);
            Assert.Equal(0, wraparound.Metadata[PgTargetScorer.WraparoundXidKeepingUpKey]);
            Assert.Equal(stuck ? 80.0 : 0.0, wraparound.Metadata[PgTargetScorer.WraparoundXidOverLineMinutesKey], precision: 6);
            Assert.Equal(0.0, wraparound.Metadata[PgTargetScorer.WraparoundMultiXactOverLineMinutesKey], precision: 6);
            Assert.Equal(stuck ? 1 : 0, wraparound.Metadata[PgTargetScorer.WraparoundArmKey]);

            new FactScorer().ScoreAll(facts);
            if (stuck)
                Assert.True(wraparound.BaseSeverity >= 0.5, $"the stuck run is graded at the Warning: {wraparound.BaseSeverity}");
            else
                Assert.Equal(0.0, wraparound.BaseSeverity, precision: 6);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAnalysisRowsAsync(cleanup, serverId, cleanupCt));
        }
    }

    /// <summary>
    /// One planted series for the one-hour-window test: how many five-minute samples back it runs, the two ages a step back,
    /// and what the analysis must read from it.
    /// </summary>
    private sealed record OneHourCase(
        int Samples, Func<int, long, long> XidAt, Func<int, long, long> MultiAt,
        double XidMinutes, double MultiMinutes, bool Warns);

    private static OneHourCase OneHourScenario(string scenario) => scenario switch
    {
        /* Over the line in every sample for four hours and climbing. The window holds the last hour, the run is read
           back the sustained time before it, so it reaches the oldest sample in that lookback: 115 minutes back, the
           last sample at or after the lookback start. The window alone holds only 55 minutes of it. */
        "stuck_for_hours" => new OneHourCase(49,
            (k, setting) => setting + OneMillion + (48 - k) * 100_000L, (_, _) => 1_000L,
            XidMinutes: 115, MultiMinutes: 0, Warns: true),

        /* The same run on the MultiXact counter, with the XID counter nowhere near its setting. */
        "stuck_for_hours_multixact" => new OneHourCase(49,
            (_, _) => 1_000L, (k, setting) => setting + OneMillion + (48 - k) * 100_000L,
            XidMinutes: 0, MultiMinutes: 115, Warns: true),

        /* Climbing for two hours with the newest sample the first one over the line. */
        "just_crossed" => new OneHourCase(25,
            (k, setting) => setting + 100_000L - k * 500_000L, (k, setting) => setting + 100_000L - k * 500_000L,
            XidMinutes: 0, MultiMinutes: 0, Warns: false),

        /* Over the line for the oldest samples, under it from 35 to 90 minutes back (the dip starts inside the window
           and runs back before it), then over it again and climbing for the newest 30 minutes. */
        "dipped_before_window" => new OneHourCase(25,
            (k, setting) => k <= 6 ? setting + OneMillion + (6 - k) * 100_000L
                : k <= 18 ? setting - OneMillion
                : setting + 5 * OneMillion,
            (_, _) => 1_000L,
            XidMinutes: 30, MultiMinutes: 0, Warns: false),

        _ => throw new ArgumentOutOfRangeException(nameof(scenario), scenario, null),
    };

    public static IEnumerable<object[]> OneHourWindowCases() =>
        from scenario in new[] { "stuck_for_hours", "stuck_for_hours_multixact", "just_crossed", "dipped_before_window" }
        from pair in SettingPairs()
        select new object[] { scenario, pair[0], pair[1] };

    /// <summary>
    /// The scorer reads the run back the sustained time before the window start, so a one-hour analysis window grades a
    /// counter that has been over its setting for hours the same way the alert does, while a counter that only just
    /// crossed, or whose run began after a dip, stays at 0. Runs the real fact collector SQL.
    /// </summary>
    [Theory]
    [MemberData(nameof(OneHourWindowCases))]
    public async Task TheServerAnalysis_InAOneHourWindow_ReadsTheRunBackBeforeTheWindow(string scenario, long xidSetting, long multiSetting)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the wraparound analysis test.");

        var serverName = $"darling-pg-wraparound-sustained-1h-{scenario}-{xidSetting}";
        var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);
        var planted = OneHourScenario(scenario);

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAnalysisRowsAsync(connection, serverId, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, serverName, MonitoredEngineKind.Postgres, 18, ct);

            /* The window ends two minutes after the newest sample, as a window rarely ends on a collection, so no sample
               lands on its start and the run inside the window alone is shorter than the sustained time. */
            var newest = PostgresWraparoundFirstCrossingTests.NewestSample();
            var windowEnd = newest.AddMinutes(2);
            var windowStart = windowEnd.AddHours(-1);

            /* The gate and the coverage witness the plumbing pass reads: 25 h of span, one row a minute across the window. */
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, serverId, serverName, windowEnd.AddHours(-25), ct);
            for (var minute = 0; minute <= 60 + 1; minute++)
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, serverId, serverName, windowStart.AddMinutes(minute - 1), ct);

            for (var k = planted.Samples - 1; k >= 0; k--)
            {
                await PostgresWraparoundFirstCrossingTests.PlantAsync(
                    connection, serverId, serverName, newest.AddMinutes(-5 * k), "appdb",
                    planted.XidAt(k, xidSetting), planted.MultiAt(k, multiSetting), xidSetting, multiSetting, ct);
            }

            var context = new AnalysisContext
            {
                ServerId = serverId,
                ServerName = serverName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };
            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

            var wraparound = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WraparoundTrend);
            Assert.Equal("appdb", wraparound.DatabaseName);
            Assert.Equal(planted.XidMinutes, wraparound.Metadata[PgTargetScorer.WraparoundXidOverLineMinutesKey], precision: 6);
            Assert.Equal(planted.MultiMinutes, wraparound.Metadata[PgTargetScorer.WraparoundMultiXactOverLineMinutesKey], precision: 6);
            Assert.Equal(planted.Warns ? 1 : 0, wraparound.Metadata[PgTargetScorer.WraparoundArmKey]);

            new FactScorer().ScoreAll(facts);
            if (planted.Warns)
                Assert.True(wraparound.BaseSeverity >= 0.5, $"a counter over its setting for hours grades the Warning in a one-hour window: {wraparound.BaseSeverity}");
            else
                Assert.Equal(0.0, wraparound.BaseSeverity, precision: 6);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAnalysisRowsAsync(cleanup, serverId, cleanupCt));
        }
    }

    private static void AssertRunStart(DateTime newest, DateTime? actual, int minutesBeforeNewest)
    {
        Assert.NotNull(actual);
        Assert.Equal(newest.AddMinutes(-minutesBeforeNewest).Ticks, actual!.Value.Ticks);
    }

    private static async Task DeleteAnalysisRowsAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id = {serverId}; " +
            $"DELETE FROM pg_wraparound_stats WHERE server_id = {serverId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {serverId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {serverId}; " +
            $"DELETE FROM servers WHERE server_id = {serverId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
