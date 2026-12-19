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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <c>PG_STALE_STATISTICS</c> (#12135): the analyze arm of the stored hourly <c>pg_autovacuum_stats</c> samples.
/// A live read plants five hourly samples for several tables and checks which are named, in what order, and
/// that the scorer and advice read the same fact.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetStaleStatisticsTests
{
    private const string ServerName = "darling-pg-target-stale-stats";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly DateTime StampedAnalyze = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task PlantedSamples_NameOnlyTablesPastTheirAnalyzeLineOrNeverAnalyzed_RankedByModificationsPastIt()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the stale statistics read.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);

            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);
            const int samples = 5;

            for (var h = 0; h < samples; h++)
            {
                var at = windowStart.AddHours(h);

                /* Past its 1,050 line in all five samples, analyzed long ago: the worst by modifications past it. */
                await PlantAsync(connection, at, "big_stale", live: 10_000, mods: 5_000 + 1_000 * h, threshold: 1_050, analyzed: true, ct);
                /* Past a small 100 line in all five: a bigger RATIO than big_stale, fewer modifications past it. */
                await PlantAsync(connection, at, "small_stale", live: 500, mods: 2_000, threshold: 100, analyzed: true, ct);
                /* Rows, no analyze stamp of either kind, below its line: named only because it was never analyzed. */
                await PlantAsync(connection, at, "never_analyzed", live: 500, mods: 20, threshold: 50, analyzed: false, ct);
                /* Past the line for h0 to h2, one clear hour at h3, past again at h4: the run is one sample. */
                await PlantAsync(connection, at, "cleared_once", live: 10_000, mods: h == 3 ? 10 : 5_000, threshold: 1_050, analyzed: true, ct);
                /* No rows at all and no stamp: nothing to estimate, never named. */
                await PlantAsync(connection, at, "empty_never", live: 0, mods: 0, threshold: 50, analyzed: false, ct);
                /* The -1 "unknown" line never counts as past, even with a large modification count. */
                await PlantAsync(connection, at, "unknown_line", live: 10_000, mods: 9_000, threshold: -1, analyzed: true, ct);
                /* Under its line the whole time. */
                await PlantAsync(connection, at, "healthy", live: 10_000, mods: 200, threshold: 1_050, analyzed: true, ct);

                /* Past the line only for the first three samples, then analyzed and quiet: no row after h2, so the
                   newest pass does not hold it. */
                if (h <= 2)
                    await PlantAsync(connection, at, "analyzed_then_quiet", live: 10_000, mods: 6_000, threshold: 1_050, analyzed: true, ct);
                /* Only the last two samples past the line: under the persistence gate. */
                await PlantAsync(connection, at, "just_started", live: 10_000, mods: h >= 3 ? 6_000 : 10, threshold: 1_050, analyzed: true, ct);
            }

            var collector = new PgTargetFactCollector(postgres);
            var context = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };
            var facts = await collector.CollectFactsAsync(context);

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.StaleStatistics);
            Assert.Equal(PgTargetSources.VacuumSource, fact.Source);
            Assert.Equal("appdb", fact.DatabaseName);
            Assert.Equal("public.big_stale", fact.ObjectName);

            var m = fact.Metadata;
            Assert.Equal(9_000, m[PgTargetScorer.StaleStatsModsKey]);
            Assert.Equal(1_050, m[PgTargetScorer.StaleStatsThresholdKey]);
            Assert.Equal(7_950, m[PgTargetScorer.StaleStatsExcessKey]);
            Assert.Equal(9_000.0 / 1_050, m[PgTargetScorer.StaleStatsRatioKey], precision: 6);
            Assert.Equal(0, m[PgTargetScorer.StaleStatsNeverAnalyzedKey]);
            Assert.Equal(samples, m[PgTargetScorer.BacklogTrailingSamplesKey]);
            Assert.Equal(samples, m[PgTargetScorer.BacklogSamplesInWindowKey]);
            Assert.Equal(4.0, m[PgTargetScorer.BacklogHoursKey], precision: 6);
            Assert.Equal(3, m[PgTargetScorer.StaleStatsTablesKey]);
            Assert.True(m.ContainsKey(PgTargetScorer.StaleStatsHoursSinceAnalyzeKey));

            /* Ranked by modifications past the line: the two past-line tables first, the never-analyzed table
               (no excess) after them. Three tables, and only these three. */
            Assert.Equal(
                ["public.big_stale", "public.small_stale", "public.never_analyzed"],
                fact.Ranked.Select(r => r.ObjectName).ToArray());

            /* Scored on the shared ramp: 8.57 times the line, 0.5 at 1.0 rising to 1.0 at 10. */
            var severity = PgTargetScorer.ScoreBase(fact);
            Assert.Equal(FactScorer.ApplyThresholdFormula(9_000.0 / 1_050, 1.0, PgTargetScorer.BacklogCriticalRatio), severity, precision: 9);
            Assert.True(severity > 0.5);

            var advice = FactAdvice.Compose(PgTargetFactKeys.StaleStatistics,
                new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact });
            Assert.NotNull(advice);
            Assert.Contains("ANALYZE public.big_stale;", advice!.Remediation, StringComparison.Ordinal);
            Assert.Contains("SHARE UPDATE EXCLUSIVE", advice.Remediation, StringComparison.Ordinal);
            Assert.Contains("autovacuum_analyze_scale_factor", advice.Remediation, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ATableWithNoRowsPastItsLineOrNeverAnalyzed_EmitsNoFact()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the stale statistics read.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);
            for (var h = 0; h < 5; h++)
                await PlantAsync(connection, windowStart.AddHours(h), "healthy", live: 10_000, mods: 200, threshold: 1_050, analyzed: true, ct);

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            });

            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.StaleStatistics);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12135, the stored shape: the collector keeps only tables with pending work, so a table that is analyzed and
    /// then quiet has no clear row, and a busy table that crosses its line every hour while autoanalyze keeps up is
    /// past the line at every stored hourly sample. The run must end at each analyze (the newest stamp advancing),
    /// not at a clear row that is never stored. Quiet tables are absent from the captures here, as the collector
    /// leaves them.
    /// </summary>
    [Fact]
    public async Task ARunEndsAtAnAnalyze_ABusyTableAnalyzedEveryHourIsNotPersistentlyStale()
    {
        var (cs, ct) = (Environment.GetEnvironmentVariable("DARLING_TEST_PG"), TestContext.Current.CancellationToken);
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the stale statistics read.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);

            for (var h = 0; h < 5; h++)
            {
                var at = windowStart.AddHours(h);

                /* Past its line at all five samples, autoanalyze advancing every hour: each hour is a fresh run of one. */
                await PlantAsync(connection, at, "analyzed_each_hour", live: 10_000, mods: 5_000, threshold: 1_050, analyzed: true, ct,
                    analyzedAt: StampedAnalyze.AddHours(h));

                /* Zero modifications, so the collector does not store it: absent at h0, then past the line at h1 to h4
                   with the stamp frozen. The run is those four samples and starts at h1, not at the window start. */
                if (h >= 1)
                    await PlantAsync(connection, at, "frozen_stamp", live: 10_000, mods: 4_000, threshold: 1_050, analyzed: true, ct);
            }

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            });

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.StaleStatistics);
            Assert.Equal("public.frozen_stamp", fact.ObjectName);
            Assert.Equal(4, fact.Metadata[PgTargetScorer.BacklogTrailingSamplesKey]);
            Assert.Equal(3.0, fact.Metadata[PgTargetScorer.BacklogHoursKey], precision: 6);
            Assert.Equal(["public.frozen_stamp"], fact.Ranked.Select(r => r.ObjectName).ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12135: a table missing from a capture of its database had nothing pending then (analyzed or reset), so it
    /// ends the run even when no stamp advanced: two stale samples, an absent hour, two more is a run of two.
    /// </summary>
    [Fact]
    public async Task ARunEndsWhereTheTableIsAbsentFromACapture()
    {
        var (cs, ct) = (Environment.GetEnvironmentVariable("DARLING_TEST_PG"), TestContext.Current.CancellationToken);
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the stale statistics read.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);

            for (var h = 0; h < 5; h++)
            {
                var at = windowStart.AddHours(h);

                /* The capture exists at every hour because another table is stored at every hour. */
                await PlantAsync(connection, at, "always_stored", live: 10_000, mods: 100, threshold: 1_050, analyzed: true, ct);
                if (h != 2)
                    await PlantAsync(connection, at, "absent_at_h2", live: 10_000, mods: 4_000, threshold: 1_050, analyzed: true, ct);
            }

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            });

            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.StaleStatistics);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Theory]
    [InlineData(2, 0, 0.0)]
    [InlineData(3, 0, 0.0)]
    [InlineData(3, 1, 0.5)]
    [InlineData(3, 10, 1.0)]
    public void TheScorer_NeedsTheRunAndTheLine(int trailing, int ratio, double expected)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.StaleStatistics,
            Value = ratio,
            ServerId = 1,
            Metadata =
            {
                [PgTargetScorer.StaleStatsRatioKey] = ratio,
                [PgTargetScorer.BacklogTrailingSamplesKey] = trailing,
            },
        };

        Assert.Equal(expected, PgTargetScorer.ScoreBase(fact), precision: 9);
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string table, long live, long mods, long threshold, bool analyzed, CancellationToken ct, DateTime? analyzedAt = null)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, mods_since_analyze, inserts_since_vacuum, vacuum_threshold, insert_vacuum_threshold,
     analyze_threshold, autovacuum_disabled, total_bytes, last_vacuum, last_autovacuum, last_analyze, last_autoanalyze,
     vacuum_count, autovacuum_count, analyze_count, autoanalyze_count)
VALUES ($1, $2, $3, $4, 'appdb', 'public', $5, $6, 0, $7, 0, 1000000, -1, $8, FALSE, 1073741824,
        NULL, NULL, $9, $9, 0, 0, 0, 0)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(table);
        command.Parameters.AddWithValue(live);
        command.Parameters.AddWithValue(mods);
        command.Parameters.AddWithValue(threshold);
        command.Parameters.Add(new NpgsqlParameter { Value = analyzed ? analyzedAt ?? StampedAnalyze : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_autovacuum_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
