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
    public async Task PlantedSamples_NameANeverAnalyzedTableOnlyWhenItsLineIsSilent_RankedByModificationsPastTheLine()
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
                /* Rows, no analyze stamp of either kind, and an unknown line: named because it was never analyzed and
                   the line cannot say whether autoanalyze should have run (#12212). */
                await PlantAsync(connection, at, "never_analyzed", live: 500, mods: 20, threshold: -1, analyzed: false, ct);
                /* Rows, no stamp, a known line it is under, autovacuum on: autoanalyze has no reason to run, so it is
                   neither named nor counted (#12212). */
                await PlantAsync(connection, at, "under_line_unstamped", live: 500, mods: 20, threshold: 50, analyzed: false, ct);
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

            /* #12154: the server's own analyze base, from the config snapshot, rides the fact to the advice. */
            await PlantAnalyzeBaseAsync(connection, windowStart, "100", ct);
            /* -1 turns the version 18 cap off, and the fact still carries it: the setting says which rules apply. */
            await PlantAnalyzeBaseAsync(connection, windowStart, "-1", ct, "autovacuum_vacuum_max_threshold");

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
            Assert.Equal(100, m[PgTargetScorer.AutovacuumAnalyzeBaseKey]);
            Assert.False(m.ContainsKey(PgTargetScorer.AutovacuumVacuumBaseKey));
            Assert.Equal(-1, m[PgTargetScorer.AutovacuumVacuumMaxKey]);

            /* Ranked by modifications past the line: the two past-line tables first, the never-analyzed table
               (its line is not known, so its excess is 0 whatever its modifications) after them. Three tables,
               and only these three. */
            Assert.Equal(
                ["public.big_stale", "public.small_stale", "public.never_analyzed"],
                fact.Ranked.Select(r => r.ObjectName).ToArray());
            Assert.Equal(
                [7_950.0, 1_900.0, 0.0],
                fact.Ranked.Select(r => r.Figures![PgTargetScorer.StaleStatsExcessKey]).ToArray());

            /* Scored on the shared ramp: 8.57 times the line, 0.5 at 1.0 rising to 1.0 at 10. */
            var severity = PgTargetScorer.ScoreBase(fact);
            Assert.Equal(FactScorer.ApplyThresholdFormula(9_000.0 / 1_050, 1.0, PgTargetScorer.BacklogCriticalRatio), severity, precision: 9);
            Assert.True(severity > 0.5);

            var advice = FactAdvice.Compose(PgTargetFactKeys.StaleStatistics,
                new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact });
            Assert.NotNull(advice);
            Assert.Contains("ANALYZE public.big_stale;", advice!.Remediation, StringComparison.Ordinal);
            Assert.Contains("SHARE UPDATE EXCLUSIVE", advice.Remediation, StringComparison.Ordinal);
            Assert.Contains("autovacuum_analyze_scale_factor = 0.04", advice.Remediation, StringComparison.Ordinal);
            Assert.Contains("this server's autovacuum_analyze_threshold of 100 rows", advice.Remediation, StringComparison.Ordinal);

            /* The ranked tail names the table with no known line and gives it no figure past a line. */
            Assert.Contains("public.small_stale (", advice.Investigation, StringComparison.Ordinal);
            Assert.Contains("public.never_analyzed", advice.Investigation, StringComparison.Ordinal);
            Assert.DoesNotContain("public.never_analyzed (", advice.Investigation, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12154 review: the autovacuum bases only sharpen the advice, so a <c>pg_server_config</c> read that fails (a command
    /// timeout, a dropped connection) must not take the facts that read <c>pg_autovacuum_stats</c> down with it. Run in its
    /// own database, where the config table is made unreadable: the stale statistics fact (read the same way as the backlog and disabled facts) still emits, carries no
    /// base key so the advice falls back to the engine default, and the vacuum family is not reported as failed.
    /// </summary>
    [Fact]
    public async Task AFailedServerConfigRead_StillEmitsTheStaleStatisticsFact_WithoutABase_AndDoesNotFailTheVacuumFamily()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the stale statistics read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
                var planted = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
                for (var h = 0; h < 5; h++)
                    await PlantAsync(connection, planted.AddHours(-4 + h), "big_stale", live: 10_000, mods: 5_000 + 1_000 * h, threshold: 1_050, analyzed: true, ct);

                /* The read the bases make now raises 42P01 instead of returning rows. */
                using var rename = new NpgsqlCommand("ALTER TABLE pg_server_config RENAME TO pg_server_config_unreadable", connection);
                await rename.ExecuteNonQueryAsync(ct);
            }

            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var context = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowEnd.AddHours(-4),
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };
            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

            var stale = Assert.Single(facts, f => f.Key == PgTargetFactKeys.StaleStatistics);
            Assert.Equal("public.big_stale", stale.ObjectName);
            Assert.False(stale.Metadata.ContainsKey(PgTargetScorer.AutovacuumAnalyzeBaseKey));
            Assert.False(stale.Metadata.ContainsKey(PgTargetScorer.AutovacuumVacuumBaseKey));
            Assert.DoesNotContain(context.CollectionFailures, failure => failure.Family == "vacuum" && failure.Outcome != CollectionFailureOutcome.Caveat);
            Assert.Contains(context.CollectionFailures, failure => failure.Family == "vacuum" && failure.Read == "autovacuum_bases" && failure.Outcome == CollectionFailureOutcome.Caveat);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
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
    /// #12212: a never-analyzed table whose modifications are under its own known analyze line, with autovacuum on,
    /// gives autoanalyze no reason to run, so nothing is behind. It makes no fact alone, and beside a table past its
    /// line it is neither ranked nor counted. A never-analyzed table that is past its line is still named, with the
    /// ratio to the line and the never-analyzed key it carried before.
    /// </summary>
    [Fact]
    public async Task ANeverAnalyzedTableUnderItsKnownLine_WithAutovacuumOn_IsNeitherNamedNorCounted()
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
            var context = ContextFor(windowStart, windowEnd);

            for (var h = 0; h < 5; h++)
                await PlantAsync(connection, windowStart.AddHours(h), "under_line_unstamped", live: 500, mods: 20, threshold: 50, analyzed: false, ct);

            var alone = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            Assert.DoesNotContain(alone, f => f.Key == PgTargetFactKeys.StaleStatistics);

            for (var h = 0; h < 5; h++)
                await PlantAsync(connection, windowStart.AddHours(h), "past_line_unstamped", live: 10_000, mods: 5_000, threshold: 1_050, analyzed: false, ct);

            var beside = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            var fact = Assert.Single(beside, f => f.Key == PgTargetFactKeys.StaleStatistics);
            Assert.Equal("public.past_line_unstamped", fact.ObjectName);
            Assert.Equal(["public.past_line_unstamped"], fact.Ranked.Select(r => r.ObjectName).ToArray());
            Assert.Equal(1, fact.Metadata[PgTargetScorer.StaleStatsTablesKey]);
            Assert.Equal(5_000.0 / 1_050, fact.Metadata[PgTargetScorer.StaleStatsRatioKey], precision: 6);
            Assert.Equal(3_950, fact.Metadata[PgTargetScorer.StaleStatsExcessKey]);
            Assert.Equal(1, fact.Metadata[PgTargetScorer.StaleStatsNeverAnalyzedKey]);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12212: the never-analyzed arm stays for the two cases where the line cannot say whether autoanalyze should have
    /// run: an unknown line (the -1 sentinel), and autovacuum off for the table. Either way the table still makes the
    /// fact at the ratio 1, the never-analyzed key set, even with its modifications under any line.
    /// </summary>
    [Theory]
    [InlineData(-1L, false)]
    [InlineData(50L, true)]
    public async Task ANeverAnalyzedTableWhoseLineCannotSayWhetherAutoanalyzeShouldHaveRun_StillMakesTheFact(long threshold, bool autovacuumDisabled)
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
                await PlantAsync(connection, windowStart.AddHours(h), "never_analyzed_silent_line", live: 500, mods: 20, threshold: threshold, analyzed: false, ct,
                    autovacuumDisabled: autovacuumDisabled);

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(ContextFor(windowStart, windowEnd));

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.StaleStatistics);
            Assert.Equal("public.never_analyzed_silent_line", fact.ObjectName);
            Assert.Equal(["public.never_analyzed_silent_line"], fact.Ranked.Select(r => r.ObjectName).ToArray());
            Assert.Equal(1, fact.Metadata[PgTargetScorer.StaleStatsTablesKey]);
            Assert.Equal(1, fact.Metadata[PgTargetScorer.StaleStatsNeverAnalyzedKey]);
            Assert.Equal(1.0, fact.Metadata[PgTargetScorer.StaleStatsRatioKey], precision: 9);
            Assert.Equal(threshold, fact.Metadata[PgTargetScorer.StaleStatsThresholdKey]);
            Assert.Equal(autovacuumDisabled ? 1 : 0, fact.Metadata[PgTargetScorer.BacklogTableAutovacuumDisabledKey]);
            Assert.Equal(FactScorer.ApplyThresholdFormula(1.0, 1.0, PgTargetScorer.BacklogCriticalRatio), PgTargetScorer.ScoreBase(fact), precision: 9);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12212: the advice of a table the never-analyzed arm kept reads the case from the fact (an unknown line, or
    /// autovacuum off) and does not say how long autoanalyze has gone without reaching a table it had no reason to
    /// reach. The two cases and a fact carrying neither give three different investigations, each with its remediation,
    /// and only the autovacuum-off case's remediation carries the <c>autovacuum_enabled</c> reset.
    /// </summary>
    [Fact]
    public void TheNeverAnalyzedAdvice_DiffersByTheCaseThatKeptTheTable()
    {
        var unknownLine = Compose(NeverAnalyzedFact(threshold: -1, autovacuumDisabled: false));
        var autovacuumOff = Compose(NeverAnalyzedFact(threshold: 50, autovacuumDisabled: true));
        var neither = Compose(NeverAnalyzedFact(threshold: 50, autovacuumDisabled: false));

        foreach (var advice in new[] { unknownLine, autovacuumOff, neither })
        {
            Assert.False(string.IsNullOrWhiteSpace(advice.Investigation));
            Assert.False(string.IsNullOrWhiteSpace(advice.Remediation));
        }

        Assert.NotEqual(unknownLine.Investigation, autovacuumOff.Investigation);
        Assert.NotEqual(unknownLine.Investigation, neither.Investigation);
        Assert.NotEqual(autovacuumOff.Investigation, neither.Investigation);

        Assert.Contains("autovacuum_enabled = true", autovacuumOff.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("autovacuum_enabled", unknownLine.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("autovacuum_enabled", neither.Remediation, StringComparison.Ordinal);
    }

    private static AnalysisContext ContextFor(DateTime windowStart, DateTime windowEnd) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = windowStart,
        TimeRangeEnd = windowEnd,
        ServerUtcOffset = TimeSpan.Zero,
    };

    private static Fact NeverAnalyzedFact(long threshold, bool autovacuumDisabled) => new()
    {
        Source = PgTargetSources.VacuumSource,
        Key = PgTargetFactKeys.StaleStatistics,
        Value = 1.0,
        ServerId = 1,
        DatabaseName = "appdb",
        ObjectName = "public.t",
        Metadata =
        {
            [PgTargetScorer.StaleStatsRatioKey] = 1.0,
            [PgTargetScorer.StaleStatsModsKey] = 20,
            [PgTargetScorer.StaleStatsThresholdKey] = threshold,
            [PgTargetScorer.StaleStatsNeverAnalyzedKey] = 1,
            [PgTargetScorer.StaleStatsTablesKey] = 1,
            [PgTargetScorer.BacklogTrailingSamplesKey] = 3,
            [PgTargetScorer.BacklogLiveTuplesKey] = 500,
            [PgTargetScorer.BacklogHoursKey] = 2,
            [PgTargetScorer.BacklogTableAutovacuumDisabledKey] = autovacuumDisabled ? 1 : 0,
        },
    };

    private static AdviceBlock Compose(Fact fact) =>
        FactAdvice.Compose(PgTargetFactKeys.StaleStatistics,
            new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact })!;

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

    /// <summary>
    /// #12135 review, the cumulative statistics reset: <c>pg_stat_reset()</c>, crash recovery and a promoted standby
    /// null both stamps and zero <c>n_live_tup</c> while <c>pg_statistic</c> stays intact, so a table taking inserts
    /// afterwards holds rows with no stamp. The stored shape here is stamps set for two samples, then NULL for three
    /// with rows still arriving: the old read named it as never analyzed. A database <c>stats_reset</c> inside the
    /// window does the same for a table whose first stored sample is already after the reset, and a reset older
    /// than the window does not hide a table that really has no stamp.
    /// </summary>
    [Fact]
    public async Task AResetOfTheStatisticsCounters_IsNotNeverAnalyzed()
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
            var context = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };

            /* Stamps for the first two samples, NULL after a reset, rows still arriving, autovacuum off for the table
               (the case a never-analyzed table is named under on collected samples, #12212). */
            for (var h = 0; h < 5; h++)
                await PlantAsync(connection, windowStart.AddHours(h), "reset_table", live: 500 + 100 * h, mods: 20, threshold: 50, analyzed: h < 2, ct, autovacuumDisabled: true);

            var afterStampLoss = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            Assert.DoesNotContain(afterStampLoss, f => f.Key == PgTargetFactKeys.StaleStatistics);

            /* No stamp ever stored, the database's counters reset before the window: truly no analyze on record. */
            await DeleteRowsAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
            for (var h = 0; h < 5; h++)
            {
                await PlantAsync(connection, windowStart.AddHours(h), "unstamped", live: 500, mods: 20, threshold: 50, analyzed: false, ct, autovacuumDisabled: true);
                await PlantDatabaseStatsAsync(connection, windowStart.AddHours(h), statsReset: windowStart.AddDays(-3), ct);
            }

            var oldReset = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            Assert.Equal("public.unstamped", Assert.Single(oldReset, f => f.Key == PgTargetFactKeys.StaleStatistics).ObjectName);

            /* The same rows, but the database's stats_reset moved into the window before the table's first stored sample. */
            using (var clear = new NpgsqlCommand($"DELETE FROM pg_database_stats WHERE server_id = {ServerId}", connection))
                await clear.ExecuteNonQueryAsync(ct);
            for (var h = 0; h < 5; h++)
                await PlantDatabaseStatsAsync(connection, windowStart.AddHours(h), statsReset: windowStart.AddMinutes(30), ct);

            var newReset = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            Assert.DoesNotContain(newReset, f => f.Key == PgTargetFactKeys.StaleStatistics);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12135 review: the advice names the line from the table's effective threshold, which already holds the fixed
    /// base. At 300 and 500 rows with the default base of 50 the old <c>threshold / live / 2</c> suggested 0.133 and
    /// 0.1 (the current factor or higher) while saying it halves it. The factor is worked out from the line less the
    /// base, and a small table gets no scale-factor change.
    /// #12154: the base is the server's own autovacuum_analyze_threshold when the fact carries it. At 500 on a
    /// 10,000-row table (line 1,500) the base is a third of the line, so there is no sentence (the default of 50 would
    /// have halved a factor of 0.145). At 500 on 100,000 rows (line 10,500) the factor is 0.1 and halves to 0.05.
    /// </summary>
    [Theory]
    [InlineData(300, 80, null, null)]
    [InlineData(500, 100, null, null)]
    [InlineData(10_000, 1_050, null, "0.05")]
    [InlineData(10_000, 1_500, 500.0, null)]
    [InlineData(100_000, 10_500, 500.0, "0.05")]
    public void TheAdvice_HalvesTheRealScaleFactor_AndSuggestsNothingWhenTheBaseIsMostOfTheLine(long live, long threshold, double? serverBase, string? expected)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.StaleStatistics,
            Value = 3.0,
            ServerId = 1,
            DatabaseName = "appdb",
            ObjectName = "public.t",
            Metadata =
            {
                [PgTargetScorer.StaleStatsRatioKey] = 3.0,
                [PgTargetScorer.StaleStatsModsKey] = threshold * 3,
                [PgTargetScorer.StaleStatsThresholdKey] = threshold,
                [PgTargetScorer.StaleStatsExcessKey] = threshold * 2,
                [PgTargetScorer.StaleStatsNeverAnalyzedKey] = 0,
                [PgTargetScorer.StaleStatsTablesKey] = 1,
                [PgTargetScorer.BacklogTrailingSamplesKey] = 3,
                [PgTargetScorer.BacklogLiveTuplesKey] = live,
                [PgTargetScorer.BacklogHoursKey] = 2,
            },
        };
        if (serverBase is { } configured)
            fact.Metadata[PgTargetScorer.AutovacuumAnalyzeBaseKey] = configured;

        var advice = FactAdvice.Compose(PgTargetFactKeys.StaleStatistics,
            new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact })!;

        if (expected is null)
        {
            Assert.DoesNotContain("autovacuum_analyze_scale_factor =", advice.Remediation, StringComparison.Ordinal);
            Assert.Contains("No per-table scale-factor change is indicated", advice.Remediation, StringComparison.Ordinal);
            if (serverBase is { } skipped)
                Assert.Contains($"autovacuum_analyze_threshold (this server's {skipped:0})", advice.Remediation, StringComparison.Ordinal);
        }
        else
        {
            Assert.Contains($"autovacuum_analyze_scale_factor = {expected});", advice.Remediation, StringComparison.Ordinal);
            if (serverBase is { } used)
                Assert.Contains($"this server's autovacuum_analyze_threshold of {used:0} rows", advice.Remediation, StringComparison.Ordinal);
        }
    }

    /// <summary>#12135 review: the stamps cannot show that the planner has no statistics, so the text never says it.</summary>
    [Fact]
    public void TheNoStampAdvice_StatesOnlyWhatTheStampsShow()
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.StaleStatistics,
            Value = 1.0,
            ServerId = 1,
            DatabaseName = "appdb",
            ObjectName = "public.t",
            Metadata =
            {
                [PgTargetScorer.StaleStatsRatioKey] = 1.0,
                [PgTargetScorer.StaleStatsModsKey] = 20,
                [PgTargetScorer.StaleStatsThresholdKey] = -1,
                [PgTargetScorer.StaleStatsNeverAnalyzedKey] = 1,
                [PgTargetScorer.StaleStatsTablesKey] = 1,
                [PgTargetScorer.BacklogTrailingSamplesKey] = 3,
                [PgTargetScorer.BacklogLiveTuplesKey] = 10_000,
                [PgTargetScorer.BacklogHoursKey] = 2,
            },
        };

        var advice = FactAdvice.Compose(PgTargetFactKeys.StaleStatistics,
            new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact })!;

        var text = advice.Headline + advice.Investigation + advice.Remediation;
        Assert.DoesNotContain("so the planner has no statistics", text, StringComparison.Ordinal);
        Assert.DoesNotContain("never been analyzed", text, StringComparison.Ordinal);
        Assert.Contains("no analyze recorded since its statistics counters began", advice.Headline, StringComparison.Ordinal);
    }

    private static async Task PlantDatabaseStatsAsync(NpgsqlConnection connection, DateTime at, DateTime? statsReset, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, stats_reset)
VALUES ($1, $2, $3, $4, 'appdb', $5)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)statsReset ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string table, long live, long mods, long threshold, bool analyzed, CancellationToken ct, DateTime? analyzedAt = null,
        bool autovacuumDisabled = false)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, mods_since_analyze, inserts_since_vacuum, vacuum_threshold, insert_vacuum_threshold,
     analyze_threshold, autovacuum_disabled, total_bytes, last_vacuum, last_autovacuum, last_analyze, last_autoanalyze,
     vacuum_count, autovacuum_count, analyze_count, autoanalyze_count)
VALUES ($1, $2, $3, $4, 'appdb', 'public', $5, $6, 0, $7, 0, 1000000, -1, $8, $10, 1073741824,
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
        command.Parameters.AddWithValue(autovacuumDisabled);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantAnalyzeBaseAsync(NpgsqlConnection connection, DateTime at, string setting, CancellationToken ct,
        string name = "autovacuum_analyze_threshold")
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $6, $5, NULL, 'Autovacuum', 'sighup', 'integer', 'configuration file', '50', $5, NULL, NULL, false, NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(setting);
        command.Parameters.AddWithValue(name);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_autovacuum_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_database_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_server_config WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
