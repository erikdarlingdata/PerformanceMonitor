/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #3819: a collector that WAS productive and flips to a named skip after a restart is a REGRESSION, and
/// every surface read it as the benign resting state.
///
/// <para><b>The measured case.</b> The <c>.453</c> install took <c>pg_statement_stats</c> from 85 %
/// productive (205–326 k rows per 7 days) to <c>EXTENSION_MISSING</c> every cycle on 23 of 50 PostgreSQL
/// clusters. That status is a legitimate resting state for an optional module, so the surface said so — and
/// for the first day the BAND agreed, because the ladder's skip arms are gated on a window with no success
/// in it and this window held five productive days. The install countersign, which reads that surface,
/// accepted it for 24 hours.</para>
///
/// <para><b>Both directions are pinned, because only the pair is the claim.</b> A test that only showed
/// the regressed row banding WARNING would pass just as well if the band had been changed to WARNING for
/// every named skip — which would take the Aurora optional-extension class with it and is precisely the
/// cry-wolf outcome #1852 exists to prevent. So the never-produced row is asserted to keep its EXISTING
/// band by name, not merely to differ from the regressed one.</para>
/// </summary>
public sealed class RegressedFromProductiveTests
{
    private static readonly DateTime Now = DateTime.UtcNow;

    /* The rows figure from the issue's own measurement, so the finding's arithmetic is checked against a
       number that came from the fleet rather than from this test. */
    private const long RowsInPriorWindow = 205_431;

    /// <summary>
    /// The regressed row. Seven days of productive cycles, then a skip streak that began two hours ago —
    /// so the staleness ladder still sees a fresh success and says HEALTHY, which is the exact reading the
    /// countersign accepted.
    /// </summary>
    private static CollectorHealthRow Regressed() => new()
    {
        CollectorName = "pg_statement_stats",
        TotalRuns = 10_080,
        SuccessCount = 9_960,
        ErrorCount = 0,
        ExtensionMissingCount = 120,
        LastSuccessTime = Now.AddHours(-2),
        LastRunTime = Now.AddMinutes(-1),
        RowsStored = RowsInPriorWindow,
        CurrentStatus = CollectorRuntimePrecondition.ExtensionMissingStatus,
        LastNonSkipTime = Now.AddHours(-2),
        LastProductiveTime = Now.AddHours(-2),
    };

    /// <summary>
    /// The row that keeps the benign band: the same status, every cycle in the window, and nothing ever
    /// stored here. An optional extension left uninstalled.
    /// </summary>
    private static CollectorHealthRow NeverProduced() => new()
    {
        CollectorName = "pg_statement_stats",
        TotalRuns = 10_080,
        SuccessCount = 0,
        ErrorCount = 0,
        ExtensionMissingCount = 10_080,
        LastSuccessTime = null,
        LastRunTime = Now.AddMinutes(-1),
        CurrentStatus = CollectorRuntimePrecondition.ExtensionMissingStatus,
        LastNonSkipTime = null,
        LastProductiveTime = null,
    };

    /// <summary>The first direction: productive, then skipping, bands WARNING and says why.</summary>
    [Fact]
    public void AProductiveCollectorThatFlipsToASkip_BandsWarning_AndCarriesThePriorProductivity()
    {
        var row = Regressed();

        Assert.True(row.RegressedFromProductive);
        Assert.Equal(CollectorHealthClassifier.Warning, row.HealthStatus);

        /* And the control that makes the band assertion mean something: WITHOUT the regression the very
           same counts band HEALTHY. So this pins the FLOOR rather than restating the ladder — a mutation
           that made BandWithRegression the identity function fails here, where an assertion on the
           regressed row alone would still pass if the ladder had simply become stricter. */
        Assert.Equal(
            CollectorHealthClassifier.Healthy,
            CollectorHealthClassifier.Classify(
                row.TotalRuns, row.SuccessCount, row.ErrorCount, 0, row.ExtensionMissingCount, 0,
                2.0, 0.02, 1,
                null, 0)); // 0: a count-only fixture, no run history
    }

    /// <summary>
    /// #6453: query_stats reads only statements that executed in the last ten minutes, so an idle target (an Azure SQL
    /// Database serverless or Hyperscale database nobody queries) records SUCCESS with zero rows run after run. Through
    /// the Lite row it reads HEALTHY five hours after the last busy cycle, and WARNING once the quiet passes the
    /// 72 hour bar. memory_grant_stats, a dense collector, keeps the three-run rule.
    /// #7242: the quiet is observed time, the trailing zero-row runs times the interval, so a stretch the service was
    /// stopped through does not count toward the bar.
    /// </summary>
    [Fact]
    public void QueryStats_OnAnIdleTarget_ReadsHealthy_AndIsFlaggedPastTheBar()
    {
        CollectorHealthRow Zeros(string name, double hoursSinceProductive, long trailingRuns) => new()
        {
            CollectorName = name,
            TotalRuns = 10_080,
            SuccessCount = 10_080,
            ErrorCount = 0,
            LastSuccessTime = Now.AddMinutes(-1),
            LastRunTime = Now.AddMinutes(-1),
            RowsStored = RowsInPriorWindow,
            CurrentStatus = "SUCCESS",
            LastNonSkipTime = Now.AddMinutes(-1),
            LastProductiveTime = Now.AddHours(-hoursSinceProductive),
            TrailingZeroRowSuccessRuns = trailingRuns,
            EffectiveFrequencyMinutes = 1,
        };

        var idle = Zeros("query_stats", 5, 5 * 60);
        Assert.False(idle.ProducedThenStopped);
        Assert.False(idle.AnyRegression);
        Assert.Equal(CollectorHealthClassifier.Healthy, idle.HealthStatus);

        var stopped = Zeros("query_stats", 73, 73 * 60);
        Assert.True(stopped.ProducedThenStopped);
        Assert.Equal(CollectorHealthClassifier.Warning, stopped.HealthStatus);

        // #7242: 73 hours on the wall clock, but the service watched only 19 of them.
        var stoppedService = Zeros("query_stats", 73, 19 * 60);
        Assert.False(stoppedService.ProducedThenStopped);
        Assert.Equal(CollectorHealthClassifier.Healthy, stoppedService.HealthStatus);

        // #7242: observed time follows the real spacing. 1,800 runs spaced 2.5 minutes apart is 75 observed hours at a 1 minute
        // interval (runs times the interval reads 30), and one 56 hour gap among 19 hours of runs counts only the one hour cap.
        var spaced = Zeros("query_stats", 76, 1_800);
        Assert.False(spaced.ProducedThenStopped);
        spaced.ObservedQuietGaps = new ObservedQuietGaps(1_800, 75 * 60, []);
        Assert.True(spaced.ProducedThenStopped);

        var gapped = Zeros("query_stats", 75, 19 * 60);
        gapped.ObservedQuietGaps = new ObservedQuietGaps(19 * 60, 19 * 60, [56 * 60]);
        Assert.False(gapped.ProducedThenStopped);

        Assert.True(Zeros("memory_grant_stats", 5, 28).ProducedThenStopped);
    }

    /// <summary>
    /// #10167: running_jobs stored one row by chance four days ago and has read empty on 1,200 successful runs since. Lite
    /// shares the classifier, so the row is not a stop, while waiting_tasks with the same history still is, and a failing
    /// running_jobs still bands on its failures.
    /// </summary>
    [Fact]
    public void RunningJobs_WithAnOldChanceRowAndManyEmptyRuns_IsNotStopped_ButAFailingOneStillShows()
    {
        CollectorHealthRow Row(string name) => new()
        {
            CollectorName = name,
            TotalRuns = 2_016,
            SuccessCount = 2_016,
            ErrorCount = 0,
            LastSuccessTime = Now.AddMinutes(-1),
            LastRunTime = Now.AddMinutes(-1),
            RowsStored = 1,
            CurrentStatus = "SUCCESS",
            LastNonSkipTime = Now.AddMinutes(-1),
            LastProductiveTime = Now.AddHours(-96),
            TrailingZeroRowSuccessRuns = 1_200,
            EffectiveFrequencyMinutes = 5,
        };

        var jobs = Row("running_jobs");
        Assert.False(jobs.ProducedThenStopped);
        Assert.Equal(CollectorHealthClassifier.Healthy, jobs.HealthStatus);
        Assert.True(Row("waiting_tasks").ProducedThenStopped);

        var failing = Row("running_jobs");
        failing.TotalRuns = 315;
        failing.SuccessCount = 0;
        failing.ErrorCount = 315;
        failing.CurrentStatus = "ERROR";
        failing.LastSuccessTime = Now.AddHours(-30);
        failing.TrailingZeroRowSuccessRuns = 0;
        Assert.NotEqual(CollectorHealthClassifier.Healthy, failing.HealthStatus);
    }

    /// <summary>The second direction: the same status with nothing ever produced keeps the benign band.</summary>
    [Fact]
    public void ACollectorThatNeverProduced_KeepsTheBenignBand()
    {
        var row = NeverProduced();

        Assert.False(row.RegressedFromProductive);

        /* By NAME, not merely "not WARNING": the Aurora optional-extension class has to survive this
           change intact, and a band that had drifted to NO_PERMISSIONS or FAILING would satisfy a
           negation. */
        Assert.Equal(CollectorHealthClassifier.ExtensionMissing, row.HealthStatus);
    }

    /// <summary>
    /// The floor can only make a row LOUDER. By the regression's second day the success clock has run out
    /// and the ladder says FAILING on its own; the row stays FAILING and is still regressed, because the
    /// band and the flag answer different questions.
    /// </summary>
    [Fact]
    public void ARegressionThatHasAlreadyRunTheSuccessClockOut_KeepsTheLouderBand()
    {
        var row = Regressed();
        row.LastSuccessTime = Now.AddHours(-30);
        row.LastNonSkipTime = Now.AddHours(-30);
        row.LastProductiveTime = Now.AddHours(-30);

        Assert.True(row.RegressedFromProductive);
        Assert.Equal(CollectorHealthClassifier.Failing, row.HealthStatus);
    }

    /// <summary>
    /// Productivity INSIDE the streak is not productivity before it. The predicate turns on the ORDER of
    /// the two instants, so this moves only that — same counts, same skip, same rows.
    /// </summary>
    [Fact]
    public void ProductivityAfterTheStreakBegan_IsNotARegression()
    {
        var row = Regressed();
        row.LastProductiveTime = Now.AddSeconds(-30);

        Assert.False(row.RegressedFromProductive);
    }

    /// <summary>
    /// And a collector that is not currently skipping at all is not one, however productive it was. The
    /// newest run IS the newest non-skip here, and a tie must not read as a streak.
    /// </summary>
    [Fact]
    public void ACollectorWhoseNewestRunIsNotASkip_IsNotARegression()
    {
        var row = Regressed();
        row.LastNonSkipTime = row.LastRunTime;

        Assert.False(row.RegressedFromProductive);
    }

    /// <summary>
    /// The predicate refuses every absent instant rather than guessing. Each null is asked for on its own,
    /// so an implementation that answered on two of the three would fail here.
    /// </summary>
    [Fact]
    public void AnyAbsentInstant_AnswersFalse()
    {
        Assert.False(CollectorHealthClassifier.RegressedFromProductive(null, Now.AddHours(-2), Now.AddHours(-2)));
        Assert.False(CollectorHealthClassifier.RegressedFromProductive(Now, null, Now.AddHours(-2)));
        Assert.False(CollectorHealthClassifier.RegressedFromProductive(Now, Now.AddHours(-2), null));

        /* The positive control for the three negations above: the same call with all three present is
           true, so a mutation that made the predicate return false unconditionally cannot pass here. */
        Assert.True(CollectorHealthClassifier.RegressedFromProductive(Now, Now.AddHours(-2), Now.AddHours(-2)));
    }

    /// <summary>
    /// The finding text, which is what an operator actually reads. Asserted whole rather than by fragment:
    /// the sentence's job is to put the three facts in the order they happened, and a fragment assertion
    /// cannot see one of them go missing.
    /// </summary>
    [Fact]
    public void TheFinding_NamesTheRows_TheInstant_AndTheStatus()
    {
        var at = new DateTime(2026, 9, 19, 16, 40, 0, DateTimeKind.Utc);

        Assert.Equal(
            "produced 205,431 rows in the seven days before 2026-09-19 16:40:00Z; has reported "
            + "EXTENSION_MISSING since. A restart or upgrade changed what this collector can read",
            CollectorHealthClassifier.FormatRegressedFromProductiveFinding(
                RowsInPriorWindow, at, CollectorRuntimePrecondition.ExtensionMissingStatus));
    }

    /// <summary>A row that is not regressed carries no finding, and one with no status composes none.</summary>
    [Fact]
    public void TheFinding_IsNullWhereItWouldHaveAHoleInIt()
    {
        Assert.Null(NeverProduced().RegressedFinding);
        Assert.Null(CollectorHealthClassifier.FormatRegressedFromProductiveFinding(1, Now, null));
        Assert.Null(CollectorHealthClassifier.FormatRegressedFromProductiveFinding(1, null, "EXTENSION_MISSING"));
    }

    /// <summary>
    /// The vocabulary is ENUMERATED, not hand-listed: the set and the SQL list are built from the same
    /// three declared constants, so a fourth added to one and not the other fails here rather than leaving
    /// a read asking about three of four.
    /// </summary>
    [Fact]
    public void TheNamedSkipSet_AndItsSqlList_HoldTheSameMembership()
    {
        var quoted = CollectorRuntimePrecondition.NamedSkipStatusSqlList
            .Split(',')
            .Select(part => part.Trim().Trim('\''))
            .ToArray();

        Assert.Equal(
            CollectorRuntimePrecondition.NamedSkipStatuses.OrderBy(s => s, StringComparer.Ordinal),
            quoted.OrderBy(s => s, StringComparer.Ordinal));

        /* The three that exist today, named — so a member SILENTLY LEAVING both at once (which the
           equality above would accept) fails too. */
        Assert.Equal(3, CollectorRuntimePrecondition.NamedSkipStatuses.Count);
        Assert.True(CollectorRuntimePrecondition.IsNamedSkip("EXTENSION_MISSING"));
        Assert.True(CollectorRuntimePrecondition.IsNamedSkip("PERMISSIONS"));
        Assert.True(CollectorRuntimePrecondition.IsNamedSkip("SESSION_MISSING"));

        /* And the statuses that are deliberately NOT skips. ERROR is a monitoring fault, YIELDED and
           ABANDONED are guards doing their jobs, SUCCESS is a result. Any of them reading as a skip would
           let an ordinary bad window manufacture a regression. */
        Assert.False(CollectorRuntimePrecondition.IsNamedSkip("SUCCESS"));
        Assert.False(CollectorRuntimePrecondition.IsNamedSkip("ERROR"));
        Assert.False(CollectorRuntimePrecondition.IsNamedSkip("YIELDED"));
        Assert.False(CollectorRuntimePrecondition.IsNamedSkip(EnumeratedCollectorDriver.AbandonedStatus));
        Assert.False(CollectorRuntimePrecondition.IsNamedSkip(null));
    }

    /// <summary>
    /// Lite's half of the #2804 / #3240 / #3819 invariant: this SKU's banding read must select the two
    /// instants the regression floor reads, or the grid calls a regressed collector HEALTHY while the
    /// service's twin calls it WARNING. Darling.Tests holds the other four reads.
    ///
    /// <para><b>And it is not inert here the way #3240's count is.</b> Lite's SQL Server collectors never
    /// write EXTENSION_MISSING or SESSION_MISSING, but they do write PERMISSIONS — so the streak this
    /// detects on this SKU is a grant that was held and has been revoked since, which is the same
    /// regression with a narrower population.</para>
    /// </summary>
    [Fact]
    public void TheBandingRead_SelectsBothRegressionInstants()
    {
        var sql = LocalDataService.CollectionHealthSql;

        Assert.Contains("AS last_non_skip_time", sql, StringComparison.Ordinal);
        Assert.Contains(
            "MAX(CASE WHEN rows_collected > 0 THEN collection_time END) AS last_productive_time",
            sql,
            StringComparison.Ordinal);
        /* #5371: the status of the newest run, read at the aggregate's newest instant (it was the rank-1 row).
           Still not a MAX over the skip rows, which is lexicographic. */
        Assert.Contains("newest.pick.status AS current_status", sql, StringComparison.Ordinal);
        Assert.Contains("AND   n.collection_time = h.last_run_time", sql, StringComparison.Ordinal);

        /* The vocabulary reaches the STORE from the one place it is declared, so a fourth skip status
           split out later reaches this read without anybody editing SQL. */
        Assert.Contains(CollectorRuntimePrecondition.NamedSkipStatusSqlList, sql, StringComparison.Ordinal);

        /* The NULL arm, which decides what an unwritten status does: it counts as NON-skip, so a status
           this build never wrote cannot manufacture a streak. */
        Assert.Contains("MAX(CASE WHEN status IS NULL", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The WIRING pin, because no behavioural test reaches it: the fields are emitted by an anonymous
    /// object inside an MCP tool method that needs a live store to invoke, and BOTH SKUs' tools have to
    /// carry them or an operator moving between them is told a different story about the same state.
    /// </summary>
    [Theory]
    [InlineData("Lite/Mcp/McpHealthTools.cs")]
    [InlineData("Darling/PerformanceMonitor.Darling.Service/Mcp/DarlingMcpDataTools.cs")]
    public void BothSkusTools_EmitTheRegressionFields(string relative)
    {
        var source = ReadRepoFile(relative);

        Assert.Contains("regressed_from_productive = r.AnyRegression,", source, StringComparison.Ordinal);
        Assert.Contains("last_productive_at = r.LastProductiveTime?.ToString(\"o\"),", source, StringComparison.Ordinal);
        Assert.Contains("regression_finding = r.AnyRegressionFinding,", source, StringComparison.Ordinal);
        /* #3885 item 3: the output-class arm rides the same four names off one shared predicate (AnyRegression),
           plus the count that distinguishes it — a zero-row run streak is the shape the status arm cannot see. */
        Assert.Contains("zero_row_success_runs = r.TrailingZeroRowSuccessRuns,", source, StringComparison.Ordinal);

        /* The rows figure is served under a name that claims a scope ONLY where that reading holds. On a
           row that is not regressed it is just rows_stored, which is already on the row under its own
           name - serving it twice, once under a name claiming seven pre-regression days, is how a field
           starts making a claim its derivation does not support. */
        Assert.Contains(
            "rows_in_prior_7d = r.AnyRegression ? r.RowsStored : (long?)null,",
            source,
            StringComparison.Ordinal);
    }

    private static string ReadRepoFile(string relativePath, [CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;
        var parts = relativePath.Split('/');
        while (dir is not null && !File.Exists(Path.Combine(new[] { dir }.Concat(parts).ToArray())))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);
        return File.ReadAllText(Path.Combine(new[] { dir! }.Concat(parts).ToArray()));
    }
}
