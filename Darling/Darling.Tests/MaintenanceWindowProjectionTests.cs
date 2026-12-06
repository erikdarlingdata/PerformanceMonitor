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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>#10527: behaviour of the PerfCast maintenance window engine on seeded job runs. The as-of instant is passed
/// in, so nothing reads the clock.</summary>
public sealed class MaintenanceWindowProjectionTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime FirstDay = new(2026, 11, 20, 0, 0, 0, DateTimeKind.Unspecified);
    private const string IndexJob = "Nightly index work";

    /// <summary>Ten daily successful runs starting at <paramref name="startHour"/> local, data size 910 MB to 1000 MB in
    /// 10 MB steps, each lasting <paramref name="durationAt"/> of its size.</summary>
    private static List<MaintenanceWindowRun> GrowingRuns(Func<decimal, long> durationAt, int startHour = 1, int count = 10) =>
        Enumerable.Range(0, count)
            .Select(i =>
            {
                var size = 1000m - 10m * (count - 1 - i);
                return new MaintenanceWindowRun(FirstDay.AddDays(i).AddHours(startHour), durationAt(size), MaintenanceRunOutcome.Succeeded, size);
            })
            .ToList();

    private static MaintenanceJobTag Tag(string name, int finishHour, MaintenanceJobKind kind = MaintenanceJobKind.IndexMaintenance) =>
        new(name, kind, new TimeOnly(finishHour, 0));

    private static MaintenanceJobProjection One(IEnumerable<MaintenanceWindowRun> runs, int finishHour = 6, decimal multiplier = 1m)
    {
        var result = MaintenanceWindowProjection.Project(
            [Tag(IndexJob, finishHour)], [new MaintenanceJobHistory(IndexJob, runs.ToList())], serverHasAgentBackupJob: true, AsOf, multiplier);
        return Assert.Single(result.Jobs);
    }

    [Fact]
    public void DurationGrowingWithSize_CrossesTheWindow_AtTheStatedGrowth()
    {
        /* Duration 6000 s plus 4 s per MB: 10000 s at today's 1000 MB. Start 01:00, finish by 06:00 leaves 18000 s,
           which 6000 + 4 x 1000 x g fills at g = 3. */
        var job = One(GrowingRuns(size => 6000 + 4 * (long)size));

        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(18000d, job.WindowSeconds);
        Assert.Equal(3.00m, job.CrossingGrowth);
        Assert.Equal(1000m, job.CurrentDataSizeMb);
        Assert.Equal(10, job.FittedRuns);
        var fit = Assert.IsType<MaintenanceDurationFit>(job.Fit);
        Assert.Equal(4d, fit.SecondsPerMb, 6);
        Assert.Equal(6000d, fit.InterceptSeconds, 3);
        Assert.Equal(1d, fit.RSquared, 6);
        Assert.Equal(MaintenanceFitQuality.Strong, fit.Quality);
        /* 3x of 1000 MB is past the largest size measured, 1000 MB. */
        Assert.True(job.CrossingBeyondMeasuredSize);
        Assert.Contains("3x data", job.Summary);
        Assert.Equal(10000d, job.ProjectedSecondsAtMultiplier!.Value, 3);
    }

    [Fact]
    public void DataMultiplier_ScalesTheProjectedDuration_NotTheCrossing()
    {
        var job = One(GrowingRuns(size => 6000 + 4 * (long)size), multiplier: 2m);

        Assert.Equal(3.00m, job.CrossingGrowth);
        Assert.Equal(14000d, job.ProjectedSecondsAtMultiplier!.Value, 3);
    }

    [Fact]
    public void FailedAndCanceledRuns_AreLeftOutOfTheFit_AndCounted()
    {
        var runs = GrowingRuns(size => 6000 + 4 * (long)size);
        /* A failed run that ran long and a canceled one that stopped early, at today's size. In the fit they would move
           the line, and the crossing with it. */
        runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(3).AddHours(2), 17000, MaintenanceRunOutcome.Failed, 1000m));
        runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(4).AddHours(2), 5, MaintenanceRunOutcome.Canceled, 990m));
        runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(5).AddHours(2), 7, MaintenanceRunOutcome.Retry, 990m));

        var job = One(runs);

        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(3.00m, job.CrossingGrowth);
        Assert.Equal(10, job.FittedRuns);
        Assert.Equal(1, job.FailedRunsLeftOut);
        Assert.Equal(1, job.CanceledRunsLeftOut);
        Assert.Equal(1, job.RetryRunsLeftOut);
        Assert.Contains("1 failed, 1 canceled, 1 retried", job.Summary);
    }

    [Fact]
    public void WindowThatWrapsMidnight_RunsToTheNextDaysFinishTime()
    {
        /* Start 23:00, finish by 02:00: 3 hours, 10800 s. Duration 3000 s plus 4 s per MB fills it at
           (10800 - 3000) / 4000 = 1.95x. */
        var job = One(GrowingRuns(size => 3000 + 4 * (long)size, startHour: 23), finishHour: 2);

        Assert.Equal(10800d, job.WindowSeconds);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(1.95m, job.CrossingGrowth);
    }

    [Theory]
    [InlineData(23, 0, 2, 0, 10800)]
    [InlineData(1, 0, 6, 0, 18000)]
    [InlineData(0, 30, 0, 15, 85500)]
    [InlineData(6, 0, 6, 0, 0)]
    public void WindowSeconds_RunToTheNextFinishTime_AtOrAfterTheStart(int startHour, int startMinute, int finishHour, int finishMinute, double expected)
    {
        var start = FirstDay.AddHours(startHour).AddMinutes(startMinute);
        Assert.Equal(expected, MaintenanceWindowProjection.WindowSecondsFrom(start, new TimeOnly(finishHour, finishMinute)));
    }

    [Fact]
    public void UntaggedJob_IsIgnored_AndATagMatchesCaseInsensitively()
    {
        var result = MaintenanceWindowProjection.Project(
            [Tag("NIGHTLY INDEX WORK", 6)],
            [
                new MaintenanceJobHistory(IndexJob, GrowingRuns(size => 6000 + 4 * (long)size)),
                new MaintenanceJobHistory("Hourly cleanup", GrowingRuns(size => 20 * (long)size)),
            ],
            serverHasAgentBackupJob: true, AsOf, 1m);

        var job = Assert.Single(result.Jobs);
        Assert.Equal("NIGHTLY INDEX WORK", job.JobName);
        Assert.Equal(3.00m, job.CrossingGrowth);
    }

    [Fact]
    public void TaggedJobWithNoRuns_GetsNoProjection_AndSaysWhy()
    {
        var result = MaintenanceWindowProjection.Project([Tag(IndexJob, 6)], [], serverHasAgentBackupJob: true, AsOf, 1m);

        var job = Assert.Single(result.Jobs);
        Assert.Equal(MaintenanceProjectionStatus.TooFewRuns, job.Status);
        Assert.Null(job.Fit);
        Assert.Null(job.WindowSeconds);
        Assert.StartsWith("0 successful runs", job.Summary);
    }

    [Fact]
    public void TooFewRuns_GetNoProjection_AndSayWhy()
    {
        var job = One(GrowingRuns(size => 6000 + 4 * (long)size, count: MaintenanceWindowProjection.MinFittedRuns - 1));

        Assert.Equal(MaintenanceProjectionStatus.TooFewRuns, job.Status);
        Assert.Null(job.Fit);
        Assert.Null(job.CrossingGrowth);
        Assert.Contains($"{MaintenanceWindowProjection.MinFittedRuns} are needed", job.Summary);
    }

    [Fact]
    public void RunsWithNoDataSize_AreLeftOut_AndCounted()
    {
        var runs = GrowingRuns(size => 6000 + 4 * (long)size, count: MaintenanceWindowProjection.MinFittedRuns);
        runs[0] = runs[0] with { DataSizeMb = null };

        var job = One(runs);

        Assert.Equal(MaintenanceProjectionStatus.TooFewRuns, job.Status);
        Assert.Equal(1, job.RunsWithoutSizeLeftOut);
        Assert.Contains("1 with no data size", job.Summary);
    }

    [Fact]
    public void NoSizeSpread_GetsNoProjection_AndSaysWhy()
    {
        var runs = GrowingRuns(size => 6000 + 4 * (long)size).Select(r => r with { DataSizeMb = 1000m }).ToList();

        var job = One(runs);

        Assert.Equal(MaintenanceProjectionStatus.NoSizeSpread, job.Status);
        Assert.Null(job.Fit);
        Assert.Contains("cannot be fitted", job.Summary);
    }

    [Fact]
    public void DurationAlreadyPastTheWindow_SaysSoAtTodaysSize()
    {
        /* 20 s per MB: 20000 s at 1000 MB, past the 18000 s window. */
        var job = One(GrowingRuns(size => 20 * (long)size));

        Assert.Equal(MaintenanceProjectionStatus.PastWindowToday, job.Status);
        Assert.Null(job.CrossingGrowth);
    }

    [Fact]
    public void SmallGrowthSlope_FitsAtUpToTheCap()
    {
        /* 1 s per MB from 600 s: 1600 s at 1000 MB, and the 18000 s window is reached past 10x. */
        var job = One(GrowingRuns(size => 600 + (long)size));

        Assert.Equal(MaintenanceProjectionStatus.FitsUpTo, job.Status);
        Assert.Null(job.CrossingGrowth);
        Assert.Contains("Fits at up to 10x", job.Summary);
    }

    [Fact]
    public void DurationShrinkingWithSize_IsNotGrowingWithSize()
    {
        var job = One(GrowingRuns(size => 20000 - 10 * (long)size));

        Assert.Equal(MaintenanceProjectionStatus.NotGrowingWithSize, job.Status);
        Assert.Null(job.CrossingGrowth);
    }

    [Fact]
    public void EveryResult_IsLabeledUntested_AndStatesTheSizeBasis()
    {
        var result = MaintenanceWindowProjection.Project([Tag(IndexJob, 6)], [], serverHasAgentBackupJob: true, AsOf, 1m);

        Assert.True(result.Untested);
        Assert.Contains(MaintenanceWindowProjection.UntestedAssumption, result.Assumptions);
        Assert.Contains(MaintenanceWindowProjection.ServerTotalSizeAssumption, result.Assumptions);
        Assert.DoesNotContain(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, result.Assumptions);
    }

    [Fact]
    public void ServerWithNoAgentBackups_GetsTheBackupsOutsideAgentSentence()
    {
        var none = MaintenanceWindowProjection.Project([Tag(IndexJob, 6)], [], serverHasAgentBackupJob: false, AsOf, 1m);
        Assert.Contains(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, none.Assumptions);

        /* A tagged backup job is an Agent backup job. */
        var tagged = MaintenanceWindowProjection.Project(
            [Tag("Nightly full backup", 5, MaintenanceJobKind.Backup)], [], serverHasAgentBackupJob: false, AsOf, 1m);
        Assert.DoesNotContain(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, tagged.Assumptions);
    }

    [Fact]
    public void DataMultiplier_MustBeAboveZero()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            MaintenanceWindowProjection.Project([Tag(IndexJob, 6)], [], serverHasAgentBackupJob: true, AsOf, 0m));
    }

    [Fact]
    public void ManualDaytimeRun_AsTheLatestRun_DoesNotSetTheWindow()
    {
        /* A successful run started by hand at 14:00 after the last nightly run, on the line. From 14:00 the window to
           06:00 is 16 hours. The median over the fitted runs is the nightly 01:00 window, 18000 s, so the crossing stays 3x. */
        var runs = GrowingRuns(size => 6000 + 4 * (long)size);
        runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(10).AddHours(14), 10000, MaintenanceRunOutcome.Succeeded, 1000m));

        var job = One(runs);

        Assert.Equal(FirstDay.AddDays(10).AddHours(14), job.LatestStartLocal);
        Assert.Equal(18000d, job.WindowSeconds);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(3.00m, job.CrossingGrowth);
    }

    [Fact]
    public void FailedRunAtAnOddHour_AsTheLatestRun_DoesNotSetTheWindow()
    {
        /* A failed rerun at 09:00 would give 21 hours to 06:00. It is not a fitted run, so it does not set the window. */
        var runs = GrowingRuns(size => 6000 + 4 * (long)size);
        runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(10).AddHours(9), 40, MaintenanceRunOutcome.Failed, 1000m));

        var job = One(runs);

        Assert.Equal(18000d, job.WindowSeconds);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(3.00m, job.CrossingGrowth);
    }

    [Fact]
    public void JobWithTwoSchedules_TakesTheMedianWindowOfItsFittedRuns()
    {
        /* Seven runs at 23:00 (7 hours to 06:00, 25200 s) and four at 12:00 (18 hours, 64800 s), all on one line. The
           median of the eleven windows is 25200 s, and the crossing is (25200 - 6000) / 4000 = 4.8x. */
        var runs = GrowingRuns(size => 6000 + 4 * (long)size, startHour: 23, count: 7);
        foreach (var (day, size) in new[] { (0, 960m), (1, 970m), (2, 980m), (3, 990m) })
        {
            runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(day).AddHours(12), 6000 + 4 * (long)size, MaintenanceRunOutcome.Succeeded, size));
        }

        var job = One(runs);

        Assert.Equal(25200d, job.WindowSeconds);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(4.80m, job.CrossingGrowth);
    }

    [Fact]
    public void RunStartingAt2300_WithADeadlineOf0200_IsOnTime()
    {
        /* 1000 s plus 8 s per MB: 9000 s, 2 h 30 m, at today's 1000 MB. Start 23:00, deadline 02:00 the next day: 10800 s,
           so the job is on time today and passes the window at (10800 - 1000) / 8000 = 1.225x. */
        var job = One(GrowingRuns(size => 1000 + 8 * (long)size, startHour: 23), finishHour: 2);

        Assert.Equal(10800d, job.WindowSeconds);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.True(job.CrossingGrowth > 1m);
    }

    [Fact]
    public void ModerateFit_GivesAGrowthNumber_AndSaysModerate()
    {
        /* The line plus 100 s up and down on alternate runs: R squared 0.49, between the 0.4 and 0.7 cutoffs. */
        var runs = GrowingRuns(size => 6000 + 4 * (long)size).Select((r, i) => r with { DurationSeconds = r.DurationSeconds + (i % 2 == 0 ? 100 : -100) }).ToList();

        var job = One(runs);

        var fit = Assert.IsType<MaintenanceDurationFit>(job.Fit);
        Assert.Equal(MaintenanceFitQuality.Moderate, fit.Quality);
        Assert.Equal(0.49d, fit.RSquared, 2);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(3.37m, job.CrossingGrowth);
        Assert.Contains("Fit: moderate", job.Summary);
    }

    [Fact]
    public void WeakFit_StatesItsFit_AndGivesNoGrowthNumber()
    {
        /* The line plus 300 s up and down on alternate runs: R squared 0.04, under the 0.4 a moderate fit needs. The slope
           is still positive, so only the fit's quality withholds the number. */
        var runs = GrowingRuns(size => 6000 + 4 * (long)size).Select((r, i) => r with { DurationSeconds = r.DurationSeconds + (i % 2 == 0 ? 300 : -300) }).ToList();

        var job = One(runs);

        var fit = Assert.IsType<MaintenanceDurationFit>(job.Fit);
        Assert.Equal(MaintenanceFitQuality.Weak, fit.Quality);
        Assert.True(fit.SecondsPerMb > 0);
        Assert.Equal(MaintenanceProjectionStatus.WeakFit, job.Status);
        Assert.Null(job.CrossingGrowth);
        Assert.Contains("R squared 0.04", job.Summary);
        Assert.Contains("no growth number", job.Summary);
    }

    [Fact]
    public void WeakFit_PastTheWindowToday_SaysSo_AndProjectsNoDuration()
    {
        /* The same R squared 0.04 runs, about 10000 s at today's size, against a 01:00 to 03:00 window of 7200 s, at twice
           the data. The status says the job is past the window today, and the weak fit gives no projected duration. */
        var runs = GrowingRuns(size => 6000 + 4 * (long)size).Select((r, i) => r with { DurationSeconds = r.DurationSeconds + (i % 2 == 0 ? 300 : -300) }).ToList();

        var job = One(runs, finishHour: 3, multiplier: 2m);

        var fit = Assert.IsType<MaintenanceDurationFit>(job.Fit);
        Assert.Equal(MaintenanceFitQuality.Weak, fit.Quality);
        Assert.Equal("0.04", fit.RSquared.ToString("0.00", System.Globalization.CultureInfo.InvariantCulture));
        Assert.True(fit.SecondsPerMb > 0);
        Assert.Equal(MaintenanceProjectionStatus.PastWindowToday, job.Status);
        Assert.Null(job.CrossingGrowth);
        Assert.Null(job.ProjectedSecondsAtMultiplier);
        Assert.Contains("already ends past", job.Summary);
    }

    [Fact]
    public void CrossingInsideTheMeasuredSizes_IsNotBeyondMeasuredSize_AndTodaysSizeIsTheNewestTotal()
    {
        /* 10 s per MB: 9100 s to 10000 s over 910 MB to 1000 MB. Start 01:00, finish by 03:40 is 9600 s, which the line
           fills at 960 MB. The newest total is 900 MB, after the server shrank, so the crossing is 960 / 900 = 1.07x and it
           is inside the sizes the runs measured. */
        var result = MaintenanceWindowProjection.Project(
            [new MaintenanceJobTag(IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(3, 40))],
            [new MaintenanceJobHistory(IndexJob, GrowingRuns(size => 10 * (long)size))],
            new MaintenanceServerFacts(CurrentDataSizeMb: 900m), AsOf, 1m);

        var job = Assert.Single(result.Jobs);
        Assert.Equal(900m, job.CurrentDataSizeMb);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(1.07m, job.CrossingGrowth);
        Assert.False(job.CrossingBeyondMeasuredSize);
        Assert.DoesNotContain("beyond the largest", job.Summary);
    }

    [Fact]
    public void TagNameWithSurroundingWhiteSpace_MatchesTheJob()
    {
        var result = MaintenanceWindowProjection.Project(
            [Tag("  Nightly index work ", 6)], [new MaintenanceJobHistory(IndexJob, GrowingRuns(size => 6000 + 4 * (long)size))],
            serverHasAgentBackupJob: true, AsOf, 1m);

        var job = Assert.Single(result.Jobs);
        Assert.Equal(IndexJob, job.JobName);
        Assert.Equal(10, job.FittedRuns);
        Assert.Equal(3.00m, job.CrossingGrowth);
    }

    [Fact]
    public void ServerWithNoJobHistory_SaysSo_InsteadOfTheBackupSentence()
    {
        var result = MaintenanceWindowProjection.Project(
            [Tag(IndexJob, 6)], [], new MaintenanceServerFacts(JobHistoryCollected: false, HasAgentBackupJob: false), AsOf, 1m);

        Assert.Contains(MaintenanceWindowProjection.JobHistoryNotCollectedAssumption, result.Assumptions);
        Assert.DoesNotContain(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, result.Assumptions);
    }

    [Fact]
    public void FlatDurationThatAlreadyOverruns_IsPastTheWindowToday()
    {
        /* Every run takes 20000 s whatever the size: slope 0, past the 18000 s window today. */
        var job = One(GrowingRuns(_ => 20000));

        Assert.Equal(0d, job.Fit!.SecondsPerMb, 9);
        Assert.Equal(MaintenanceProjectionStatus.PastWindowToday, job.Status);
        Assert.Null(job.CrossingGrowth);
    }

    [Fact]
    public void ShrinkingDurationThatAlreadyOverruns_IsPastTheWindowToday()
    {
        /* 30000 s less 10 s per MB: 20000 s at today's 1000 MB, past the 18000 s window, on a falling line. */
        var job = One(GrowingRuns(size => 30000 - 10 * (long)size));

        Assert.True(job.Fit!.SecondsPerMb < 0);
        Assert.Equal(MaintenanceProjectionStatus.PastWindowToday, job.Status);
        Assert.Null(job.CrossingGrowth);
    }

    [Fact]
    public void TodaysSizeOfZero_GivesNoGrowthNumber_AndSaysWhy()
    {
        var result = MaintenanceWindowProjection.Project(
            [Tag(IndexJob, 6)], [new MaintenanceJobHistory(IndexJob, GrowingRuns(size => 6000 + 4 * (long)size))],
            new MaintenanceServerFacts(CurrentDataSizeMb: 0m), AsOf, 1m);

        var job = Assert.Single(result.Jobs);
        Assert.Equal(MaintenanceProjectionStatus.NoGrowthNumber, job.Status);
        Assert.Null(job.CrossingGrowth);
        Assert.Contains("Today's data size is 0 MB", job.Summary);
    }

    [Fact]
    public void TodaysSizeOfZero_WithTheInterceptAtTheWindow_DoesNotThrow()
    {
        /* 18000 s plus 4 s per MB: the intercept is the 18000 s window, so at 0 MB the crossing is 0 / 0. The job at 0 MB
           already fills the window, so it is past it today, with no growth number. */
        var result = MaintenanceWindowProjection.Project(
            [Tag(IndexJob, 6)], [new MaintenanceJobHistory(IndexJob, GrowingRuns(size => 18000 + 4 * (long)size))],
            new MaintenanceServerFacts(CurrentDataSizeMb: 0m), AsOf, 1m);

        var job = Assert.Single(result.Jobs);
        Assert.Equal(MaintenanceProjectionStatus.PastWindowToday, job.Status);
        Assert.Null(job.CrossingGrowth);
    }

    [Fact]
    public void NewerFailedRunsAtALargerSize_MoveTodaysSize()
    {
        /* Two failed runs after the last successful one, at 1100 MB and 1200 MB. With no total passed in, today's size is
           the newest run's, 1200 MB, so the crossing is (18000 - 6000) / (4 x 1200) = 2.5x, not 3x. */
        var runs = GrowingRuns(size => 6000 + 4 * (long)size);
        runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(10).AddHours(1), 300, MaintenanceRunOutcome.Failed, 1100m));
        runs.Add(new MaintenanceWindowRun(FirstDay.AddDays(11).AddHours(1), 300, MaintenanceRunOutcome.Failed, 1200m));

        var job = One(runs);

        Assert.Equal(1200m, job.CurrentDataSizeMb);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, job.Status);
        Assert.Equal(2.50m, job.CrossingGrowth);
        Assert.Equal(2, job.FailedRunsLeftOut);
    }

    [Fact]
    public void StaleTodaysSize_GivesNoGrowthNumber_AndNamesItsDate()
    {
        /* The newest total was collected days before the as-of instant. The runs fit a line that crosses at 3x, but with
           no size for today there is no base for a growth number, and the newest run's size is no stand-in. */
        var collected = new DateTime(2026, 11, 27, 0, 30, 0, DateTimeKind.Unspecified);
        var result = MaintenanceWindowProjection.Project(
            [Tag(IndexJob, 6)], [new MaintenanceJobHistory(IndexJob, GrowingRuns(size => 6000 + 4 * (long)size))],
            new MaintenanceServerFacts(StaleDataSizeAtUtc: collected), AsOf, 2m);

        var job = Assert.Single(result.Jobs);
        Assert.Equal(MaintenanceProjectionStatus.NoGrowthNumber, job.Status);
        Assert.Null(job.CurrentDataSizeMb);
        Assert.Null(job.CrossingGrowth);
        Assert.Null(job.ProjectedSecondsAtMultiplier);
        Assert.Contains("collected 2026-11-27 00:30 UTC", job.Summary);
        Assert.Contains(MaintenanceWindowProjection.StaleDataSizeAssumption(collected), result.Assumptions);
        Assert.Contains("2026-11-27 00:30 UTC", MaintenanceWindowProjection.StaleDataSizeAssumption(collected));
    }

    [Fact]
    public void ShrinkingLine_AtTwiceTheData_ProjectsNoDuration_AndANegativeInterceptNeverProjectsBelowZero()
    {
        /* 15000 s less 10 s per MB: 5000 s today, inside the window, and -5000 s at 2x data. A line that does not grow with
           size projects no duration. */
        var shrinking = One(GrowingRuns(size => 15000 - 10 * (long)size), multiplier: 2m);
        Assert.Equal(MaintenanceProjectionStatus.NotGrowingWithSize, shrinking.Status);
        Assert.Null(shrinking.ProjectedSecondsAtMultiplier);

        /* -5000 s plus 20 s per MB: 15000 s today, crossing at (18000 + 5000) / 20000 = 1.15x. At 0.2x data the line gives
           -1000 s, so the projection is 0. */
        var growing = One(GrowingRuns(size => -5000 + 20 * (long)size), multiplier: 0.2m);
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, growing.Status);
        Assert.Equal(1.15m, growing.CrossingGrowth);
        Assert.Equal(0d, growing.ProjectedSecondsAtMultiplier);
    }

    [Fact]
    public void ServerWithNoClock_AndUnreadDatabases_SaysSo()
    {
        var result = MaintenanceWindowProjection.Project(
            [Tag(IndexJob, 6)], [], new MaintenanceServerFacts(UnreadDatabases: 2, ClockCollected: false), AsOf, 1m);

        Assert.Contains(MaintenanceWindowProjection.NoServerClockAssumption, result.Assumptions);
        Assert.Contains(MaintenanceWindowProjection.UnreadDatabasesAssumption(2), result.Assumptions);
        Assert.StartsWith("2 databases", MaintenanceWindowProjection.UnreadDatabasesAssumption(2));

        var known = MaintenanceWindowProjection.Project([Tag(IndexJob, 6)], [], new MaintenanceServerFacts(), AsOf, 1m);
        Assert.DoesNotContain(MaintenanceWindowProjection.NoServerClockAssumption, known.Assumptions);
        Assert.DoesNotContain(known.Assumptions, a => a.Contains("no readable used size", StringComparison.Ordinal));
    }
}
