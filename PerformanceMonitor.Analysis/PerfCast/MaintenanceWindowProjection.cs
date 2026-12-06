/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>What a tagged maintenance job does (#10527). A backup tag also tells the engine the server has an Agent
/// backup job.</summary>
public enum MaintenanceJobKind
{
    /// <summary>A database backup.</summary>
    Backup,
    /// <summary>An integrity check.</summary>
    IntegrityCheck,
    /// <summary>Index or statistics maintenance.</summary>
    IndexMaintenance,
    /// <summary>Any other job the user tags as maintenance.</summary>
    Other,
}

/// <summary>One Agent job the user tags as maintenance, and its window (#10527). <see cref="JobName"/> matches job
/// history's job name, case-insensitive. <see cref="MustFinishBy"/> is a time of day on the server's local clock, the
/// clock job history records run starts in.</summary>
public sealed record MaintenanceJobTag(string JobName, MaintenanceJobKind Kind, TimeOnly MustFinishBy);

/// <summary>A job run's outcome, by its <c>sysjobhistory</c> run status (0 failed, 1 succeeded, 2 retry, 3 canceled).</summary>
public enum MaintenanceRunOutcome
{
    /// <summary>Run status 0.</summary>
    Failed,
    /// <summary>Run status 1.</summary>
    Succeeded,
    /// <summary>Run status 2.</summary>
    Retry,
    /// <summary>Run status 3.</summary>
    Canceled,
}

/// <summary>One run of a job (#10527). <see cref="StartLocal"/> is the server's local wall clock, as job history records
/// it. <see cref="DataSizeMb"/> is the data size at the run's start, null when none was collected before it.</summary>
public sealed record MaintenanceWindowRun(DateTime StartLocal, long DurationSeconds, MaintenanceRunOutcome Outcome, decimal? DataSizeMb);

/// <summary>One job's runs over the lookback (#10527).</summary>
public sealed record MaintenanceJobHistory(string JobName, IReadOnlyList<MaintenanceWindowRun> Runs);

/// <summary>What a tagged job's projection concludes (#10527).</summary>
public enum MaintenanceProjectionStatus
{
    /// <summary>The projected end passes the window at <see cref="MaintenanceJobProjection.CrossingGrowth"/> times
    /// today's data.</summary>
    CrossesWindow,
    /// <summary>The projected end stays inside the window up to <see cref="MaintenanceWindowProjection.MaxProjectedGrowth"/>
    /// times today's data.</summary>
    FitsUpTo,
    /// <summary>The fitted duration at today's data size already ends past the window.</summary>
    PastWindowToday,
    /// <summary>Duration does not grow with data size in the fitted runs.</summary>
    NotGrowingWithSize,
    /// <summary>Too few successful runs with a data size to fit.</summary>
    TooFewRuns,
    /// <summary>The data size barely moved across the fitted runs, so duration cannot be fitted against it.</summary>
    NoSizeSpread,
}

/// <summary>How well duration follows data size in the fitted runs (#10527), by R squared.</summary>
public enum MaintenanceFitQuality
{
    /// <summary>R squared at or above <see cref="MaintenanceWindowProjection.StrongFitRSquared"/>.</summary>
    Strong,
    /// <summary>R squared at or above <see cref="MaintenanceWindowProjection.ModerateFitRSquared"/>.</summary>
    Moderate,
    /// <summary>R squared below <see cref="MaintenanceWindowProjection.ModerateFitRSquared"/>.</summary>
    Weak,
}

/// <summary>The least-squares line of run duration in seconds on data size in MB, and how well it fits (#10527).</summary>
public sealed record MaintenanceDurationFit(
    double InterceptSeconds, double SecondsPerMb, double RSquared, double ResidualSeconds, int Runs, MaintenanceFitQuality Quality);

/// <summary>One tagged job's projection (#10527). <see cref="WindowSeconds"/> is the time from the latest run's start to
/// the next <see cref="MaintenanceJobTag.MustFinishBy"/> at or after it. <see cref="CrossingGrowth"/> is the data multiplier
/// at which the fitted duration fills that time. Runs left out of the fit are counted by outcome.</summary>
public sealed record MaintenanceJobProjection(
    string JobName,
    MaintenanceJobKind Kind,
    TimeOnly MustFinishBy,
    MaintenanceProjectionStatus Status,
    MaintenanceDurationFit? Fit,
    DateTime? LatestStartLocal,
    double? WindowSeconds,
    decimal? CurrentDataSizeMb,
    double? ProjectedSecondsAtMultiplier,
    decimal? CrossingGrowth,
    bool CrossingBeyondMeasuredSize,
    int FittedRuns,
    int FailedRunsLeftOut,
    int CanceledRunsLeftOut,
    int RetryRunsLeftOut,
    int RunsWithoutSizeLeftOut,
    string Summary);

/// <summary>The maintenance window projection for one server's tagged jobs (#10527). <see cref="Untested"/> is true until
/// a lab window scores the duration fit.</summary>
public sealed record MaintenanceWindowResult(
    DateTime AsOfUtc,
    decimal DataMultiplier,
    bool Untested,
    IReadOnlyList<MaintenanceJobProjection> Jobs,
    IReadOnlyList<string> Assumptions);

/// <summary>
/// PerfCast's maintenance window engine (#10527, part of #10523). Pure: it reads no store and no clock, and the caller
/// passes the as-of instant.
///
/// <para>Per tagged job it fits a least-squares line of run duration on the data size at each run, over the successful
/// runs that have a size. Failed, retried and canceled runs are left out of the fit and counted, because their duration
/// is where they stopped, not how long the work takes. Jobs with no tag are ignored.</para>
///
/// <para>The window is a time of day on the server's local clock. A run's deadline is the next time the clock shows that
/// time at or after the run's start, so a window that wraps midnight (start 23:00, finish by 02:00) gives 3 hours. The
/// projection uses the latest run's start, the job's current schedule.</para>
///
/// <para>The data multiplier at which the line's duration fills the window is the crossing growth. Beyond
/// <see cref="MaxProjectedGrowth"/> times today's data the answer is "fits at up to" that, because a straight line carried
/// that far is a guess. A crossing past the largest size the runs measured is marked as beyond measured size.</para>
/// </summary>
public static class MaintenanceWindowProjection
{
    /// <summary>A fit needs this many successful runs with a data size.</summary>
    public const int MinFittedRuns = 5;

    /// <summary>The fitted runs' data size must spread by this share of their largest size.</summary>
    public const double MinSizeSpreadShare = 0.05;

    /// <summary>The largest data multiplier the engine projects to.</summary>
    public const decimal MaxProjectedGrowth = 10m;

    /// <summary>R squared at or above which a fit is strong.</summary>
    public const double StrongFitRSquared = 0.7;

    /// <summary>R squared at or above which a fit is moderate.</summary>
    public const double ModerateFitRSquared = 0.4;

    /// <summary>The label every result carries until the duration fit is scored.</summary>
    public const string UntestedAssumption =
        "Untested: maintenance window projections are not yet scored against held-out history.";

    /// <summary>The sentence a server with no Agent backup job gets.</summary>
    public const string BackupsOutsideAgentAssumption =
        "No Agent backup job was found for this server. Backups taken outside Agent, such as a platform's automatic backups or a third-party scheduler, are invisible to this projection.";

    /// <summary>The sentence that says what data size means here.</summary>
    public const string ServerTotalSizeAssumption =
        "Data size is the server's total used data file size, because job history does not record which databases a job touches.";

    /// <summary>Projects every job in <paramref name="tags"/> from the runs in <paramref name="histories"/>, with data size
    /// scaled by <paramref name="dataMultiplier"/> (above 0, 1 for today's data). <paramref name="serverHasAgentBackupJob"/>
    /// says whether the server runs any Agent backup job. A backup tag counts as one.</summary>
    public static MaintenanceWindowResult Project(
        IReadOnlyList<MaintenanceJobTag> tags,
        IReadOnlyList<MaintenanceJobHistory> histories,
        bool serverHasAgentBackupJob,
        DateTime asOfUtc,
        decimal dataMultiplier)
    {
        ArgumentNullException.ThrowIfNull(tags);
        ArgumentNullException.ThrowIfNull(histories);
        if (dataMultiplier <= 0m)
        {
            throw new ArgumentOutOfRangeException(nameof(dataMultiplier), dataMultiplier, "The data multiplier must be above 0.");
        }

        var byName = histories
            .GroupBy(h => h.JobName, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(g => g.Key, g => g.SelectMany(h => h.Runs).ToList(), StringComparer.OrdinalIgnoreCase);

        var jobs = new List<MaintenanceJobProjection>();
        foreach (var tag in tags.GroupBy(t => t.JobName, StringComparer.OrdinalIgnoreCase).Select(g => g.First()))
        {
            var runs = byName.TryGetValue(tag.JobName, out var found) ? found : new List<MaintenanceWindowRun>();
            jobs.Add(ProjectJob(tag, runs, dataMultiplier));
        }

        var assumptions = new List<string> { UntestedAssumption, ServerTotalSizeAssumption };
        if (!serverHasAgentBackupJob && !tags.Any(t => t.Kind == MaintenanceJobKind.Backup))
        {
            assumptions.Add(BackupsOutsideAgentAssumption);
        }
        assumptions.Add("Each job's duration is a straight line on data size, fitted over its successful runs. Plan changes, blocking and hardware changes are not in it.");
        if (dataMultiplier != 1m)
        {
            assumptions.Add($"Data size is scaled by {dataMultiplier.ToString("0.##", CultureInfo.InvariantCulture)}x.");
        }

        return new MaintenanceWindowResult(asOfUtc, dataMultiplier, Untested: true, jobs, assumptions);
    }

    /// <summary>Seconds from <paramref name="startLocal"/> to the next time the clock shows <paramref name="mustFinishBy"/>,
    /// at or after the start. A finish-by earlier in the day than the start is the next day's.</summary>
    public static double WindowSecondsFrom(DateTime startLocal, TimeOnly mustFinishBy)
    {
        var deadline = startLocal.Date + mustFinishBy.ToTimeSpan();
        if (deadline < startLocal)
        {
            deadline = deadline.AddDays(1);
        }
        return (deadline - startLocal).TotalSeconds;
    }

    private static MaintenanceJobProjection ProjectJob(MaintenanceJobTag tag, List<MaintenanceWindowRun> runs, decimal multiplier)
    {
        var failed = runs.Count(r => r.Outcome == MaintenanceRunOutcome.Failed);
        var canceled = runs.Count(r => r.Outcome == MaintenanceRunOutcome.Canceled);
        var retry = runs.Count(r => r.Outcome == MaintenanceRunOutcome.Retry);
        var succeeded = runs.Where(r => r.Outcome == MaintenanceRunOutcome.Succeeded).ToList();
        var noSize = succeeded.Count(r => r.DataSizeMb is null);
        var fitted = succeeded.Where(r => r.DataSizeMb is not null).OrderBy(r => r.StartLocal).ToList();
        var latest = runs.OrderBy(r => r.StartLocal).LastOrDefault();
        double? window = latest is null ? null : WindowSecondsFrom(latest.StartLocal, tag.MustFinishBy);
        var leftOut = LeftOutText(failed, canceled, retry, noSize);

        MaintenanceJobProjection Result(MaintenanceProjectionStatus status, MaintenanceDurationFit? fit, decimal? current,
            double? projected, decimal? crossing, bool beyond, string summary) =>
            new(tag.JobName, tag.Kind, tag.MustFinishBy, status, fit, latest?.StartLocal, window, current, projected, crossing,
                beyond, fitted.Count, failed, canceled, retry, noSize, summary + leftOut);

        if (fitted.Count < MinFittedRuns)
        {
            return Result(MaintenanceProjectionStatus.TooFewRuns, null, fitted.LastOrDefault()?.DataSizeMb, null, null, false,
                $"{fitted.Count} successful runs with a data size in the lookback, {MinFittedRuns} are needed for a projection.");
        }

        var sizes = fitted.Select(r => (double)r.DataSizeMb!.Value).ToList();
        var maxSize = sizes.Max();
        var current = fitted[^1].DataSizeMb!.Value;
        if (maxSize <= 0 || (maxSize - sizes.Min()) / maxSize < MinSizeSpreadShare)
        {
            return Result(MaintenanceProjectionStatus.NoSizeSpread, null, current, null, null, false,
                $"The data size moved less than {MinSizeSpreadShare.ToString("P0", CultureInfo.InvariantCulture)} across the fitted runs, so duration cannot be fitted against it.");
        }

        var fit = Fit(sizes, fitted.Select(r => (double)r.DurationSeconds).ToList());
        var m = (double)multiplier;
        var currentMb = (double)current;
        var projected = fit.InterceptSeconds + fit.SecondsPerMb * currentMb * m;
        var fitText = $" Fit: {Quality(fit.Quality)}, R squared {fit.RSquared.ToString("0.00", CultureInfo.InvariantCulture)} over {fit.Runs} runs.";
        var windowText = $"the window to {tag.MustFinishBy.ToString("HH:mm", CultureInfo.InvariantCulture)} ({Duration(window!.Value)} from the latest start)";

        if (fit.SecondsPerMb <= 0)
        {
            return Result(MaintenanceProjectionStatus.NotGrowingWithSize, fit, current, projected, null, false,
                $"Duration does not grow with data size in the fitted runs, so data growth does not move it past {windowText}." + fitText);
        }

        var crossingRaw = (window.Value - fit.InterceptSeconds) / (fit.SecondsPerMb * currentMb);
        if (crossingRaw <= 1)
        {
            return Result(MaintenanceProjectionStatus.PastWindowToday, fit, current, projected, null, false,
                $"At today's data size the fitted duration, {Duration(fit.InterceptSeconds + fit.SecondsPerMb * currentMb)}, already ends past {windowText}." + fitText);
        }
        if (crossingRaw > (double)MaxProjectedGrowth)
        {
            return Result(MaintenanceProjectionStatus.FitsUpTo, fit, current, projected, null, false,
                $"Fits at up to {MaxProjectedGrowth.ToString("0", CultureInfo.InvariantCulture)}x data inside {windowText}." + fitText);
        }

        var crossing = decimal.Round((decimal)crossingRaw, 2);
        var beyond = crossingRaw * currentMb > maxSize;
        return Result(MaintenanceProjectionStatus.CrossesWindow, fit, current, projected, crossing, beyond,
            $"Passes {windowText} at {crossing.ToString("0.##", CultureInfo.InvariantCulture)}x data."
            + (beyond ? " That is beyond the largest data size its runs measured." : "") + fitText);
    }

    private static MaintenanceDurationFit Fit(List<double> x, List<double> y)
    {
        var n = x.Count;
        var meanX = x.Average();
        var meanY = y.Average();
        double sxx = 0, sxy = 0, syy = 0;
        for (var i = 0; i < n; i++)
        {
            sxx += (x[i] - meanX) * (x[i] - meanX);
            sxy += (x[i] - meanX) * (y[i] - meanY);
            syy += (y[i] - meanY) * (y[i] - meanY);
        }
        var slope = sxy / sxx;
        var intercept = meanY - slope * meanX;
        double sse = 0;
        for (var i = 0; i < n; i++)
        {
            var r = y[i] - (intercept + slope * x[i]);
            sse += r * r;
        }
        /* Every run the same duration leaves nothing to explain: R squared 0, and the slope is 0 too. */
        var rSquared = syy == 0 ? 0 : Math.Max(0, 1 - sse / syy);
        var residual = n > 2 ? Math.Sqrt(sse / (n - 2)) : 0;
        var quality = rSquared >= StrongFitRSquared ? MaintenanceFitQuality.Strong
            : rSquared >= ModerateFitRSquared ? MaintenanceFitQuality.Moderate
            : MaintenanceFitQuality.Weak;
        return new MaintenanceDurationFit(intercept, slope, rSquared, residual, n, quality);
    }

    private static string LeftOutText(int failed, int canceled, int retry, int noSize)
    {
        var parts = new List<string>();
        if (failed > 0) parts.Add($"{failed} failed");
        if (canceled > 0) parts.Add($"{canceled} canceled");
        if (retry > 0) parts.Add($"{retry} retried");
        if (noSize > 0) parts.Add($"{noSize} with no data size");
        return parts.Count == 0 ? "" : $" Left out of the fit: {string.Join(", ", parts)}.";
    }

    private static string Quality(MaintenanceFitQuality q) => q switch
    {
        MaintenanceFitQuality.Strong => "strong",
        MaintenanceFitQuality.Moderate => "moderate",
        _ => "weak",
    };

    private static string Duration(double seconds)
    {
        var t = TimeSpan.FromSeconds(Math.Max(0, Math.Round(seconds)));
        return t.TotalHours >= 1
            ? $"{(int)t.TotalHours}h {t.Minutes:00}m"
            : $"{t.Minutes}m {t.Seconds:00}s";
    }
}
