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
/// history's job name, case-insensitive through the store's <c>lower()</c>, with leading and trailing white space
/// ignored. The engine meets a tag and its runs by the exact trimmed name the store hands the runs back under, and a tag
/// with no history under that name by a history no tag claims that matches it ignoring case (#10632).
/// The name is the key, so a job
/// dropped and recreated under the same name keeps its tag and its runs pool across the two job ids, which is accepted.
/// <see cref="MustFinishBy"/> is a time of day on the server's local clock, the clock job history records run starts
/// in.</summary>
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
    /// <summary>The fit is <see cref="MaintenanceFitQuality.Weak"/>, so the answer states the fit and gives no growth
    /// number.</summary>
    WeakFit,
    /// <summary>Today's data size is 0 or less or not known (the newest total is too old), or the crossing does not
    /// compute, so the answer gives no growth number and says why.</summary>
    NoGrowthNumber,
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

/// <summary>One tagged job's projection (#10527). <see cref="WindowSeconds"/> is the median over the fitted runs of the
/// time from each run's start to the first <see cref="MaintenanceJobTag.MustFinishBy"/> at or after it.
/// <see cref="LatestStartLocal"/> is the newest run of any outcome, shown and never used for the window.
/// <see cref="CurrentDataSizeMb"/> is today's data size, null when it is not known (the newest total is too old, or no
/// run has a size).
/// <see cref="CrossingGrowth"/> is the data multiplier at which the fitted duration fills the window.
/// <see cref="ProjectedSecondsAtMultiplier"/> is the fitted duration at the multiplier times today's size, never below 0.
/// It is null when the status gives no growth number for want of runs, sizes or a fit, when the line does not grow with
/// size, and when the fit is weak, in any status, <see cref="MaintenanceProjectionStatus.PastWindowToday"/> included. Runs
/// left out of the fit are counted by outcome.</summary>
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

/// <summary>What the store says about one server beside its runs (#10527). <see cref="JobHistoryCollected"/> is whether
/// the server has any job history at all. <see cref="HasAgentBackupJob"/> is whether it runs an Agent backup job.
/// <see cref="CurrentDataSizeMb"/> is the newest collected data size, null to take the newest run's size.
/// <see cref="UnreadDatabases"/> counts databases left out of every size total because no collection read their used
/// size. <see cref="ClockCollected"/> is false when no time zone or UTC offset is collected, so run starts were read as
/// UTC. <see cref="StaleDataSizeAtUtc"/> is the collection time of the newest total when it is more than
/// <see cref="MaintenanceWindowProjection.MaxDataSizeAgeHours"/> hours before the as-of instant: today's size is then
/// not known, and no job gets a growth number. <see cref="JobHistoryEngineCapable"/> is true when the caller found no
/// engine reason that keeps the job history collector off the server (#10632): a SQL Server target, one whose engine the
/// registry does not know yet, and, in <c>get_maintenance_jobs</c>, one whose registry read failed. It is false when the
/// server's engine has no Agent job history (a PostgreSQL target or an Azure SQL Database), and false by default for a
/// caller that does not say. <see cref="JobHistoryCollectorSucceeded"/> is whether the job history collector has a
/// successful run recorded for the server. Both are read only when <see cref="JobHistoryCollected"/> is false, and they
/// pick which sentence the server gets for its missing job history.</summary>
public sealed record MaintenanceServerFacts(
    bool JobHistoryCollected = true,
    bool HasAgentBackupJob = true,
    decimal? CurrentDataSizeMb = null,
    int UnreadDatabases = 0,
    bool ClockCollected = true,
    DateTime? StaleDataSizeAtUtc = null,
    bool JobHistoryEngineCapable = false,
    bool JobHistoryCollectorSucceeded = false);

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
/// <para>The window is a time of day on the server's local clock. A run's deadline is the first time the clock shows that
/// time at or after the run's start, so a run that starts at 23:00 with a deadline of 02:00 has 3 hours and is on time
/// when it ends by 02:00. Run starts and the deadline are both wall clock, so a 06:00 deadline stays 06:00 local on both
/// sides of a daylight-saving change. Each fitted run's window is measured from its own start, and the projection uses
/// the median of those, so a manual daytime run or a failed run at an odd hour does not set it.</para>
///
/// <para>The data multiplier at which the line's duration fills the window is the crossing growth, against the newest
/// collected data size. A newest total more than <see cref="MaxDataSizeAgeHours"/> hours old is not today's size, so it
/// gives no growth number and the answer names its date. Beyond <see cref="MaxProjectedGrowth"/> times today's data the answer is "fits at up to" that,
/// because a straight line carried that far is a guess. A crossing past the largest size the runs measured is marked as
/// beyond measured size. A fit with R squared under <see cref="ModerateFitRSquared"/> is weak: the answer states the fit
/// and gives no growth number. The cutoffs, 0.7 for strong and 0.4 for moderate, are the usual reading of R squared for
/// one predictor and are not yet scored against held-out history.</para>
/// </summary>
public static class MaintenanceWindowProjection
{
    /// <summary>A fit needs this many successful runs with a data size.</summary>
    public const int MinFittedRuns = 5;

    /// <summary>The fitted runs' data size must spread by this share of their largest size.</summary>
    public const double MinSizeSpreadShare = 0.05;

    /// <summary>The largest data multiplier the engine projects to.</summary>
    public const decimal MaxProjectedGrowth = 10m;

    /// <summary>A data size total older than this many hours is not a run's size, nor today's.</summary>
    public const int MaxDataSizeAgeHours = 24;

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

    /// <summary>The sentence a server with no job history at all gets, in place of the backup sentence, when its engine has
    /// no Agent job history (a PostgreSQL target or an Azure SQL Database), and for a caller that does not say its
    /// engine can keep job history.</summary>
    public const string JobHistoryNotCollectedAssumption =
        "No Agent job history is collected for this server, so its Agent jobs, backups among them, cannot be judged here.";

    /// <summary>The sentence a server with no job history gets when its engine can keep job history and the job history
    /// collector has no successful run recorded for it (#10632), such as a server added before the collector's first
    /// run.</summary>
    public const string JobHistoryNotCollectedYetAssumption =
        "No Agent job history is collected for this server yet, so its Agent jobs, backups among them, are judged once the job history collector stores its runs.";

    /// <summary>The sentence a server with no job history gets when its engine can keep job history and the job history
    /// collector has run on it successfully (#10632): the collector found no Agent job runs, as on an instance with no
    /// Agent jobs, a stopped Agent or no Agent at all (Express). It promises no later history.</summary>
    public const string JobHistoryNoneFoundAssumption =
        "The job history collector runs on this server but stored no Agent job history in the lookback: the server has no Agent jobs that ran, or its Agent is stopped or absent. Its Agent jobs, backups among them, cannot be judged here.";

    /// <summary>The sentence a server with no collected time zone or UTC offset gets: its run starts were read as UTC.</summary>
    public const string NoServerClockAssumption =
        "No time zone or UTC offset is collected for this server, so its run starts are read as UTC and can pair with a data size from hours away.";

    /// <summary>The sentence for databases left out of every size total, by how many there are.</summary>
    public static string UnreadDatabasesAssumption(int count) =>
        count == 1
            ? "1 database had no readable used size in any collection of the lookback, such as an unreadable availability group secondary, and is left out of the data size."
            : $"{count.ToString(CultureInfo.InvariantCulture)} databases had no readable used size in any collection of the lookback, such as unreadable availability group secondaries, and are left out of the data size.";

    /// <summary>The sentence a server gets when its newest data size total is too old to be today's, with that total's
    /// collection time.</summary>
    public static string StaleDataSizeAssumption(DateTime collectedUtc) =>
        $"The newest data size total was collected {StaleText(collectedUtc)}, more than {MaxDataSizeAgeHours.ToString(CultureInfo.InvariantCulture)} hours before the as-of instant, so today's data size is not known and no job gets a growth number.";

    private static string StaleText(DateTime collectedUtc) =>
        collectedUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC";

    /// <summary>Projects every job in <paramref name="tags"/> from the runs in <paramref name="histories"/>, with job
    /// history taken as collected and today's data size as the newest run's.</summary>
    public static MaintenanceWindowResult Project(
        IReadOnlyList<MaintenanceJobTag> tags,
        IReadOnlyList<MaintenanceJobHistory> histories,
        bool serverHasAgentBackupJob,
        DateTime asOfUtc,
        decimal dataMultiplier) =>
        Project(tags, histories, new MaintenanceServerFacts(HasAgentBackupJob: serverHasAgentBackupJob), asOfUtc, dataMultiplier);

    /// <summary>Projects every job in <paramref name="tags"/> from the runs in <paramref name="histories"/>, with data size
    /// scaled by <paramref name="dataMultiplier"/> (above 0, 1 for today's data). <paramref name="facts"/> says what the
    /// store holds about the server. A backup tag counts as an Agent backup job. Today's data size, the base of every
    /// growth number, is <see cref="MaintenanceServerFacts.CurrentDataSizeMb"/>, else the size of the newest run that has
    /// one, whatever its outcome. With <see cref="MaintenanceServerFacts.StaleDataSizeAtUtc"/> set it is not known, and
    /// a job that can be fitted gets no growth number. The multiplier scales the projected duration
    /// (<see cref="MaintenanceJobProjection.ProjectedSecondsAtMultiplier"/>) only. The status and the crossing are always
    /// against today's size.</summary>
    public static MaintenanceWindowResult Project(
        IReadOnlyList<MaintenanceJobTag> tags,
        IReadOnlyList<MaintenanceJobHistory> histories,
        MaintenanceServerFacts facts,
        DateTime asOfUtc,
        decimal dataMultiplier)
    {
        ArgumentNullException.ThrowIfNull(tags);
        ArgumentNullException.ThrowIfNull(histories);
        ArgumentNullException.ThrowIfNull(facts);
        if (dataMultiplier <= 0m)
        {
            throw new ArgumentOutOfRangeException(nameof(dataMultiplier), dataMultiplier, "The data multiplier must be above 0.");
        }

        /* A tag and its runs meet by the exact trimmed name first (#10632). The store matches a run to a tag by its own
           lower() and hands each run back under the tag name it matched, so an ignore-case rule here would join two tags
           that the store keeps apart (two names that differ only by a capital outside ASCII on a C collation store), and
           a run that matched two tags would count twice in one fit. A tag with no history under its exact name takes the
           histories that match it ignoring case and that no tag has claimed, each history going to one tag at most, so a
           caller that passes job history's own spelling still meets its tag. */
        var byName = histories
            .GroupBy(h => h.JobName.Trim(), StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.SelectMany(h => h.Runs).ToList(), StringComparer.Ordinal);
        var distinctTags = tags.Select(t => t with { JobName = t.JobName.Trim() })
            .GroupBy(t => t.JobName, StringComparer.Ordinal).Select(g => g.First()).ToList();
        var claimed = distinctTags.Select(t => t.JobName).Where(byName.ContainsKey).ToHashSet(StringComparer.Ordinal);

        var jobs = new List<MaintenanceJobProjection>();
        foreach (var tag in distinctTags)
        {
            if (!byName.TryGetValue(tag.JobName, out var runs))
            {
                var loose = byName.Keys
                    .Where(k => !claimed.Contains(k) && string.Equals(k, tag.JobName, StringComparison.OrdinalIgnoreCase))
                    .ToList();
                claimed.UnionWith(loose);
                runs = loose.SelectMany(k => byName[k]).ToList();
            }
            jobs.Add(ProjectJob(tag, runs, facts, dataMultiplier));
        }

        var assumptions = new List<string> { UntestedAssumption, ServerTotalSizeAssumption };
        if (facts.StaleDataSizeAtUtc is { } staleAt)
        {
            assumptions.Add(StaleDataSizeAssumption(staleAt));
        }
        if (!facts.ClockCollected)
        {
            assumptions.Add(NoServerClockAssumption);
        }
        if (facts.UnreadDatabases > 0)
        {
            assumptions.Add(UnreadDatabasesAssumption(facts.UnreadDatabases));
        }
        if (!facts.JobHistoryCollected)
        {
            assumptions.Add(!facts.JobHistoryEngineCapable ? JobHistoryNotCollectedAssumption
                : facts.JobHistoryCollectorSucceeded ? JobHistoryNoneFoundAssumption
                : JobHistoryNotCollectedYetAssumption);
        }
        else if (!facts.HasAgentBackupJob && !tags.Any(t => t.Kind == MaintenanceJobKind.Backup))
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

    /// <summary>The median of <paramref name="values"/>, the mean of the middle two for an even count.</summary>
    private static double Median(IReadOnlyList<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        var mid = sorted.Count / 2;
        return sorted.Count % 2 == 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
    }

    private static MaintenanceJobProjection ProjectJob(
        MaintenanceJobTag tag, List<MaintenanceWindowRun> runs, MaintenanceServerFacts facts, decimal multiplier)
    {
        var failed = runs.Count(r => r.Outcome == MaintenanceRunOutcome.Failed);
        var canceled = runs.Count(r => r.Outcome == MaintenanceRunOutcome.Canceled);
        var retry = runs.Count(r => r.Outcome == MaintenanceRunOutcome.Retry);
        var succeeded = runs.Where(r => r.Outcome == MaintenanceRunOutcome.Succeeded).ToList();
        var noSize = succeeded.Count(r => r.DataSizeMb is null);
        var fitted = succeeded.Where(r => r.DataSizeMb is not null).OrderBy(r => r.StartLocal).ToList();
        var latest = runs.OrderBy(r => r.StartLocal).LastOrDefault();
        /* The window is the median over the fitted runs, each measured from its own start, so one manual or failed run at
           an odd hour does not set it, and a job with two schedules takes the window most of its fitted runs had. */
        double? window = fitted.Count == 0 ? null : Median(fitted.Select(r => WindowSecondsFrom(r.StartLocal, tag.MustFinishBy)).ToList());
        /* Today's size is the newest collected total. Without one it is the newest run's size whatever its outcome, so a
           newer failed run at a larger size still moves it. A newest total too old to be today's leaves it unknown: a run's
           size is older still, so it is no stand-in. */
        var current = facts.StaleDataSizeAtUtc is not null
            ? null
            : facts.CurrentDataSizeMb ?? runs.Where(r => r.DataSizeMb is not null).OrderBy(r => r.StartLocal).LastOrDefault()?.DataSizeMb;
        var leftOut = LeftOutText(failed, canceled, retry, noSize);

        MaintenanceJobProjection Result(MaintenanceProjectionStatus status, MaintenanceDurationFit? fit,
            double? projected, decimal? crossing, bool beyond, string summary) =>
            new(tag.JobName, tag.Kind, tag.MustFinishBy, status, fit, latest?.StartLocal, window, current, projected, crossing,
                beyond, fitted.Count, failed, canceled, retry, noSize, summary + leftOut);

        if (fitted.Count < MinFittedRuns)
        {
            return Result(MaintenanceProjectionStatus.TooFewRuns, null, null, null, false,
                $"{fitted.Count} successful runs with a data size in the lookback, {MinFittedRuns} are needed for a projection.");
        }

        var sizes = fitted.Select(r => (double)r.DataSizeMb!.Value).ToList();
        var maxSize = sizes.Max();
        if (maxSize <= 0 || (maxSize - sizes.Min()) / maxSize < MinSizeSpreadShare)
        {
            return Result(MaintenanceProjectionStatus.NoSizeSpread, null, null, null, false,
                $"The data size moved less than {MinSizeSpreadShare.ToString("P0", CultureInfo.InvariantCulture)} across the fitted runs, so duration cannot be fitted against it.");
        }

        var fit = Fit(sizes, fitted.Select(r => (double)r.DurationSeconds).ToList());
        var fitText = $" Fit: {Quality(fit.Quality)}, R squared {fit.RSquared.ToString("0.00", CultureInfo.InvariantCulture)} over {fit.Runs} runs.";
        var windowText = $"the window to {tag.MustFinishBy.ToString("HH:mm", CultureInfo.InvariantCulture)} ({Duration(window!.Value)}, the median from each fitted run's start)";

        if (current is null)
        {
            var why = facts.StaleDataSizeAtUtc is { } staleAt
                ? $"the newest total was collected {StaleText(staleAt)}, more than {MaxDataSizeAgeHours.ToString(CultureInfo.InvariantCulture)} hours before the as-of instant"
                : "no data size total was collected";
            return Result(MaintenanceProjectionStatus.NoGrowthNumber, fit, null, null, false,
                $"Today's data size is not known: {why}, so no growth number is given against {windowText}." + fitText);
        }

        var m = (double)multiplier;
        var currentMb = (double)current.Value;
        /* A line that does not grow with size projects no duration at a multiplier, and a line through a negative
           intercept never projects a negative one. */
        double? projected = fit.SecondsPerMb > 0 ? Math.Max(0, fit.InterceptSeconds + fit.SecondsPerMb * currentMb * m) : null;

        /* An overrun today comes first, whatever the slope: a flat or shrinking line that already ends past the window is
           past it now. */
        var today = fit.InterceptSeconds + fit.SecondsPerMb * currentMb;
        if (today >= window.Value)
        {
            /* A weak fit projects no duration here either: the status still says the job is past the window today. */
            return Result(MaintenanceProjectionStatus.PastWindowToday, fit, fit.Quality == MaintenanceFitQuality.Weak ? null : projected, null, false,
                $"At today's data size the fitted duration, {Duration(today)}, already ends past {windowText}." + fitText);
        }

        if (currentMb <= 0)
        {
            return Result(MaintenanceProjectionStatus.NoGrowthNumber, fit, null, null, false,
                $"Today's data size is {current.Value.ToString("0.##", CultureInfo.InvariantCulture)} MB, so growth has no base and no growth number is given against {windowText}." + fitText);
        }

        if (fit.SecondsPerMb <= 0)
        {
            return Result(MaintenanceProjectionStatus.NotGrowingWithSize, fit, null, null, false,
                $"Duration does not grow with data size in the fitted runs, so data growth does not move it past {windowText}." + fitText);
        }

        if (fit.Quality == MaintenanceFitQuality.Weak)
        {
            return Result(MaintenanceProjectionStatus.WeakFit, fit, null, null, false,
                $"Duration follows data size too loosely to project against {windowText}: R squared {fit.RSquared.ToString("0.00", CultureInfo.InvariantCulture)} is under the {ModerateFitRSquared.ToString("0.0", CultureInfo.InvariantCulture)} a moderate fit needs, so no growth number is given."
                + fitText);
        }

        var crossingRaw = (window.Value - fit.InterceptSeconds) / (fit.SecondsPerMb * currentMb);
        if (!double.IsFinite(crossingRaw))
        {
            return Result(MaintenanceProjectionStatus.NoGrowthNumber, fit, null, null, false,
                $"The growth at which the fitted duration fills {windowText} does not compute, so no growth number is given." + fitText);
        }
        if (crossingRaw > (double)MaxProjectedGrowth)
        {
            return Result(MaintenanceProjectionStatus.FitsUpTo, fit, projected, null, false,
                $"Fits at up to {MaxProjectedGrowth.ToString("0", CultureInfo.InvariantCulture)}x data inside {windowText}." + fitText);
        }

        var crossing = decimal.Round((decimal)crossingRaw, 2);
        var beyond = crossingRaw * currentMb > maxSize;
        return Result(MaintenanceProjectionStatus.CrossesWindow, fit, projected, crossing, beyond,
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
