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

/// <summary>One size sample of one database file (#10525). Times are UTC. A null used size is a cycle whose used-space
/// probe failed, and the engine skips it. <see cref="MaxSizeMb"/> is the collector's value: -1 for no cap, 0 for a file
/// that may not grow, else the file's cap in MB. <see cref="AutoGrowthMb"/> is the fixed growth step in MB (null when
/// the file grows by a percent) and <see cref="GrowthPct"/> the percent step (null when it grows by a fixed step). A step
/// of 0 is autogrow off. Both null means the growth setting is not known, and the file is taken to grow.</summary>
public sealed record StorageFileSample(
    DateTime CollectionTimeUtc, decimal? UsedSizeMb, decimal? TotalSizeMb, decimal? MaxSizeMb, decimal? VolumeFreeMb,
    decimal? AutoGrowthMb = null, int? GrowthPct = null);

/// <summary>One database file's size history (#10525). <see cref="FileTypeDesc"/> is sys.database_files.type_desc
/// (ROWS, LOG, FILESTREAM, FULLTEXT).</summary>
public sealed record StorageFileSeries(
    string DatabaseName, int FileId, string FileName, string FileTypeDesc, string? VolumeMountPoint,
    IReadOnlyList<StorageFileSample> Samples);

/// <summary>The kinds of limit a data file's used size runs into (#10525).</summary>
public enum StorageLimitKind
{
    /// <summary>The file's allocated size, for a file that cannot grow: its max size is 0 or its autogrow is off.</summary>
    AllocatedSize,
    /// <summary>The file's own max size.</summary>
    MaxSize,
    /// <summary>The engine's cap on one data file.</summary>
    EngineCap,
    /// <summary>The file's allocated size plus the volume's free space.</summary>
    VolumeFree,
}

/// <summary>One limit for one file: the used size at which it is reached, and the room left to it in MB.</summary>
public sealed record StorageLimit(StorageLimitKind Kind, decimal LimitUsedMb, decimal HeadroomMb);

/// <summary>What a file's projection concludes (#10525).</summary>
public enum StorageProjectionStatus
{
    /// <summary>The 14-day and 60-day lines agree and the first limit is reached inside the lookahead.</summary>
    FullBy,
    /// <summary>The lines agree and no limit is reached inside the lookahead.</summary>
    NotFullWithinLookahead,
    /// <summary>The 14-day and 60-day lines disagree by more than the band, so no date is given.</summary>
    GrowthUneven,
    /// <summary>The 14-day line is flat or shrinking.</summary>
    NotGrowing,
    /// <summary>Too few samples for the 14-day line, or for the 60-day line a date needs.</summary>
    TooLittleHistory,
    /// <summary>Used size is already at or past the first limit.</summary>
    AtLimit,
}

/// <summary>One data file's projection (#10525). Sizes are MB, scaled by the data multiplier where the name says so.
/// <see cref="HeadroomMultiplier"/> is the data multiplier at which today's used size reaches the first limit.</summary>
public sealed record StorageFileProjection(
    string DatabaseName,
    int FileId,
    string FileName,
    string? VolumeMountPoint,
    decimal CurrentUsedMb,
    decimal ScaledUsedMb,
    double? Slope14dMbPerDay,
    double? Slope60dMbPerDay,
    double? ProjectedUsedMbAtLookahead,
    double? Band80MbAtLookahead,
    double? Band95MbAtLookahead,
    IReadOnlyList<StorageLimit> Limits,
    StorageLimit FirstLimit,
    decimal HeadroomMb,
    decimal? HeadroomMultiplier,
    DateTime? FullByUtc,
    StorageProjectionStatus Status,
    string Summary);

/// <summary>A file the projection leaves out, and why (#10525).</summary>
public sealed record StorageFileLeftOut(string DatabaseName, int FileId, string FileName, string Reason);

/// <summary>The storage headroom projection for a set of files (#10525).</summary>
public sealed record StorageHeadroomResult(
    DateTime AsOfUtc,
    int LookaheadDays,
    decimal DataMultiplier,
    IReadOnlyList<StorageFileProjection> Files,
    IReadOnlyList<StorageFileLeftOut> LeftOut,
    IReadOnlyList<string> Assumptions);

/// <summary>
/// PerfCast's storage headroom engine (#10525, part of #10523). Pure: it reads no store and no clock, and the caller
/// passes the as-of instant.
///
/// <para>Per data file it fits a least-squares line of used MB against days over the last 14 days and over the last 60
/// days. The 14-day line's slope is the projection, and it starts from the latest measured used size, so the date, the
/// headroom and the projected size all start from the same reading. The band is the 14-day line's own prediction
/// interval: the residual standard error over the fit times sqrt(1 + 1/n + (d - mean)^2 / Sxx) at day d, times the
/// two-sided Student t quantile at n - 2 degrees of freedom (<see cref="StudentT"/>) for the 80% and the 95% band, so it
/// widens with days ahead and with fewer samples.</para>
///
/// <para>A file's limits are its allocated size when it cannot grow (max size 0 or autogrow off), its max size where
/// one is set, the engine's cap on one data file, and its allocated size plus the volume's free space. Headroom is
/// judged in MB against the first of those, never as a percent of the database. The data multiplier scales used size
/// directly, the line and its band with it.</para>
///
/// <para>"Full by" is given only when the 60-day line, at the point it is checked, sits inside the 14-day line's 95%
/// band, or within 1% of the room left to the first limit, whichever is wider. The point is the day the projection
/// reaches the first limit, or the end of the lookahead when that comes first. Otherwise the answer is "growth uneven,
/// no date".</para>
///
/// <para>Only ROWS files are projected. A log file's used space follows log backups, not data growth, so it is left
/// out and named, as are FILESTREAM and full-text files, which report no used size. tempdb is left out and named
/// because its size follows workload and resets at restart. A file with no sample in the <see cref="RecentSampleDays"/>
/// days before the as-of instant is left out and named: it may be dropped, or its collection stopped.</para>
/// </summary>
public static class StorageHeadroomProjection
{
    /// <summary>Days in the line that makes the projection.</summary>
    public const int ShortLineDays = 14;

    /// <summary>Days in the line a "full by" date must agree with.</summary>
    public const int LongLineDays = 60;

    /// <summary>The longest lookahead the engine projects.</summary>
    public const int MaxLookaheadDays = 90;

    /// <summary>SQL Server's cap on one data file: 16 TB.</summary>
    public const decimal EngineDataFileCapMb = 16m * 1024m * 1024m;

    /// <summary>A line needs this many samples.</summary>
    public const int MinSamplesPerLine = 3;

    /// <summary>The 14-day line needs samples spanning this many days.</summary>
    public const double MinShortSpanDays = 7;

    /// <summary>The 60-day line needs samples spanning this many days.</summary>
    public const double MinLongSpanDays = 30;

    /// <summary>The share of the room left to the first limit within which the two lines agree even outside the band.
    /// A miss that small does not change when the file fills.</summary>
    public const double AgreementFloorShareOfRoom = 0.01;

    /// <summary>A file whose latest sample is older than this many days before the as-of instant is left out. The size
    /// collector runs every 60 minutes by default, so 3 days is 72 missed cycles, and a daily schedule can still miss
    /// two runs.</summary>
    public const int RecentSampleDays = 3;

    private const double Confidence80 = 0.80;
    private const double Confidence95 = 0.95;

    /// <summary>The sentence every result carries about what data growth leaves out.</summary>
    public const string PlanChangesAssumption =
        "Data growth projections exclude plan changes (scans, larger grants, spills).";

    /// <summary>Projects every file in <paramref name="files"/> from <paramref name="asOfUtc"/> over
    /// <paramref name="lookaheadDays"/> days (1 to <see cref="MaxLookaheadDays"/>), with used size scaled by
    /// <paramref name="dataMultiplier"/> (above 0, 1 for today's data). Data files are projected, the rest are left out
    /// and named.</summary>
    public static StorageHeadroomResult Project(
        IReadOnlyList<StorageFileSeries> files, DateTime asOfUtc, int lookaheadDays, decimal dataMultiplier)
    {
        ArgumentNullException.ThrowIfNull(files);
        if (lookaheadDays < 1 || lookaheadDays > MaxLookaheadDays)
        {
            throw new ArgumentOutOfRangeException(nameof(lookaheadDays), lookaheadDays, $"The lookahead runs from 1 to {MaxLookaheadDays} days.");
        }
        if (dataMultiplier <= 0m)
        {
            throw new ArgumentOutOfRangeException(nameof(dataMultiplier), dataMultiplier, "The data multiplier must be above 0.");
        }

        var projected = new List<StorageFileProjection>();
        var leftOut = new List<StorageFileLeftOut>();
        var recentFrom = asOfUtc.AddDays(-RecentSampleDays);
        foreach (var file in files)
        {
            if (string.Equals(file.DatabaseName, "tempdb", StringComparison.OrdinalIgnoreCase))
            {
                leftOut.Add(new StorageFileLeftOut(file.DatabaseName, file.FileId, file.FileName,
                    "tempdb: its size follows workload and resets at restart, not data growth."));
                continue;
            }
            if (!IsProjected(file.FileTypeDesc))
            {
                leftOut.Add(new StorageFileLeftOut(file.DatabaseName, file.FileId, file.FileName,
                    string.Equals(file.FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase)
                        ? "Log file: its used space follows log backups, not data growth."
                        : $"{file.FileTypeDesc} file: only data files are projected."));
                continue;
            }

            var samples = file.Samples
                .Where(s => s.UsedSizeMb.HasValue && s.CollectionTimeUtc <= asOfUtc)
                .OrderBy(s => s.CollectionTimeUtc)
                .ToList();
            if (samples.Count == 0)
            {
                leftOut.Add(new StorageFileLeftOut(file.DatabaseName, file.FileId, file.FileName,
                    "No used size collected for this file."));
                continue;
            }
            if (samples[^1].CollectionTimeUtc < recentFrom)
            {
                leftOut.Add(new StorageFileLeftOut(file.DatabaseName, file.FileId, file.FileName,
                    $"No recent sample in the {RecentSampleDays} days before the as-of time, so the file may be dropped or its collection stopped."));
                continue;
            }
            projected.Add(ProjectFile(file, samples, asOfUtc, lookaheadDays, dataMultiplier));
        }

        var assumptions = new List<string>
        {
            PlanChangesAssumption,
            $"Each data file is projected from its latest used size along the slope of a straight line over its last {ShortLineDays} days. A date is given only when the {LongLineDays}-day line agrees with it.",
            "Each file is judged against the volume's free space as if it were the only file growing on that volume.",
        };
        if (dataMultiplier != 1m)
        {
            assumptions.Add($"Used size is scaled by {dataMultiplier.ToString("0.##", CultureInfo.InvariantCulture)}x, and so is its growth.");
        }

        return new StorageHeadroomResult(asOfUtc, lookaheadDays, dataMultiplier, projected, leftOut, assumptions);
    }

    private static StorageFileProjection ProjectFile(
        StorageFileSeries file, List<StorageFileSample> samples, DateTime asOfUtc, int lookaheadDays, decimal multiplier)
    {
        var latest = samples[^1];
        var currentUsed = latest.UsedSizeMb!.Value;
        var scaledUsed = currentUsed * multiplier;

        var limits = Limits(latest);
        var first = limits.OrderBy(l => l.LimitUsedMb).ThenBy(l => (int)l.Kind).First();
        var headroom = first.LimitUsedMb - scaledUsed;
        decimal? headroomMultiplier = currentUsed > 0m ? decimal.Round(first.LimitUsedMb / currentUsed, 2) : null;
        var limitsAtMultiplier = limits.Select(l => l with { HeadroomMb = l.LimitUsedMb - scaledUsed }).ToList();
        first = first with { HeadroomMb = headroom };

        var shortLine = Fit(samples, asOfUtc, ShortLineDays, MinShortSpanDays);
        var longLine = Fit(samples, asOfUtc, LongLineDays, MinLongSpanDays);
        var m = (double)multiplier;
        /* Days from as-of back to the latest reading (0 or below). The projection starts there, at the measured used
           size, and runs along the 14-day line's slope. */
        var latestDay = (latest.CollectionTimeUtc - asOfUtc).TotalDays;

        double? projectedAt = shortLine is null
            ? null
            : m * ((double)currentUsed + shortLine.Slope * (lookaheadDays - latestDay));
        double? band80 = shortLine is null ? null : m * shortLine.HalfWidth(lookaheadDays, Confidence80);
        double? band95 = shortLine is null ? null : m * shortLine.HalfWidth(lookaheadDays, Confidence95);

        StorageProjectionStatus status;
        DateTime? fullBy = null;
        string summary;
        var limitName = LimitName(first.Kind);

        if (headroom <= 0m)
        {
            status = StorageProjectionStatus.AtLimit;
            summary = $"Used size has reached the {limitName}.";
        }
        else if (shortLine is null)
        {
            status = StorageProjectionStatus.TooLittleHistory;
            summary = $"Too little history for the {ShortLineDays}-day line.";
        }
        else if (shortLine.Slope <= 0)
        {
            status = StorageProjectionStatus.NotGrowing;
            summary = $"Not growing over the last {ShortLineDays} days, {Mb(headroom)} left to the {limitName}.";
        }
        else if (longLine is null)
        {
            status = StorageProjectionStatus.TooLittleHistory;
            summary = $"Too little history for the {LongLineDays}-day line, so no date. {Mb(headroom)} left to the {limitName}.";
        }
        else
        {
            var daysToLimit = latestDay + (double)headroom / (m * shortLine.Slope);
            var checkDay = Math.Min(Math.Max(daysToLimit, 0), lookaheadDays);
            var gap = m * Math.Abs(shortLine.ValueAt(checkDay) - longLine.ValueAt(checkDay));
            var tolerance = Math.Max(m * shortLine.HalfWidth(checkDay, Confidence95), AgreementFloorShareOfRoom * (double)headroom);
            if (gap > tolerance)
            {
                status = StorageProjectionStatus.GrowthUneven;
                summary = $"Growth uneven, no date: the {ShortLineDays}-day and {LongLineDays}-day lines differ by {Mb((decimal)gap)}. {Mb(headroom)} left to the {limitName}.";
            }
            else if (daysToLimit <= lookaheadDays)
            {
                status = StorageProjectionStatus.FullBy;
                fullBy = asOfUtc.AddDays(Math.Max(daysToLimit, 0));
                summary = $"Full by {fullBy.Value.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)} at the {limitName}, {Mb(headroom)} left.";
            }
            else
            {
                status = StorageProjectionStatus.NotFullWithinLookahead;
                summary = $"No limit reached within {lookaheadDays} days, {Mb(headroom)} left to the {limitName}.";
            }
        }

        return new StorageFileProjection(
            file.DatabaseName, file.FileId, file.FileName, file.VolumeMountPoint,
            currentUsed, scaledUsed,
            shortLine?.Slope * m, longLine?.Slope * m,
            projectedAt, band80, band95,
            limitsAtMultiplier, first, headroom, headroomMultiplier, fullBy, status, summary);
    }

    /// <summary>Only ROWS files are projected: the log, FILESTREAM and full-text files are not data growth.</summary>
    public static bool IsProjected(string fileTypeDesc) =>
        string.Equals(fileTypeDesc, "ROWS", StringComparison.OrdinalIgnoreCase);

    private static List<StorageLimit> Limits(StorageFileSample latest)
    {
        var limits = new List<StorageLimit>();
        var allocated = latest.TotalSizeMb ?? latest.UsedSizeMb!.Value;
        if (CannotGrow(latest))
        {
            limits.Add(new StorageLimit(StorageLimitKind.AllocatedSize, allocated, 0m));
        }
        if (latest.MaxSizeMb is > 0m)
        {
            limits.Add(new StorageLimit(StorageLimitKind.MaxSize, latest.MaxSizeMb.Value, 0m));
        }
        limits.Add(new StorageLimit(StorageLimitKind.EngineCap, EngineDataFileCapMb, 0m));
        if (latest.VolumeFreeMb.HasValue)
        {
            limits.Add(new StorageLimit(StorageLimitKind.VolumeFree, allocated + latest.VolumeFreeMb.Value, 0m));
        }
        return limits;
    }

    /// <summary>A file cannot grow past its allocated size when sys.master_files (or sys.database_files) says
    /// max_size 0 (no growth allowed) or growth 0 (autogrow off), whether the step is fixed or a percent.</summary>
    private static bool CannotGrow(StorageFileSample s) =>
        s.MaxSizeMb == 0m || s.AutoGrowthMb == 0m || s.GrowthPct == 0;

    private static string LimitName(StorageLimitKind kind) => kind switch
    {
        StorageLimitKind.AllocatedSize => "allocated size of a file that cannot grow",
        StorageLimitKind.MaxSize => "file's max size",
        StorageLimitKind.EngineCap => "engine's 16 TB file cap",
        _ => "volume's free space",
    };

    private static string Mb(decimal mb) => $"{decimal.Round(mb, 0).ToString("N0", CultureInfo.InvariantCulture)} MB";

    /// <summary>A least-squares line of used MB on days from the as-of instant (negative into the past), over the
    /// samples inside the window. Null when the window holds too few samples or too short a span.</summary>
    private static Line? Fit(List<StorageFileSample> samples, DateTime asOfUtc, int windowDays, double minSpanDays)
    {
        var start = asOfUtc.AddDays(-windowDays);
        var points = samples
            .Where(s => s.CollectionTimeUtc > start)
            .Select(s => ((s.CollectionTimeUtc - asOfUtc).TotalDays, (double)s.UsedSizeMb!.Value))
            .ToList();
        if (points.Count < MinSamplesPerLine)
        {
            return null;
        }
        var span = points[^1].Item1 - points[0].Item1;
        if (span < minSpanDays)
        {
            return null;
        }

        var meanX = points.Average(p => p.Item1);
        var meanY = points.Average(p => p.Item2);
        var sxx = points.Sum(p => (p.Item1 - meanX) * (p.Item1 - meanX));
        var sxy = points.Sum(p => (p.Item1 - meanX) * (p.Item2 - meanY));
        var slope = sxy / sxx;
        var intercept = meanY - slope * meanX;
        var sse = points.Sum(p =>
        {
            var r = p.Item2 - (intercept + slope * p.Item1);
            return r * r;
        });
        var residualSe = points.Count > 2 ? Math.Sqrt(sse / (points.Count - 2)) : 0;
        return new Line(slope, intercept, residualSe, points.Count, meanX, sxx);
    }

    private sealed record Line(double Slope, double Intercept, double ResidualSe, int Count, double MeanX, double Sxx)
    {
        public double ValueAt(double day) => Intercept + Slope * day;

        /// <summary>Half the prediction band's width at <paramref name="day"/>, at <paramref name="confidence"/>, with
        /// the t quantile at the residuals' n - 2 degrees of freedom. A line through exactly its points has no residual
        /// spread and a band of 0.</summary>
        public double HalfWidth(double day, double confidence) =>
            ResidualSe == 0
                ? 0
                : StudentT.TwoSidedQuantile(confidence, Count - 2) * ResidualSe
                    * Math.Sqrt(1 + 1.0 / Count + (day - MeanX) * (day - MeanX) / Sxx);
    }
}
