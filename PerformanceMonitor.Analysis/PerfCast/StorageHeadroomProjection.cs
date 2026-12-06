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
/// probe failed, and the engine skips it. <see cref="MaxSizeMb"/> is the collector's value: -1 for no cap, else the
/// file's cap in MB.</summary>
public sealed record StorageFileSample(
    DateTime CollectionTimeUtc, decimal? UsedSizeMb, decimal? TotalSizeMb, decimal? MaxSizeMb, decimal? VolumeFreeMb);

/// <summary>One database file's size history (#10525). <see cref="FileTypeDesc"/> is sys.database_files.type_desc
/// (ROWS, LOG, FILESTREAM, FULLTEXT).</summary>
public sealed record StorageFileSeries(
    string DatabaseName, int FileId, string FileName, string FileTypeDesc, string? VolumeMountPoint,
    IReadOnlyList<StorageFileSample> Samples);

/// <summary>The kinds of limit a data file's used size runs into (#10525).</summary>
public enum StorageLimitKind
{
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
/// days. The 14-day line is the projection. The band is that line's own prediction interval: the residual standard
/// error over the fit times sqrt(1 + 1/n + (d - mean)^2 / Sxx) at day d, times 1.2816 for the 80% band and 1.96 for the
/// 95% band, so it widens with days ahead.</para>
///
/// <para>A file's limits are its max size where one is set, the engine's cap on one data file, and its allocated size
/// plus the volume's free space. Headroom is judged in MB against the first of those, never as a percent of the
/// database. The data multiplier scales used size directly, the line and its band with it.</para>
///
/// <para>"Full by" is given only when the 60-day line, at the point it is checked, sits inside the 14-day line's 95%
/// band, or within 1% of the room left to the first limit, whichever is wider. The point is the day the 14-day line
/// reaches the first limit, or the end of the lookahead when that comes first. Otherwise the answer is "growth uneven,
/// no date".</para>
///
/// <para>Only ROWS files are projected. A log file's used space follows log backups, not data growth, so it is left
/// out and named, as are FILESTREAM and full-text files, which report no used size.</para>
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

    private const double Z80 = 1.2816;
    private const double Z95 = 1.96;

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
        foreach (var file in files)
        {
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
            projected.Add(ProjectFile(file, samples, asOfUtc, lookaheadDays, dataMultiplier));
        }

        var assumptions = new List<string>
        {
            PlanChangesAssumption,
            $"Each data file is projected along a straight line over its last {ShortLineDays} days. A date is given only when the {LongLineDays}-day line agrees with it.",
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

        double? projectedAt = shortLine is null ? null : m * shortLine.ValueAt(lookaheadDays);
        double? band80 = shortLine is null ? null : m * shortLine.HalfWidth(lookaheadDays, Z80);
        double? band95 = shortLine is null ? null : m * shortLine.HalfWidth(lookaheadDays, Z95);

        StorageProjectionStatus status;
        DateTime? fullBy = null;
        string summary;
        var limitName = LimitName(first.Kind);

        if (headroom <= 0m)
        {
            status = StorageProjectionStatus.AtLimit;
            summary = $"Used size is at the {limitName} already.";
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
            var limit = (double)first.LimitUsedMb;
            var daysToLimit = (limit / m - shortLine.Intercept) / shortLine.Slope;
            var checkDay = Math.Min(Math.Max(daysToLimit, 0), lookaheadDays);
            var gap = m * Math.Abs(shortLine.ValueAt(checkDay) - longLine.ValueAt(checkDay));
            var tolerance = Math.Max(m * shortLine.HalfWidth(checkDay, Z95), AgreementFloorShareOfRoom * (double)headroom);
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
        if (latest.MaxSizeMb is > 0m)
        {
            limits.Add(new StorageLimit(StorageLimitKind.MaxSize, latest.MaxSizeMb.Value, 0m));
        }
        limits.Add(new StorageLimit(StorageLimitKind.EngineCap, EngineDataFileCapMb, 0m));
        if (latest.VolumeFreeMb.HasValue)
        {
            var allocated = latest.TotalSizeMb ?? latest.UsedSizeMb!.Value;
            limits.Add(new StorageLimit(StorageLimitKind.VolumeFree, allocated + latest.VolumeFreeMb.Value, 0m));
        }
        return limits;
    }

    private static string LimitName(StorageLimitKind kind) => kind switch
    {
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

        public double HalfWidth(double day, double z) =>
            z * ResidualSe * Math.Sqrt(1 + 1.0 / Count + (day - MeanX) * (day - MeanX) / Sxx);
    }
}
