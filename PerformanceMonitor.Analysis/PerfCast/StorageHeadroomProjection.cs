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
/// probe failed: the lines skip it, and when it is the file's newest row its size and growth settings set the limits
/// (#10630). <see cref="MaxSizeMb"/> is the collector's value: -1 for no cap, 0 for a file
/// that may not grow, else the file's cap in MB. <see cref="AutoGrowthMb"/> is the fixed growth step in MB (null when
/// the file grows by a percent) and <see cref="GrowthPct"/> the percent step (null when it grows by a fixed step). A step
/// of 0 is autogrow off. Both null means the growth setting is not known, and the file is taken to grow.</summary>
public sealed record StorageFileSample(
    DateTime CollectionTimeUtc, decimal? UsedSizeMb, decimal? TotalSizeMb, decimal? MaxSizeMb, decimal? VolumeFreeMb,
    decimal? AutoGrowthMb = null, int? GrowthPct = null);

/// <summary>One database file's size history (#10525). <see cref="FileTypeDesc"/> is sys.database_files.type_desc
/// (ROWS, LOG, FILESTREAM, FULLTEXT). The name, type and volume are the file's latest. <see cref="LastSeenUtc"/> is
/// the file's newest collected row, with or without a used size, or null when the caller does not know it.
/// <see cref="DatabaseLatestUtc"/> is the latest size collection of the file's own database at or before the as-of
/// time, read in the same statement as the samples, or null when the caller does not know it. <see cref="NewestRow"/> is
/// the file's newest row, with or without a used size, when the samples keep one a day and so may drop it, or null
/// (#10630).</summary>
public sealed record StorageFileSeries(
    string DatabaseName, int FileId, string FileName, string FileTypeDesc, string? VolumeMountPoint,
    IReadOnlyList<StorageFileSample> Samples, DateTime? LastSeenUtc = null, DateTime? DatabaseLatestUtc = null,
    StorageFileSample? NewestRow = null);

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
    /// <summary>The 14-day line is flat (a slope under <see cref="StorageHeadroomProjection.FlatSlopeMbPerDay"/>) or
    /// shrinking.</summary>
    NotGrowing,
    /// <summary>Too few samples for the 14-day line, or for what a date needs: a 60-day line and
    /// <see cref="StorageHeadroomProjection.MinShortSamplesForDate"/> samples in the 14-day line.</summary>
    TooLittleHistory,
    /// <summary>Used size is already at or past the first limit.</summary>
    AtLimit,
}

/// <summary>One data file's projection (#10525). Sizes are MB, scaled by the data multiplier where the name says so.
/// <see cref="HeadroomMultiplier"/> is the instantaneous multiple: the first limit over today's used size, with no
/// growth, so it is not the shared headroom's <see cref="PerfCastHeadroom.ReachedAtMultiplier"/>.
/// <see cref="ProjectedUsedMbAtLookahead"/> starts at the latest reading and follows the 14-day slope.
/// <see cref="FittedUsedMbAtLookahead"/> is the 14-day fitted line's own value there, and the 80% and 95% bands are
/// half widths around that fitted value, not around the projection. Both values are held at 0 MB, since a used size
/// cannot be negative.</summary>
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
    double? FittedUsedMbAtLookahead,
    double? Band80MbAtLookahead,
    double? Band95MbAtLookahead,
    IReadOnlyList<StorageLimit> Limits,
    StorageLimit FirstLimit,
    decimal HeadroomMb,
    decimal? HeadroomMultiplier,
    DateTime? FullByUtc,
    StorageProjectionStatus Status,
    string Summary,
    PerfCastLimit Limit,
    PerfCastHeadroom Headroom,
    bool LowConfidence)
{
    /// <summary>#10528: the same file projected without the added databases, set only when an addition took room on the volumes. A
    /// problem is judged on it, so a limit only the what-if reaches raises no problem key.</summary>
    public StorageFileProjection? WithoutAddition { get; init; }
}

/// <summary>Why a file is left out of the projection (#10525).</summary>
public enum StorageLeftOutKind
{
    /// <summary>A tempdb file.</summary>
    Tempdb,
    /// <summary>A log file.</summary>
    Log,
    /// <summary>A FILESTREAM, full-text or unknown file type: only data files are projected.</summary>
    NotDataFile,
    /// <summary>No used size in the window.</summary>
    NoUsedSize,
    /// <summary>No sample in the <see cref="StorageHeadroomProjection.RecentSampleDays"/> days before the as-of time.</summary>
    NoRecentSample,
    /// <summary>Missing from its database's latest size collection at or before the as-of time.</summary>
    NotInLatestCollection,
    /// <summary>No limit applies: an Azure SQL Database or managed instance file that can grow, with no max size and no volume
    /// free space, since the 16 TB data file cap is boxed SQL Server's.</summary>
    NoLimit,
}

/// <summary>One left-out file, named.</summary>
public sealed record StorageFileRef(string DatabaseName, int FileId, string FileName);

/// <summary>The files left out for one reason (#10525): how many, and the first
/// <see cref="StorageHeadroomProjection.LeftOutNamesPerReason"/> of them in database and file id order, so a server
/// with many log files gives one short entry, not one per file.</summary>
public sealed record StorageFilesLeftOut(StorageLeftOutKind Kind, string Reason, int Count, IReadOnlyList<StorageFileRef> FirstFiles);

/// <summary>
/// New databases added beside the files (#10528): their used size now, at as_of, and their growth per day, both in MB. New databases
/// grow no existing file, so they take room only on a volume: each file's volume free space limit is lowered by the room they hold by
/// the lookahead's end (<see cref="RoomByMb"/>), as if they landed on that file's volume. Taking the whole room at as_of is
/// conservative: a file that reaches its volume limit with them reaches it no later than the projection says.
/// </summary>
public sealed record StorageVolumeAddition(decimal SizeMb, double GrowthMbPerDay, bool LogFilesIncluded = true)
{
    /// <summary>#11040: how many databases are added. 1 names them in the singular ("the added database"), any other count, 0 when
    /// not set too, in the plural.</summary>
    public int Databases { get; init; }

    /// <summary>True when one database is added.</summary>
    internal bool IsOne => Databases == 1;

    /// <summary>#11051: false when no size was measured, so <see cref="SizeMb"/> is a stand-in 0 and the assumption says the size is
    /// not known. True when not set.</summary>
    public bool SizeKnown { get; init; } = true;

    /// <summary>#11051: false when no growth was measured, so <see cref="GrowthMbPerDay"/> is a stand-in 0 and the assumption says the
    /// growth is not known. True when not set.</summary>
    public bool GrowthKnown { get; init; } = true;

    /// <summary>The room the added databases hold by <paramref name="lookaheadDays"/> days after as_of: their size now plus their
    /// growth over the lookahead, never below 0.</summary>
    public decimal RoomByMb(int lookaheadDays)
    {
        var growth = double.IsFinite(GrowthMbPerDay) ? Math.Max(0, GrowthMbPerDay) * lookaheadDays : 0;
        return Math.Max(0m, SizeMb) + (decimal)Math.Min(growth, (double)decimal.MaxValue / 2);
    }
}

/// <summary>
/// New schemas added inside an existing database (#10539): their used size now and their growth per day, both in MB. A schema lives in
/// its database's data files, so the addition is spread on <paramref name="DatabaseName"/>'s projected ROWS files in proportion to
/// each file's latest used size, added to the file's used size now and to its 14-day slope. Every limit then applies unchanged: a
/// file that cannot grow fills its allocated size sooner. SQL Server's proportional fill goes by free space, not used size.
/// </summary>
public sealed record StorageDatabaseAddition(string DatabaseName, decimal SizeMb, double GrowthMbPerDay)
{
    /// <summary>#11040: how many schemas are added. 1 names them in the singular ("the added schema"), any other count, 0 when not
    /// set too, in the plural.</summary>
    public int Schemas { get; init; }

    /// <summary>#11051: false when no size was measured, so <see cref="SizeMb"/> is a stand-in 0 and the assumption says the size is
    /// not known. True when not set.</summary>
    public bool SizeKnown { get; init; } = true;

    /// <summary>#11051: false when no growth was measured, so <see cref="GrowthMbPerDay"/> is a stand-in 0 and the assumption says the
    /// growth is not known. True when not set.</summary>
    public bool GrowthKnown { get; init; } = true;
}

/// <summary>The storage headroom projection for a set of files (#10525).</summary>
public sealed record StorageHeadroomResult(
    DateTime AsOfUtc,
    int LookaheadDays,
    decimal DataMultiplier,
    IReadOnlyList<StorageFileProjection> Files,
    IReadOnlyList<StorageFilesLeftOut> LeftOut,
    IReadOnlyList<PerfCastAssumption> Assumptions)
{
    /// <summary>#10528: how many projected files the added databases moved: their first limit with the addition is not the one without
    /// it. 0 with no addition.</summary>
    public int FilesMovedByAddition { get; init; }

    /// <summary>#10539: how many projected files took a part of a <see cref="StorageDatabaseAddition"/>. 0 with none.</summary>
    public int FilesTakingDatabaseAddition { get; init; }
}

/// <summary>
/// PerfCast's storage headroom engine (#10525, part of #10523). Pure: it reads no store and no clock, and the caller
/// passes the as-of instant.
///
/// <para>Per data file it fits a least-squares line of used MB against days over the last 14 days and over the last 60
/// days. The 14-day line's slope is the projection, and it starts from the latest measured used size, so the date, the
/// headroom and the projected size all start from the same reading. The band is the 14-day line's own prediction
/// interval around its fitted value (<see cref="StorageFileProjection.FittedUsedMbAtLookahead"/>): the residual standard
/// error over the fit times sqrt(1 + 1/n + (d - mean)^2 / Sxx) at day d, times the two-sided Student t quantile at
/// n - 2 degrees of freedom (<see cref="StudentT"/>) for the 80% and the 95% band, so it widens with days ahead and
/// with fewer samples. A slope under <see cref="FlatSlopeMbPerDay"/> is flat.</para>
///
/// <para>A file's limits are its allocated size when it cannot grow (max size 0 or autogrow off), its max size where
/// one is set, the engine's cap on one data file, and its allocated size plus the volume's free space, read from the
/// file's newest row at or before the as-of instant, even one whose used-space probe failed. Headroom is
/// judged in MB against the first of those, never as a percent of the database. The data multiplier scales used size
/// directly, the line and its band with it.</para>
///
/// <para>"Full by" is given only when the 14-day line holds at least <see cref="MinShortSamplesForDate"/> samples and
/// the 60-day fitted line, at the point it is checked, sits inside the 14-day fitted line's 95% band, or within 1% of
/// the room left to the first limit, whichever is wider. The point is the day the projection reaches the first limit,
/// or the end of the lookahead when that comes first. Otherwise the answer is "growth uneven, no date".</para>
///
/// <para>Only ROWS files are projected. A log file's used space follows log backups, not data growth, so it is left
/// out and named, as are FILESTREAM and full-text files, which report no used size. tempdb is left out and named
/// because its size follows workload and resets at restart. A file with no sample in the <see cref="RecentSampleDays"/>
/// days before the as-of instant is left out and named: it may be dropped, or its collection stopped. When the caller
/// passes each file's own database's latest size collection, a file missing from it is left out too. The stamp is per
/// database because an Azure SQL Database's size collector commits each database on its own under one shared stamp, so a
/// read inside that loop sees some databases at the new stamp and the rest at the one before. A dropped database has no
/// newer stamp of its own, so its files are left out by the recent-sample rule instead. Left-out files come back one
/// entry per reason, with a count and the first few names.</para>
///
/// <para>The shared headroom (<see cref="PerfCastHeadroom"/>) is judged at today's data. The data multiplier scales the
/// whole projected size, today's used size and its growth together, so the projection reaches the first limit by the
/// end of the lookahead at that limit over the larger of today's used size and the projected size at the lookahead at
/// 1x. That is <see cref="PerfCastHeadroom.ReachedAtMultiplier"/>, rounded up to the hundredth so projecting at it
/// reaches the limit: at or below 1 is ReachedAtToday, up to <see cref="MaxDataMultiplier"/> is ReachedWithGrowth (at
/// least 1.01), and above it NotReached with no multiplier. A file that is not growing, flat or shrinking, has its
/// highest point at today's used size, so its multiplier is the limit over that size: ReachedWithGrowth up to
/// <see cref="MaxDataMultiplier"/> and NotReached above it. A file with no date is NoDate with no multiplier. A file
/// already at its limit is ReachedAtToday at the limit over today's used size, with no slope. On ReachedWithGrowth the
/// date is given when the applied multiplier is at least the reach: the day the projection at that multiplier reaches
/// the limit, or the latest reading's time when it is already there. The shared sentence states the shared state and
/// date, and the file's own summary stays the applied multiplier's.</para>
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

    /// <summary>A "full by" date needs this many samples in the 14-day line: 5 degrees of freedom, so the 95% band that
    /// judges the agreement is not the 12.7 times the residual spread that 3 samples give.</summary>
    public const int MinShortSamplesForDate = 7;

    /// <summary>A 14-day slope at or under this many MB a day (about 0.0004 MB a year) is flat, so floating-point noise
    /// on a file whose size does not change does not read as growth. Stored sizes resolve 0.01 MB.</summary>
    public const double FlatSlopeMbPerDay = 1e-6;

    /// <summary>The largest data multiplier the engine takes. 1000 times a 16 TB file still fits a decimal.</summary>
    public const decimal MaxDataMultiplier = 1000m;

    /// <summary>Each left-out reason names this many files, in database and file id order.</summary>
    public const int LeftOutNamesPerReason = 5;

    private const double Confidence80 = 0.80;
    private const double Confidence95 = 0.95;

    /// <summary>The sentence every result carries about what data growth leaves out.</summary>
    public const string PlanChangesAssumption =
        "Data growth projections exclude plan changes (scans, larger grants, spills).";

    /// <summary>Projects every file in <paramref name="files"/> from <paramref name="asOfUtc"/> over
    /// <paramref name="lookaheadDays"/> days (1 to <see cref="MaxLookaheadDays"/>), with used size scaled by
    /// <paramref name="dataMultiplier"/> (above 0 and at most <see cref="MaxDataMultiplier"/>, 1 for today's data). Data
    /// files are projected, the rest are left out and named. A file whose <see cref="StorageFileSeries.LastSeenUtc"/>
    /// is older than its own <see cref="StorageFileSeries.DatabaseLatestUtc"/> is not in its database's latest size
    /// collection, so it is left out. <paramref name="addedOnVolume"/>, when set, lowers every volume free space limit by the room
    /// the added databases hold by the lookahead's end (#10528). <paramref name="addedToDatabase"/>, when set, spreads added schemas on
    /// their database's projected data files by used size (#10539).</summary>
    public static StorageHeadroomResult Project(
        IReadOnlyList<StorageFileSeries> files, DateTime asOfUtc, int lookaheadDays, decimal dataMultiplier, bool boxedSqlServer = true,
        StorageVolumeAddition? addedOnVolume = null, StorageDatabaseAddition? addedToDatabase = null)
    {
        ArgumentNullException.ThrowIfNull(files);
        if (lookaheadDays < 1 || lookaheadDays > MaxLookaheadDays)
        {
            throw new ArgumentOutOfRangeException(nameof(lookaheadDays), lookaheadDays, $"The lookahead runs from 1 to {MaxLookaheadDays} days.");
        }
        if (dataMultiplier <= 0m || dataMultiplier > MaxDataMultiplier)
        {
            throw new ArgumentOutOfRangeException(nameof(dataMultiplier), dataMultiplier, $"The data multiplier must be above 0 and at most {MaxDataMultiplier.ToString("0", CultureInfo.InvariantCulture)}.");
        }

        var volumeTaken = addedOnVolume?.RoomByMb(lookaheadDays) ?? 0m;
        var oneAdded = addedOnVolume?.IsOne ?? false;
        int moved = 0;
        var projected = new List<StorageFileProjection>();
        var leftOut = new List<(StorageLeftOutKind Kind, string Reason, StorageFileSeries File)>();
        var recentFrom = asOfUtc.AddDays(-RecentSampleDays);

        /* #10539: the host database's data files that pass the left-out rules and have a limit, by latest used size, so the added schemas
           are spread on the files that are projected. A file with no limit is left out of the projection, so it takes no part. */
        var hostUsed = new Dictionary<StorageFileSeries, decimal>(ReferenceEqualityComparer.Instance);
        int hostWithoutLimit = 0;
        List<string> hostCaseTwins = [];
        if (addedToDatabase is not null)
        {
            /* #10942, #10967: the tenant engine names the host as collected, so only the files of the database named exactly take the
               addition. On a case-sensitive instance a database whose name differs only in case is another database, so with no file
               named exactly none takes it, and added_to_database names the databases that match only without case. */
            string? hostName = addedToDatabase.DatabaseName;
            if (!files.Any(f => string.Equals(f.DatabaseName, hostName, StringComparison.Ordinal)))
            {
                hostCaseTwins = files.Select(f => f.DatabaseName)
                    .Where(n => string.Equals(n, hostName, StringComparison.OrdinalIgnoreCase))
                    .Distinct(StringComparer.Ordinal).OrderBy(n => n, StringComparer.Ordinal).ToList();
                hostName = null;
            }
            foreach (var file in files)
            {
                if (hostName is null
                    || !string.Equals(file.DatabaseName, hostName, StringComparison.Ordinal)
                    || SystemDatabase.IsTempdb(file.DatabaseName)
                    || !IsProjected(file.FileTypeDesc))
                {
                    continue;
                }
                var measured = file.Samples.Where(s => s.UsedSizeMb.HasValue && s.CollectionTimeUtc <= asOfUtc).OrderBy(s => s.CollectionTimeUtc).ToList();
                if (measured.Count == 0 || measured[^1].CollectionTimeUtc < recentFrom
                    || (file.DatabaseLatestUtc is DateTime dl && (file.LastSeenUtc ?? measured[^1].CollectionTimeUtc) < dl))
                {
                    continue;
                }
                if (Limits(Settings(measured[^1], file, asOfUtc), boxedSqlServer, volumeTaken).Count == 0)
                {
                    hostWithoutLimit++;
                    continue;
                }
                hostUsed[file] = Math.Max(0m, measured[^1].UsedSizeMb!.Value);
            }
        }
        var hostTotal = hostUsed.Values.Sum();
        int taking = 0;

        foreach (var file in files)
        {
            if (SystemDatabase.IsTempdb(file.DatabaseName))
            {
                leftOut.Add((StorageLeftOutKind.Tempdb, "tempdb: its size follows workload and resets at restart, not data growth.", file));
                continue;
            }
            if (!IsProjected(file.FileTypeDesc))
            {
                if (string.Equals(file.FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase))
                {
                    leftOut.Add((StorageLeftOutKind.Log, "Log file: its used space follows log backups, not data growth.", file));
                }
                else
                {
                    var type = string.IsNullOrWhiteSpace(file.FileTypeDesc) ? "Unknown type" : file.FileTypeDesc;
                    leftOut.Add((StorageLeftOutKind.NotDataFile, $"{type} file: only data files are projected.", file));
                }
                continue;
            }

            var samples = file.Samples
                .Where(s => s.UsedSizeMb.HasValue && s.CollectionTimeUtc <= asOfUtc)
                .OrderBy(s => s.CollectionTimeUtc)
                .ToList();
            if (samples.Count == 0)
            {
                leftOut.Add((StorageLeftOutKind.NoUsedSize, "No used size collected for this file.", file));
                continue;
            }
            if (samples[^1].CollectionTimeUtc < recentFrom)
            {
                leftOut.Add((StorageLeftOutKind.NoRecentSample,
                    $"No recent sample in the {RecentSampleDays} days before the as-of time, so the file may be dropped or its collection stopped.", file));
                continue;
            }
            /* The reason names no stamp: databases can hold different ones, and the left-out list is one entry a reason. */
            if (file.DatabaseLatestUtc is DateTime databaseLatest
                && (file.LastSeenUtc ?? samples[^1].CollectionTimeUtc) < databaseLatest)
            {
                leftOut.Add((StorageLeftOutKind.NotInLatestCollection,
                    "Not in its database's latest size collection, so the file may be dropped.", file));
                continue;
            }
            var plain = samples;
            var plainSettings = Settings(samples[^1], file, asOfUtc);
            decimal part = addedToDatabase is not null && hostUsed.TryGetValue(file, out var used)
                ? hostTotal > 0m ? used / hostTotal : 1m / hostUsed.Count
                : 0m;
            if (part > 0m)
            {
                /* #10539: the file's part of the added schemas, on its used size now and on its slope: each reading gains the part's size
                   now plus its growth per day times the days from the latest reading, so the line keeps its fit and gains the part's slope. */
                var latestUtc = samples[^1].CollectionTimeUtc;
                var addNow = Math.Max(0m, addedToDatabase!.SizeMb) * part;
                var addPerDay = double.IsFinite(addedToDatabase.GrowthMbPerDay) ? Math.Max(0, addedToDatabase.GrowthMbPerDay) * (double)part : 0;
                samples = samples
                    .Select(s => s with { UsedSizeMb = s.UsedSizeMb + addNow + (decimal)(addPerDay * (s.CollectionTimeUtc - latestUtc).TotalDays) })
                    .ToList();
                // #10942: a file takes the addition only when its part adds a size or a growth.
                if (addNow > 0m || addPerDay > 0)
                    taking++;
            }
            var settings = Settings(samples[^1], file, asOfUtc);
            var limits = Limits(settings, boxedSqlServer, volumeTaken);
            if (limits.Count == 0)
            {
                leftOut.Add((StorageLeftOutKind.NoLimit,
                    "No limit applies: the file can grow, has no max size and no volume free space was collected, and the 16 TB data file cap is SQL Server's, not this platform's.", file));
                continue;
            }
            var projection = ProjectFile(file, samples, settings, asOfUtc, lookaheadDays, dataMultiplier, limits, volumeTaken, oneAdded);
            if (volumeTaken > 0m || part > 0m)
            {
                /* The file without the added databases or schemas: a problem is judged on it, and the file moved only when its first limit
                   or, for added schemas, its room to that limit did. */
                var without = ProjectFile(file, plain, plainSettings, asOfUtc, lookaheadDays, dataMultiplier, Limits(plainSettings, boxedSqlServer, 0m), 0m);
                if (without.FirstLimit.Kind != projection.FirstLimit.Kind || without.FirstLimit.LimitUsedMb != projection.FirstLimit.LimitUsedMb
                    || (part > 0m && without.HeadroomMb != projection.HeadroomMb))
                {
                    moved++;
                }
                projection = projection with { WithoutAddition = without };
            }
            projected.Add(projection);
        }

        var assumptions = new List<PerfCastAssumption>
        {
            new("plan_changes", PlanChangesAssumption),
            new("latest_reading_start", $"Each data file is projected from its latest used size along the slope of a straight line over its last {ShortLineDays} days. The 80% and 95% bands are that fitted line's prediction interval, centered on the fitted value, not on the projection."),
            new("line_agreement", $"A date is given only when the {ShortLineDays}-day line holds at least {MinShortSamplesForDate} samples and the {LongLineDays}-day fitted line sits inside the {ShortLineDays}-day fitted line's 95% band (or within 1% of the room left) where it is checked."),
            new("one_file_per_volume", "Each file is judged against the volume's free space as if it were the only file growing on that volume."),
        };
        if (dataMultiplier != 1m)
        {
            assumptions.Add(new("data_multiplier", $"Used size is scaled by {dataMultiplier.ToString("0.##", CultureInfo.InvariantCulture)}x, and so is its growth."));
        }
        if (addedOnVolume is not null)
        {
            // #11040: one added database is named in the singular, and its growth per day is rounded as the tenant storage sentence rounds it.
            var (they, hold, lower, theyLanded, their, them) = oneAdded
                ? ("it", "holds", "lowers", "it landed", "its", "it")
                : ("they", "hold", "lower", "they landed", "their", "them");
            // #11051: a size or growth not measured is taken as 0 and named as not known, never as a measured 0 MB.
            var sizeNow = addedOnVolume.SizeKnown
                ? $"{Mb(Math.Max(0m, addedOnVolume.SizeMb))} now, allocated{(addedOnVolume.LogFilesIncluded ? $" with {their} log files" : " data only, log files not included, since the size read holds no log file")}"
                : "size not known, taken as 0 MB now";
            var growthPerDay = addedOnVolume.GrowthKnown
                ? $"{MbPerDay(double.IsFinite(addedOnVolume.GrowthMbPerDay) ? Math.Max(0, addedOnVolume.GrowthMbPerDay) : 0)} a day"
                : "growth not known, taken as 0 MB a day";
            var held = $"{Mb(volumeTaken)} {they} {hold} by the lookahead's end ({sizeNow}, and {growthPerDay})";
            assumptions.Add(new("added_databases", moved > 0
                ? $"{TheAdded(oneAdded)} {(oneAdded ? "grows" : "grow")} no existing file, so {they} {lower} each volume's free space by the {held}, taken at as_of and as if {theyLanded} on each file's volume, so a date against volume free space comes no later than one with {their} growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall."
                : $"{TheAdded(oneAdded)} {(oneAdded ? "grows" : "grow")} no existing file and {(oneAdded ? "takes" : "take")} only volume free space, the {held}, and no file's projection moves with {them}: {(projected.Count == 0 ? "no file is projected" : "no projected file has its volume's free space collected, or each one reaches another limit first")}."));
        }

        if (addedToDatabase is not null)
        {
            var growth = (double.IsFinite(addedToDatabase.GrowthMbPerDay) ? Math.Max(0, addedToDatabase.GrowthMbPerDay) : 0).ToString("#,0.##", CultureInfo.InvariantCulture);
            // #11040: one added schema is named in the singular. Its own sizes take "its", so the host's files are "the database's".
            bool oneSchema = addedToDatabase.Schemas == 1;
            string live = oneSchema ? "The added schema lives" : "The added schemas live";
            string their = oneSchema ? "its" : "their";
            string hostFiles = oneSchema ? "the database's" : "its";
            // #11051: a size or growth not measured is taken as 0 and named as not known, never as a measured 0 MB.
            string sizeAndGrowth = string.Create(CultureInfo.InvariantCulture, $"{(addedToDatabase.SizeKnown ? $"{their} {Mb(Math.Max(0m, addedToDatabase.SizeMb))} now" : $"{their} size, not known and taken as 0 MB now,")} and {(addedToDatabase.GrowthKnown ? $"{growth} MB a day" : $"{their} growth, not known and taken as 0 MB a day,")}");
            assumptions.Add(new("added_to_database", taking > 0
                ? $"{live} in {addedToDatabase.DatabaseName}, so {sizeAndGrowth} are spread on {hostFiles} {taking} projected data file{(taking == 1 ? "" : "s")} in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size."
                : hostCaseTwins.Count > 0
                    ? $"{live} in {addedToDatabase.DatabaseName}, which no collected data file names exactly, and {(hostCaseTwins.Count == 1 ? "1 database matches" : $"{hostCaseTwins.Count} databases match")} it only without case ({string.Join(", ", hostCaseTwins)}), so {sizeAndGrowth} were not projected on {(hostCaseTwins.Count == 1 ? "it" : "any of them")}."
                : addedToDatabase.SizeMb <= 0m && !(double.IsFinite(addedToDatabase.GrowthMbPerDay) && addedToDatabase.GrowthMbPerDay > 0)
                    ? $"{live} in {addedToDatabase.DatabaseName} and {(oneSchema ? "adds" : "add")} {(addedToDatabase.SizeKnown ? "no size" : "no known size")} and {(addedToDatabase.GrowthKnown ? "no growth" : "no known growth")}, so no data file takes {(oneSchema ? "it" : "them")}."
                : hostWithoutLimit > 0
                    ? $"{live} in {addedToDatabase.DatabaseName}, whose data files have no limit (they can grow, have no max size and no volume free space was collected), so {sizeAndGrowth} were not projected."
                    : $"{live} in {addedToDatabase.DatabaseName}, which has no projected data file, so {sizeAndGrowth} were not projected."));
        }

        var grouped = leftOut
            .GroupBy(l => (l.Kind, l.Reason))
            .Select(g => new StorageFilesLeftOut(
                g.Key.Kind, g.Key.Reason, g.Count(),
                g.Select(l => l.File)
                    .OrderBy(f => f.DatabaseName, StringComparer.Ordinal)
                    .ThenBy(f => f.FileId)
                    .Take(LeftOutNamesPerReason)
                    .Select(f => new StorageFileRef(f.DatabaseName, f.FileId, f.FileName))
                    .ToList()))
            .ToList();

        return new StorageHeadroomResult(asOfUtc, lookaheadDays, dataMultiplier, projected, grouped, assumptions)
        {
            FilesMovedByAddition = moved,
            FilesTakingDatabaseAddition = taking,
        };
    }

    /// <summary>
    /// The row a file's limits are read from (#10630): the latest measured reading's used size, with the size and growth
    /// settings of the file's newest row at or before <paramref name="asOfUtc"/>. A probe that fails after the last
    /// measured reading still carries the file's current allocated size, max size, growth step and volume free space, so a
    /// growth setting changed since then sets the limit. A setting the newest row lacks comes from the measured reading,
    /// and the growth step and percent are taken as a pair, since both null means the setting is not known. The series'
    /// <see cref="StorageFileSeries.NewestRow"/> is the store's pick of the newest row, ties broken by collection, so it
    /// is taken over a sample with the same stamp.
    /// </summary>
    private static StorageFileSample Settings(StorageFileSample measured, StorageFileSeries file, DateTime asOfUtc)
    {
        var newest = measured;
        foreach (var s in file.Samples)
        {
            if (s.CollectionTimeUtc <= asOfUtc && s.CollectionTimeUtc > newest.CollectionTimeUtc)
            {
                newest = s;
            }
        }
        if (file.NewestRow is { } row && row.CollectionTimeUtc <= asOfUtc && row.CollectionTimeUtc >= newest.CollectionTimeUtc)
        {
            newest = row;
        }
        if (ReferenceEquals(newest, measured))
        {
            return measured;
        }
        var growthKnown = newest.AutoGrowthMb.HasValue || newest.GrowthPct.HasValue;
        return measured with
        {
            TotalSizeMb = newest.TotalSizeMb ?? measured.TotalSizeMb,
            MaxSizeMb = newest.MaxSizeMb ?? measured.MaxSizeMb,
            VolumeFreeMb = newest.VolumeFreeMb ?? measured.VolumeFreeMb,
            AutoGrowthMb = growthKnown ? newest.AutoGrowthMb : measured.AutoGrowthMb,
            GrowthPct = growthKnown ? newest.GrowthPct : measured.GrowthPct,
        };
    }

    private static StorageFileProjection ProjectFile(
        StorageFileSeries file, List<StorageFileSample> samples, StorageFileSample settings, DateTime asOfUtc, int lookaheadDays,
        decimal multiplier, List<StorageLimit> limits, decimal volumeTaken, bool oneAdded = false)
    {
        var latest = samples[^1];
        var currentUsed = latest.UsedSizeMb!.Value;
        var scaledUsed = currentUsed * multiplier;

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

        /* A used size cannot fall below 0, so a steep decline holds the projection and the fitted value at 0 MB (#10630). */
        double? projectedAt = shortLine is null
            ? null
            : Math.Max(0, m * ((double)currentUsed + shortLine.Slope * (lookaheadDays - latestDay)));
        double? fittedAt = shortLine is null ? null : Math.Max(0, m * shortLine.ValueAt(lookaheadDays));
        double? band80 = shortLine is null ? null : m * shortLine.HalfWidth(lookaheadDays, Confidence80);
        double? band95 = shortLine is null ? null : m * shortLine.HalfWidth(lookaheadDays, Confidence95);

        var limitName = LimitName(first.Kind);
        var (status, fullBy, summary) = Judge(headroom, shortLine, longLine, m, latestDay, asOfUtc, lookaheadDays, limitName);
        /* The shared headroom is judged at today's data, so its state does not depend on the multiplier asked. */
        (StorageProjectionStatus status, DateTime? fullBy, string summary) atToday = multiplier == 1m
            ? (status, fullBy, summary)
            : Judge(first.LimitUsedMb - currentUsed, shortLine, longLine, 1, latestDay, asOfUtc, lookaheadDays, limitName);
        /* #10528: added databases that need more than the volume has free put the file at its limit now, and its sentences say by how much. */
        var shortfall = VolumeShortfall(settings, volumeTaken);
        var shortfallClause = shortfall > 0m ? $" {TheAdded(oneAdded)} {(oneAdded ? "needs" : "need")} {Mb(shortfall)} more than the volume's {Mb(settings.VolumeFreeMb ?? 0m)} free." : "";
        summary += shortfallClause;
        atToday.summary += shortfallClause;

        /* The shared PerfCast shape (#10523), so every resource states its limit and headroom the same way. The
           projection at multiplier x is x times the 1x projection (projectedAt above), a straight line from the latest
           reading, so it reaches the first limit by the lookahead's end at the limit over the 1x line's highest point
           there: today's used size, or the 1x size at the lookahead on a growing file. */
        PerfCastHeadroomState state;
        double? reach = null;
        DateTime? reachedAt = null;
        var growthPerDay = shortLine is null ? 0 : Math.Max(shortLine.Slope, 0);
        var highestAtToday = (double)currentUsed + growthPerDay * (lookaheadDays - latestDay);
        double? exactReach = highestAtToday > 0 ? (double)first.LimitUsedMb / highestAtToday : null;
        /* The shared sentence states the shared state and its date, so it starts from the 1x judgement, not the asked
           multiplier's summary. */
        var todaySentence = multiplier == 1m ? atToday.summary : $"At today's data: {atToday.summary}";
        var sharedSentence = todaySentence;
        if (atToday.status == StorageProjectionStatus.AtLimit)
        {
            /* Today's used size is already at the limit, so the reach is the limit over it, with no slope: the 14-day
               line may be one the date rules reject. At least 0.01, so a 0 MB limit still serves a multiplier. */
            state = PerfCastHeadroomState.ReachedAtToday;
            reach = currentUsed > 0m ? Math.Clamp(RoundUp((double)(first.LimitUsedMb / currentUsed)), 0.01, 1.0) : 1.0;
            reachedAt = latest.CollectionTimeUtc;
        }
        else if (atToday.status == StorageProjectionStatus.FullBy)
        {
            /* A FullBy line passed the agreement test, so its highest point inside the lookahead sets the reach. */
            state = PerfCastHeadroomState.ReachedAtToday;
            reach = exactReach is double e ? Math.Min(1.0, RoundUp(e)) : 1.0;
            reachedAt = atToday.fullBy;
        }
        else if (atToday.status is StorageProjectionStatus.TooLittleHistory or StorageProjectionStatus.GrowthUneven)
        {
            state = PerfCastHeadroomState.NoDate;
        }
        else if (exactReach is not double growthReach || growthReach > (double)MaxDataMultiplier)
        {
            state = PerfCastHeadroomState.NotReached;
            sharedSentence = string.Create(CultureInfo.InvariantCulture,
                $"{todaySentence} The {limitName} is not reached within {DaysWords(lookaheadDays)} at up to {MaxDataMultiplier:0}x data.");
        }
        else
        {
            /* Over 1x, so never 1.0x, which means ReachedAtToday. A file that is not growing lands here too: the
               multiplier scales today's used size, so it reaches the limit at the limit over that size. The date is the
               applied multiplier's, given only when that multiplier is at least the reach served, the same rule the CPU
               headroom follows. The state was judged at 1x, so the date is where the projection at the applied multiplier
               reaches the limit, not a second agreement test at it, whose 1% floor shrinks with the room. */
            state = PerfCastHeadroomState.ReachedWithGrowth;
            var served = Math.Max(1.01, RoundUp(growthReach));
            reach = served;
            reachedAt = (double)multiplier >= served
                ? ReachDate(first.LimitUsedMb, currentUsed, multiplier, shortLine?.Slope ?? 0, latestDay, asOfUtc,
                    latest.CollectionTimeUtc, lookaheadDays)
                : null;
            var dateClause = reachedAt is not DateTime r
                ? ""
                : scaledUsed >= first.LimitUsedMb
                    ? string.Create(CultureInfo.InvariantCulture, $" At {multiplier:0.##}x data used size is already at it.")
                    : string.Create(CultureInfo.InvariantCulture, $" At {multiplier:0.##}x data it is full by {r:yyyy-MM-dd}.");
            sharedSentence = string.Create(CultureInfo.InvariantCulture,
                $"{todaySentence} The {limitName} is reached within {DaysWords(lookaheadDays)} at {served:0.0#}x data.{dateClause}");
        }
        var sharedLimit = new PerfCastLimit("storage", (double)first.LimitUsedMb, "MB used", LimitBasis(first.Kind, settings, volumeTaken, oneAdded));
        var sharedHeadroom = new PerfCastHeadroom(
            state, "data", reach, (double)MaxDataMultiplier, reachedAt, sharedSentence);
        var lowConfidence = status is StorageProjectionStatus.TooLittleHistory or StorageProjectionStatus.GrowthUneven;

        return new StorageFileProjection(
            file.DatabaseName, file.FileId, file.FileName, file.VolumeMountPoint,
            currentUsed, scaledUsed,
            shortLine?.Slope * m, longLine?.Slope * m,
            projectedAt, fittedAt, band80, band95,
            limitsAtMultiplier, first, headroom, headroomMultiplier, fullBy, status, summary,
            sharedLimit, sharedHeadroom, lowConfidence);
    }

    /// <summary>#11116: a count of days in words, "1 day" or "7 days", the way the CPU sentence writes its lookahead.</summary>
    internal static string DaysWords(int days) => string.Create(CultureInfo.InvariantCulture, $"{days} day{(days == 1 ? "" : "s")}");

    /// <summary>A file's status at data multiplier <paramref name="m"/>, with <paramref name="headroom"/> the room left
    /// at that multiplier: its date when it fills inside the lookahead, and its sentence.</summary>
    private static (StorageProjectionStatus status, DateTime? fullBy, string summary) Judge(
        decimal headroom, Line? shortLine, Line? longLine, double m, double latestDay, DateTime asOfUtc, int lookaheadDays,
        string limitName)
    {
        if (headroom <= 0m)
        {
            return (StorageProjectionStatus.AtLimit, null, $"Used size has reached the {limitName}.");
        }
        if (shortLine is null)
        {
            return (StorageProjectionStatus.TooLittleHistory, null, $"Too little history for the {ShortLineDays}-day line.");
        }
        if (shortLine.Slope <= FlatSlopeMbPerDay)
        {
            return (StorageProjectionStatus.NotGrowing, null, $"Not growing over the last {ShortLineDays} days, {Mb(headroom)} left to the {limitName}.");
        }
        if (shortLine.Count < MinShortSamplesForDate)
        {
            return (StorageProjectionStatus.TooLittleHistory, null, $"Only {shortLine.Count} samples in the {ShortLineDays}-day line and a date needs {MinShortSamplesForDate}, so no date. {Mb(headroom)} left to the {limitName}.");
        }
        if (longLine is null)
        {
            return (StorageProjectionStatus.TooLittleHistory, null, $"Too little history for the {LongLineDays}-day line, so no date. {Mb(headroom)} left to the {limitName}.");
        }

        var daysToLimit = latestDay + (double)headroom / (m * shortLine.Slope);
        var checkDay = Math.Min(Math.Max(daysToLimit, 0), lookaheadDays);
        var gap = m * Math.Abs(shortLine.ValueAt(checkDay) - longLine.ValueAt(checkDay));
        var tolerance = Math.Max(m * shortLine.HalfWidth(checkDay, Confidence95), AgreementFloorShareOfRoom * (double)headroom);
        if (gap > tolerance)
        {
            return (StorageProjectionStatus.GrowthUneven, null, $"Growth uneven, no date: the {ShortLineDays}-day and {LongLineDays}-day lines differ by {Mb((decimal)gap)}. {Mb(headroom)} left to the {limitName}.");
        }
        if (daysToLimit <= lookaheadDays)
        {
            var fullBy = asOfUtc.AddDays(Math.Max(daysToLimit, 0));
            return (StorageProjectionStatus.FullBy, fullBy, $"Full by {fullBy.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)} at the {limitName}, {Mb(headroom)} left.");
        }
        return (StorageProjectionStatus.NotFullWithinLookahead, null, $"No limit reached within {DaysWords(lookaheadDays)}, {Mb(headroom)} left to the {limitName}.");
    }

    /// <summary>When the projection at <paramref name="multiplier"/>, a straight line from the latest reading along the
    /// 14-day slope, reaches <paramref name="limitMb"/>: the latest reading's time when that reading times the multiplier
    /// is already at the limit, else the day the line gets there, clipped to the lookahead, and null when the line does not
    /// rise.</summary>
    private static DateTime? ReachDate(
        decimal limitMb, decimal currentUsed, decimal multiplier, double slope, double latestDay, DateTime asOfUtc,
        DateTime latestUtc, int lookaheadDays)
    {
        var room = limitMb - currentUsed * multiplier;
        if (room <= 0m)
        {
            return latestUtc;
        }
        if (slope <= 0)
        {
            return null;
        }
        var daysToLimit = latestDay + (double)room / ((double)multiplier * slope);
        return asOfUtc.AddDays(Math.Min(Math.Max(daysToLimit, 0), lookaheadDays));
    }

    /// <summary>Up to the hundredth, so the multiplier served reaches the limit. The 1e-9 keeps an exact hundredth.</summary>
    private static double RoundUp(double value) => Math.Ceiling(value * 100 - 1e-9) / 100;

    private static string LimitBasis(StorageLimitKind kind, StorageFileSample latest, decimal volumeTaken, bool oneAdded)
    {
        var allocated = latest.TotalSizeMb ?? latest.UsedSizeMb!.Value;
        return kind switch
        {
            StorageLimitKind.AllocatedSize => $"The file cannot grow, so its allocated {Mb(allocated)}.",
            StorageLimitKind.MaxSize => $"The file's max size, {Mb(latest.MaxSizeMb ?? 0m)}.",
            StorageLimitKind.EngineCap => "The engine's 16 TB cap on one data file.",
            _ when VolumeShortfall(latest, volumeTaken) is var shortfall && shortfall > 0m => $"{TheAdded(oneAdded)} {(oneAdded ? "holds" : "hold")} {Mb(volumeTaken)} by the lookahead's end and the volume has {Mb(latest.VolumeFreeMb ?? 0m)} free, {Mb(shortfall)} short, so the volume is full now and the file is at its limit at its used {Mb(latest.UsedSizeMb ?? 0m)}.",
            _ when volumeTaken > 0m => $"The file's allocated {Mb(allocated)} plus the volume's {Mb(latest.VolumeFreeMb ?? 0m)} free, less the {Mb(volumeTaken)} {(oneAdded ? "the added database holds" : "the added databases hold")} by the lookahead's end.",
            _ => $"The file's allocated {Mb(allocated)} plus the volume's {Mb(latest.VolumeFreeMb ?? 0m)} free.",
        };
    }

    /// <summary>Only ROWS files are projected: the log, FILESTREAM and full-text files are not data growth.</summary>
    public static bool IsProjected(string fileTypeDesc) =>
        string.Equals(fileTypeDesc, "ROWS", StringComparison.OrdinalIgnoreCase);

    /// <summary>A file's limits. The 16 TB data file cap is boxed SQL Server's, so an Azure SQL Database or managed instance file
    /// (<paramref name="boxedSqlServer"/> false) never gets it, and keeps its allocated size, max size and volume limits.</summary>
    private static List<StorageLimit> Limits(StorageFileSample latest, bool boxedSqlServer, decimal volumeTaken)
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
        if (boxedSqlServer)
        {
            limits.Add(new StorageLimit(StorageLimitKind.EngineCap, EngineDataFileCapMb, 0m));
        }
        if (latest.VolumeFreeMb.HasValue)
        {
            /* #10528: added databases take their room from the volume. When they need more than it has free, the volume is full now,
               so the file is at its limit at its used size, and the basis and the sentence name the shortfall. */
            limits.Add(new StorageLimit(StorageLimitKind.VolumeFree, VolumeShortfall(latest, volumeTaken) > 0m
                ? latest.UsedSizeMb!.Value
                : allocated + latest.VolumeFreeMb.Value - volumeTaken, 0m));
        }
        return limits;
    }

    /// <summary>#10528: how much more room the added databases need than the file's volume has free, or 0.</summary>
    private static decimal VolumeShortfall(StorageFileSample latest, decimal volumeTaken) =>
        latest.VolumeFreeMb is { } free && volumeTaken > free ? volumeTaken - free : 0m;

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

    /// <summary>MB to the whole MB. A value above 0 and under 0.5 MB is "under 1 MB", so room that is left never
    /// reads as 0 MB.</summary>
    internal static string Mb(decimal mb) => mb > 0m && mb < 0.5m
        ? "under 1 MB"
        : $"{decimal.Round(mb, 0, MidpointRounding.AwayFromZero).ToString("N0", CultureInfo.InvariantCulture)} MB";

    /// <summary>#11040: a growth per day in MB to the hundredth, with a thousands separator, so every sentence that states an added
    /// growth gives the same figure.</summary>
    internal static string MbPerDay(double mbPerDay) => $"{mbPerDay.ToString("#,0.##", CultureInfo.InvariantCulture)} MB";

    /// <summary>#11040: "The added database" for one, else "The added databases".</summary>
    private static string TheAdded(bool one) => one ? "The added database" : "The added databases";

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
