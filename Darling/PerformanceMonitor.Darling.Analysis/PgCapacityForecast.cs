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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Data = PerformanceMonitor.Darling.Storage.DarlingPgCapacityForecastReader.Data;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>The fixed words a forecast's <c>Reason</c> carries (#12770). <see cref="Dated"/> and <see cref="AtLimit"/> come with a date.</summary>
public static class PgCapacityReasons
{
    public const string Dated = "dated";
    public const string AtLimit = "at_limit";
    public const string MoreThanAYear = "more_than_a_year";
    public const string GrowthUneven = "growth_uneven";
    public const string NotGrowing = "not_growing";
    public const string TooLittleHistory = "too_little_history";
    public const string Stale = "stale";
    public const string NoData = "no_data";
    public const string ReadFailed = "read_failed";
    public const string AuroraStorageGrows = "aurora_storage_grows";
    public const string HorizonDbStorageGrows = "horizondb_storage_grows";
    public const string AlloyDbStorageGrows = "alloydb_storage_grows";
    public const string NoHostStatistics = "no_host_statistics";
    public const string LimitNotCollected = "limit_not_collected";
    public const string FreezeNotDue = "freeze_not_due";
    public const string FreezeKeepingUp = "freezing_keeping_up";
    public const string FreezeSettingNotCollected = "setting_not_collected";

    /// <summary>A growth figure with no date, because a database has no limit of its own.</summary>
    public const string NoLimit = "no_limit";
}

/// <summary>One series against one limit. <see cref="Used"/> and <see cref="Limit"/> are bytes for disk and connections for connections.</summary>
/// <param name="DateUtc">The UTC day the series reaches the limit, only with <c>dated</c> or <c>at_limit</c>.</param>
/// <param name="DaysLeft">Days from as-of to that day, at least 0.</param>
/// <param name="GrowthPerDay">The short line's slope, null with no short line.</param>
/// <param name="LimitAtUtc">When the connection limit was collected. Null for disk, whose limit comes with each sample.</param>
public sealed record PgSeriesForecast(
    string Name, string Reason, string Sentence, DateTime? DateUtc, double? DaysLeft,
    double? Used, double? Limit, double? GrowthPerDay, DateTime? LatestSampleUtc, DateTime? LimitAtUtc = null);

/// <param name="Volumes">Soonest date first, at most <see cref="PgCapacityForecast.MaxListed"/>.</param>
public sealed record PgDiskForecast(string Reason, string Sentence, IReadOnlyList<PgSeriesForecast> Volumes, int VolumesLeftOut);

public sealed record PgDatabaseGrowth(
    string DatabaseName, string Reason, long SizeBytes, double? GrowthBytesPerDay, double? SizeIn90DaysBytes, DateTime LatestSampleUtc);

/// <param name="Databases">Fastest growing first, at most <see cref="PgCapacityForecast.MaxListed"/>.</param>
public sealed record PgDatabaseForecast(string Reason, string Sentence, IReadOnlyList<PgDatabaseGrowth> Databases, int DatabasesLeftOut);

/// <summary>Transaction IDs or MultiXacts. <see cref="DaysLeft"/> is given whenever a burn is known; <see cref="DateUtc"/> only
/// when a freeze is due and the oldest age is not falling.</summary>
public sealed record PgWraparoundForecast(
    string Name, string Reason, string Sentence, DateTime? DateUtc, double? DaysLeft, double? BurnPerDay,
    long? IdsRemaining, string? OldestDatabase, long? OldestAge);

public sealed record PgSequenceForecastItem(
    string DatabaseName, string SchemaName, string SequenceName, string Reason, DateTime? DateUtc, double DaysLeft, double PercentUsed);

/// <param name="Sequences">The sequences with a rate, soonest first, at most <see cref="PgCapacityForecast.MaxListed"/>.</param>
public sealed record PgSequenceForecast(string Reason, string Sentence, IReadOnlyList<PgSequenceForecastItem> Sequences, int SequencesLeftOut);

/// <param name="Resource"><c>disk</c>, <c>transaction_ids</c>, <c>multixacts</c>, <c>sequence</c> or <c>connections</c>.</param>
public sealed record PgCapacitySoonest(string Resource, string Name, DateTime DateUtc, double DaysLeft);

public sealed record PgCapacityForecastResult(
    DateTime AsOfUtc, PgCapacitySoonest? Soonest, PgDiskForecast Disk, PgDatabaseForecast Databases,
    PgWraparoundForecast TransactionIds, PgWraparoundForecast MultiXacts, PgSequenceForecast Sequences, PgSeriesForecast Connections);

/// <summary>
/// #12770: when a PostgreSQL server runs out of disk, transaction IDs, MultiXacts, sequence values and connections. Pure, over the
/// days <see cref="DarlingPgCapacityForecastReader"/> returns. The line and the agreement test are <see cref="TrendLine"/>, shared
/// with the SQL Server storage forecast. Each resource answers on its own.
/// </summary>
public static class PgCapacityForecast
{
    public const int MaxLookaheadDays = 365;
    public const int RecentSampleDays = 3;
    public const int MinShortSamples = 7;
    public const int MaxListed = 10;
    public const int DatabaseSizeLookaheadDays = 90;
    public const int MinBurnDays = 3;
    public const int ConnectionPeakDays = 7;

    /// <summary>A fall of this share or more from one sample to the next starts the history again.</summary>
    public const double RestartFall = 0.10;

    /* An Azure server goes read-only at 95 percent used or under 5 GiB free, whichever comes first. */
    private const double AzureReadOnlyUsedShare = 0.95;
    private const double AzureReadOnlyFreeBytes = 5d * 1024 * 1024 * 1024;

    private const double AgreementFloorShare = 0.01;

    /* Slopes at or under these are flat, so floating point noise does not read as growth. */
    private const double FlatBytesPerDay = 1;
    private const double FlatConnectionsPerDay = 1e-6;

    /// <summary>The two lines of a series: their days and the span each needs.</summary>
    public sealed record Windows(int ShortDays, double ShortSpan, int LongDays, double LongSpan);

    public static readonly Windows DiskWindows = new(14, 7, 30, 21);
    public static readonly Windows ConnectionWindows = new(14, 7, 30, 18);
    public static readonly Windows SizeWindows = new(14, 7, 60, 30);

    /// <summary>The disk section alone.</summary>
    public static PgDiskForecast BuildDisk(Data data, DateTime asOfUtc) => Disk(data, asOfUtc);

    public static PgCapacityForecastResult Build(Data data, DateTime asOfUtc)
    {
        var disk = Disk(data, asOfUtc);
        var databases = Databases(data, asOfUtc);
        var xid = Wraparound(data, asOfUtc, multiXact: false);
        var multi = Wraparound(data, asOfUtc, multiXact: true);
        var sequences = Sequences(data, asOfUtc);
        var connections = Connections(data, asOfUtc);

        var dated = disk.Volumes.Where(v => v.DateUtc is not null)
            .Select(v => new PgCapacitySoonest("disk", v.Name, v.DateUtc!.Value, v.DaysLeft ?? 0))
            .Concat(new[] { (xid, "transaction_ids"), (multi, "multixacts") }.Where(w => w.Item1.DateUtc is not null)
                .Select(w => new PgCapacitySoonest(w.Item2, w.Item1.OldestDatabase ?? w.Item2, w.Item1.DateUtc!.Value, w.Item1.DaysLeft ?? 0)))
            .Concat(sequences.Sequences.Where(s => s.DateUtc is not null)
                .Select(s => new PgCapacitySoonest("sequence", $"{s.DatabaseName}.{s.SchemaName}.{s.SequenceName}", s.DateUtc!.Value, s.DaysLeft)))
            .Concat(connections.DateUtc is { } c ? [new PgCapacitySoonest("connections", connections.Name, c, connections.DaysLeft ?? 0)] : [])
            .OrderBy(s => s.DateUtc).ThenBy(s => s.DaysLeft)
            .FirstOrDefault();

        return new PgCapacityForecastResult(asOfUtc, dated, disk, databases, xid, multi, sequences, connections);
    }

    /// <summary>The history after the last fall of <see cref="RestartFall"/> or more between neighbouring samples.</summary>
    private static List<(DateTime At, double Value)> SinceLastFall(IReadOnlyList<(DateTime At, double Value)> samples)
    {
        var start = 0;
        for (var i = 1; i < samples.Count; i++)
        {
            var before = samples[i - 1].Value;
            if (before > 0 && samples[i].Value <= before * (1 - RestartFall))
            {
                start = i;
            }
        }

        return samples.Skip(start).ToList();
    }

    private static TrendLine? Line(IReadOnlyList<(DateTime At, double Value)> samples, DateTime asOfUtc, int days, double span, int minSamples)
    {
        var from = asOfUtc.AddDays(-days);
        return TrendLine.Fit(
            samples.Where(s => s.At > from).Select(s => ((s.At - asOfUtc).TotalDays, s.Value)).ToList(), minSamples, span);
    }

    /// <summary>One series, one sample per UTC day in time order, against <paramref name="limit"/>.</summary>
    public static PgSeriesForecast Project(
        string name, string what, IReadOnlyList<(DateTime At, double Value)> samples, double limit, Windows windows,
        double flatPerDay, DateTime asOfUtc)
    {
        if (samples.Count == 0)
        {
            return new(name, PgCapacityReasons.NoData, $"No samples of {what}.", null, null, null, limit, null, null);
        }

        var latest = samples[^1];
        PgSeriesForecast Answer(string reason, string sentence, DateTime? date = null, double? daysLeft = null, double? growth = null) =>
            new(name, reason, sentence, date, daysLeft, latest.Value, limit, growth, latest.At);

        if ((asOfUtc - latest.At).TotalDays > RecentSampleDays)
        {
            return Answer(PgCapacityReasons.Stale, $"The newest {what} sample is older than {RecentSampleDays} days.");
        }

        var latestDay = (latest.At - asOfUtc).TotalDays;
        var room = limit - latest.Value;
        if (room <= 0)
        {
            return Answer(PgCapacityReasons.AtLimit, $"The {what} are at the limit now.", latest.At.Date, 0);
        }

        var history = SinceLastFall(samples);
        var shortLine = Line(history, asOfUtc, windows.ShortDays, windows.ShortSpan, MinShortSamples);
        if (shortLine is null)
        {
            return Answer(PgCapacityReasons.TooLittleHistory, $"Too little history for the {windows.ShortDays}-day line.");
        }
        if (shortLine.Slope <= flatPerDay)
        {
            return Answer(PgCapacityReasons.NotGrowing, $"Not growing over the last {windows.ShortDays} days.", growth: shortLine.Slope);
        }

        var longLine = Line(history, asOfUtc, windows.LongDays, windows.LongSpan, TrendMinSamples);
        if (longLine is null)
        {
            return Answer(PgCapacityReasons.TooLittleHistory, $"Too little history for the {windows.LongDays}-day line, so no date.", growth: shortLine.Slope);
        }

        var days = latestDay + room / shortLine.Slope;
        var checkDay = Math.Min(Math.Max(days, 0), MaxLookaheadDays);
        var (gap, tolerance) = TrendLine.Agreement(shortLine, longLine, checkDay, 1, room, AgreementFloorShare);
        if (gap > tolerance)
        {
            return Answer(PgCapacityReasons.GrowthUneven,
                $"Growth uneven, no date: the {windows.ShortDays}-day and {windows.LongDays}-day lines differ.", growth: shortLine.Slope);
        }
        if (!(days <= MaxLookaheadDays))
        {
            return Answer(PgCapacityReasons.MoreThanAYear, "More than a year to the limit.", growth: shortLine.Slope);
        }

        var left = Math.Max(days, 0);
        var date = asOfUtc.AddDays(left).Date;
        return Answer(PgCapacityReasons.Dated, $"The {what} reach the limit on {Day(date)}.", date, left, shortLine.Slope);
    }

    private const int TrendMinSamples = 3;

    private static string Day(DateTime date) => date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private static PgDiskForecast NoDisk(string reason, string sentence) => new(reason, sentence, [], 0);

    private static PgDiskForecast Disk(Data data, DateTime asOfUtc)
    {
        if (MonitoredEngineKind.IsAurora(data.EngineKind))
        {
            return NoDisk(PgCapacityReasons.AuroraStorageGrows, "Aurora storage grows by itself, so there is no disk date.");
        }
        if (MonitoredEngineKind.IsAlloyDb(data.EngineKind))
        {
            var stored = data.Cloud.Rows.Where(r => r.Metric == "cluster_storage_used").MaxBy(r => r.AtUtc);
            return NoDisk(PgCapacityReasons.AlloyDbStorageGrows, "AlloyDB storage grows by itself, so there is no disk date."
                + (stored is null ? "" : $" Used: {PgSettingValue.FormatBytes((long)stored.Value)}."));
        }
        if ((data.EngineError ?? data.Cloud.Error ?? data.Host.Error) is { } error)
        {
            return NoDisk(PgCapacityReasons.ReadFailed, $"The disk read failed: {error}");
        }

        /* Only a HorizonDB cluster reports StorageUsed, and Azure reports no limit for it. */
        if (data.Cloud.Rows.Where(r => r.Metric == "StorageUsed").MaxBy(r => r.AtUtc) is { } clusterStorage)
        {
            return NoDisk(PgCapacityReasons.HorizonDbStorageGrows,
                $"HorizonDB storage grows by itself, so there is no disk date. Used: {PgSettingValue.FormatBytes((long)clusterStorage.Value)}.");
        }

        var series = new List<(string Name, List<(DateTime At, double Value)> Samples, double Limit)>();
        var missingLimit = 0;
        var isGoogle = MonitoredEngineKind.IsGooglePostgres(data.EngineKind);

        /* As the disk alert does, a target with a free storage signal is managed and read from signals. */
        var free = data.Cloud.Rows.Where(r => r.Metric == "FreeStorageSpace").ToList();
        if (free.Count > 0)
        {
            foreach (var source in free.GroupBy(r => r.SourceId, StringComparer.Ordinal))
            {
                var allocated = data.Cloud.Rows.Where(r => r.SourceId == source.Key && r.Metric == "AllocatedStorage").OrderBy(r => r.AtUtc).ToList();
                var samples = new List<(DateTime At, double Value)>();
                foreach (var sample in source.OrderBy(r => r.AtUtc))
                {
                    /* The allocated size is described hours apart, so the newest one by the end of the sample's day. */
                    var size = allocated.LastOrDefault(a => a.AtUtc.Date <= sample.AtUtc.Date);
                    if (size is not null && size.Value >= sample.Value)
                    {
                        samples.Add((sample.AtUtc, size.Value - sample.Value));
                    }
                }

                if (samples.Count == 0)
                {
                    missingLimit++;
                    continue;
                }

                var latestAllocated = allocated[^1];
                /* An autoscaling maximum older than the allocated size is left over from before autoscaling was turned off. */
                var maximum = data.Cloud.Rows
                    .Where(r => r.SourceId == source.Key && r.Metric == "MaxAllocatedStorage" && r.AtUtc >= latestAllocated.AtUtc)
                    .OrderBy(r => r.AtUtc).LastOrDefault();
                series.Add(($"{PgTargetAdvice.RdsStorageName} ({source.Key})", samples, maximum?.Value ?? latestAllocated.Value));
            }

            if (series.Count == 0 && missingLimit > 0)
            {
                return NoDisk(PgCapacityReasons.LimitNotCollected, "The allocated storage size has not been collected, so used space and the limit are unknown.");
            }
        }
        else if (data.Cloud.Rows.Any(r => r.Metric is "storage_free" or "storage_used"))
        {
            foreach (var source in data.Cloud.Rows.Where(r => r.Metric is "storage_free" or "storage_used").GroupBy(r => r.SourceId, StringComparer.Ordinal))
            {
                var used = source.Where(r => r.Metric == "storage_used").OrderBy(r => r.AtUtc).ToList();
                var totals = used.Join(source.Where(r => r.Metric == "storage_free"), u => u.AtUtc.Date, f => f.AtUtc.Date, (u, f) => u.Value + f.Value).ToList();
                if (totals.Count == 0)
                {
                    missingLimit++;
                    continue;
                }

                var total = totals[^1];
                series.Add(($"{(isGoogle ? PgTargetAdvice.GoogleStorageName : PgTargetAdvice.AzureStorageName)} ({source.Key})", used.Select(u => (u.AtUtc, u.Value)).ToList(),
                    isGoogle ? total : Math.Min(total * AzureReadOnlyUsedShare, total - AzureReadOnlyFreeBytes)));
            }

            if (series.Count == 0)
            {
                return NoDisk(PgCapacityReasons.LimitNotCollected, "Used and free storage have not been collected on the same day, so the limit is unknown.");
            }
        }
        else
        {
            var volumes = new Dictionary<string, List<(DateTime At, double Value, double Total)>>(StringComparer.Ordinal);
            foreach (var day in data.Host.Rows.OrderBy(h => h.AtUtc))
            {
                var mounts = day.DisksJson is null ? [] : PgTargetHostMounts.Parse(day.DisksJson);
                foreach (var m in PgTargetHostMounts.AlertVolumes(mounts, day.DataDirMount, day.DataDirTotalBytes, day.DataDirFreeBytes))
                {
                    if (!volumes.TryGetValue(m.Path, out var list))
                    {
                        volumes[m.Path] = list = [];
                    }

                    list.Add((day.AtUtc, m.TotalBytes - m.FreeBytes, m.TotalBytes));
                }
            }

            /* Used bytes, never percent, so a volume that was resized keeps its history. A volume gone from the newest row is gone. */
            var newest = data.Host.Rows.Count == 0 ? default : data.Host.Rows.Max(h => h.AtUtc);
            series.AddRange(volumes.Where(v => v.Value[^1].At == newest)
                .Select(v => (v.Key, v.Value.Select(s => (s.At, s.Value)).ToList(), v.Value[^1].Total)));
        }

        if (series.Count == 0 && MonitoredEngineKind.IsAzurePostgres(data.EngineKind))
        {
            return NoDisk(PgCapacityReasons.NoData, "No Azure storage metrics are stored. A disk date needs the server's Azure resource id.");
        }
        if (series.Count == 0 && isGoogle)
        {
            return NoDisk(PgCapacityReasons.NoData, "No Google Cloud storage metrics are stored. A disk date needs the server's Google resource name.");
        }
        if (series.Count == 0)
        {
            return NoDisk(PgCapacityReasons.NoHostStatistics,
                "No host statistics are stored. A disk date on a self-hosted server needs the system_stats extension and the monitor_system_stats role.");
        }

        var all = series.Select(s => Project(s.Name, "disk bytes", s.Samples, s.Limit, DiskWindows, FlatBytesPerDay, asOfUtc))
            .OrderBy(v => v.DaysLeft ?? double.MaxValue)
            .ThenByDescending(v => v.Used / v.Limit)
            .ThenBy(v => v.Name, StringComparer.Ordinal)
            .ToList();
        var first = all[0];
        var sentence = $"{first.Name}: {first.Sentence}";
        if (isGoogle)
        {
            sentence += " Cloud SQL adds disk by itself when automatic storage increase is on.";
        }
        if (missingLimit > 0)
        {
            sentence += $" {missingLimit} instance(s) have no known storage size and are not forecast.";
        }

        return new PgDiskForecast(first.Reason, sentence, all.Take(MaxListed).ToList(), Math.Max(0, all.Count - MaxListed));
    }

    private static PgDatabaseForecast Databases(Data data, DateTime asOfUtc)
    {
        if (data.Sizes.Error is { } error)
        {
            return new(PgCapacityReasons.ReadFailed, $"The database size read failed: {error}", [], 0);
        }
        if (data.Sizes.Rows.Count == 0)
        {
            return new(PgCapacityReasons.NoData, "No database size samples.", [], 0);
        }

        /* A database that the newest capture no longer lists was dropped. */
        var newest = data.Sizes.Rows.Max(r => r.AtUtc);
        var all = data.Sizes.Rows.GroupBy(r => r.DatabaseName, StringComparer.Ordinal)
            .Where(g => g.Max(r => r.AtUtc) == newest)
            .Select(g => Growth(g.Key, g.OrderBy(r => r.AtUtc).Select(r => (r.AtUtc, (double)r.SizeBytes)).ToList(), asOfUtc))
            .OrderByDescending(d => d.GrowthBytesPerDay ?? double.MinValue)
            .ThenByDescending(d => d.SizeBytes)
            .ThenBy(d => d.DatabaseName, StringComparer.Ordinal)
            .ToList();
        var reason = (asOfUtc - newest).TotalDays > RecentSampleDays ? PgCapacityReasons.Stale : PgCapacityReasons.NoLimit;
        var sentence = reason == PgCapacityReasons.Stale
            ? $"The newest database size sample is older than {RecentSampleDays} days."
            : "A database has no limit of its own, so there is growth and a size in 90 days but no full date.";
        return new(reason, sentence, all.Take(MaxListed).ToList(), Math.Max(0, all.Count - MaxListed));
    }

    private static PgDatabaseGrowth Growth(string name, List<(DateTime At, double Value)> samples, DateTime asOfUtc)
    {
        var latest = samples[^1];
        PgDatabaseGrowth Answer(string reason, double? growth = null, double? in90 = null) =>
            new(name, reason, (long)latest.Value, growth, in90, latest.At);

        if ((asOfUtc - latest.At).TotalDays > RecentSampleDays) return Answer(PgCapacityReasons.Stale);
        var history = SinceLastFall(samples);
        var shortLine = Line(history, asOfUtc, SizeWindows.ShortDays, SizeWindows.ShortSpan, MinShortSamples);
        if (shortLine is null) return Answer(PgCapacityReasons.TooLittleHistory);
        if (shortLine.Slope <= FlatBytesPerDay) return Answer(PgCapacityReasons.NotGrowing, shortLine.Slope);
        var longLine = Line(history, asOfUtc, SizeWindows.LongDays, SizeWindows.LongSpan, TrendMinSamples);
        if (longLine is null) return Answer(PgCapacityReasons.TooLittleHistory, shortLine.Slope);

        /* There is no limit, so the agreement's floor is a share of today's size. */
        var (gap, tolerance) = TrendLine.Agreement(shortLine, longLine, DatabaseSizeLookaheadDays, 1, latest.Value, AgreementFloorShare);
        if (gap > tolerance) return Answer(PgCapacityReasons.GrowthUneven, shortLine.Slope);
        var latestDay = (latest.At - asOfUtc).TotalDays;
        return Answer(PgCapacityReasons.NoLimit, shortLine.Slope, latest.Value + shortLine.Slope * (DatabaseSizeLookaheadDays - latestDay));
    }

    private static PgWraparoundForecast Wraparound(Data data, DateTime asOfUtc, bool multiXact)
    {
        var name = multiXact ? "MultiXact IDs" : "Transaction IDs";
        PgWraparoundForecast Nothing(string reason, string sentence) => new(name, reason, sentence, null, null, null, null, null, null);

        if ((data.Wraparound.Error ?? data.Ages.Error) is { } error)
        {
            return Nothing(PgCapacityReasons.ReadFailed, $"The wraparound read failed: {error}");
        }

        var current = data.Wraparound.Rows.Where(r => r.IsCurrent).ToList();
        if (current.Count == 0)
        {
            /* The latest rows are read over the freeze window, so older days alone mean the collector stopped. */
            return data.Ages.Rows.Count == 0
                ? Nothing(PgCapacityReasons.NoData, "No wraparound samples.")
                : Nothing(PgCapacityReasons.Stale, $"The newest wraparound sample is older than {RecentSampleDays} days.");
        }

        var oldest = current.OrderByDescending(r => multiXact ? r.MinMultiXidAge : r.FrozenXidAge).ThenBy(r => r.DatabaseName, StringComparer.Ordinal).First();
        var age = multiXact ? oldest.MinMultiXidAge : oldest.FrozenXidAge;
        var remaining = current.Min(r => multiXact ? r.MultiXidsRemaining : r.XidsRemaining);
        var burn = Burn(data.Ages.Rows, asOfUtc.Date, multiXact);
        if (burn is not { } perDay)
        {
            return new(name, PgCapacityReasons.TooLittleHistory,
                $"Fewer than {MinBurnDays} days in the last {DarlingPgCapacityForecastReader.WraparoundRiseDays} show a rise in age, so no days left.",
                null, null, null, remaining, oldest.DatabaseName, age);
        }

        var days = Math.Max(0, remaining / perDay);
        var left = days > MaxLookaheadDays ? "more than a year" : $"about {Math.Floor(days).ToString("0", CultureInfo.InvariantCulture)} days";
        var peak = multiXact ? oldest.WindowPeakMinMultiXidAge : oldest.WindowPeakFrozenXidAge;
        var freezeMax = multiXact ? oldest.AutovacuumMultixactFreezeMaxAge : oldest.AutovacuumFreezeMaxAge;
        var state = PgFreezeState.Classify(age, peak, freezeMax).State;

        DateTime? date = null;
        var reason = state;
        if (state == PgFreezeState.NotFalling)
        {
            reason = days > MaxLookaheadDays ? PgCapacityReasons.MoreThanAYear : PgCapacityReasons.Dated;
            date = days > MaxLookaheadDays ? null : asOfUtc.AddDays(days).Date;
        }

        var sentence = state switch
        {
            PgFreezeState.NotFalling => $"A freeze is due and the oldest age is not falling: {left} of {name} left.",
            PgFreezeState.KeepingUp => $"Freezing is keeping up: {left} of {name} left at this burn.",
            PgFreezeState.NotDue => $"No freeze due yet: {left} of {name} left at this burn.",
            _ => $"The freeze setting was not collected: {left} of {name} left at this burn.",
        };
        return new(name, reason, sentence, date, days, perDay, remaining, oldest.DatabaseName, age);
    }

    /// <summary>The mean, over the days that have one, of the largest rise in age any database made from the day before.
    /// The as-of day is not finished, so its part of a day's rise is left out.</summary>
    private static double? Burn(IReadOnlyList<DarlingPgCapacityForecastReader.AgeDay> ages, DateTime today, bool multiXact)
    {
        var byDay = ages
            .Where(a => (multiXact ? a.MultiXidAge : a.XidAge) is not null)
            .ToDictionary(a => (a.DatabaseName, a.DayUtc.Date), a => (multiXact ? a.MultiXidAge : a.XidAge)!.Value);
        var rises = byDay
            .Where(a => a.Key.Item2 < today && a.Key.Item2 >= today.AddDays(-DarlingPgCapacityForecastReader.WraparoundRiseDays))
            .Select(a => (Day: a.Key.Item2, Rise: byDay.TryGetValue((a.Key.DatabaseName, a.Key.Item2.AddDays(-1)), out var before) ? a.Value - before : 0))
            .Where(r => r.Rise > 0)
            .GroupBy(r => r.Day)
            .Select(g => (double)g.Max(r => r.Rise))
            .ToList();
        return rises.Count < MinBurnDays ? null : rises.Average();
    }

    private static PgSequenceForecast Sequences(Data data, DateTime asOfUtc)
    {
        if (data.Sequences.Error is { } error)
        {
            return new(PgCapacityReasons.ReadFailed, $"The sequence read failed: {error}", [], 0);
        }
        if (data.Sequences.Rows.Count == 0)
        {
            return new(PgCapacityReasons.NoData, "No sequence captures.", [], 0);
        }
        if ((asOfUtc - data.Sequences.Rows.Max(r => r.CapturedAt)).TotalDays > RecentSampleDays)
        {
            return new(PgCapacityReasons.Stale, $"The newest sequence capture is older than {RecentSampleDays} days.", [], 0);
        }

        var all = data.Sequences.Rows
            .Select(r => (Row: r, Result: PgSequenceHeadroom.Evaluate(
                r.LastValue, r.MinValue, r.MaxValue, r.IncrementBy, r.Cycle, r.Readable, r.ColumnType, r.FirstValue, r.FirstAt, r.CapturedAt)))
            .Where(g => g.Result.Status == "ok" && g.Result.DaysToExhaustion is not null)
            .OrderBy(g => g.Result.DaysToExhaustion)
            .ThenBy(g => g.Row.DatabaseName, StringComparer.Ordinal)
            .ThenBy(g => g.Row.SchemaName, StringComparer.Ordinal)
            .ThenBy(g => g.Row.SequenceName, StringComparer.Ordinal)
            .Select(g =>
            {
                var days = g.Result.DaysToExhaustion!.Value;
                var far = days > MaxLookaheadDays;
                var reason = days <= 0 ? PgCapacityReasons.AtLimit : far ? PgCapacityReasons.MoreThanAYear : PgCapacityReasons.Dated;
                /* Counted from the capture that the days are measured from. */
                DateTime? date = far ? null : g.Row.CapturedAt.AddDays(days).Date;
                return new PgSequenceForecastItem(
                    g.Row.DatabaseName ?? "", g.Row.SchemaName ?? "", g.Row.SequenceName ?? "", reason, date, days, g.Result.PercentUsed ?? 0);
            })
            .ToList();
        if (all.Count == 0)
        {
            return new(PgCapacityReasons.NotGrowing, "No readable sequence has a rate: none moved between captures, or there is only one capture.", [], 0);
        }

        var first = all[0];
        var sentence = first.DateUtc is { } d
            ? $"{first.DatabaseName}.{first.SchemaName}.{first.SequenceName} runs out on {Day(d)}."
            : "No sequence runs out within a year.";
        return new(first.Reason, sentence, all.Take(MaxListed).ToList(), Math.Max(0, all.Count - MaxListed));
    }

    private static PgSeriesForecast Connections(Data data, DateTime asOfUtc)
    {
        const string Name = "connections";
        PgSeriesForecast Nothing(string reason, string sentence) => new(Name, reason, sentence, null, null, null, null, null, null);

        if ((data.Connections.Error ?? data.Settings.Error) is { } error)
        {
            return Nothing(PgCapacityReasons.ReadFailed, $"The connection read failed: {error}");
        }

        var settings = data.Settings.Rows.Count > 0 ? data.Settings.Rows[0] : null;
        if (!long.TryParse(settings?.MaxConnections, NumberStyles.Integer, CultureInfo.InvariantCulture, out var max)
            || !long.TryParse(settings?.SuperuserReserved, NumberStyles.Integer, CultureInfo.InvariantCulture, out var superuser))
        {
            return Nothing(PgCapacityReasons.LimitNotCollected, "max_connections and superuser_reserved_connections have not been collected.");
        }

        /* An old limit gives no date: max_connections can have changed since. */
        if (settings!.AtUtc is not { } limitAt || (asOfUtc - limitAt).TotalDays > RecentSampleDays)
        {
            return Nothing(PgCapacityReasons.Stale, $"The newest max_connections setting is older than {RecentSampleDays} days.") with { LimitAtUtc = settings.AtUtc };
        }

        /* The read stops at the last UTC midnight, so a server added today has samples and no row here. */
        if (data.Connections.Rows.Count == 0)
        {
            return Nothing(PgCapacityReasons.TooLittleHistory,
                $"No full UTC day of connection samples in the last {DarlingPgCapacityForecastReader.ConnectionDays} days. A day counts once it is over.") with { LimitAtUtc = limitAt };
        }

        /* reserved_connections is PostgreSQL 16 and later, where 0 is its default. */
        _ = long.TryParse(settings.Reserved, NumberStyles.Integer, CultureInfo.InvariantCulture, out var reserved);
        return Project(Name, "connections", WeeklyPeaks(data.Connections.Rows), max - superuser - reserved, ConnectionWindows, FlatConnectionsPerDay, asOfUtc)
            with { LimitAtUtc = limitAt };
    }

    /// <summary>Each day's value is the highest daily peak of the 7 days that end on it, so quiet weekends are neither a fall that starts the
    /// history again nor a slope. The first 6 days have no full week behind them and give no value.</summary>
    private static List<(DateTime At, double Value)> WeeklyPeaks(IReadOnlyList<DarlingPgCapacityForecastReader.ConnectionDay> days)
    {
        if (days.Count == 0)
        {
            return [];
        }

        var weekly = days.Where(d => d.DayUtc >= days[0].DayUtc.AddDays(ConnectionPeakDays - 1))
            .Select(d => (d.DayUtc, (double)days.Where(p => p.DayUtc <= d.DayUtc && p.DayUtc > d.DayUtc.AddDays(-ConnectionPeakDays)).Max(p => p.Peak)))
            .ToList();
        return weekly.Count > 0 ? weekly : [(days[^1].DayUtc, days.Max(d => d.Peak))];
    }
}
