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

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One cost check's answer: ok, finding, info, unavailable or precondition. Only ok means "looked and found nothing".</summary>
public sealed record PgAwsCostCheck(string Check, string Status, string? Message, double WindowDays, int? CoveragePercent);

public sealed record PgAwsCostAnswer(IReadOnlyList<PgAwsCostCheck> Checks, IReadOnlyList<FinOpsRecommendation> Recommendations);

/// <summary>Billed I/O over up to 30 days. A period counts when both volume metrics have a point.</summary>
public sealed record PgAwsIoFacts(double StoredDays, long Periods, double Operations);

/// <summary>The one instance's Performance Insights minutes over the last 7 days, or since a role or class change (or, on Serverless v2, a capacity range change).</summary>
public sealed record PgAwsCpuFacts(
    double StoredDays, long CpuSamples, double? CpuP95, double? ReclaimableP5Share,
    long CapacitySamples, long MaxLowMinutes, long MinHighMinutes, double? MinHighCpuP95, double? CapacityP10, long AcuSamples);

/// <summary>One reader's highest connection count and highest 5-minute average CPU over the last 7 days, or since a role or class change.</summary>
public sealed record PgAwsReaderFacts(string Reader, double StoredDays, long Samples, double? MaxConnections, double? MaxCpu);

/// <summary>The four Aurora and RDS cost rules and their texts. Pure: no SQL.</summary>
public static class PgAwsCostFigures
{
    public const string Category = "AWS cost";
    public const string Ok = "ok";
    public const string Finding = "finding";
    public const string Info = "info";
    public const string Unavailable = "unavailable";
    public const string Precondition = "precondition";

    public const string IoCheck = "io";
    public const string ServerlessCheck = "serverless";
    public const string ReadersCheck = "readers";
    public const string ClassCheck = "instance_class";

    /* The words both screens use (#12842). */
    public const string NoFindingsText = "No cost findings.";
    public const string NoEstimateText = "This check gives no estimate";

    /// <summary>The I/O and readers checks on Aurora when the target is an instance endpoint, which stores no cluster signals.</summary>
    public const string NeedsClusterText = "Add the cluster writer endpoint as a server to get this check.";

    public static string CheckLabel(string check) => check switch
    {
        IoCheck => "I/O",
        ServerlessCheck => "Serverless capacity",
        ReadersCheck => "Idle readers",
        ClassCheck => "Instance size",
        _ => check,
    };

    /// <summary>One line per check that gives no answer or only information, and then one per ok check too (#13186), because the screen
    /// does not say <see cref="NoFindingsText"/> beside them. A finding check has no line: its rows say it.</summary>
    public static IReadOnlyList<string> ScreenLines(IEnumerable<PgAwsCostCheck> checks)
    {
        var all = checks.ToList();
        static bool Says(PgAwsCostCheck c) => c.Status is Info or Unavailable or Precondition;
        return all
            .Where(c => Says(c) || (c.Status == Ok && all.Any(Says)))
            .Select(c => $"{CheckLabel(c.Check)}: {c.Message ?? "no saving found."}")
            .ToList();
    }

    public const string ServerlessClass = "db.serverless";
    public const string IoOptimizedStorage = "aurora-iopt1";

    public const int WindowDays = 7;
    public const int IoWindowDays = 30;
    public const double MinimumCoveragePercent = 80;

    public const int MinutesPerDay = 1440;
    public const int PeriodsPerDay = 288;

    /// <summary>I/O-Optimized saves when I/O is over this share of Aurora spend (AWS).</summary>
    private const double IoShareOfBill = 0.25;

    public const double MaxLowUtilizationPercent = PgTargetScorer.CpuCapacityCriticalPercent;
    private const double MaxLowShareOfMinutes = 0.01;
    public const double AtMinimumFactor = 1.05;
    private const double MinHighShareOfMinutes = 0.50;
    private const double MinHighMinimumAcu = 2;
    private const double MinLowFactor = 4;

    private const double BusyCpuPercent = PgTargetScorer.CpuCapacityWarningPercent;
    private const double QuietCpuPercent = 30;
    private const double LowMemoryShare = PgTargetScorer.HostMemoryReclaimableWarningShare;
    private const double SpareMemoryShare = 0.50;
    private const double IdleReaderConnections = 2;
    private const double IdleReaderCpuPercent = 30;

    public static PgAwsCostCheck Check(string check, string status, string? message, double windowDays, double? coveragePercent) =>
        new(check, status, message, Math.Round(windowDays, 1), coveragePercent is double c ? (int)Math.Floor(c) : null);

    /// <summary>The percent of the window's expected samples that were collected.</summary>
    public static double Coverage(long samples, double windowDays, int samplesPerDay) =>
        windowDays <= 0 ? 0 : Math.Min(100, samples * 100.0 / (windowDays * samplesPerDay));

    /// <summary>Why there is no answer yet, or null when 7 days are stored and 80% of the window was collected.</summary>
    public static string? NotEnough(double storedDays, double coveragePercent)
    {
        if (storedDays < WindowDays)
        {
            return $"Needs 7 days of data and has {Days(storedDays)}, so there is no answer yet.";
        }

        return coveragePercent < MinimumCoveragePercent
            ? $"Only {Math.Floor(coveragePercent).ToString("0", CultureInfo.InvariantCulture)}% of the window was collected and 80% is needed."
            : null;
    }

    /// <summary>Billed I/O. Never a finding: the reader has to compare the break-even price with their own.</summary>
    public static PgAwsCostCheck Io(PgAwsIoFacts facts, string? storageType, decimal monthly)
    {
        var window = Math.Min(facts.StoredDays, IoWindowDays);
        if (string.IsNullOrEmpty(storageType))
        {
            return Check(IoCheck, Unavailable, "The storage type is not stored, so there is no answer.", window, null);
        }

        var optimized = string.Equals(storageType, IoOptimizedStorage, StringComparison.Ordinal);
        if (optimized && facts.Periods == 0)
        {
            return Check(IoCheck, Unavailable, "There is no billed I/O count for this I/O-Optimized cluster.", window, null);
        }

        var coverage = Coverage(facts.Periods, window, PeriodsPerDay);
        if (NotEnough(facts.StoredDays, coverage) is { } short_)
        {
            return Check(IoCheck, Unavailable, short_, window, coverage);
        }

        /* Operations are billed per 5-minute period, so the mean period times 8,640 periods is 30 days. */
        var millions = facts.Operations / facts.Periods * 8640 / 1e6;
        var n = millions.ToString("#,##0.#", CultureInfo.InvariantCulture);

        if (optimized)
        {
            return Check(IoCheck, Info,
                $"This I/O-Optimized cluster made about {n} million I/O requests per 30 days. Go back to Standard if I/O would be under about 25% of the Standard bill.",
                window, coverage);
        }

        if (millions <= 0)
        {
            return Check(IoCheck, Ok, "No billed I/O was recorded.", window, coverage);
        }

        if (monthly <= 0m)
        {
            return Check(IoCheck, Info,
                $"Billed I/O is about {n} million requests per 30 days. Set Monthly Cost ($) to the whole cluster's AWS bill to see the break-even rate.",
                window, coverage);
        }

        var rate = (IoShareOfBill * (double)monthly / millions);
        var price = rate.ToString(rate < 0.1 ? "0.00##" : "#,##0.00", CultureInfo.InvariantCulture);
        return Check(IoCheck, Info,
            $"Billed I/O is about {n} million requests per 30 days (from {Math.Floor(window).ToString("0", CultureInfo.InvariantCulture)} days). I/O-Optimized usually costs less if you pay over ${price} per million.",
            window, coverage);
    }

    /// <summary>The three Serverless v2 capacity rules.</summary>
    public static (PgAwsCostCheck Check, IReadOnlyList<FinOpsRecommendation> Rows) Serverless(PgAwsCpuFacts facts, double? minAcu, double? maxAcu)
    {
        var coverage = Coverage(facts.CapacitySamples, WindowDays, MinutesPerDay);
        if (NotEnough(facts.StoredDays, Math.Min(coverage, Coverage(facts.AcuSamples, WindowDays, MinutesPerDay))) is { } short_)
        {
            return (Check(ServerlessCheck, Unavailable, short_, WindowDays, coverage), []);
        }

        if (minAcu is not double min || maxAcu is not double max)
        {
            return (Check(ServerlessCheck, Unavailable, "The capacity range is not stored, so there is no answer.", WindowDays, coverage), []);
        }

        var rows = new List<FinOpsRecommendation>();

        var atMaximum = (double)facts.MaxLowMinutes / facts.AcuSamples;
        if (atMaximum >= MaxLowShareOfMinutes)
        {
            rows.Add(Row("High",
                $"Capacity was at 95% or more of the {Acu(max)} ACU maximum for {Number(atMaximum * 100)}% of 7 days.",
                "Raise the maximum ACU. AWS bills only the capacity used."));
        }

        var atMinimum = (double)facts.MinHighMinutes / facts.CapacitySamples;
        if (atMinimum >= MinHighShareOfMinutes && facts.MinHighCpuP95 is double cpu && cpu < QuietCpuPercent && min > MinHighMinimumAcu)
        {
            rows.Add(Row("Medium",
                $"Capacity sat at the {Acu(min)} ACU minimum for {Number(atMinimum * 100)}% of 7 days, with CPU P95 at {Number(cpu)}%.",
                "Lower the minimum in small steps, not under 2 ACU, and watch the buffer cache hit ratio."));
        }

        if (min > 0 && facts.CapacityP10 is double p10 && p10 > MinLowFactor * min)
        {
            rows.Add(Row("Low",
                $"Capacity was over {Acu(p10)} ACU for 90% of 7 days, but the minimum is {Acu(min)} ACU.",
                $"Raise the minimum toward {Acu(AcuStep(p10 / 2))} ACU, so scaling starts closer to the need."));
        }

        return (Check(ServerlessCheck, rows.Count > 0 ? Finding : Ok, null, WindowDays, coverage), rows);
    }

    /// <summary>Idle readers. When every reader is idle, the one with the most connections is kept for failover.
    /// Only Aurora lets one reader be removed: a Multi-AZ DB cluster on RDS always has two.</summary>
    public static (PgAwsCostCheck Check, IReadOnlyList<FinOpsRecommendation> Rows) Readers(IReadOnlyList<PgAwsReaderFacts> readers, bool aurora)
    {
        var idle = new List<PgAwsReaderFacts>();
        string? shortMessage = null;
        var lowest = 100.0;

        foreach (var reader in readers)
        {
            var coverage = Coverage(reader.Samples, WindowDays, PeriodsPerDay);
            lowest = Math.Min(lowest, coverage);
            if (NotEnough(reader.StoredDays, coverage) is { } short_)
            {
                shortMessage ??= short_;
            }
            else if (reader.MaxConnections <= IdleReaderConnections && reader.MaxCpu < IdleReaderCpuPercent)
            {
                idle.Add(reader);
            }
        }

        var only = readers.Count == 1;
        if (aurora && !only && idle.Count == readers.Count && idle.Count > 0)
        {
            idle.Remove(idle.OrderByDescending(r => r.MaxConnections).ThenBy(r => r.Reader, StringComparer.Ordinal).First());
        }

        var rows = idle.Select(r => Row(only || !aurora ? "Low" : "Medium",
            $"Reader {r.Reader} had at most {Number(r.MaxConnections!.Value)} connections and {Number(r.MaxCpu!.Value)}% CPU (5-minute average) over 7 days.",
            !aurora ? "Send reads to it. A Multi-AZ DB cluster always has two readers."
                : only ? "It is the only failover target, so keep it. You can send reads to it."
                : "If it is not kept for failover, remove it or send reads to it. Keep one reader for failover.")).ToList();

        var status = shortMessage != null ? Unavailable : rows.Count > 0 ? Finding : Ok;
        return (Check(ReadersCheck, status, shortMessage, WindowDays, lowest), rows);
    }

    /// <summary>Instance size, for a provisioned class. Low free memory counts only on RDS: Aurora keeps little free by design.</summary>
    public static (PgAwsCostCheck Check, FinOpsRecommendation? Row) InstanceSize(PgAwsCpuFacts facts, string instance, string instanceClass, bool aurora)
    {
        var coverage = Coverage(facts.CpuSamples, WindowDays, MinutesPerDay);
        if (NotEnough(facts.StoredDays, coverage) is { } short_)
        {
            return (Check(ClassCheck, Unavailable, short_, WindowDays, coverage), null);
        }

        var cpu = facts.CpuP95!.Value;
        var share = facts.ReclaimableP5Share;
        var lowMemory = !aurora && share < LowMemoryShare;

        if (cpu >= BusyCpuPercent || lowMemory)
        {
            var finding = aurora || share is null
                ? $"{instance} CPU P95 was {Number(cpu)}% over 7 days."
                : $"{instance} CPU P95 was {Number(cpu)}% and free or cached memory fell to {Number(share.Value * 100)}% over 7 days.";
            return (Check(ClassCheck, Finding, null, WindowDays, coverage),
                Row("High", finding, "Tune the top queries first. If it stays high, move up one size."));
        }

        if (share is null)
        {
            return (Check(ClassCheck, Unavailable, "Free and cached memory was not collected, so there is no answer.", WindowDays, coverage), null);
        }

        if (cpu >= QuietCpuPercent || instanceClass.StartsWith("db.t", StringComparison.Ordinal))
        {
            return (Check(ClassCheck, Ok, null, WindowDays, coverage), null);
        }

        var row = share >= SpareMemoryShare
            ? Row("Medium",
                $"{instance} CPU P95 was {Number(cpu)}% over 7 days and {Number(share.Value * 100)}% of memory stayed free or cached.",
                "Try the next size down in the family, then check CPU and memory for a week.")
            : Row("Low",
                $"{instance} CPU P95 was {Number(cpu)}% over 7 days, but its memory is in use.",
                "Check the buffer cache hit ratio first: a smaller size also has less memory.");
        return (Check(ClassCheck, Finding, null, WindowDays, coverage), row);
    }

    private static FinOpsRecommendation Row(string severity, string finding, string detail) =>
        new(Category, severity, "Medium", finding, detail, null);

    /// <summary>One decimal, rounded down, so 6.99 days never reads as 7.</summary>
    private static string Days(double days) => (Math.Floor(Math.Max(0, days) * 10) / 10).ToString("0.#", CultureInfo.InvariantCulture);

    private static string Number(double value) => value.ToString("#,##0.#", CultureInfo.InvariantCulture);

    /// <summary>AWS takes a capacity limit in steps of 0.5 ACU.</summary>
    private static double AcuStep(double acu) => Math.Ceiling(acu * 2) / 2;

    private static string Acu(double value) => value.ToString("#,##0.#", CultureInfo.InvariantCulture);
}
