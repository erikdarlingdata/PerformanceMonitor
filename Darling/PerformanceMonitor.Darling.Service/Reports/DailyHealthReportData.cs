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

namespace PerformanceMonitor.Darling.Service.Reports;

/// <summary>One metric's alert count for a server over the report period (#7041). <paramref name="Held"/> is how many of those
/// <paramref name="Count"/> rows were held back from paging and went to the Daily Digest instead (#7086).
/// <paramref name="Metric"/> is the stored key and <paramref name="DisplayName"/> a custom rule's name (#14647).</summary>
internal sealed record DailyHealthAlertCount(string Metric, int Count, int Held = 0, string? DisplayName = null)
{
    /// <summary>What a reader sees: the display name, or the metric when it has none.</summary>
    public string Name => DisplayName ?? Metric;
}

/// <summary>A job that failed on a server in the period: how often, when it last failed, and the last message (#7041).</summary>
internal sealed record DailyHealthFailedJob(string JobName, int Failures, DateTime LastFailureUtc, string? Message);

/// <summary>A database with a full backup, log backup or CHECKDB past its bar, as the database protection read states it (#7041).</summary>
internal sealed record DailyHealthProtectionItem(string Kind, string Database, string Text);

/// <summary>A volume under the low-disk bar at the period's newest disk snapshot (#7041). Total and percent are null for a fixed drive
/// that holds no database files (#13309), because its source has no size.</summary>
internal sealed record DailyHealthLowDisk(string Volume, double FreeGb, double? TotalGb, double? FreePercent);

/// <summary>One control-plane event of an Aurora, RDS or Azure PostgreSQL target in the period (#12056): a failover, a restart, a parameter
/// change, a maintenance notice or a low-storage event, as <c>pg_instance_events</c> holds it.</summary>
internal sealed record DailyHealthInstanceEvent(DateTime EventTimeUtc, string Kind, string SourceId, string Message);

/// <summary>One resource that fills up (#12770): what it is, the date and the days left counted from the report's day.</summary>
internal sealed record DailyHealthCapacityItem(string What, DateTime DateUtc, int DaysLeft);

/// <summary>
/// One server's section of the Daily Health Report (#7041). Empty lists are the "leave it out" rule: the renderers print a
/// section only when it holds something, and a server with no sections at all is one line.
/// </summary>
internal sealed record DailyHealthServerReport(
    int ServerId,
    string Name,
    bool IsPostgres,
    string Band,
    IReadOnlyList<string> Reasons,
    IReadOnlyList<DailyHealthAlertCount> Alerts,
    IReadOnlyList<DailyHealthFailedJob> FailedJobs,
    IReadOnlyList<DailyHealthProtectionItem> Protection,
    IReadOnlyList<DailyHealthLowDisk> LowDisk,
    IReadOnlyList<string> CollectionProblems)
{
    /// <summary>
    /// The period's Aurora, RDS or Azure control-plane events, oldest first (#12056). Empty for a SQL Server target and for stock PostgreSQL,
    /// which has no such source, and the renderers print the section only when it holds something.
    /// </summary>
    public IReadOnlyList<DailyHealthInstanceEvent> InstanceEvents { get; init; } = Array.Empty<DailyHealthInstanceEvent>();

    /// <summary>How many events the period holds when the list above is the newest page of them, so the report can say "and N more".</summary>
    public int InstanceEventTotal { get; init; }

    /// <summary>
    /// The PostgreSQL resources the daily capacity forecast dates within 90 days of the report's day, soonest first (#12770). Empty for a
    /// SQL Server target, and the renderers print the section only when it holds something.
    /// </summary>
    public IReadOnlyList<DailyHealthCapacityItem> Capacity { get; init; } = Array.Empty<DailyHealthCapacityItem>();

    /// <summary>Nothing to report: the one-line server.</summary>
    public bool IsQuiet =>
        Reasons.Count == 0 && Alerts.Count == 0 && FailedJobs.Count == 0 && Protection.Count == 0
        && LowDisk.Count == 0 && CollectionProblems.Count == 0 && InstanceEvents.Count == 0 && Capacity.Count == 0;

    public int AlertTotal => Alerts.Sum(a => a.Count);

    /// <summary>Worst-first sort key: Critical, then Offline, then Warning, then Healthy.</summary>
    public int BandRank => DailyHealthReportData.BandRankOf(Band);
}

/// <summary>The whole report before rendering: the fleet header and every server, worst first (#7041).</summary>
internal sealed record DailyHealthReportData(
    string Title,
    DateTime PeriodStartUtc,
    DateTime PeriodEndUtc,
    DateOnly LocalDate,
    string TimeZoneId,
    IReadOnlyList<DailyHealthServerReport> Servers)
{
    public int HealthyCount => Servers.Count(s => s.Band == "Healthy");
    public int WarningCount => Servers.Count(s => s.Band == "Warning");
    public int CriticalCount => Servers.Count(s => s.Band == "Critical");
    public int OfflineCount => Servers.Count(s => s.Band == "Offline");
    public int AlertsFired => Servers.Sum(s => s.AlertTotal);

    public static int BandRankOf(string band) => band switch
    {
        "Critical" => 0,
        "Offline" => 1,
        "Warning" => 2,
        _ => 3,
    };
}
