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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Viewer;

/*
 * FinOps tab row models — the Darling viewer's own copy of Lite's LocalDataService.FinOps.cs model layer.
 * "Copy, don't promote" is about Lite versus Darling: Lite and the Dashboard keep their own copy of these
 * models, and inside Darling the pure compute (health score, cost math) is shared with the service through
 * PerformanceMonitor.Darling.Storage.FinOps.
 * Two deliberate deviations from Lite's models, both because the headless store sources the data differently:
 *   (1) The per-server FinOps COST attribution (MonthlyCost / MonthlyCostShare / AnnualCost) is sourced from
 *       the registry: the viewer reads servers.monthly_cost_usd (carried on the selected DarlingServer as
 *       MonthlyCostUsd) and the loaders compute the shares from it; 0 hides the cost affordances. Lite and the
 *       Dashboard take the budget from ServerConnection config instead.
 *   (2) ServerPropertyRow drops the fields the collected server_properties table doesn't carry
 *       (sqlserver_start_time / host_os_version / ag_replica_role — Lite got them from a LIVE query the
 *       headless viewer can't run). Everything the collector DOES persist is surfaced.
 * The health-score helper (FinOpsHealthCalculator) lives in PerformanceMonitor.Darling.Storage.FinOps; the
 * high-impact scorer (HighImpactScorer) is copied verbatim from Lite and stays here with its row model.
 */

/// <summary>7-day daily provisioning classification trend (Utilization sub-tab).</summary>
public sealed class ProvisioningTrendRow
{
    public DateTime Day { get; set; }
    public decimal AvgCpuPct { get; set; }
    public int MaxCpuPct { get; set; }
    public decimal P95CpuPct { get; set; }
    public decimal MemoryRatio { get; set; }
    public string Status { get; set; } = "";

    public static ProvisioningTrendRow From(ProvisioningTrendDto dto) => new()
    {
        Day = dto.Day,
        AvgCpuPct = dto.AvgCpuPct,
        MaxCpuPct = dto.MaxCpuPct,
        P95CpuPct = dto.P95CpuPct,
        MemoryRatio = dto.MemoryRatio,
        Status = dto.Status,
        StolenMemoryPct = dto.StolenMemoryPct,
        StatusReason = dto.StatusReason,
        IsPartial = dto.IsPartial
    };

    /// <summary>Stolen memory as a share of total server memory over the day; null when the day has no memory sample.</summary>
    public decimal? StolenMemoryPct { get; set; }
    /// <summary>Why the day read UNDER PROVISIONED, in the badge's words, or that its replica role changed; null for any other verdict.</summary>
    public string? StatusReason { get; set; }
    /// <summary>True for a day that has not ended (today): the row is judged on the hours collected so far.</summary>
    public bool IsPartial { get; set; }

    public string DayDisplay => ProvisioningTrendWindow.DayLabel(Day, IsPartial);
    public string StatusDisplay => ProvisioningVerdict.StatusLabel(Status);
}

/// <summary>Pool-level memory-grant vs used efficiency per day (Optimization sub-tab).</summary>
public sealed class MemoryGrantEfficiencyRow
{
    public DateTime Day { get; set; }
    public decimal AvgGrantedMb { get; set; }
    public decimal AvgUsedMb { get; set; }
    public decimal EfficiencyPct { get; set; }
    public decimal PeakGrantedMb { get; set; }
    public long TotalGrantees { get; set; }
    public long TotalWaiters { get; set; }
    public long TimeoutErrors { get; set; }
    public long ForcedGrants { get; set; }

    public static MemoryGrantEfficiencyRow From(MemoryGrantEfficiencyDto dto) => new()
    {
        Day = dto.Day,
        AvgGrantedMb = dto.AvgGrantedMb,
        AvgUsedMb = dto.AvgUsedMb,
        EfficiencyPct = dto.EfficiencyPct,
        PeakGrantedMb = dto.PeakGrantedMb,
        TotalGrantees = dto.TotalGrantees,
        TotalWaiters = dto.TotalWaiters,
        TimeoutErrors = dto.TimeoutErrors,
        ForcedGrants = dto.ForcedGrants
    };

    public string DayDisplay => Day.ToString("ddd MM/dd");
    public decimal WastedMb => AvgGrantedMb - AvgUsedMb;
}

/// <summary>Top database by CPU/IO for the Utilization summary grids.</summary>
public sealed class TopResourceConsumerRow
{
    public string DatabaseName { get; set; } = "";
    /// <summary>#7725: true for a database the server no longer lists (its figures are real and keep the row). The grid shows "(dropped)".
    /// Private set, so a reflection walk over the public setters does not see it; <see cref="MarkDropped"/> sets it.</summary>
    public bool IsDropped { get; private set; }
    public void MarkDropped(bool dropped) => IsDropped = dropped;
    /// <summary>#7725: what the grid's database cell shows: the name, with " (dropped)" after a database the server no longer lists.</summary>
    public string DatabaseDisplay => PerformanceMonitor.Common.DroppedDatabaseMark.Display(DatabaseName, IsDropped);
    public long CpuTimeMs { get; set; }
    public long ExecutionCount { get; set; }
    public decimal IoTotalMb { get; set; }
    public decimal PctCpu { get; set; }
    public decimal PctIo { get; set; }
    public long TotalCpuTimeMs { get; set; }
    public decimal AvgIoMb { get; set; }
    /// <summary>The by-average rows' CPU per execution, unrounded (#5644 W4).</summary>
    public decimal AvgCpuMs { get; set; }

    public static TopResourceConsumerRow From(PerformanceMonitor.Darling.Storage.FinOps.TopResourceConsumer d) => new()
    {
        DatabaseName = d.DatabaseName, CpuTimeMs = d.CpuTimeMs, ExecutionCount = d.ExecutionCount, IoTotalMb = d.IoTotalMb,
        PctCpu = d.PctCpu, PctIo = d.PctIo, TotalCpuTimeMs = d.TotalCpuTimeMs, AvgIoMb = d.AvgIoMb, AvgCpuMs = d.AvgCpuMs
    };
}

/// <summary>Per-database allocated vs used space for the Utilization size chart (with star-width bars).</summary>
public sealed class DatabaseSizeSummaryRow
{
    public string DatabaseName { get; set; } = "";
    public decimal TotalMb { get; set; }
    public decimal? UsedMb { get; set; }
    public decimal FreeMb => UsedMb.HasValue ? TotalMb - UsedMb.Value : TotalMb;
    public decimal UsedPct => TotalMb > 0 && UsedMb.HasValue ? Math.Round(UsedMb.Value * 100m / TotalMb, 1) : 0;

    /// <summary>#8115: the bar's "used / allocated MB" label. A database whose used size was not collected says so instead of
    /// leaving the slash standing in front of the allocation.</summary>
    public string SizeLabel => UsedMb.HasValue ? $"{UsedMb.Value:N0} / {TotalMb:N0} MB" : $"used size not collected / {TotalMb:N0} MB";

    /* Star-width GridLength for XAML binding — drives the stacked bar proportions. */
    public System.Windows.GridLength UsedStarWidth =>
        new(Math.Max((double)(UsedMb ?? 0m), 0.1), System.Windows.GridUnitType.Star);
    public System.Windows.GridLength FreeStarWidth =>
        new(Math.Max((double)FreeMb, 0.1), System.Windows.GridUnitType.Star);
}

/// <summary>Utilization efficiency summary (Utilization sub-tab header + bars + health score).</summary>
public sealed class UtilizationEfficiencyRow
{
    public decimal AvgCpuPct { get; set; }
    public int MaxCpuPct { get; set; }
    public decimal P95CpuPct { get; set; }
    public long CpuSamples { get; set; }
    public int TotalMemoryMb { get; set; }
    public int TargetMemoryMb { get; set; }

    /// <summary>From <c>memory_stats.total_physical_memory_mb</c>. On SQL Server and Managed Instance that is the machine's physical
    /// memory. On an Azure SQL Database (<see cref="EngineEdition"/> 5) the collector fills it from <c>committed_target_kb</c>,
    /// which is the database's own memory limit, not the host's RAM: the host's is <c>server_properties.physical_memory_mb</c>,
    /// which this row never reads. So the card shows it, and the health score and the verdict use it, on every edition.</summary>
    public int PhysicalMemoryMb { get; set; }
    public int BufferPoolMb { get; set; }
    public decimal MemoryRatio { get; set; }

    /// <summary>Peak resource-semaphore waiters over the window. Any waiter at all means a query asked for
    /// workspace memory and did not simply get it — the signal the verdict uses in place of the ratio that
    /// pinned at 1.0 (#2246). Null when the window holds no memory grant sample (#7906), as are the three figures below.</summary>
    public long? MaxGrantWaiters { get; set; }

    /// <summary>Grant timeouts accrued over the window (delta, not cumulative).</summary>
    public long? GrantTimeouts { get; set; }

    /// <summary>Grants forced through below what was requested, over the window.</summary>
    public long? ForcedGrants { get; set; }

    /// <summary>Peak granted-over-target workspace memory, as a percentage. Fleet max is 18.8%.</summary>
    public decimal? GrantUtilizationPct { get; set; }

    public int MaxWorkersCount { get; set; }

    /// <summary>Workers in use at the latest sample. <c>null</c> where the collector cannot read it (an Azure SQL Database stores
    /// NULL), which the card shows as n/a: it is never 0, and the verdict treats it as unknown.</summary>
    public int? CurrentWorkersCount { get; set; }

    /// <summary>The CPU count CPU percent is measured against, 0 when there is none. On an Azure SQL Database
    /// (<see cref="EngineEdition"/> 5) that is the <c>vcore_count</c> parsed from the service objective, not the stored
    /// <c>cpu_count</c> (the schedulers the database can see, which can be higher than its vCores), and it is 0 for an objective
    /// that names none (a DTU-model objective or an elastic pool), which the card shows as n/a.</summary>
    public int CpuCount { get; set; }

    /// <summary>The engine edition of the server these figures describe (<c>SERVERPROPERTY('EngineEdition')</c>, 0 when unread).
    /// The card uses it to name the memory figure (Physical, or Memory limit on an Azure SQL Database) and to show a CPU count
    /// that is not applicable as n/a.</summary>
    public int EngineEdition { get; set; }
    public string ProvisioningStatus { get; set; } = "";

    public static UtilizationEfficiencyRow From(UtilizationEfficiencyDto dto) => new()
    {
        AvgCpuPct = dto.AvgCpuPct,
        MaxCpuPct = dto.MaxCpuPct,
        P95CpuPct = dto.P95CpuPct,
        CpuSamples = dto.CpuSamples,
        TotalMemoryMb = dto.TotalMemoryMb,
        TargetMemoryMb = dto.TargetMemoryMb,
        PhysicalMemoryMb = dto.PhysicalMemoryMb,
        BufferPoolMb = dto.BufferPoolMb,
        MemoryRatio = dto.MemoryRatio,
        ProvisioningStatus = dto.ProvisioningStatus,
        MaxGrantWaiters = dto.MaxGrantWaiters,
        GrantTimeouts = dto.GrantTimeouts,
        ForcedGrants = dto.ForcedGrants,
        GrantUtilizationPct = dto.GrantUtilizationPct,
        MaxWorkersCount = dto.MaxWorkersCount,
        CurrentWorkersCount = dto.CurrentWorkersCount,
        CpuCount = dto.CpuCount,
        EngineEdition = dto.EngineEdition,
        MemoryCollectedUtc = dto.MemoryCollectedUtc,
        MemoryIsStale = dto.MemoryIsStale
    };

    /// <summary>
    /// False when the 24-hour window held no CPU sample. <see cref="ProvisioningStatus"/> is then empty and <see cref="P95CpuPct"/> is a 0
    /// from nothing, not a measured idle server, so the right-sizing rules must not tell the server to shrink.
    /// </summary>
    public bool HasCpuSample => ProvisioningStatus.Length > 0;

    /// <summary>When the memory reading was taken (naive UTC).</summary>
    internal DateTime? MemoryCollectedUtc { get; set; }

    /// <summary>The memory reading is older than the window: it is shown with its time, and neither the verdict nor the score uses it (#13443).</summary>
    internal bool MemoryIsStale { get; set; }

    /// <summary>True when the window holds both samples a score is made of: CPU and memory.</summary>
    internal bool HasHealthScore => HasCpuSample && !MemoryIsStale;

    /// <summary>Why there is no health score, null when there is one.</summary>
    internal string? HealthScoreNote =>
        HasHealthScore ? null : HasCpuSample ? ProvisioningVerdict.NoMemorySampleNote + "." : FinOpsHealthCalculator.NoScoreNote;

    /// <summary>The Avg CPU figure: a dash when the window held no CPU sample (<see cref="HasCpuSample"/> false), never the 0.00% that
    /// came from nothing.</summary>
    public string AvgCpuText => HasCpuSample ? $"{AvgCpuPct:N1}%" : "-";

    /// <summary>The P95 CPU figure: a dash when the window held no CPU sample, never a 0.00%.</summary>
    public string P95CpuText => HasCpuSample ? $"{P95CpuPct:N1}%" : "-";

    /// <summary>The Max CPU figure: a dash when the window held no CPU sample, never a 0%.</summary>
    public string MaxCpuText => HasCpuSample ? $"{MaxCpuPct:N1}%" : "-";

    /// <summary>False when the window held no CPU sample: the server is stale or its CPU collector is off, and its latest database
    /// sizes may be days old, so the Allocated vs Used chart is hidden rather than shown as current.</summary>
    public bool ShowsDatabaseSizeChart => HasCpuSample;

    // FinOps cost — proportional to the server's monthly budget (0 = hidden)
    public decimal MonthlyCost { get; set; }
    public decimal AnnualCost => FinOpsCost.Annual(MonthlyCost);

    // Health score
    public decimal FreeSpacePct { get; set; }
    public int HealthScore { get; set; }

    /// <summary>The badge color: the score's own, or gray when there is no score to color (<see cref="HasHealthScore"/>).</summary>
    public string HealthScoreColor => HasHealthScore ? FinOpsHealthCalculator.ScoreColor(HealthScore) : FinOpsHealthCalculator.NoScoreColor;

    /// <summary>The badge text: "Health: 87", or "Health: -" when the window held no CPU sample. Memory and storage alone can read a
    /// perfect 100 beside a "No Data" card, so with no CPU sample there is no score, not a partial one.</summary>
    public string HealthScoreText => HasHealthScore ? $"Health: {HealthScore}" : "Health: -";

    /// <summary>The read-result form of these figures.</summary>
    public UtilizationEfficiencyDto ToDto() => new(
        AvgCpuPct, MaxCpuPct, P95CpuPct, CpuSamples, TotalMemoryMb, TargetMemoryMb, PhysicalMemoryMb, BufferPoolMb,
        MemoryRatio, MaxGrantWaiters, GrantTimeouts, ForcedGrants, GrantUtilizationPct, MaxWorkersCount,
        CurrentWorkersCount, CpuCount, EngineEdition, ProvisioningStatus)
    { MemoryCollectedUtc = MemoryCollectedUtc, MemoryIsStale = MemoryIsStale };

    /// <summary>
    /// The health score from CPU p95, the buffer pool's share of physical memory (<see cref="PhysicalMemoryMb"/>, <see cref="BufferPoolMb"/>
    /// from <c>memory_stats</c>, which are the database's own on an Azure SQL Database) and free storage. A window with no CPU sample
    /// (<see cref="HasCpuSample"/> false) leaves the CPU term out, because scoring its 0 would give the server a full 100.
    /// </summary>
    public int ComputeHealthScore()
    {
        return FinOpsUtilizationFigures.HealthScore(HasCpuSample, P95CpuPct, PhysicalMemoryMb, BufferPoolMb, FreeSpacePct);
    }
}

/// <summary>Per-database resource usage (Database Resources sub-tab).</summary>
public sealed class DatabaseResourceUsageRow
{
    public string DatabaseName { get; set; } = "";
    /// <summary>#7725: true for a database the server no longer lists (its figures are real and keep the row). The grid shows "(dropped)".
    /// Private set, so the golden fixture's reflection walk (public setters only) does not see it; <see cref="MarkDropped"/> sets it.</summary>
    public bool IsDropped { get; private set; }
    public void MarkDropped(bool dropped) => IsDropped = dropped;
    /// <summary>#7725: what the grid's database cell shows: the name, with " (dropped)" after a database the server no longer lists.</summary>
    public string DatabaseDisplay => PerformanceMonitor.Common.DroppedDatabaseMark.Display(DatabaseName, IsDropped);
    public long CpuTimeMs { get; set; }
    public long LogicalReads { get; set; }
    public long PhysicalReads { get; set; }
    public long LogicalWrites { get; set; }
    public long ExecutionCount { get; set; }
    public decimal IoReadMb { get; set; }
    public decimal IoWriteMb { get; set; }
    public long IoStallMs { get; set; }
    public decimal PctCpuShare { get; set; }
    public decimal PctIoShare { get; set; }

    public static DatabaseResourceUsageRow From(PerformanceMonitor.Darling.Storage.FinOps.DatabaseResourceUsage d) => new()
    {
        DatabaseName = d.DatabaseName, CpuTimeMs = d.CpuTimeMs, LogicalReads = d.LogicalReads, PhysicalReads = d.PhysicalReads,
        LogicalWrites = d.LogicalWrites, ExecutionCount = d.ExecutionCount, IoReadMb = d.IoReadMb, IoWriteMb = d.IoWriteMb,
        IoStallMs = d.IoStallMs, PctCpuShare = d.PctCpuShare, PctIoShare = d.PctIoShare
    };
}

/// <summary>Per-application connection counts plus collected per-app resource + session-status metrics (Application Connections sub-tab). Timestamps are localized in the read.</summary>
public sealed class ApplicationConnectionRow
{
    public string ApplicationName { get; set; } = "";
    public decimal AvgConnections { get; set; }
    public int MaxConnections { get; set; }
    public decimal AvgRunning { get; set; }
    public int MaxRunning { get; set; }
    public decimal AvgSleeping { get; set; }
    public int MaxSleeping { get; set; }
    public decimal AvgDormant { get; set; }
    public int MaxDormant { get; set; }
    public long AvgCpuTimeMs { get; set; }
    public long MaxCpuTimeMs { get; set; }
    public double AvgReads { get; set; }
    public long MaxReads { get; set; }
    public long AvgWrites { get; set; }
    public long MaxWrites { get; set; }
    public double AvgLogicalReads { get; set; }
    public long MaxLogicalReads { get; set; }
    public long SampleCount { get; set; }
    public DateTime FirstSeenLocal { get; set; }
    public DateTime LastSeenLocal { get; set; }

    /// <summary>
    /// The UTC instants behind <see cref="FirstSeenLocal"/> and <see cref="LastSeenLocal"/> (#4766). A converted wall
    /// clock cannot say which of the two 01:30s of the repeated autumn hour it was, so the column text is worded from these.
    /// </summary>
    public DateTime FirstSeenUtc { get; set; }
    public DateTime LastSeenUtc { get; set; }

    /// <summary>
    /// The clock of the server these rows are for, stamped by the loader (#4766): its collected clock, else the viewer machine's offset
    /// (<see cref="ViewerTimeHelper.ClockForServerOrMachine"/>). The FinOps tab can show a server other than the active tab's.
    /// Null falls back to the active server's.
    /// </summary>
    public ServerClock? Clock { get; set; }

    /// <summary>Maps the Storage reader's naive-UTC record: the display times convert in the current display mode on <paramref name="clock"/>, and the UTC instants and the clock are kept.</summary>
    public static ApplicationConnectionRow From(PerformanceMonitor.Darling.Storage.FinOps.ApplicationConnectionUsage d, ServerClock clock) => new()
    {
        ApplicationName = d.ApplicationName, AvgConnections = d.AvgConnections, MaxConnections = d.MaxConnections,
        AvgRunning = d.AvgRunning, MaxRunning = d.MaxRunning, AvgSleeping = d.AvgSleeping, MaxSleeping = d.MaxSleeping,
        AvgDormant = d.AvgDormant, MaxDormant = d.MaxDormant, AvgCpuTimeMs = d.AvgCpuTimeMs, MaxCpuTimeMs = d.MaxCpuTimeMs,
        AvgReads = d.AvgReads, MaxReads = d.MaxReads, AvgWrites = d.AvgWrites, MaxWrites = d.MaxWrites,
        AvgLogicalReads = d.AvgLogicalReads, MaxLogicalReads = d.MaxLogicalReads, SampleCount = d.SampleCount,
        FirstSeenLocal = ViewerTimeHelper.ConvertToDisplay(d.FirstSeenUtc, ViewerTimeHelper.CurrentDisplayMode, clock),
        LastSeenLocal = ViewerTimeHelper.ConvertToDisplay(d.LastSeenUtc, ViewerTimeHelper.CurrentDisplayMode, clock),
        /* #4766: the UTC instants too, so the columns' text can name the offset in the repeated autumn hour. */
        FirstSeenUtc = d.FirstSeenUtc, LastSeenUtc = d.LastSeenUtc, Clock = clock
    };

    /// <summary>
    /// What the First Seen and Last Seen columns show (#4766): the instant in the display mode on the row's server's clock, with its
    /// UTC offset added in the repeated autumn hour. The columns sort by <see cref="FirstSeenLocal"/> and <see cref="LastSeenLocal"/>.
    /// </summary>
    public string FirstSeenText => ViewerTimeHelper.FormatForDisplay(FirstSeenUtc, DisplayZoneNow(Clock), "yyyy-MM-dd HH:mm");
    public string LastSeenText => ViewerTimeHelper.FormatForDisplay(LastSeenUtc, DisplayZoneNow(Clock), "yyyy-MM-dd HH:mm");

    /// <summary>The zone the current display mode names for <paramref name="rowClock"/>'s server, else the active server's.</summary>
    internal static TimeZoneInfo DisplayZoneNow(ServerClock? rowClock) =>
        ViewerTimeHelper.DisplayZoneFor(ViewerTimeHelper.CurrentDisplayMode, rowClock ?? ViewerTimeHelper.ActiveServerClock);
}

/// <summary>A fixed drive with no database files (Database Sizes sub-tab). SQL Server reports its free space only.</summary>
public sealed record FixedDriveRow(string DrivePath, decimal FreeMb, DateTime CollectionTimeUtc)
{
    public string TotalSize => "Not reported";
}

/// <summary>Per-file database size + growth config (Database Sizes sub-tab).</summary>
public sealed class DatabaseSizeRow
{
    public string DatabaseName { get; set; } = "";
    public string FileTypeDesc { get; set; } = "";
    public string FileName { get; set; } = "";

    /// <summary>
    /// The file's allocated size. Null for the LOG file of an Azure SQL Database Hyperscale database: that log lives in the log service,
    /// so <c>sys.database_files</c> reports storage the database neither holds nor pays for. The grid shows <see cref="HyperscaleLogSize.Display"/>
    /// and <see cref="AllocatedTotalMb"/> leaves it out. Lite's <c>DatabaseSizeRow</c> is the twin.
    /// </summary>
    public decimal? TotalSizeMb { get; set; }
    public decimal? UsedSizeMb { get; set; }
    public decimal? FreeSpaceMb => UsedSizeMb.HasValue && TotalSizeMb.HasValue ? TotalSizeMb.Value - UsedSizeMb.Value : null;
    public decimal? UsedPct => UsedSizeMb.HasValue && TotalSizeMb > 0 ? Math.Round(UsedSizeMb.Value * 100m / TotalSizeMb.Value, 1) : null;

    /// <summary>The allocated total over <paramref name="rows"/>: a row with no allocated size (the Hyperscale log
    /// file) adds nothing, so the data file alone is what a Hyperscale database holds.</summary>
    public static decimal AllocatedTotalMb(IEnumerable<DatabaseSizeRow> rows) => rows.Sum(r => r.TotalSizeMb ?? 0m);

    /// <summary>The free space over <paramref name="rows"/>, on the same footing as <see cref="AllocatedTotalMb"/>:
    /// only a row that has an allocation has free space in it.</summary>
    public static decimal FreeTotalMb(IEnumerable<DatabaseSizeRow> rows) => rows.Sum(r => r.FreeSpaceMb ?? 0m);
    public string? VolumeMountPoint { get; set; }
    public decimal? VolumeTotalMb { get; set; }
    public decimal? VolumeFreeMb { get; set; }
    public string? RecoveryModel { get; set; }
    public decimal? AutoGrowthMb { get; set; }
    public bool? IsPercentGrowth { get; set; }
    public int? GrowthPct { get; set; }
    public int? VlfCount { get; set; }

    /// <summary>The file id; null for the one row another database on an Azure SQL Database server gets.</summary>
    public int? FileId { get; set; }

    /// <summary>True for the one row another database on an Azure SQL Database server gets: it holds the database's
    /// data size, and its log size is not reported. See <see cref="AzureSiblingDatabaseSize"/>. Lite's
    /// <c>DatabaseSizeRow</c> is the twin of this.</summary>
    public bool IsAzureSiblingRow => AzureSiblingDatabaseSize.IsSiblingRow(FileId, FileName);

    /// <summary>What the grid's Note column says: <see cref="AzureSiblingDatabaseSize.LogNote"/> on such a row, so
    /// its size is not read as including a log it does not report; null on every other row.</summary>
    public string? Note => IsAzureSiblingRow ? AzureSiblingDatabaseSize.LogNote : null;

    /// <summary>The caption over the grid: the row count, and when the grid holds such a row, the sentence that
    /// those rows are data space only and their log size is not reported
    /// (<see cref="AzureSiblingDatabaseSize.GridCaption"/>).</summary>
    public static string Caption(IReadOnlyCollection<DatabaseSizeRow> rows)
    {
        if (rows.Count == 0) return "";
        return rows.Any(r => r.IsAzureSiblingRow)
            ? $"{CountText.Plural(rows.Count, "file")}. {AzureSiblingDatabaseSize.GridCaption}"
            : CountText.Plural(rows.Count, "file");
    }

    /// <summary>The caption under the Allocated vs Used chart, or null when no bar needs one. Only a database with a bar
    /// (<paramref name="barDatabases"/>) is named: one whose row is for another database on an Azure SQL Database server, or whose log
    /// file has no size (the Hyperscale log service). Names keep bar order, and the words are <see cref="AzureSiblingDatabaseSize.ChartCaption"/>'s.</summary>
    public static string? ChartCaption(IEnumerable<DatabaseSizeRow> rows, IEnumerable<string> barDatabases)
    {
        var siblings = new HashSet<string>(StringComparer.Ordinal);
        var logService = new HashSet<string>(StringComparer.Ordinal);
        foreach (var row in rows)
        {
            if (row.IsAzureSiblingRow) siblings.Add(row.DatabaseName);
            else if (row.TotalSizeMb is null) logService.Add(row.DatabaseName);
        }

        var bars = barDatabases.ToList();
        return AzureSiblingDatabaseSize.ChartCaption(bars.Where(siblings.Contains), bars.Where(logService.Contains));
    }

    /// <summary>FinOps cost — proportional share of the server monthly budget by size (set by the loader); null when no cost is set.</summary>
    public decimal? MonthlyCostShare { get; set; }

    public string GrowthDisplay => IsPercentGrowth switch
    {
        null  => "-",
        true  => GrowthPct.HasValue ? $"{GrowthPct}%" : "-",
        false => AutoGrowthMb == null || AutoGrowthMb == 0 ? "Disabled" : $"{AutoGrowthMb:N0} MB"
    };

    public decimal AutoGrowthSort => IsPercentGrowth switch
    {
        null  => -1m,
        true  => (decimal)(GrowthPct ?? -1),
        false => AutoGrowthMb ?? 0m
    };

    public string VlfCountDisplay => string.Equals(FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase)
        ? (VlfCount?.ToString() ?? "-") : "N/A";

    public int VlfCountSort => string.Equals(FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase)
        ? (VlfCount ?? 0) : -1;
}

/// <summary>
/// One server's inventory row, from the collected <c>server_properties</c> table (Lite queries live, which the headless viewer cannot).
/// The fields the collector does not persist (start time, host OS, AG replica role) and the FinOps cost attribution are dropped.
/// </summary>
public sealed class ServerPropertyRow
{
    /// <summary>The store's server_id — carried so the loader can overlay this server's collected metrics; not shown in the grid.</summary>
    public int ServerId { get; set; }
    public string ServerName { get; set; } = "";
    public string Edition { get; set; } = "";
    public string ProductVersion { get; set; } = "";
    public string HostOsVersion { get; set; } = "";
    public int EngineEdition { get; set; }

    /* Three of the four hardware cells below read as ABSENT for an Azure SQL Database (engine edition 5): its collected
       sys.dm_os_sys_info memory, socket count and cores per socket are the HOST's, not the database's allocation (a 1-vCore
       database read 0 sockets, 32 cores per socket and about 912 GB), and the grid draws an absent value as a blank cell. The
       CPU count is the database's own scheduler count (a 1-vCore database reads 2), so it is shown as stored. The stored values
       are kept behind the properties, so the order the loader assigns them in does not matter and no calculation loses
       its input. */
    private int _cpuCount;
    private long _physicalMemoryMb;
    private int? _socketCount;
    private int? _coresPerSocket;
    private string? _hardwareUnavailableReason;
    
    /// <summary>Builds the grid row from the Storage read; the display conversion (the row's own server clock) happens here.</summary>
    public static ServerPropertyRow From(ServerInventoryDto dto, ServerClock clock) => new()
    {
        ServerId = dto.ServerId,
        Clock = clock,
        ServerName = dto.ServerName,
        Edition = dto.Edition,
        ProductVersion = dto.ProductVersion,
        EngineEdition = dto.EngineEdition,
        CpuCount = dto.CpuCount,
        PhysicalMemoryMb = dto.PhysicalMemoryMb,
        HardwareUnavailableReason = dto.HardwareUnavailableReason,
        SocketCount = dto.SocketCount,
        CoresPerSocket = dto.CoresPerSocket,
        VirtualMachineType = dto.VirtualMachineType,
        IsHadrEnabled = dto.IsHadrEnabled,
        IsClustered = dto.IsClustered,
        /* #2359: the CONFIG SNAPSHOT time, not a freshness heartbeat. */
        InventoryAsOf = dto.InventoryAsOfUtc is DateTime asOf ? ViewerTimeHelper.ConvertToDisplay(asOf, ViewerTimeHelper.CurrentDisplayMode, clock) : null,
        /* #4766: the UTC instants too, so the columns' text can name the offset in the repeated autumn hour. */
        InventoryAsOfUtc = dto.InventoryAsOfUtc,
        /* sqlserver_start_time is the server's LOCAL clock — shown as-is like Lite. */
        SqlServerStartTime = dto.SqlServerStartTime,
        UtcOffsetMinutes = dto.UtcOffsetMinutes,
        TimeZoneId = dto.TimeZoneId,
        HostOsVersion = dto.HostOsVersion,
        AgReplicaRole = dto.AgReplicaRole,
        IsEnabled = dto.IsEnabled,
        MonthlyCost = dto.MonthlyCost,
        LastCollected = dto.LastCollectedUtc is DateTime last ? ViewerTimeHelper.ConvertToDisplay(last, ViewerTimeHelper.CurrentDisplayMode, clock) : null,
        LastCollectedUtc = dto.LastCollectedUtc
    };

    public int? CpuCount { get => _cpuCount; set => _cpuCount = value ?? 0; }
    public long? PhysicalMemoryMb { get => FinOpsInventoryFigures.PhysicalMemoryMb(EngineEdition, _physicalMemoryMb); set => _physicalMemoryMb = value ?? 0L; }
    public int? SocketCount { get => FinOpsInventoryFigures.SocketCount(EngineEdition, _socketCount); set => _socketCount = value; }
    public int? CoresPerSocket { get => FinOpsInventoryFigures.CoresPerSocket(EngineEdition, _coresPerSocket); set => _coresPerSocket = value; }
    /// <summary><c>sys.dm_os_sys_info.virtual_machine_type_desc</c>, which the license warning reads. Null when not collected.</summary>
    public string? VirtualMachineType { get; set; }
    /// <summary>The server's LOCAL start clock (sys.dm_os_sys_info), stored verbatim. The grid shows <see cref="StartTimeText"/>.</summary>
    public DateTime? SqlServerStartTime { get; set; }

    /// <summary>The server's UTC offset in minutes when the row was collected (<c>server_properties.utc_offset_minutes</c>), the fallback
    /// that turns <see cref="SqlServerStartTime"/> into UTC when no zone id was collected (#7176). Null on a row collected before the column existed.</summary>
    public int? UtcOffsetMinutes { get; set; }

    /// <summary>The server's zone id (<c>server_properties.time_zone_id</c>, SQL Server 2022 and later). With it the start time is moved to
    /// UTC by the offset in force AT THE START, so a start before a daylight saving change stays exact (#7176). Null on older engines.</summary>
    public string? TimeZoneId { get; set; }

    /// <summary>
    /// When this server's CONFIG SNAPSHOT was taken, not a freshness heartbeat (#2359). <c>server_properties</c> has <c>FrequencyMinutes 0</c>
    /// (collect once on server load), so this is the last time the service loaded the server. <see cref="LastCollected"/> answers
    /// "is collection working".
    /// </summary>
    public DateTime? InventoryAsOf { get; set; }

    /// <summary>
    /// The UTC instants behind <see cref="InventoryAsOf"/> and <see cref="LastCollected"/> (#4766). A converted wall clock
    /// cannot say which of the two 01:30s of the repeated autumn hour it was, so the column text is worded from these.
    /// </summary>
    public DateTime? InventoryAsOfUtc { get; set; }

    /// <summary>
    /// What the Inventory As Of column shows (#4766): the instant in the display mode, with its UTC offset added in the repeated
    /// autumn hour, and nothing for a server with no snapshot. The column sorts by <see cref="InventoryAsOf"/>.
    /// </summary>
    public string InventoryAsOfText => InventoryAsOfUtc.HasValue ? ZoneLabelledText(InventoryAsOfUtc.Value) : "";

    /// <summary>#8634: one instant as this row's time column words it: the display mode's zone on this row's own clock, then that clock's
    /// offset in Server Time. Start Time, Inventory As Of and Last Collected all go through it, so a row never shows one column with a
    /// zone label and its neighbours without.</summary>
    private string ZoneLabelledText(DateTime naiveUtc) =>
        ViewerTimeHelper.WithServerZoneLabel(
            ViewerTimeHelper.FormatForDisplay(naiveUtc, ApplicationConnectionRow.DisplayZoneNow(Clock), "yyyy-MM-dd HH:mm"),
            ViewerTimeHelper.CurrentDisplayMode, Clock ?? ViewerTimeHelper.ActiveServerClock, naiveUtc);

    /// <summary>
    /// What the Start Time column shows (#8634). <see cref="SqlServerStartTime"/> is the server's own wall clock, so it moves to UTC by the
    /// zone collected with it (as <see cref="UptimeSecondsAt"/> does) and is worded like the other two time columns. A row with neither a
    /// zone id nor an offset is shown as stored, with no label. The column sorts by <see cref="SqlServerStartTime"/>.
    /// </summary>
    public string StartTimeText => SqlServerStartTime is not { } start
        ? ""
        : UtcOffsetMinutes is null && string.IsNullOrWhiteSpace(TimeZoneId)
            ? start.ToString("yyyy-MM-dd HH:mm")
            : ZoneLabelledText(ServerClock.Resolve(TimeZoneId, UtcOffsetMinutes).ToUtc(start));

    /// <summary>
    /// The clock of THIS row's server, stamped by the loader (#4766): its collected clock, else the viewer machine's offset
    /// (<see cref="ViewerTimeHelper.ClockForServerOrMachine"/>). Each row reads its own server's wall time in Server mode.
    /// Null falls back to the active server's.
    /// </summary>
    public ServerClock? Clock { get; set; }

    /// <summary>
    /// The newest collection of ANY kind for this server: <c>MAX(collection_time)</c> across <c>v_collection_log</c>, the signal
    /// <c>list_servers</c> and the Overview cards use (#2359). It is the freshness heartbeat and moves every sweep.
    /// </summary>
    public DateTime? LastCollected { get; set; }

    /// <summary>The UTC instant behind <see cref="LastCollected"/>; see <see cref="InventoryAsOfUtc"/>.</summary>
    public DateTime? LastCollectedUtc { get; set; }

    /// <summary>What the Last Collected column shows (#4766); see <see cref="InventoryAsOfText"/>. In Server Time each row is on its
    /// own server's clock, so the text ends with that clock's offset, "2026-07-01 10:30 (UTC-04:00)". The column sorts by
    /// <see cref="LastCollected"/>.</summary>
    public string LastCollectedText => LastCollectedUtc.HasValue ? ZoneLabelledText(LastCollectedUtc.Value) : "";
    public bool? IsHadrEnabled { get; set; }
    public bool? IsClustered { get; set; }
    public string AgReplicaRole { get; set; } = "Standalone";

    /// <summary>
    /// Whether this server is still being monitored (#2359). Server Inventory lists every REGISTERED server, and a disabled one keeps
    /// the <see cref="InventoryAsOf"/> from when monitoring stopped. Disabled rows stay because a decommissioned server's cost history
    /// is what the FinOps tab is opened for.
    /// </summary>
    public bool IsEnabled { get; set; } = true;

    /// <summary>What the grid shows for <see cref="IsEnabled"/> (#2359) — the one column that makes an old
    /// <see cref="InventoryAsOf"/> legible. "Stopped" rather than "Disabled" because the operator's question is
    /// what happened to the data, not what state a config row is in.</summary>
    public string MonitoringStatus => IsEnabled ? "Active" : "Stopped";

    public decimal? AvgCpuPct { get; set; }
    public decimal? StorageTotalGb { get; set; }
    public int? IdleDbCount { get; set; }
    public string? ProvisioningStatus { get; set; }

    /// <summary>
    /// Non-alarming note when this server's hardware inventory (CPU, memory, sockets) is absent, with the reason. Null when present.
    /// Lite's twin catches the <c>SqlException</c> from its live <c>sys.dm_os_sys_info</c> read. The viewer reads the collected store,
    /// so a collector permission failure shows up only as NULL hardware columns (#1663).
    /// </summary>
    public string? HardwareUnavailableReason
    {
        /* An Azure SQL Database's blank hardware cells say why, in the column that already carries a read's own reason. */
        get => FinOpsInventoryFigures.HardwareNote(EngineEdition, _hardwareUnavailableReason);
        set => _hardwareUnavailableReason = value;
    }

    /// <summary>The server's monthly cost (servers.monthly_cost_usd), null when none is set (0 or less), so the cost cells show a dash.</summary>
    public decimal? MonthlyCost { get; set => field = value > 0m ? value : null; }
    public decimal? AnnualCost => MonthlyCost is { } monthly ? FinOpsCost.Annual(monthly) : null;

    /// <summary>The uptime in seconds, the sort key of the Uptime column (#6086): <see cref="UptimeDisplay"/> is text, which sorts
    /// "10d" before "2d". Null when the start time is unknown.</summary>
    public double? UptimeSeconds => UptimeSecondsAt(DateTime.UtcNow);

    /// <summary>The uptime at <paramref name="utcNow"/>. The start time is the SERVER's local clock, so it moves to UTC by the server's
    /// own zone (<see cref="ServerClock"/>, #4766) using the offset in force at the start, which differs from the stored one after a
    /// daylight saving change. The viewer's local clock would be wrong by the zone difference (#7176). Null when the start is unknown or
    /// the row has neither a zone id nor an offset, because a guessed zone gives a wrong uptime.</summary>
    internal double? UptimeSecondsAt(DateTime utcNow) =>
        SqlServerStartTime is { } start && (UtcOffsetMinutes is not null || !string.IsNullOrWhiteSpace(TimeZoneId))
            ? Math.Max(0d, (utcNow - ServerClock.Resolve(TimeZoneId, UtcOffsetMinutes).ToUtc(start)).TotalSeconds)
            : null;

    public string UptimeDisplay
    {
        get
        {
            if (UptimeSeconds is not { } seconds) return "";
            var uptime = TimeSpan.FromSeconds(seconds);
            return $"{(int)uptime.TotalDays}d {uptime.Hours}h";
        }
    }
    public string HadrDisplay => IsHadrEnabled.HasValue ? (IsHadrEnabled.Value ? "Yes" : "No") : "";
    public string ClusteredDisplay => IsClustered.HasValue ? (IsClustered.Value ? "Yes" : "No") : "";
    public string AgReplicaRoleDisplay => string.Equals(AgReplicaRole, "Standalone", StringComparison.OrdinalIgnoreCase) ? "-" : AgReplicaRole;
    public string ProvisioningDisplay => string.IsNullOrEmpty(ProvisioningStatus) ? ProvisioningVerdict.NotCollectedLabel : ProvisioningVerdict.StatusLabel(ProvisioningStatus);

    /// <summary>The tooltip on a Status cell that reads <see cref="ProvisioningVerdict.NotCollectedLabel"/>: what was not collected,
    /// and over what window; null when there is a verdict.</summary>
    public string? ProvisioningNote => string.IsNullOrEmpty(ProvisioningStatus) ? ProvisioningVerdict.NoStatusNote : null;

    /// <summary>License-limit warning for Standard edition (CPU/RAM caps). Same math as Lite.</summary>
    public string? LicenseWarning => FinOpsInventoryFigures.LicenseWarning(Edition, EngineEdition,
        StandardEditionLicenseWarning.MajorVersionOf(ProductVersion), _cpuCount, _socketCount, _coresPerSocket, VirtualMachineType, _physicalMemoryMb);

    /// <summary>The Server Inventory health score, or null when the last 24 hours hold no CPU sample for the server or it has no memory
    /// sample: the grid says which (<see cref="HealthDisplay"/>), not a score built from the memory and storage defaults (<see cref="FinOpsUtilizationFigures.HealthScore(bool, decimal, int, int, decimal)"/>).</summary>
    public int? HealthScore { get; set; }
    public string HealthScoreColor => HealthScore is int score ? FinOpsHealthCalculator.ScoreColor(score) : FinOpsHealthCalculator.NoScoreColor;

    /// <summary>The Health cell: the score, or the input the score lacks (<see cref="ProvisioningVerdict.NoHealthScoreLabel"/>): "Not
    /// collected" for a server with no verdict, "No memory sample" beside a verdict. The column sorts on <see cref="HealthScore"/>.</summary>
    public string HealthDisplay => HealthScore is int score ? score.ToString(System.Globalization.CultureInfo.CurrentCulture)
        : ProvisioningVerdict.NoHealthScoreLabel(ProvisioningStatus);

    /// <summary>The tooltip on the words shown in place of a score, naming the one cause that applies; null when there is a score.</summary>
    public string? HealthScoreNote => HealthScore.HasValue ? null : ProvisioningVerdict.NoHealthScoreNote(ProvisioningStatus);
}

/// <summary>Per-database storage growth vs 7d/30d ago (Storage Growth parent grid).</summary>
public sealed class StorageGrowthRow
{
    public string DatabaseName { get; set; } = "";
    public decimal CurrentSizeMb { get; set; }
    public decimal? Size7dAgoMb { get; set; }
    public decimal? Size30dAgoMb { get; set; }
    /// <summary>Growth, daily rate and percent are null when the database has no past row to compare with (shown as n/a), never 0.</summary>
    public decimal? Growth7dMb { get; set; }
    public decimal? Growth30dMb { get; set; }
    public decimal? DailyGrowthRateMb { get; set; }
    public decimal? GrowthPct30d { get; set; }

    /// <summary>The tooltip on a blank 7-day baseline cell (shown as n/a): no sample within a day of 7 days before the newest one. Null when there is one.</summary>
    public string? Size7dAgoNote => DarlingFinOpsStorageGrowthReader.NoBaselineNote(7, Size7dAgoMb);

    /// <summary>The tooltip on a blank 30-day baseline cell (shown as n/a): no sample within a day of 30 days before the newest one. Null when there is one.</summary>
    public string? Size30dAgoNote => DarlingFinOpsStorageGrowthReader.NoBaselineNote(30, Size30dAgoMb);

    /// <summary>True when the database has the one row another database on an Azure SQL Database server gets: its
    /// size is data space only, and the log size is not reported. See <see cref="AzureSiblingDatabaseSize"/>.</summary>
    public bool HasSiblingRow { get; set; }

    /// <summary>True when the database has a log file with no size (the Hyperscale log service): the sums skip it, so
    /// the size is data space only. See <see cref="HyperscaleLogSize"/>.</summary>
    public bool HasLogServiceFile { get; set; }

    public static StorageGrowthRow From(PerformanceMonitor.Darling.Storage.FinOps.StorageGrowthDto d) => new()
    {
        DatabaseName = d.DatabaseName,
        CurrentSizeMb = d.CurrentSizeMb,
        Size7dAgoMb = d.Size7dAgoMb,
        Size30dAgoMb = d.Size30dAgoMb,
        Growth7dMb = d.Growth7dMb,
        Growth30dMb = d.Growth30dMb,
        DailyGrowthRateMb = d.DailyGrowthRateMb,
        GrowthPct30d = d.GrowthPct30d,
        HasSiblingRow = d.HasSiblingRow,
        HasLogServiceFile = d.HasLogServiceFile,
        OldSnapshotUtc = d.SnapshotIsOld ? d.SnapshotTime : null
    };

    /// <summary>The server's newest snapshot (naive UTC) when it is older than the collection should leave it, else null.</summary>
    public DateTime? OldSnapshotUtc { get; set; }

    /// <summary>What the grid's Note column says: the log is not in this size, and why. Null when it is.</summary>
    public string? Note => AzureSiblingDatabaseSize.StorageGrowthNote(HasLogServiceFile, HasSiblingRow);
}

/// <summary>Database with zero query executions over the window (Optimization sub-tab).
/// <see cref="LastExecutionTime"/> is <c>query_stats.last_execution_time</c>, the monitored server's own wall clock, which
/// <c>GetIdleDatabasesAsync</c> reads verbatim (see its comment). The grid binds it with a XAML <c>StringFormat</c>.</summary>
public sealed class IdleDatabaseRow
{
    public string DatabaseName { get; set; } = "";
    public decimal TotalSizeMb { get; set; }
    public int FileCount { get; set; }
    public DateTime? LastExecutionTime { get; set; }

    /// <summary>Maps the storage read's plain result onto the display row.</summary>
    public static IdleDatabaseRow From(IdleDatabase d) => new()
    {
        DatabaseName = d.DatabaseName,
        TotalSizeMb = d.TotalSizeMb,
        FileCount = d.FileCount,
        LastExecutionTime = d.LastExecutionTime
    };
}

/// <summary>tempdb pressure metric current vs 24h peak (Optimization sub-tab).</summary>
public sealed class TempdbSummaryRow
{
    public string Metric { get; set; } = "";
    public decimal CurrentMb { get; set; }
    public decimal Peak24hMb { get; set; }
    public string Warning { get; set; } = "";

    /// <summary>Maps the storage read's plain result onto the display row.</summary>
    public static TempdbSummaryRow From(TempdbSummaryMetric d) => new()
    {
        Metric = d.Metric,
        CurrentMb = d.CurrentMb,
        Peak24hMb = d.Peak24hMb,
        Warning = d.Warning
    };
}

/// <summary>Wait time grouped by cost category (Optimization sub-tab).</summary>
public sealed class WaitCategorySummaryRow
{
    public string Category { get; set; } = "";
    public long TotalWaitTimeMs { get; set; }
    public long WaitingTasks { get; set; }
    public decimal PctOfTotal { get; set; }
    public string TopWaitType { get; set; } = "";
    public long TopWaitTimeMs { get; set; }

    /// <summary>FinOps cost — proportional share of the window's budget by wait-time fraction (set by the loader); null when no cost is set.</summary>
    public decimal? MonthlyCostShare { get; set; }

    /// <summary>Maps the storage read's plain result onto the display row.</summary>
    public static WaitCategorySummaryRow From(WaitCategorySummary d) => new()
    {
        Category = d.Category,
        TotalWaitTimeMs = d.TotalWaitTimeMs,
        WaitingTasks = d.WaitingTasks,
        PctOfTotal = d.PctOfTotal,
        TopWaitType = d.TopWaitType,
        TopWaitTimeMs = d.TopWaitTimeMs
    };
}

/// <summary>Top-20 query by total CPU (Optimization sub-tab).</summary>
public sealed class ExpensiveQueryRow
{
    public string DatabaseName { get; set; } = "";
    public long TotalCpuMs { get; set; }
    public decimal AvgCpuMsPerExec { get; set; }
    public long TotalReads { get; set; }
    public double AvgReadsPerExec { get; set; }
    public long Executions { get; set; }
    public string? QueryHash { get; set; }
    public string QueryPreview { get; set; } = "";
    public string FullQueryText { get; set; } = "";

    /// <summary>What the preview cell says in place of a text the store does not hold, else null. A preview of only leading blanks still has its full text.</summary>
    public string? MissingTextNote => PerformanceMonitor.Common.MissingStatementText.Note(string.IsNullOrWhiteSpace(FullQueryText) ? QueryPreview : FullQueryText, QueryHash);

    /// <summary>The CPU of every query in the window, listed or not.</summary>
    internal decimal WindowCpuMs { get; set; }

    /// <summary>The first collection of query statistics in the window (naive UTC): the budget does not start before it.</summary>
    internal DateTime? FirstCollectionUtc { get; set; }

    /// <summary>FinOps cost — proportional share of the window's budget by CPU fraction (set by the loader); null when no cost is set.</summary>
    public decimal? MonthlyCostShare { get; set; }

    /// <summary>Sets each row's share of the budget of the hours that were read, out of the CPU of the whole window (#13509).</summary>
    internal static void SetCostShares(IEnumerable<ExpensiveQueryRow> rows, decimal monthlyCost, int hoursBack, DateTime nowUtc)
    {
        if (monthlyCost <= 0) return;
        foreach (var row in rows)
            if (row.WindowCpuMs > 0)
                row.MonthlyCostShare = FinOpsCost.Share(row.TotalCpuMs, row.WindowCpuMs,
                    FinOpsCost.WindowBudget(monthlyCost, FinOpsCost.QueryBudgetHours(hoursBack, nowUtc, row.FirstCollectionUtc)));
    }

    /// <summary>The stored statement-level plan (query_stats.query_plan_xml, captured by Darling); opens in the Plan Viewer.</summary>
    public string? QueryPlanXml { get; set; }
    public bool HasQueryPlan => !string.IsNullOrEmpty(QueryPlanXml);

    /// <summary>Maps the storage read's plain result onto the display row.</summary>
    public static ExpensiveQueryRow From(ExpensiveQuery d) => new()
    {
        DatabaseName = d.DatabaseName,
        TotalCpuMs = d.TotalCpuMs,
        AvgCpuMsPerExec = d.AvgCpuMsPerExec,
        TotalReads = d.TotalReads,
        AvgReadsPerExec = d.AvgReadsPerExec,
        Executions = d.Executions,
        QueryHash = d.QueryHash,
        QueryPreview = d.QueryPreview,
        FullQueryText = d.FullQueryText,
        WindowCpuMs = d.WindowCpuMs,
        FirstCollectionUtc = d.FirstCollectionUtc,
        QueryPlanXml = d.QueryPlanXml
    };
}

/// <summary>High-impact query row (High Impact sub-tab) — 80/20 impact score across six dimensions.</summary>
public sealed class HighImpactQueryRow
{
    /// <summary>The server the row was read from: the picker can name another one while the row is on screen.</summary>
    internal DarlingServer? Server { get; set; }

    public string QueryHash { get; set; } = "";
    public string DatabaseName { get; set; } = "";

    /// <summary>How many databases the row's figures are summed across (#7695). <see cref="DatabaseName"/> is the one with the most CPU.</summary>
    public int DatabaseCount { get; set; } = 1;

    /// <summary>#7725: true when <see cref="DatabaseName"/> is a database the server no longer lists. Private set, so a reflection walk over the public setters does not see it; <see cref="MarkDropped"/> sets it.</summary>
    public bool IsDropped { get; private set; }
    public void MarkDropped(bool dropped) => IsDropped = dropped;

    /// <summary>The Database cell: the name (with " (dropped)" when the server no longer lists it), then "+ N more" when the figures span several databases.</summary>
    public string DatabaseDisplay => HighImpactDatabaseText.Cell(PerformanceMonitor.Common.DroppedDatabaseMark.Display(DatabaseName, IsDropped), DatabaseCount);

    /// <summary>The cell's tooltip, null when one database is in the total.</summary>
    public string? DatabaseTooltip => HighImpactDatabaseText.Tooltip(DatabaseCount);
    public long TotalExecutions { get; set; }
    public decimal TotalCpuMs { get; set; }
    public decimal TotalDurationMs { get; set; }
    public long TotalReads { get; set; }
    public long TotalWrites { get; set; }

    /// <summary>Null when no stored row carries the grant (#10095): the cell is blank, not 0.</summary>
    public decimal? PeakMemoryMb { get; set; }
    public decimal? CpuShare { get; set; }
    public decimal? DurationShare { get; set; }
    public decimal? ReadsShare { get; set; }
    public decimal? WritesShare { get; set; }
    public decimal? MemoryShare { get; set; }
    public decimal? ExecutionsShare { get; set; }
    public int ImpactScore { get; set; }
    public string SampleQueryText { get; set; } = "";
    public string FullQueryText { get; set; } = "";

    /// <summary>What the preview cell says in place of a text the store does not hold, else null. A preview of only leading blanks still has its full text.</summary>
    public string? MissingTextNote => PerformanceMonitor.Common.MissingStatementText.Note(string.IsNullOrWhiteSpace(FullQueryText) ? SampleQueryText : FullQueryText, QueryHash);

    /// <summary>The stored statement-level plan (query_stats.query_plan_xml, captured by Darling); opens in the Plan Viewer.</summary>
    public string? QueryPlanXml { get; set; }
    public bool HasQueryPlan => !string.IsNullOrEmpty(QueryPlanXml);

    /// <summary>True when this row can have its ACTUAL plan captured — it carries the query_hash the service
    /// re-executes by (identifier-only, resolved from query_stats). Gates the shared FinOps plan menu's "Get
    /// Actual Plan"; the Expensive Queries rows (grouped by text, no query_hash) lack it and fall back to disabled.</summary>
    public bool CanGetActualPlan => !string.IsNullOrEmpty(QueryHash);

    /// <summary>Maps the storage read's plain result onto the display row.</summary>
    public static HighImpactQueryRow From(HighImpactQuery q) => new()
    {
        QueryHash = q.QueryHash,
        DatabaseName = q.DatabaseName,
        DatabaseCount = q.DatabaseCount,
        TotalExecutions = q.TotalExecutions,
        TotalCpuMs = q.TotalCpuMs,
        TotalDurationMs = q.TotalDurationMs,
        TotalReads = q.TotalReads,
        TotalWrites = q.TotalWrites,
        PeakMemoryMb = q.PeakMemoryMb,
        CpuShare = q.CpuShare,
        DurationShare = q.DurationShare,
        ReadsShare = q.ReadsShare,
        WritesShare = q.WritesShare,
        MemoryShare = q.MemoryShare,
        ExecutionsShare = q.ExecutionsShare,
        ImpactScore = q.ImpactScore,
        SampleQueryText = q.SampleQueryText,
        FullQueryText = q.FullQueryText,
        QueryPlanXml = q.QueryPlanXml
    };

    public string ImpactScoreColor => ImpactScore switch
    {
        >= 80 => "#E74C3C",
        >= 60 => "#F39C12",
        _ => "#27AE60"
    };
}

/// <summary>Per-table size + growth for the Storage Growth object drill (indexes rolled up).</summary>
public sealed class ObjectSizeGrowthRow
{
    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public decimal CurrentReservedMb { get; set; }
    public decimal CurrentUsedMb { get; set; }
    public long TotalRows { get; set; }
    public int IndexCount { get; set; }
    public decimal Growth7dMb { get; set; }
    public decimal? Growth30dMb { get; set; }
    public decimal? DailyGrowthRateMb { get; set; }
    public decimal? GrowthPct30d { get; set; }

    public static ObjectSizeGrowthRow From(PerformanceMonitor.Darling.Storage.FinOps.ObjectSizeGrowthDto d, string databaseName) => new()
    {
        DatabaseName = databaseName,
        SchemaName = d.SchemaName,
        TableName = d.TableName,
        CurrentReservedMb = d.CurrentReservedMb,
        CurrentUsedMb = d.CurrentUsedMb,
        TotalRows = d.TotalRows,
        IndexCount = d.IndexCount,
        Growth30dMb = d.Growth30dMb,
        DailyGrowthRateMb = d.DailyGrowthRateMb,
        GrowthPct30d = d.GrowthPct30d
    };
}

/// <summary>Per-index usage with unused/write-only classification (Storage Growth index drill).
/// <see cref="LastUserAccess"/> is a <c>GREATEST</c> over <c>index_object_stats</c>' four
/// <c>last_user_*</c> columns, all of them the monitored server's own wall clock, and the read takes it
/// VERBATIM — see that read's own comment.</summary>
public sealed class IndexUsageRow
{
    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string IndexName { get; set; } = "";
    public string IndexTypeDesc { get; set; } = "";
    public int IndexId { get; set; }
    public decimal ReservedMb { get; set; }
    public long TotalRows { get; set; }
    public long UserSeeks { get; set; }
    public long UserScans { get; set; }
    public long UserLookups { get; set; }
    public long TotalReads { get; set; }
    public long UserUpdates { get; set; }
    public DateTime? LastUserAccess { get; set; }
    public string Classification { get; set; } = "";

    /// <summary>The snapshot these figures came from, naive UTC (kind Utc); the Collected column sorts by it.</summary>
    public DateTime CollectionTimeUtc { get; set; }

    /// <summary>When that snapshot was collected, to the second, in the display zone: the Collected column's text.
    /// The index drill reads the database's latest snapshot with no time bound, so this is how old the figures can be.</summary>
    public string CollectionTime => PgDisplay.SnapshotTime(CollectionTimeUtc);

    public static IndexUsageRow From(PerformanceMonitor.Darling.Storage.FinOps.IndexUsageDto d) => new()
    {
        DatabaseName = d.DatabaseName,
        SchemaName = d.SchemaName,
        TableName = d.TableName,
        IndexName = d.IndexName,
        IndexTypeDesc = d.IndexTypeDesc,
        IndexId = d.IndexId,
        ReservedMb = d.ReservedMb,
        TotalRows = d.TotalRows,
        UserSeeks = d.UserSeeks,
        UserScans = d.UserScans,
        UserLookups = d.UserLookups,
        TotalReads = d.TotalReads,
        UserUpdates = d.UserUpdates,
        LastUserAccess = d.LastUserAccess,
        Classification = d.Classification,
        CollectionTimeUtc = d.CollectionTime
    };
}

/// <summary>Per-index locking/latch contention (Locking &amp; Contention sub-tab).</summary>
public sealed class IndexLockingRow
{
    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string IndexName { get; set; } = "";
    public string IndexTypeDesc { get; set; } = "";

    /// <summary>
    /// <c>schema.table</c> for the Locking &amp; Contention grid's Table column (#3576), because two schemas can hold a table of the
    /// same name (routine on Azure SQL DB). One computed string so the column sorts, filters and exports on the qualified name.
    /// Falls back to the bare name when the schema is empty. Mirrors Lite's <c>IndexLockingRow.FullName</c>.
    /// </summary>
    public string FullName => string.IsNullOrEmpty(SchemaName) ? TableName : $"{SchemaName}.{TableName}";

    public decimal ReservedMb { get; set; }
    public long TotalRows { get; set; }
    public long RowLockCount { get; set; }
    public long RowLockWaitCount { get; set; }
    public long RowLockWaitInMs { get; set; }
    public long PageLockCount { get; set; }
    public long PageLockWaitCount { get; set; }
    public long PageLockWaitInMs { get; set; }
    public long IndexLockPromotionCount { get; set; }
    public long PageLatchWaitInMs { get; set; }
    public long PageIoLatchWaitInMs { get; set; }
    public long PageLatchWaitCount { get; set; }
    public long PageIoLatchWaitCount { get; set; }

    /// <summary>
    /// Per-column 0..1 log color-scale intensities for the four *_wait_in_ms cells (#1138). Set by the loader via
    /// <see cref="PerformanceMonitor.Common.FinOpsHeatmapBuilder.ColumnLogIntensities"/> and bound by HeatIntensityToBrushConverter. Not from the database.
    /// </summary>
    public double RowLockHeat { get; set; }
    public double PageLockHeat { get; set; }
    public double PageLatchHeat { get; set; }
    public double PageIoLatchHeat { get; set; }
}
