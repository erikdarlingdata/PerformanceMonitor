/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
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
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Services;

public class ProvisioningTrendRow
{
    public DateTime Day { get; set; }
    public decimal AvgCpuPct { get; set; }
    public int MaxCpuPct { get; set; }
    public decimal P95CpuPct { get; set; }
    public decimal MemoryRatio { get; set; }
    public string Status { get; set; } = "";
    /// <summary>Stolen memory as a share of total server memory over the day; null when the day has no memory sample.</summary>
    public decimal? StolenMemoryPct { get; set; }
    /// <summary>Why the day read UNDER PROVISIONED, in the badge's words, or that its replica role changed; null for any other verdict.</summary>
    public string? StatusReason { get; set; }
    /// <summary>True for a day that has not ended (today): the row is judged on the hours collected so far.</summary>
    public bool IsPartial { get; set; }
    public string DayDisplay => ProvisioningTrendWindow.DayLabel(Day, IsPartial);
    public string StatusDisplay => ProvisioningVerdict.StatusLabel(Status);
}

public class MemoryGrantEfficiencyRow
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
    public string DayDisplay => Day.ToString("ddd MM/dd");
    public decimal WastedMb => AvgGrantedMb - AvgUsedMb;
}

public class TopResourceConsumerRow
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
}

public class DatabaseSizeSummaryRow
{
    public string DatabaseName { get; set; } = "";
    public decimal TotalMb { get; set; }
    public decimal? UsedMb { get; set; }
    public decimal FreeMb => UsedMb.HasValue ? TotalMb - UsedMb.Value : TotalMb;
    public decimal UsedPct => TotalMb > 0 && UsedMb.HasValue ? Math.Round(UsedMb.Value * 100m / TotalMb, 1) : 0;

    /// <summary>#8115: the bar's "used / allocated MB" label. A database whose used size was not collected says so instead of
    /// leaving the slash standing in front of the allocation.</summary>
    public string SizeLabel => UsedMb.HasValue ? $"{UsedMb.Value:N0} / {TotalMb:N0} MB" : $"used size not collected / {TotalMb:N0} MB";

    /* Star-width GridLength for XAML binding — drives the stacked bar proportions */
    public System.Windows.GridLength UsedStarWidth =>
        new(Math.Max((double)(UsedMb ?? 0m), 0.1), System.Windows.GridUnitType.Star);
    public System.Windows.GridLength FreeStarWidth =>
        new(Math.Max((double)FreeMb, 0.1), System.Windows.GridUnitType.Star);
}

public class UtilizationEfficiencyRow
{
    /// <summary>The server is an Availability Group secondary replica (#7705): its verdict is not judged from its own load, and it gets no CPU or memory right-sizing row.</summary>
    public bool IsAgSecondary { get; set; }

    /// <summary>The server was a secondary replica for only a part of the 24 hours (#13432): its load sizes nothing either.</summary>
    public bool ReplicaRoleChanged { get; set; }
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

    /// <summary>False when the 24-hour window held no CPU sample at all. <see cref="ProvisioningStatus"/> is then empty and
    /// <see cref="P95CpuPct"/> is a 0 from nothing, not from a measured idle server. The right-sizing rules read this so a server that sent no
    /// CPU sample is not told to shrink.</summary>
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

    // FinOps cost — proportional to server monthly budget
    public decimal MonthlyCost { get; set; }
    public decimal AnnualCost => MonthlyCost * 12m;

    // Health score (Increment 6)
    public decimal FreeSpacePct { get; set; }
    public int HealthScore { get; set; }

    /// <summary>The badge color: the score's own, or gray when there is no score to color (<see cref="HasHealthScore"/>).</summary>
    public string HealthScoreColor => HasHealthScore ? FinOpsHealthCalculator.ScoreColor(HealthScore) : FinOpsHealthCalculator.NoScoreColor;

    /// <summary>The badge text: "Health: 87", or "Health: -" when the window held no CPU sample (<see cref="HasCpuSample"/> false). Memory and
    /// storage alone can read a perfect 100 beside a "No Data" card, so with no CPU sample there is no score, not a partial one.</summary>
    public string HealthScoreText => HasHealthScore ? $"Health: {HealthScore}" : "Health: -";

    /// <summary>The health score for these figures: CPU p95, the buffer pool's share of physical memory, and free storage. The memory term
    /// reads <see cref="PhysicalMemoryMb"/> and <see cref="BufferPoolMb"/> from <c>memory_stats</c>, which on an Azure SQL Database are the
    /// database's own (its memory limit, not the host's RAM), so the term works the same on every edition. A window with no CPU sample
    /// (<see cref="HasCpuSample"/> false) leaves the CPU term out: its p95 is a 0 from nothing, and scoring it would give the server a full 100.</summary>
    public int ComputeHealthScore() =>
        FinOpsHealthCalculator.Score(HasCpuSample, P95CpuPct, PhysicalMemoryMb, BufferPoolMb, FreeSpacePct);
}

public class DatabaseResourceUsageRow
{
    public string DatabaseName { get; set; } = "";
    /// <summary>#7725: true for a database the server no longer lists (its figures are real and keep the row). The grid shows "(dropped)".
    /// Private set, so a reflection walk over the public setters does not see it; <see cref="MarkDropped"/> sets it.</summary>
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
}

public class ApplicationConnectionRow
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
    public DateTime FirstSeen { get; set; }
    public DateTime LastSeen { get; set; }

    /// <summary>The clock of the SELECTED server (#4766): its collected clock, else its open tab's, else the machine's,
    /// the rule the PVS trend uses. The FinOps picker names a server other than the active tab's. Null uses the active tab's clock.</summary>
    public ServerClock? Clock { get; set; }

    /// <summary><see cref="FirstSeen"/> (naive UTC) on the selected display mode's clock (#4766): UTC, this machine's zone,
    /// or the selected server's own (<see cref="Clock"/>). The First Seen column shows <see cref="FirstSeenText"/> and sorts by this.</summary>
    public DateTime FirstSeenLocal => DisplayZone.ToDisplay(FirstSeen, DisplayZoneNow);

    /// <summary><see cref="LastSeen"/> on the same clock as <see cref="FirstSeenLocal"/>; the Last Seen column sorts by it.</summary>
    public DateTime LastSeenLocal => DisplayZone.ToDisplay(LastSeen, DisplayZoneNow);

    /// <summary>The First Seen cell (#4766): in the repeated autumn hour <see cref="ServerTimeHelper.FormatInstant"/> adds the
    /// UTC offset ("2026-11-01 01:30 -04:00"), which a XAML <c>StringFormat</c> on a DateTime cannot.</summary>
    public string FirstSeenText => ServerTimeHelper.FormatInstant(FirstSeen, DisplayZoneNow, "yyyy-MM-dd HH:mm");

    /// <summary>What the Last Seen column shows (#4766); see <see cref="FirstSeenText"/>.</summary>
    public string LastSeenText => ServerTimeHelper.FormatInstant(LastSeen, DisplayZoneNow, "yyyy-MM-dd HH:mm");

    private TimeZoneInfo DisplayZoneNow =>
        ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, Clock ?? ServerTimeHelper.ActiveServerClock);
}

public class DatabaseSizeRow
{
    public string DatabaseName { get; set; } = "";
    public string FileTypeDesc { get; set; } = "";
    public string FileName { get; set; } = "";

    /// <summary>The file's allocated size. Null for the LOG file of an Azure SQL Database Hyperscale database: it lives in the
    /// log service, so <c>sys.database_files</c> reports storage the database neither holds nor pays for. The grid shows
    /// <see cref="HyperscaleLogSize.Display"/>, and <see cref="AllocatedTotalMb"/> leaves it out.</summary>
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
    /// data size, and its log size is not reported. See <see cref="AzureSiblingDatabaseSize"/>.</summary>
    public bool IsAzureSiblingRow => AzureSiblingDatabaseSize.IsSiblingRow(FileId, FileName);

    /// <summary>What the grid's Note column says: <see cref="AzureSiblingDatabaseSize.LogNote"/> on such a row, so
    /// its size is not read as including a log it does not report; null on every other row.</summary>
    public string? Note => IsAzureSiblingRow ? AzureSiblingDatabaseSize.LogNote : null;

    /// <summary>The caption over the grid. A grid that holds such a row says those rows are data space only and
    /// their log size is not reported (<see cref="AzureSiblingDatabaseSize.GridCaption"/>), and leaves
    /// <paramref name="scopeNote"/> out: that note says a connection sees one database, and a connection that reads
    /// the others is exactly what puts such a row in the grid. Any other grid keeps the count and the note.</summary>
    public static string Caption(IReadOnlyCollection<DatabaseSizeRow> rows, string scopeNote)
    {
        if (rows.Count == 0) return "";
        return rows.Any(r => r.IsAzureSiblingRow)
            ? $"{CountText.Plural(rows.Count, "file")}. {AzureSiblingDatabaseSize.GridCaption}"
            : $"{CountText.Plural(rows.Count, "file")}{scopeNote}";
    }

    /// <summary>The caption under the Allocated vs Used chart, or null when no bar needs one. Only the databases in
    /// <paramref name="barDatabases"/> are named: those sharing a server row with a sibling on an Azure SQL Database server, or whose
    /// log file has no size (Hyperscale). Names keep bar order. The words are <see cref="AzureSiblingDatabaseSize.ChartCaption"/>'s, shared with Darling.</summary>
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

    // FinOps cost — proportional share of server monthly budget; null when no cost is set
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

/// <summary>One Server Inventory row. The collected overlay's cells (average CPU, storage, idle databases, Status, Health) and the
/// Last Updated text raise <see cref="PropertyChanged"/>, so a re-read of the overlay or a change of the time display redraws
/// those cells in place and the grid keeps its rows, its selection and its scroll position.</summary>
public class ServerPropertyRow : System.ComponentModel.INotifyPropertyChanged
{
    public event System.ComponentModel.PropertyChangedEventHandler? PropertyChanged;

    private void Raise(params string[] names)
    {
        foreach (var name in names)
        {
            PropertyChanged?.Invoke(this, new System.ComponentModel.PropertyChangedEventArgs(name));
        }
    }

    /// <summary>The time display changed: the Last Updated cell and the value its column filters on are read again.</summary>
    public void NotifyTimeDisplayChanged() => Raise(nameof(LastUpdatedDisplay), nameof(LastUpdatedLocal));

    public string ServerName { get; set; } = "";
    public string Edition { get; set; } = "";
    public string ProductVersion { get; set; } = "";
    public string HostOsVersion { get; set; } = "";
    public string? ProductLevel { get; set; }
    public string? ProductUpdateLevel { get; set; }
    public int EngineEdition { get; set; }

    /* Three of the four hardware cells below read as ABSENT for an Azure SQL Database (engine edition 5): its
       sys.dm_os_sys_info memory, socket count and cores per socket are the HOST's, not the database's allocation (a 1-vCore
       database read 0 sockets, 32 cores per socket and about 912 GB), and the grid draws an absent value as a blank cell. The
       CPU count is the database's own scheduler count (a 1-vCore database reads 2), so it is shown as read. The read values are
       kept behind the properties, so the order the loader assigns them in does not matter and no calculation loses its input. */
    private int _cpuCount;
    private long _physicalMemoryMb;
    private int? _socketCount;
    private int? _coresPerSocket;
    private string? _hardwareUnavailableReason;
    private bool HostHardware => ServerHardwareScope.HardwareIsTheHosts(EngineEdition);

    public int? CpuCount { get => _cpuCount; set => _cpuCount = value ?? 0; }
    public long? PhysicalMemoryMb { get => HostHardware ? null : _physicalMemoryMb; set => _physicalMemoryMb = value ?? 0L; }
    public int? SocketCount { get => HostHardware ? null : _socketCount; set => _socketCount = value; }
    public int? CoresPerSocket { get => HostHardware ? null : _coresPerSocket; set => _coresPerSocket = value; }
    /// <summary><c>sys.dm_os_sys_info.virtual_machine_type_desc</c> from the live read. Null on a row built from the store.</summary>
    public string? VirtualMachineType { get; set; }

    /// <summary>The server's start time on the SERVER's own clock, shown as-is. Never subtract it from the client's clock (#7176).</summary>
    public DateTime? SqlServerStartTime { get; set; }

    /// <summary>The start instant in UTC, worked out at read time from the uptime the server itself measured as two tick counts
    /// (<c>(ms_ticks - sqlserver_start_time_ms_ticks) / 1000</c>), so neither the client's zone nor a daylight saving change enters it (#7176). Null when unknown.</summary>
    public DateTime? SqlServerStartUtc { get; set; }

    /// <summary>The instant the row's figures are from, in UTC: when a live row was read, or the collection time of a row built
    /// from the store. Null on a row nothing stamped. The Last Updated column sorts on it.</summary>
    public DateTime? LastUpdated { get; set; }

    /// <summary>The row's own server's clock (#4766): the stored one, else its open tab's, else the machine's. Null uses the active tab's clock.</summary>
    public ServerClock? Clock { get; set; }

    /// <summary>The server's id in the store (the hash of its storage name), set by the inventory build. A re-read of the collected
    /// overlay finds the row's metrics by it. Not shown in the grid.</summary>
    public int StorageServerId { get; set; }

    /// <summary><see cref="LastUpdated"/> on the clock of the selected display mode: UTC as stored, this machine's zone, or the
    /// row's server's own clock (<see cref="Clock"/>). The Last Updated column filters on it, so a filter reads the times the
    /// cells show.</summary>
    public DateTime? LastUpdatedLocal => LastUpdated is { } utc ? DisplayZone.ToDisplay(utc, DisplayZoneNow) : null;

    /// <summary>True when the row was built from the newest collected <c>server_properties</c> row because the server could not be
    /// reached (<see cref="FinOpsServerInventory.FromCollected"/>); <see cref="LastUpdated"/> is then that row's collection time.</summary>
    public bool IsLastKnown { get; set; }

    /// <summary>The Last Updated cell: the live read time, or "last known, " and the collection time of a stored row, worded by
    /// <see cref="ServerTimeHelper.FormatInstant"/> so the repeated autumn hour carries its UTC offset. Server Time adds the row's
    /// clock offset ("2026-11-10 09:30 (UTC-08:00)"). The column sorts on <see cref="LastUpdated"/>.</summary>
    public string LastUpdatedDisplay
    {
        get
        {
            if (LastUpdated is not { } utc) return "";
            var text = ZoneLabelledText(utc);

            return IsLastKnown ? "last known, " + text : text;
        }
    }

    /// <summary>#8634: one instant as this row's time columns word it: the display mode's zone on the row's own clock, then that clock's
    /// offset in Server Time. Start Time and Last Updated both go through it, so neither shows a zone label the other lacks.</summary>
    private string ZoneLabelledText(DateTime utc)
    {
        var mode = ServerTimeHelper.CurrentDisplayMode;
        var clock = Clock ?? ServerTimeHelper.ActiveServerClock;
        return ServerTimeHelper.WithServerZoneLabel(
            ServerTimeHelper.FormatInstant(utc, ServerTimeHelper.DisplayZoneFor(mode, clock), "yyyy-MM-dd HH:mm"), mode, clock, utc);
    }

    /// <summary>The Start Time cell (#8634): <see cref="SqlServerStartUtc"/>, the instant the server's own tick counts give, worded like
    /// <see cref="LastUpdatedDisplay"/> on the selected display mode's clock. A row with no such instant shows the server's own clock
    /// reading <see cref="SqlServerStartTime"/> as it was read, with no label. The column sorts on <see cref="SqlServerStartTime"/>.</summary>
    public string StartTimeDisplay => SqlServerStartUtc is { } utc
        ? ZoneLabelledText(utc)
        : SqlServerStartTime is { } local ? local.ToString("yyyy-MM-dd HH:mm") : "";

    private TimeZoneInfo DisplayZoneNow =>
        ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, Clock ?? ServerTimeHelper.ActiveServerClock);

    public bool? IsHadrEnabled { get; set; }
    public bool? IsClustered { get; set; }

    public string AgReplicaRole
    {
        get => _agReplicaRole;
        set { if (_agReplicaRole != value) { _agReplicaRole = value; Raise(nameof(AgReplicaRole), nameof(AgReplicaRoleDisplay)); } }
    }

    private string _agReplicaRole = "Standalone";

    /// <summary>Set when the sys.dm_os_sys_info read failed (e.g. an Azure SQL DB login without VIEW DATABASE STATE).
    /// Shown as a non-alarming note in the Server Inventory grid (#1535).</summary>
    public string? HardwareUnavailableReason
    {
        /* An Azure SQL Database's blank hardware cells say why, in the column that already carries a read's own reason. */
        get => _hardwareUnavailableReason ?? (HostHardware ? ServerHardwareScope.InventoryHardwareNote : null);
        set => _hardwareUnavailableReason = value;
    }

    private decimal? _avgCpuPct;
    private decimal? _storageTotalGb;
    private int? _idleDbCount;
    private string? _provisioningStatus;
    private int? _healthScore;

    public decimal? AvgCpuPct
    {
        get => _avgCpuPct;
        set { if (_avgCpuPct != value) { _avgCpuPct = value; Raise(nameof(AvgCpuPct)); } }
    }

    public decimal? StorageTotalGb
    {
        get => _storageTotalGb;
        set { if (_storageTotalGb != value) { _storageTotalGb = value; Raise(nameof(StorageTotalGb)); } }
    }

    /// <summary>The storage total this row's own read brought, before any collected overlay: the live read's figure, and none for a
    /// row built from the store. <see cref="StorageTotalGb"/> reads it again when a re-read of the overlay holds no total for the
    /// server (<see cref="FinOpsServerInventory.ReapplyCollectedMetrics"/>).</summary>
    internal decimal? OwnStorageTotalGb { get; set; }

    public int? IdleDbCount
    {
        get => _idleDbCount;
        set { if (_idleDbCount != value) { _idleDbCount = value; Raise(nameof(IdleDbCount)); } }
    }

    public string? ProvisioningStatus
    {
        get => _provisioningStatus;
        set
        {
            if (_provisioningStatus == value) return;
            _provisioningStatus = value;
            Raise(nameof(ProvisioningStatus), nameof(ProvisioningDisplay), nameof(ProvisioningNote), nameof(HealthDisplay), nameof(HealthScoreNote));
        }
    }

    /// <summary>The uptime in seconds, the sort key of the Uptime column (#6086): <see cref="UptimeDisplay"/> is text, which sorts
    /// "10d" before "2d". Null when the start time is unknown.</summary>
    public double? UptimeSeconds => SqlServerStartUtc is { } start ? Math.Max(0d, (DateTime.UtcNow - start).TotalSeconds) : null;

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

    private bool _overlayReadFailed;

    /// <summary>True when the last read of the collected overlay for this row failed (the fleet read threw, or this server's merge
    /// did). A cell with no value then reads <see cref="ProvisioningVerdict.CouldNotReadLabel"/>: the store may hold one. A value
    /// an earlier read brought stays on screen.</summary>
    public bool OverlayReadFailed
    {
        get => _overlayReadFailed;
        set
        {
            if (_overlayReadFailed == value) return;
            _overlayReadFailed = value;
            Raise(nameof(OverlayReadFailed), nameof(ProvisioningDisplay), nameof(ProvisioningNote), nameof(HealthDisplay), nameof(HealthScoreNote));
        }
    }

    private string NoValueLabel => OverlayReadFailed ? ProvisioningVerdict.CouldNotReadLabel : ProvisioningVerdict.NotCollectedLabel;

    /// <summary>The Status cell: the verdict's words, or, for a server with no verdict, <see cref="ProvisioningVerdict.NotCollectedLabel"/>
    /// (the last 24 hours hold no CPU sample to judge it by) or <see cref="ProvisioningVerdict.CouldNotReadLabel"/> (the overlay read
    /// failed), never an empty cell.</summary>
    public string ProvisioningDisplay => string.IsNullOrEmpty(ProvisioningStatus) ? NoValueLabel : ProvisioningVerdict.StatusLabel(ProvisioningStatus);

    /// <summary>The tooltip on a Status cell with no verdict: what was not collected, or that the read failed; null when there is a verdict.</summary>
    public string? ProvisioningNote => !string.IsNullOrEmpty(ProvisioningStatus) ? null
        : OverlayReadFailed ? ProvisioningVerdict.CouldNotReadNote : ProvisioningVerdict.NoStatusNote;

    // FinOps cost — from server config
    /// <summary>The server's monthly cost, null when none is set (0 or less), so the cost cells show a dash.</summary>
    public decimal? MonthlyCost { get; set => field = value > 0m ? value : null; }
    public decimal? AnnualCost => MonthlyCost * 12m;

    // License warning (Increment 5)
    public string? LicenseWarning => StandardEditionLicenseWarning.For(Edition, EngineEdition,
        StandardEditionLicenseWarning.MajorVersionOf(ProductVersion), _cpuCount, _socketCount, _coresPerSocket,
        VirtualMachineType, PhysicalMemoryMb);

    // Health score (Increment 6)
    /// <summary>The Server Inventory health score, or null when the last 24 hours hold no CPU sample for the server or it has no memory
    /// sample: the grid says which (<see cref="HealthDisplay"/>), not a score built from the inputs it has. It is the Utilization tab's score for the same server
    /// (<see cref="FinOpsHealthCalculator.Score"/>), read by <see cref="LocalDataService.GetServerMetricsAsync"/>.</summary>
    public int? HealthScore
    {
        get => _healthScore;
        set
        {
            if (_healthScore == value) return;
            _healthScore = value;
            Raise(nameof(HealthScore), nameof(HealthDisplay), nameof(HealthScoreColor), nameof(HealthScoreNote));
        }
    }

    public string HealthScoreColor => HealthScore is int score ? FinOpsHealthCalculator.ScoreColor(score) : FinOpsHealthCalculator.NoScoreColor;

    /// <summary>The Health cell: the score, or the words shown in place of one. <see cref="ProvisioningVerdict.CouldNotReadLabel"/>
    /// when the overlay read failed; else the input the score lacks (<see cref="ProvisioningVerdict.NoHealthScoreLabel"/>): "Not
    /// collected" for a server with no verdict, "No memory sample" beside a verdict. The column sorts on <see cref="HealthScore"/>.</summary>
    public string HealthDisplay => HealthScore is int score ? score.ToString(System.Globalization.CultureInfo.CurrentCulture)
        : OverlayReadFailed ? ProvisioningVerdict.CouldNotReadLabel : ProvisioningVerdict.NoHealthScoreLabel(ProvisioningStatus);

    /// <summary>The tooltip on the words shown in place of a score, naming the one cause that applies; null when there is a score.</summary>
    public string? HealthScoreNote => HealthScore.HasValue ? null
        : OverlayReadFailed ? ProvisioningVerdict.CouldNotReadNote : ProvisioningVerdict.NoHealthScoreNote(ProvisioningStatus);
}

public class StorageGrowthRow
{
    /// <summary>The server's newest snapshot (naive UTC) when it is older than the collection should leave it, else null.</summary>
    public DateTime? OldSnapshotUtc { get; set; }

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
    public string? Size7dAgoNote => Size7dAgoMb == null ? "No sample from 7 days before the newest" : null;

    /// <summary>The tooltip on a blank 30-day baseline cell (shown as n/a): no sample within a day of 30 days before the newest one. Null when there is one.</summary>
    public string? Size30dAgoNote => Size30dAgoMb == null ? "No sample from 30 days before the newest" : null;

    /// <summary>True when the database has the one row another database on an Azure SQL Database server gets: its
    /// size is data space only, and the log size is not reported. See <see cref="AzureSiblingDatabaseSize"/>.</summary>
    public bool HasSiblingRow { get; set; }

    /// <summary>True when the database has a log file with no size (the Hyperscale log service): the sums skip it, so
    /// the size is data space only. See <see cref="HyperscaleLogSize"/>.</summary>
    public bool HasLogServiceFile { get; set; }

    /// <summary>What the grid's Note column says: the log is not in this size, and why. Null when it is.</summary>
    public string? Note => AzureSiblingDatabaseSize.StorageGrowthNote(HasLogServiceFile, HasSiblingRow);
}

public class IdleDatabaseRow
{
    public string DatabaseName { get; set; } = "";
    public decimal TotalSizeMb { get; set; }
    public int FileCount { get; set; }
    public DateTime? LastExecutionTime { get; set; }
}

public class TempdbSummaryRow
{
    public string Metric { get; set; } = "";
    public decimal CurrentMb { get; set; }
    public decimal Peak24hMb { get; set; }
    public string Warning { get; set; } = "";
}

public class WaitCategorySummaryRow
{
    public string Category { get; set; } = "";
    public long TotalWaitTimeMs { get; set; }
    public long WaitingTasks { get; set; }
    public decimal PctOfTotal { get; set; }
    public string TopWaitType { get; set; } = "";
    public long TopWaitTimeMs { get; set; }

    // FinOps cost — proportional share of server monthly budget based on wait time fraction; null when no cost is set
    public decimal? MonthlyCostShare { get; set; }
}

public class ExpensiveQueryRow
{
    public string DatabaseName { get; set; } = "";
    public long TotalCpuMs { get; set; }
    public decimal AvgCpuMsPerExec { get; set; }
    public long TotalReads { get; set; }
    public double AvgReadsPerExec { get; set; }
    public long Executions { get; set; }
    public string QueryPreview { get; set; } = "";
    public string FullQueryText { get; set; } = "";

    /// <summary>What the preview cell says in place of a text the store does not hold, else null. A preview of only leading blanks still has its full text.</summary>
    public string? MissingTextNote => PerformanceMonitor.Common.MissingStatementText.Note(string.IsNullOrWhiteSpace(FullQueryText) ? QueryPreview : FullQueryText);

    /// <summary>The CPU of every query in the window, listed or not.</summary>
    internal decimal WindowCpuMs { get; set; }

    /// <summary>The first good run of the query collector in the window (naive UTC), or the first stored sample when no run is logged: the budget
    /// does not start before it.</summary>
    internal DateTime? FirstCollectionUtc { get; set; }

    // FinOps cost — proportional share of server monthly budget based on CPU fraction; null when no cost is set
    public decimal? MonthlyCostShare { get; set; }

    /// <summary>Sets each row's share of the window's budget, out of the CPU of the whole window (#13509). The budget starts at the first
    /// collection when that is later than the window's start. A gap after it stays inside the budget.</summary>
    internal static void SetCostShares(IEnumerable<ExpensiveQueryRow> rows, decimal monthlyCost, int hoursBack, DateTime nowUtc)
    {
        if (monthlyCost <= 0) return;
        foreach (var row in rows)
        {
            if (row.WindowCpuMs <= 0) continue;
            var hours = row.FirstCollectionUtc is DateTime first ? Math.Clamp((decimal)(nowUtc - first).TotalHours, 0m, hoursBack) : hoursBack;
            row.MonthlyCostShare = row.TotalCpuMs / row.WindowCpuMs * (monthlyCost * (hours / 730.0m));
        }
    }
}

public static class FinOpsHealthCalculator
{
    /// <summary>The badge color of a health score that does not exist (no CPU sample in the window).</summary>
    public const string NoScoreColor = "#7F8C8D";

    /// <summary>The tooltip on the dash shown in place of a health score when the last 24 hours hold no CPU sample.</summary>
    public const string NoScoreNote = "No health score: the last 24 hours hold no CPU sample.";

    public static int CpuScore(decimal p95Pct)
    {
        if (p95Pct <= 70) return (int)(100 - p95Pct * 50 / 70);
        return (int)Math.Max(0, 50 - (p95Pct - 70) * 50 / 30);
    }

    public static int MemoryScore(decimal bufferPoolRatio)
    {
        if (bufferPoolRatio <= 0.30m) return 60;
        if (bufferPoolRatio <= 0.85m) return 100;
        if (bufferPoolRatio <= 0.95m) return (int)(100 - (bufferPoolRatio - 0.85m) * 800);
        return (int)Math.Max(0, 20 - (bufferPoolRatio - 0.95m) * 400);
    }

    public static int StorageScore(decimal freeSpacePct)
    {
        if (freeSpacePct >= 30) return 100;
        if (freeSpacePct >= 10) return (int)(50 + (freeSpacePct - 10) * 2.5m);
        return (int)(freeSpacePct * 5);
    }

    /// <summary>The overall score: CPU 40%, memory 30%, storage 30%. A null <paramref name="cpu"/> (no CPU sample in the window)
    /// leaves the CPU term out, because scoring its 0 would give a full 100. Memory and storage keep their weights over 60.</summary>
    public static int Overall(int? cpu, int memory, int storage)
    {
        if (cpu is int cpuScore)
            return (cpuScore * 40 + memory * 30 + storage * 30) / 100;

        /* integer weights, so no floating-point error can truncate 100 to 99 */
        return (memory * 30 + storage * 30) / 60;
    }

    /// <summary>Free space as a percent of allocated; 100 when nothing is allocated (no snapshot, or an empty one).</summary>
    public static decimal FreeSpacePct(decimal allocatedMb, decimal freeMb) =>
        allocatedMb > 0 ? freeMb / allocatedMb * 100m : 100m;

    /// <summary>The one health score for the FinOps Utilization badge and the Server Inventory Health column: CPU 24-hour p95,
    /// the buffer pool's share of physical memory, and the free share of the newest database-size snapshot. No CPU sample
    /// (<paramref name="hasCpuSample"/> false) leaves the CPU term out, because its 0 would give a full 100.</summary>
    public static int Score(bool hasCpuSample, decimal p95CpuPct, long physicalMemoryMb, long bufferPoolMb, decimal freeSpacePct)
    {
        var bpRatio = physicalMemoryMb > 0 ? (decimal)bufferPoolMb / physicalMemoryMb : 0m;
        int? cpuScore = hasCpuSample ? CpuScore(p95CpuPct) : null;
        return Overall(cpuScore, MemoryScore(bpRatio), StorageScore(freeSpacePct));
    }

    public static string ScoreColor(int score) => score switch
    {
        >= 80 => "#27AE60",
        >= 60 => "#F39C12",
        _ => "#E74C3C"
    };
}

public class IndexCleanupResultRow
{
    public string ScriptType { get; set; } = "";
    public string AdditionalInfo { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string IndexName { get; set; } = "";
    public string ConsolidationRule { get; set; } = "";
    public string TargetIndexName { get; set; } = "";
    public string SupersededInfo { get; set; } = "";
    public string IndexSizeGb { get; set; } = "";
    public string IndexRows { get; set; } = "";
    public string IndexReads { get; set; } = "";
    public string IndexWrites { get; set; } = "";
    public string OriginalIndexDefinition { get; set; } = "";
    public string Script { get; set; } = "";

    public decimal IndexSizeGbSort => NumericSortHelper.Parse(IndexSizeGb);
    public decimal IndexRowsSort => NumericSortHelper.Parse(IndexRows);
    public decimal IndexReadsSort => NumericSortHelper.Parse(IndexReads);
    public decimal IndexWritesSort => NumericSortHelper.Parse(IndexWrites);
}

public class IndexCleanupSummaryRow
{
    public string Level { get; set; } = "";
    public string DatabaseInfo { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string TablesAnalyzed { get; set; } = "";
    public string TotalIndexes { get; set; } = "";
    public string RemovableIndexes { get; set; } = "";
    public string MergeableIndexes { get; set; } = "";
    public string CompressableIndexes { get; set; } = "";
    public string PercentRemovable { get; set; } = "";
    public string CurrentSizeGb { get; set; } = "";
    public string SizeAfterCleanupGb { get; set; } = "";
    public string SpaceSavedGb { get; set; } = "";
    public string SpaceReductionPercent { get; set; } = "";
    public string CompressionSavingsPotential { get; set; } = "";
    public string CompressionSavingsPotentialTotal { get; set; } = "";
    public string ComputedColumnsWithUdfs { get; set; } = "";
    public string CheckConstraintsWithUdfs { get; set; } = "";
    public string FilteredIndexesNeedingIncludes { get; set; } = "";
    public string TotalRows { get; set; } = "";
    public string ReadsBreakdown { get; set; } = "";
    public string Writes { get; set; } = "";
    public string DailyWriteOpsSaved { get; set; } = "";
    public string LockWaitCount { get; set; } = "";
    public string DailyLockWaitsSaved { get; set; } = "";
    public string AvgLockWaitMs { get; set; } = "";
    public string LatchWaitCount { get; set; } = "";
    public string DailyLatchWaitsSaved { get; set; } = "";
    public string AvgLatchWaitMs { get; set; } = "";

    public decimal TotalIndexesSort => NumericSortHelper.Parse(TotalIndexes);
    public decimal RemovableIndexesSort => NumericSortHelper.Parse(RemovableIndexes);
    public decimal MergeableIndexesSort => NumericSortHelper.Parse(MergeableIndexes);
    public decimal CompressableIndexesSort => NumericSortHelper.Parse(CompressableIndexes);
    public decimal PercentRemovableSort => NumericSortHelper.Parse(PercentRemovable);
    public decimal CurrentSizeGbSort => NumericSortHelper.Parse(CurrentSizeGb);
    public decimal SizeAfterCleanupGbSort => NumericSortHelper.Parse(SizeAfterCleanupGb);
    public decimal SpaceSavedGbSort => NumericSortHelper.Parse(SpaceSavedGb);
    public decimal SpaceReductionPercentSort => NumericSortHelper.Parse(SpaceReductionPercent);
    public decimal TotalRowsSort => NumericSortHelper.Parse(TotalRows);
    public decimal WritesSort => NumericSortHelper.Parse(Writes);
    public decimal DailyWriteOpsSavedSort => NumericSortHelper.Parse(DailyWriteOpsSaved);
    public decimal LockWaitCountSort => NumericSortHelper.Parse(LockWaitCount);
    public decimal DailyLockWaitsSavedSort => NumericSortHelper.Parse(DailyLockWaitsSaved);
    public decimal AvgLockWaitMsSort => NumericSortHelper.Parse(AvgLockWaitMs);
    public decimal LatchWaitCountSort => NumericSortHelper.Parse(LatchWaitCount);
    public decimal DailyLatchWaitsSavedSort => NumericSortHelper.Parse(DailyLatchWaitsSaved);
    public decimal AvgLatchWaitMsSort => NumericSortHelper.Parse(AvgLatchWaitMs);
}

public class RecommendationRow
{
    public string Category { get; set; } = "";
    public string Severity { get; set; } = "";
    public string Confidence { get; set; } = "";
    public string Finding { get; set; } = "";
    public string Detail { get; set; } = "";
    public decimal? EstMonthlySavings { get; set; }
    public int SeveritySort => Severity switch
    {
        "High" => 1,
        "Medium" => 2,
        "Low" => 3,
        _ => 4
    };
}

/// <summary>The window's totals over every query hash, the denominators of the High Impact shares (#13749).</summary>
public sealed record HighImpactTotals(decimal? Cpu, decimal? Duration, decimal? Reads, decimal? Writes, decimal? Memory, decimal? Executions);

/// <summary>Scores query rows into the interesting set (top N per resource dimension), for testability.</summary>
public static class HighImpactScorer
{
    /// <summary>Top-N per resource dimension, with PERCENT_RANK and share percentages, sorted by impact score descending.</summary>
    public static List<HighImpactQueryRow> Score(List<HighImpactQueryRow> allRows, int topN = 10)
    {
        if (allRows.Count == 0) return allRows;

        // Step 1: Find "interesting" hashes — top N per dimension via UNION
        var interesting = new HashSet<string>();
        foreach (var hash in allRows.OrderByDescending(r => r.TotalCpuMs).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalDurationMs).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalReads).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalWrites).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.PeakMemoryMb ?? 0m).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalExecutions).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);

        var filtered = allRows.Where(r => interesting.Contains(r.QueryHash)).ToList();

        if (filtered.Count == 0) return filtered;

        // Step 2: Compute PERCENT_RANK and share for the interesting set
        var cpuValues = filtered.Select(r => r.TotalCpuMs).OrderBy(v => v).ToList();
        var durationValues = filtered.Select(r => r.TotalDurationMs).OrderBy(v => v).ToList();
        var readsValues = filtered.Select(r => (decimal)r.TotalReads).OrderBy(v => v).ToList();
        var writesValues = filtered.Select(r => (decimal)r.TotalWrites).OrderBy(v => v).ToList();
        var memoryValues = filtered.Select(r => r.PeakMemoryMb ?? 0m).OrderBy(v => v).ToList();
        var execValues = filtered.Select(r => (decimal)r.TotalExecutions).OrderBy(v => v).ToList();

        /* #13749: a share is of every query of the window, not of the kept rows. A read that cut its list carries the totals on its rows. */
        var totals = allRows[0].WindowTotals ?? new HighImpactTotals(
            allRows.Sum(r => r.TotalCpuMs),
            allRows.Sum(r => r.TotalDurationMs),
            allRows.Sum(r => (decimal)r.TotalReads),
            allRows.Sum(r => (decimal)r.TotalWrites),
            allRows.Sum(r => r.PeakMemoryMb ?? 0m),
            allRows.Sum(r => (decimal)r.TotalExecutions));

        foreach (var row in filtered)
        {
            var cpuPctl = PercentRank(cpuValues, row.TotalCpuMs);
            var durationPctl = PercentRank(durationValues, row.TotalDurationMs);
            var readsPctl = PercentRank(readsValues, (decimal)row.TotalReads);
            var writesPctl = PercentRank(writesValues, (decimal)row.TotalWrites);
            var memoryPctl = PercentRank(memoryValues, row.PeakMemoryMb ?? 0m);
            var execsPctl = PercentRank(execValues, (decimal)row.TotalExecutions);

            row.CpuShare = Share(row.TotalCpuMs, totals.Cpu);
            row.DurationShare = Share(row.TotalDurationMs, totals.Duration);
            row.ReadsShare = Share(row.TotalReads, totals.Reads);
            row.WritesShare = Share(row.TotalWrites, totals.Writes);
            row.MemoryShare = row.PeakMemoryMb is decimal grantMb ? Share(grantMb, totals.Memory) : null;
            row.ExecutionsShare = Share(row.TotalExecutions, totals.Executions);

            var pctlSum = cpuPctl + durationPctl + readsPctl + writesPctl + memoryPctl + execsPctl;
            row.ImpactScore = (int)(pctlSum / 6m * 100m);
        }

        return filtered.OrderByDescending(r => r.ImpactScore).ToList();
    }

    private static decimal? Share(decimal value, decimal? total) =>
        total is > 0 ? Math.Round(100m * value / total.Value, 1) : null;

    internal static decimal PercentRank(List<decimal> sortedValues, decimal value)
    {
        if (sortedValues.Count <= 1) return 0;
        int rank = sortedValues.Count(v => v < value);
        return Math.Min(1.0m, (decimal)rank / (sortedValues.Count - 1));
    }
}

public class HighImpactQueryRow
{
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
    /// <summary>#13749: the totals of every hash of the window, set by a read that returns only the rows the scorer can keep.</summary>
    public HighImpactTotals? WindowTotals { get; private set; }
    public void SetWindowTotals(HighImpactTotals? totals) => WindowTotals = totals;
    public long TotalExecutions { get; set; }
    public decimal TotalCpuMs { get; set; }
    public decimal TotalDurationMs { get; set; }
    public long TotalReads { get; set; }
    public long TotalWrites { get; set; }
    /// <summary>The grant of the hash's newest row in MB. Null when that row carries no grant, which is not a grant of zero. The scorer ranks null as 0.</summary>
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

    public string ImpactScoreColor => ImpactScore switch
    {
        >= 80 => "#E74C3C",
        >= 60 => "#F39C12",
        _ => "#27AE60"
    };
}

internal static class NumericSortHelper
{
    internal static decimal Parse(string? s)
    {
        if (string.IsNullOrWhiteSpace(s)) return -1m;
        var cleaned = s.Replace(",", "").Replace("%", "").Trim();
        return decimal.TryParse(cleaned, System.Globalization.NumberStyles.Any,
            System.Globalization.CultureInfo.InvariantCulture, out var v) ? v : -1m;
    }
}
