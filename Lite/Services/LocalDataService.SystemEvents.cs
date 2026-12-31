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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/*
 * The System Events tab reads (system_health parity) — the Lite (DuckDB) port of the Darling viewer's
 * ViewerDataService.SystemEvents reads. Each warning category is a parse-on-read shred: the reader fetches
 * the raw event_xml for one XE event type over the tab window from v_system_health_events (the archive view
 * UNIONing hot + parquet, so the window includes archived rows), hands each blob to the Common
 * SystemHealthParser to shred into the category record, then keeps only the SIGNIFICANT rows via the shared
 * SystemHealthSignificance (sp_HealthParser's per-category WHERE predicates). Three categories (Memory
 * Conditions, CPU Tasks, I/O Issues) share the single sp_server_diagnostics feed and split on the event's
 * component. No persisted parsed tables — the raw table + the shared parser are the whole pipeline.
 *
 * The XML shred is CPU-bound; the code-behind calls these methods via Task.Run (mirroring the deadlock-graph
 * parse ParseDeadlocksOffUiThreadAsync), so the shred runs off the UI thread. The predicates and Default
 * Trace classifier live ONCE in PerformanceMonitor.Common (SystemHealthSignificance /
 * DefaultTraceEventSignificance) and are called directly here — Lite and Darling share the one source, so
 * the significant set can never drift between them.
 *
 * Time frames (load-bearing): the system_health event_time is the XE @timestamp, which is naive-UTC — those
 * reads window on the UTC bounds from GetTimeRange, and the row VMs render event_time through
 * ServerTimeHelper.FormatServerTime (naive-UTC -> display) exactly like the deadlock / blocked-process grids.
 * The Default Trace event_time is the monitored server's LOCAL StartTime (ft.StartTime, stored raw) — that
 * read resolves the window to exact UTC through THAT server's clock (the one the caller passed alongside its
 * server_id) and uses the server-local bounds of that window, widened by an hour on each side, only as a SQL
 * pre-filter. It converts each row's event_time to naive-UTC with the clock at the row's own date and keeps
 * only the rows inside the exact UTC window, all BEFORE the row VM, so a Default Trace row and a
 * system_health row from the same instant render the same wall-clock time and a merged System Events
 * timeline sorts consistently. The one difference is the repeated autumn hour (#4766): a system_health row
 * is a real instant and carries its UTC offset there, but a Default Trace row is a stored wall clock that
 * cannot say which pass it was in, so it renders the bare wall time (SystemEventRowFormat.StoredWallClock).
 */

/// <summary>Shared render of a naive-UTC event timestamp for the System Events grids — the same
/// ServerTimeHelper.FormatServerTime the deadlock / blocked-process grids use (empty for a null time).</summary>
internal static class SystemEventRowFormat
{
    /// <summary>A REAL instant (the system_health XE <c>@timestamp</c> is UTC): the text
    /// <see cref="ServerTimeHelper.FormatServerTime(DateTime?, string)"/> words, so the two passes of the repeated autumn
    /// hour differ by their UTC offsets.</summary>
    public static string Local(DateTime? utc) => ServerTimeHelper.FormatServerTime(utc, "yyyy-MM-dd HH:mm:ss");

    /// <summary>
    /// A time converted from a STORED server wall clock (the Default Trace <c>StartTime</c>), as plain wall time in the zone <see cref="Local"/> uses
    /// (#4766). <see cref="ServerClock.ToUtc"/> maps both passes of a repeated local hour to the first, so appending the offset would print the first
    /// pass's for an event in the second.
    /// </summary>
    public static string StoredWallClock(DateTime? utc) => utc.HasValue
        ? DisplayZone.ToDisplay(utc.Value, ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, ServerTimeHelper.ActiveServerClock))
            .ToString("yyyy-MM-dd HH:mm:ss")
        : "";
}

/// <summary>One system_health snapshot row (system_health Entries sub-tab), the web table's columns.</summary>
public sealed class SystemHealthEntryRow(SystemHealthRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    public DateTime? EventTime => record.EventTime;
    public long? SqlCpuUtilization => record.SqlCpuUtilization;
    public long? SystemCpuUtilization => record.SystemCpuUtilization;
    public long? NonYieldingTasksReported => record.NonYieldingTasksReported;
    public long? LatchWarnings => record.LatchWarnings;
    public long? SpinlockBackoffs => record.SpinlockBackoffs;
    public string? SickSpinlockType => record.SickSpinlockType;
    public long? BadPagesDetected => record.BadPagesDetected;
    public long? BadPagesFixed => record.BadPagesFixed;
    public long? IsAccessViolationOccurred => record.IsAccessViolationOccurred;
    public long? TotalDumpRequests => record.TotalDumpRequests;
    public long? PageFaults => record.PageFaults;

    /// <summary>The grid's rows from the charts' oldest-first read, newest first.</summary>
    public static List<SystemHealthEntryRow> NewestFirst(IEnumerable<SystemHealthRecord> records) =>
        records.OrderByDescending(r => r.EventTime).Select(r => new SystemHealthEntryRow(r)).ToList();
}

/// <summary>One row of the Scheduler Issues sub-tab: a scheduler problem event, or a utilization sample with SQL CPU pinned,
/// other-process CPU high, or memory utilization low.</summary>
public sealed class SchedulerIssueRow(SchedulerIssueRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public int? SqlCpuUtilization => record.SqlCpuUtilization;
    public int? OtherProcessCpu => record.OtherProcessCpu;
    public int? SystemIdle => record.SystemIdle;
    public int? MemoryUtilization => record.MemoryUtilization;
    public long? PageFaults => record.PageFaults;
    public decimal? WorkingSetDeltaMb => record.WorkingSetDeltaMb;
    public string Problem => record.ProblemLabel;
    public int? NodeId => record.NodeId;
    public string? Scheduler => record.Scheduler;
    public string? ProblemKind => record.Problem;
    public string? Opcode => record.Opcode;
    public int? WorkerUtilization => record.WorkerUtilization;
    public long? UserModeTimeMs => record.UserModeTimeMs;
    public long? KernelModeTimeMs => record.KernelModeTimeMs;
}

/// <summary>
/// One severe-error row (Severe Errors sub-tab). Mirrors sp_HealthParser's <c>*_SevereErrors</c>. <see cref="DatabaseName"/> is the name the
/// collected database_id carried at the error's time (<see cref="DatabaseNameHistory"/>, #5373).
/// </summary>
public sealed class SevereErrorRow(SevereErrorRecord record, string databaseName)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public int? ErrorNumber => record.ErrorNumber;
    public int? Severity => record.Severity;
    public int? State => record.State;
    public int? DatabaseId => record.DatabaseId;
    public string DatabaseName => databaseName;
    public string? Message => record.Message;
}

/// <summary>One RESOURCE_MEMPHYSICAL_LOW memory-conditions snapshot (Memory Conditions sub-tab). Mirrors <c>*_MemoryConditions</c>.</summary>
public sealed class MemoryConditionsRow(MemoryConditionsRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public string? LastNotification => record.LastNotification;
    public long? OutOfMemoryExceptions => record.OutOfMemoryExceptions;
    public bool? IsAnyPoolOutOfMemory => record.IsAnyPoolOutOfMemory;
    public long? ProcessOutOfMemoryPeriod => record.ProcessOutOfMemoryPeriod;
    public string? Name => record.Name;
    public decimal? AvailablePhysicalMemoryGb => record.AvailablePhysicalMemoryGb;
    public decimal? AvailableVirtualMemoryGb => record.AvailableVirtualMemoryGb;
    public decimal? AvailablePagingFileGb => record.AvailablePagingFileGb;
    public decimal? WorkingSetGb => record.WorkingSetGb;
    public long? PercentOfCommittedMemoryInWs => record.PercentOfCommittedMemoryInWs;
    public long? PageFaults => record.PageFaults;
    public long? SystemPhysicalMemoryHigh => record.SystemPhysicalMemoryHigh;
    public long? SystemPhysicalMemoryLow => record.SystemPhysicalMemoryLow;
    public long? ProcessPhysicalMemoryLow => record.ProcessPhysicalMemoryLow;
    public long? ProcessVirtualMemoryLow => record.ProcessVirtualMemoryLow;
    public decimal? VmReservedGb => record.VmReservedGb;
    public decimal? VmCommittedGb => record.VmCommittedGb;
    public long? LockedPagesAllocated => record.LockedPagesAllocated;
    public long? LargePagesAllocated => record.LargePagesAllocated;
    public decimal? EmergencyMemoryGb => record.EmergencyMemoryGb;
    public decimal? EmergencyMemoryInUseGb => record.EmergencyMemoryInUseGb;
    public decimal? TargetCommittedGb => record.TargetCommittedGb;
    public decimal? CurrentCommittedGb => record.CurrentCommittedGb;
    public long? PagesAllocated => record.PagesAllocated;
    public long? PagesReserved => record.PagesReserved;
    public long? PagesFree => record.PagesFree;
    public long? PagesInUse => record.PagesInUse;
    public long? PageAllocPotential => record.PageAllocPotential;
    public long? NumaGrowthPhase => record.NumaGrowthPhase;
    public long? LastOomFactor => record.LastOomFactor;
    public long? LastOsError => record.LastOsError;
}

/// <summary>One SHRINK memory-broker ratio change (Memory Broker sub-tab). Mirrors <c>*_MemoryBroker</c>.</summary>
public sealed class MemoryBrokerRow(MemoryBrokerRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public long? BrokerId => record.BrokerId;
    public long? PoolMetadataId => record.PoolMetadataId;
    public long? DeltaTime => record.DeltaTime;
    public long? MemoryRatio => record.MemoryRatio;
    public decimal? NewTarget => MemoryBrokerRecord.PagesToMb(record.NewTarget);
    public decimal? Overall => MemoryBrokerRecord.PagesToMb(record.Overall);
    public long? Rate => record.Rate;
    public decimal? CurrentlyPredicated => MemoryBrokerRecord.PagesToMb(record.CurrentlyPredicated);
    public decimal? CurrentlyAllocated => MemoryBrokerRecord.PagesToMb(record.CurrentlyAllocated);
    public decimal? PreviouslyAllocated => MemoryBrokerRecord.PagesToMb(record.PreviouslyAllocated);
    public string? Broker => record.Broker;
    public string? Notification => record.Notification;
}

/// <summary>One memory-node OOM row (Memory Node OOM sub-tab). Mirrors <c>*_MemoryNodeOOM</c> (never gated — every OOM shows).</summary>
public sealed class MemoryNodeOomRow(MemoryNodeOomRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public long? NodeId => record.NodeId;
    public long? MemoryNodeId => record.MemoryNodeId;
    public long? MemoryUtilizationPct => record.MemoryUtilizationPct;
    public long? TotalPhysicalMemoryKb => record.TotalPhysicalMemoryKb;
    public long? AvailablePhysicalMemoryKb => record.AvailablePhysicalMemoryKb;
    public long? TotalPageFileKb => record.TotalPageFileKb;
    public long? AvailablePageFileKb => record.AvailablePageFileKb;
    public long? TotalVirtualAddressSpaceKb => record.TotalVirtualAddressSpaceKb;
    public long? AvailableVirtualAddressSpaceKb => record.AvailableVirtualAddressSpaceKb;
    public long? TargetKb => record.TargetKb;
    public long? ReservedKb => record.ReservedKb;
    public long? CommittedKb => record.CommittedKb;
    public decimal? SharedCommittedKb => record.SharedCommittedKb;
    public long? AweKb => record.AweKb;
    public long? PagesKb => record.PagesKb;
    public string? FailureType => record.FailureType;
    public long? FailureValue => record.FailureValue;
    public long? Resources => record.Resources;
    public string? FactorText => record.FactorText;
    public long? FactorValue => record.FactorValue;
    public long? LastError => record.LastError;
    public long? PoolMetadataId => record.PoolMetadataId;
    public string? IsProcessInJob => record.IsProcessInJob;
    public string? IsSystemPhysicalMemoryHigh => record.IsSystemPhysicalMemoryHigh;
    public string? IsSystemPhysicalMemoryLow => record.IsSystemPhysicalMemoryLow;
    public string? IsProcessPhysicalMemoryLow => record.IsProcessPhysicalMemoryLow;
    public string? IsProcessVirtualMemoryLow => record.IsProcessVirtualMemoryLow;
}

/// <summary>One significant-wait row (Significant Waits sub-tab). Mirrors <c>*_SignificantWaits</c>.</summary>
public sealed class SignificantWaitRow(SignificantWaitRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public string? WaitType => record.WaitType;
    public long? DurationMs => record.DurationMs;
    public long? SignalDurationMs => record.SignalDurationMs;
    public string? WaitResource => record.WaitResource;
    public int? SessionId => record.SessionId;
    public string? QueryText => record.QueryText;
}

/// <summary>One CPU-task-details row (CPU Tasks sub-tab). Mirrors <c>*_CPUTasks</c> (QUERY_PROCESSING component).</summary>
public sealed class CpuTasksRow(CpuTasksRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public string? State => record.State;
    public long? MaxWorkers => record.MaxWorkers;
    public long? WorkersCreated => record.WorkersCreated;
    public long? WorkersIdle => record.WorkersIdle;
    public long? TasksCompletedWithinInterval => record.TasksCompletedWithinInterval;
    public long? PendingTasks => record.PendingTasks;
    public long? OldestPendingTaskWaitingTime => record.OldestPendingTaskWaitingTime;
    public bool? HasUnresolvableDeadlockOccurred => record.HasUnresolvableDeadlockOccurred;
    public bool? HasDeadlockedSchedulersOccurred => record.HasDeadlockedSchedulersOccurred;
    public bool? DidBlockingOccur => record.DidBlockingOccur;
}

/// <summary>One potential-IO-issue row (I/O Issues sub-tab). Mirrors <c>*_IOIssues</c> (IO_SUBSYSTEM component).</summary>
public sealed class IoIssuesRow(IoIssuesRecord record)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp) for the MCP layer's ISO output.</summary>
    public DateTime? EventTime => record.EventTime;
    public string? State => record.State;
    public long? IoLatchTimeouts => record.IoLatchTimeouts;
    public long? IntervalLongIos => record.IntervalLongIos;
    public long? TotalLongIos => record.TotalLongIos;
    public long? LongestPendingRequestsDurationMs => record.LongestPendingRequestsDurationMs;
    public string? LongestPendingRequestsFilePath => record.LongestPendingRequestsFilePath;
}

/// <summary>
/// One significant Default Trace event (file grow/shrink stalls, severe ErrorLog writes, DDL, audits, Server Memory
/// Change), classified by <see cref="DefaultTraceEventSignificance.Classify"/>. StartTime is server LOCAL, converted
/// to naive-UTC upstream, and renders through <see cref="SystemEventRowFormat.StoredWallClock"/> with no offset, since
/// a repeated autumn hour cannot say which pass it was (#4766).
/// </summary>
public sealed class DefaultTraceEventRow
{
    public DefaultTraceEventRow(
        DateTime? eventTimeUtc,
        DefaultTraceEventCategory category,
        string? eventName,
        string? databaseName,
        string? objectName,
        string? loginName,
        string? hostName,
        string? applicationName,
        int? spid,
        long? durationUs,
        long? integerData,
        int? severity,
        int? errorNumber,
        string? textData,
        string? filename = null)
    {
        EventTimeUtc = eventTimeUtc;
        EventTimeLocal = SystemEventRowFormat.StoredWallClock(eventTimeUtc);
        Category = category.ToString();
        EventName = eventName;
        DatabaseName = databaseName;
        ObjectName = objectName;
        LoginName = loginName;
        HostName = hostName;
        ApplicationName = applicationName;
        Spid = spid;
        DurationUs = durationUs;
        IntegerData = integerData;
        /* Duration (ms) is meaningful for the auto-grow/shrink stalls; growth (MB) is the 8-KB page count on
           those (IntegerData) converted, and only meaningful for that category. */
        DurationMs = durationUs.HasValue ? durationUs.Value / 1000.0m : (decimal?)null;
        GrowthMb = category == DefaultTraceEventCategory.AutoGrowShrink && integerData.HasValue
            ? integerData.Value * 8.0m / 1024.0m
            : (decimal?)null;
        Severity = severity;
        ErrorNumber = errorNumber;
        TextData = textData;
        Filename = filename;
    }

    /// <summary>Raw naive-UTC event time (de-skewed server-local StartTime) for the MCP layer's ISO output.</summary>
    public DateTime? EventTimeUtc { get; }
    public string EventTimeLocal { get; }
    public string Category { get; }
    public string? EventName { get; }
    public string? DatabaseName { get; }
    public string? ObjectName { get; }
    public string? LoginName { get; }
    public string? HostName { get; }
    public string? ApplicationName { get; }
    public int? Spid { get; }
    public long? DurationUs { get; }
    public long? IntegerData { get; }
    public decimal? DurationMs { get; }
    public decimal? GrowthMb { get; }
    public int? Severity { get; }
    public int? ErrorNumber { get; }
    public string? TextData { get; }
    public string? Filename { get; }
}

public partial class LocalDataService
{
    /// <summary>
    /// Raw event_xml for one XE event type over the tab window, newest first, from the v_system_health_events archive view. The reads window on
    /// <c>event_time</c> (the XE <c>@timestamp</c>, naive-UTC, which can lag collection for the ring-buffer categories), not <c>collection_time</c>.
    /// </summary>
    private async Task<List<string>> ReadSystemHealthEventXmlAsync(
        int serverId, DateTime startUtc, DateTime endUtc, string eventType)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var types = SystemHealthParser.StoredTypes(eventType);
        command.CommandText = @"
SELECT
    event_xml
FROM " + StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + EventTypeIn(4, types.Length) + " AND event_xml IS NOT NULL") + @" AS ev
ORDER BY event_time DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        foreach (var type in types)
            command.Parameters.Add(new DuckDBParameter { Value = type });

        var xmls = new List<string>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            xmls.Add(reader.GetString(0));

        return xmls;
    }

    /// <summary>An <c>event_type IN</c> test over <paramref name="count"/> parameters numbered from <paramref name="first"/>.</summary>
    private static string EventTypeIn(int first, int count) =>
        "event_type IN (" + string.Join(", ", Enumerable.Range(first, count).Select(i => "$" + i)) + ")";

    // ── Scheduler Issues ──

    /// <summary>Scheduler problem events and the utilization samples <see cref="SystemHealthSignificance"/> finds significant, for the window, newest first.</summary>
    public async Task<List<SchedulerIssueRow>> GetSchedulerIssuesAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetSchedulerIssuesAsync", "v_system_health_events scheduler_monitor shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.SchedulerMonitorEvent);
        /* #7688: SQL Server on Linux reports idle as 0, so Other-Process CPU (100 - SQL - idle) would read 100 minus the SQL figure
           on every minute and pass the significance test. Both figures are cleared before the test and the grid shows a blank. */
        var hostOs = await GetHostOsVersionAsync(serverId);

        var rows = new List<SchedulerIssueRow>();
        foreach (var xml in xmls)
        {
            var parsed = SystemHealthParser.ParseSchedulerIssue(xml);
            var record = parsed is null ? null : SystemHealthHostCpu.Apply(parsed, hostOs);
            if (record != null && SystemHealthSignificance.IsSignificant(record))
                rows.Add(new SchedulerIssueRow(record));
        }
        return rows;
    }

    // ── Severe Errors ──

    /// <summary>
    /// Significant severe errors (severity &gt;= 19, excluding the benign connection-reset numbers) for the window, newest first. #1319: severe errors
    /// have no database_name column, so database_id is resolved in C# from the collected id to name map and the database filter applies to the resolved name.
    /// </summary>
    public async Task<List<SevereErrorRow>> GetSevereErrorsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetSevereErrorsAsync", "v_system_health_events error_reported shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.ErrorReportedEvent);

        var records = new List<SevereErrorRecord>();
        foreach (var xml in xmls)
        {
            var record = SystemHealthParser.ParseSevereError(xml);
            if (record != null && SystemHealthSignificance.IsSignificant(record))
                records.Add(record);
        }

        /* #5373: each error is named by what its database_id carried at the error's own time (the collected
           database-size snapshots), not by the server's latest name for the id. */
        var names = await GetDatabaseNameHistoryAsync(
            serverId, records.Select(r => (r.DatabaseId, r.EventTime)));

        /* #5244: the filter matches on that same per-error name, ordinal, and an id the history never saw (its "database_id N"
           label is not a name) or an error with no database context is in no chosen database, the reading Darling's severe-errors
           reader takes, so the same filter returns the same rows on both products. */
        var filter = databaseNames is { Count: > 0 } ? databaseNames : null;

        var rows = new List<SevereErrorRow>();
        foreach (var record in records)
        {
            if (filter == null || names.IsIn(record.DatabaseId, record.EventTime, filter))
                rows.Add(new SevereErrorRow(record, names.Resolve(record.DatabaseId, record.EventTime)));
        }
        return rows;
    }

    // ── Memory Conditions ──

    /// <summary>Significant memory-conditions snapshots (RESOURCE_MEMPHYSICAL_LOW) for the window, newest first.</summary>
    public async Task<List<MemoryConditionsRow>> GetMemoryConditionsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetMemoryConditionsAsync", "v_system_health_events sp_server_diagnostics RESOURCE shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.SpServerDiagnosticsEvent);

        var rows = new List<MemoryConditionsRow>();
        foreach (var xml in xmls)
        {
            // Only the RESOURCE component yields a record; other sp_server_diagnostics components parse to null.
            var record = SystemHealthParser.ParseMemoryConditions(xml);
            if (record != null && SystemHealthSignificance.IsSignificant(record))
                rows.Add(new MemoryConditionsRow(record));
        }
        return rows;
    }

    // ── Memory Broker ──

    /// <summary>
    /// Significant memory-broker ratio changes (SHRINK, #7466) for the window, newest first: the grid's read. It keeps the rows
    /// <see cref="SystemHealthSignificance.SignificantBrokerRecords"/> keeps and counts nothing. <see cref="GetMemoryBrokerWithCountsAsync"/> also reports what the gate left out.
    /// </summary>
    public async Task<List<MemoryBrokerRow>> GetMemoryBrokerAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetMemoryBrokerAsync", "v_system_health_events memory_broker shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.MemoryBrokerEvent);
        return SystemHealthSignificance.SignificantBrokerRecords(xmls).Select(r => new MemoryBrokerRow(r)).ToList();
    }

    /// <summary>
    /// The significant memory-broker rows plus counts per notification value before the gate, in one read (#7466).
    /// <c>RawEventCount</c> counts stored events read, parsed or not (<c>events_in_window</c>).
    /// <para><paramref name="limit"/> caps <c>Rows</c> to the newest, and <c>SignificantCount</c> is every SHRINK row
    /// (<c>event_count</c>). Null returns every row (#11244).</para>
    /// </summary>
    internal async Task<(List<MemoryBrokerRow> Rows, int SignificantCount, SortedDictionary<string, int> NotificationCounts, int RawEventCount)> GetMemoryBrokerWithCountsAsync(
        int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null,
        Func<string, MemoryBrokerRecord?>? shred = null, ReadPhaseSplit? phases = null, int? limit = null)
    {
        using var _q = TimeQuery("GetMemoryBrokerWithCountsAsync", "v_system_health_events memory_broker shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        phases ??= new ReadPhaseSplit();

        /* #11244: the store counts the events that are only counted, and hands back the XML of the rest. An event in the one shape SQL Server writes
           (PlainBrokerEventPattern) is counted by its notification in the store, and a SHRINK among them also returns its XML only when it is one of
           the newest `limit`, the rows the reply shows. At the field's SHRINK share (about 1 in 5) the XML of every SHRINK crossing into .NET and
           being parsed was most of the read. Every other event (one in another shape, one with no notification node) comes back and is shredded
           as before, because only a full parse can say whether it is a SHRINK, so the counts, the rows and events_in_window are those of shredding
           every event. */
        var (counted, xmls) = await phases.TimeAsync("store read", () => ReadBrokerEventsForCountingAsync(serverId, startTime, endTime, limit));

        var loop = System.Diagnostics.Stopwatch.GetTimestamp();
        long shredTicks = 0;
        Func<string, MemoryBrokerRecord?> countShred = xml =>
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            try { return (shred ?? SystemHealthParser.ParseMemoryBroker)(xml); }
            finally { shredTicks += System.Diagnostics.Stopwatch.GetTimestamp() - started; }
        };

        var answer = SystemHealthSignificance.FoldBrokerWindow(counted, xmls, limit, countShred);

        phases.Add("shred of shown events", shredTicks);
        phases.Add("count", System.Diagnostics.Stopwatch.GetTimestamp() - loop - shredTicks);

        return (answer.Shown.Select(r => new MemoryBrokerRow(r)).ToList(), answer.SignificantCount, answer.NotificationCounts, answer.RawEventCount);
    }

    private const string BrokerWindowWhere = "server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL";

    /// <summary>Test seam: runs between the copies probe and the statements that read the window, so a test can store a row at that point. Null in the shipped app.</summary>
    internal Action? AfterBrokerCopiesProbeForTests { get; set; }

    /// <summary>
    /// The window's broker events for counting (#11244). One transaction, so the copies probe and later statements share
    /// a snapshot and a collector run cannot contradict the probe. Returns plain-event counts and the XML of every
    /// non-plain event and the newest <paramref name="limit"/> plain SHRINK ones (all when null).
    /// </summary>
    internal async Task<(List<(string Notification, int Events)> Counted, List<(string Xml, bool IsPlainShrink)> Xmls)> ReadBrokerEventsForCountingAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int? limit = null)
    {
        using var connection = await OpenConnectionAsync();

        using (var begin = connection.Connection.CreateCommand())
        {
            begin.CommandText = "BEGIN TRANSACTION";
            await begin.ExecuteNonQueryAsync();
        }

        try
        {
            var answer = await ReadBrokerEventsInSnapshotAsync(connection, serverId, startUtc, endUtc, limit);
            using var commit = connection.Connection.CreateCommand();
            commit.CommandText = "COMMIT";
            await commit.ExecuteNonQueryAsync();
            return answer;
        }
        catch
        {
            try { using var rollback = connection.Connection.CreateCommand(); rollback.CommandText = "ROLLBACK"; rollback.ExecuteNonQuery(); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    /// <summary>
    /// Statements of <see cref="ReadBrokerEventsForCountingAsync"/>. A no-XML probe asks whether any (server, event time)
    /// holds two rows. If none, <see cref="StoredEventCopies.SystemHealthEvents"/> can drop nothing, else the window is
    /// read through it.
    /// <para>With no <c>plain_notification</c> column (a failed add, retried at next start), one statement reads the whole
    /// window. With it, stored values are counted without XML, and only the top-N SHRINK XML is read. Rows marked
    /// <see cref="SystemHealthSignificance.NoStoredPlainNotification"/> or NULL return XML to be shredded.</para>
    /// </summary>
    private async Task<(List<(string Notification, int Events)> Counted, List<(string Xml, bool IsPlainShrink)> Xmls)> ReadBrokerEventsInSnapshotAsync(
        LockedConnection connection, int serverId, DateTime startUtc, DateTime endUtc, int? limit)
    {
        var hasStoredColumn = DuckDbInitializer.TableHasColumn(connection.Connection, "v_system_health_events", DuckDbInitializer.StoredPlainNotificationColumn);

        bool anyTimeHoldsTwoRows;
        using (var probe = connection.CreateCommand())
        {
            probe.CommandText = @"
SELECT COUNT(*)
FROM
(
    SELECT 1
    FROM v_system_health_events
    WHERE server_id = $1
    AND   event_time > $2
    AND   event_time <= $3
    AND   event_type = $4
    GROUP BY server_id, event_time
    HAVING COUNT(*) > 1
)";
            AddWindowParameters(probe, serverId, startUtc, endUtc);
            anyTimeHoldsTwoRows = Convert.ToInt64(await probe.ExecuteScalarAsync()) > 0;
        }

        AfterBrokerCopiesProbeForTests?.Invoke();

        var windowRows = $"SELECT * FROM v_system_health_events WHERE {BrokerWindowWhere}";

        if (anyTimeHoldsTwoRows || !hasStoredColumn)
        {
            var window = anyTimeHoldsTwoRows ? StoredEventCopies.SystemHealthEvents(BrokerWindowWhere) : $"({windowRows})";

            /* Without the column the relation projects it as NULL, so the statement keeps its one text and every row takes the XML path. */
            var relation = hasStoredColumn ? window : $"(SELECT r.*, CAST(NULL AS VARCHAR) AS {DuckDbInitializer.StoredPlainNotificationColumn} FROM {window} AS r)";
            var whole = await ReadBrokerStatementAsync(connection, relation, serverId, startUtc, endUtc, limit);
            return (whole.Counted, whole.Xmls.Select(x => (x.Xml, x.IsPlainShrink)).ToList());
        }

        var counts = new Dictionary<string, int>(StringComparer.Ordinal);
        void Add(string notification, int events) => counts[notification] = counts.GetValueOrDefault(notification) + events;

        using (var counted = connection.CreateCommand())
        {
            counted.CommandText = $@"
SELECT plain_notification, COUNT(*)
FROM v_system_health_events
WHERE {BrokerWindowWhere}
AND   plain_notification IS NOT NULL
AND   plain_notification <> $5
GROUP BY plain_notification";
            AddWindowParameters(counted, serverId, startUtc, endUtc);
            counted.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.NoStoredPlainNotification });
            using var reader = await counted.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                Add(reader.GetString(0), (int)reader.GetInt64(1));
        }

        var unkept = await ReadBrokerStatementAsync(
            connection, $"({windowRows} AND plain_notification IS NULL)", serverId, startUtc, endUtc, limit);
        foreach (var (notification, events) in unkept.Counted)
            Add(notification, events);

        var xmls = new List<(string Xml, bool IsPlainShrink, DateTime Time)>(unkept.Xmls);
        using (var stored = connection.CreateCommand())
        {
            stored.CommandText = $@"
WITH s AS
(
    SELECT
        event_xml,
        event_time,
        plain_notification,
        CASE WHEN plain_notification = $6
             THEN row_number() OVER (PARTITION BY plain_notification ORDER BY event_time DESC)
        END AS rn
    FROM v_system_health_events
    WHERE {BrokerWindowWhere}
    AND   plain_notification IN ($5, $6)
)
SELECT event_xml, event_time, plain_notification = $6
FROM s
WHERE plain_notification = $5
OR    rn <= $7";
            AddWindowParameters(stored, serverId, startUtc, endUtc);
            stored.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.NoStoredPlainNotification });
            stored.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.BrokerShrinkNotification });
            stored.Parameters.Add(new DuckDBParameter { Value = (long)(limit ?? int.MaxValue) });
            using var reader = await stored.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                xmls.Add((reader.GetString(0), reader.GetBoolean(2), reader.GetDateTime(1)));
        }

        /* The newest first, as the statement returns them. Of the plain SHRINK events, those past the newest `limit` are never shown. */
        var kept = new List<(string Xml, bool IsPlainShrink)>();
        var plainShrinks = 0;
        foreach (var x in xmls.OrderByDescending(x => x.Time))
        {
            if (x.IsPlainShrink && limit is { } cap && ++plainShrinks > cap)
                continue;

            kept.Add((x.Xml, x.IsPlainShrink));
        }

        return (counts.Select(kv => (kv.Key, kv.Value)).ToList(), kept);
    }

    private static void AddWindowParameters(DuckDBCommand command, int serverId, DateTime startUtc, DateTime endUtc)
    {
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        command.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
    }

    /// <summary>
    /// One statement over <paramref name="events"/>. The notification is the stored column, else read with instr/substr
    /// when the first notification node is directly followed by &lt;value&gt;, else by pattern. The pattern decides which
    /// events are plain. The materialized CTE keeps XML only for non-plain, node-less or SHRINK events.
    /// </summary>
    private static async Task<(List<(string Notification, int Events)> Counted, List<(string Xml, bool IsPlainShrink, DateTime Time)> Xmls)> ReadBrokerStatementAsync(
        LockedConnection connection, string events, int serverId, DateTime startUtc, DateTime endUtc, int? limit)
    {
        using var command = connection.CreateCommand();

        command.CommandText = $@"
WITH c AS MATERIALIZED
(
    SELECT
        ev.event_time,
        CASE WHEN ev.plain_notification IS NOT NULL
             THEN NULLIF(ev.plain_notification, $8)
             WHEN ev.p > 0 AND regexp_full_match(ev.event_xml, $5)
             THEN CASE WHEN substr(ev.event_xml, ev.p + 26, 7) = '<value>'
                       THEN substr(ev.event_xml, ev.p + 33, instr(substr(ev.event_xml, ev.p + 33), '<') - 1)
                       ELSE regexp_extract(ev.event_xml, $6, 1) END END AS n,
        CASE WHEN n IS NULL OR n = 'SHRINK' THEN ev.event_xml END AS event_xml
    FROM (SELECT x.*, instr(x.event_xml, '<data name=""notification"">') AS p FROM {events} AS x) AS ev
),
s AS
(
    SELECT
        c.n,
        c.event_time,
        c.event_xml,
        CASE WHEN c.n = 'SHRINK' THEN row_number() OVER (PARTITION BY c.n ORDER BY c.event_time DESC) END AS rn
    FROM c
    WHERE c.n IS NULL
    OR    c.n = 'SHRINK'
)
SELECT n, COUNT(*) AS events, NULL AS event_xml, NULL AS event_time, NULL AS is_plain_shrink
FROM c
GROUP BY n
UNION ALL
SELECT NULL, NULL, event_xml, event_time, n IS NOT NULL
FROM s
WHERE s.n IS NULL
OR    s.rn <= $7
ORDER BY event_time DESC NULLS LAST";
        AddWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.PlainBrokerEventPattern });
        command.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.PlainBrokerNotificationPattern });
        command.Parameters.Add(new DuckDBParameter { Value = (long)(limit ?? int.MaxValue) });
        command.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.NoStoredPlainNotification });

        var counted = new List<(string Notification, int Events)>();
        var xmls = new List<(string Xml, bool IsPlainShrink, DateTime Time)>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (reader.IsDBNull(2))
            {
                if (!reader.IsDBNull(0))
                    counted.Add((reader.GetString(0), (int)reader.GetInt64(1)));
            }
            else
                xmls.Add((reader.GetString(2), reader.GetBoolean(4), reader.GetDateTime(3)));
        }

        return (counted, xmls);
    }

    // ── Memory Node OOM ──

    /// <summary>Every memory-node OOM for the window, newest first (this category is never filtered).</summary>
    public async Task<List<MemoryNodeOomRow>> GetMemoryNodeOomAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetMemoryNodeOomAsync", "v_system_health_events memory_node_oom shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.MemoryNodeOomEvent);

        var rows = new List<MemoryNodeOomRow>();
        foreach (var xml in xmls)
        {
            var record = SystemHealthParser.ParseMemoryNodeOom(xml);
            if (record != null && SystemHealthSignificance.IsSignificant(record))
                rows.Add(new MemoryNodeOomRow(record));
        }
        return rows;
    }

    // ── Significant Waits ──

    /// <summary>
    /// Significant individual waits (real session, non-BACKUP statement, duration &gt;= 500 ms, wait type not
    /// on the idle-wait ignore list) for the window, newest first.
    /// </summary>
    public async Task<List<SignificantWaitRow>> GetSignificantWaitsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null) =>
        (await GetSignificantWaitsWithCaptureAsync(serverId, hoursBack, fromDate, toDate)).Rows;

    /// <summary>
    /// The same shred as <see cref="GetSignificantWaitsAsync"/>, plus the number of wait_info events CAPTURED in the window before the significance gate.
    /// <para>The count lets an empty answer say which nothing it is: zero significant waits out of a hundred captured events is a healthy server, zero out
    /// of zero is a blind one. It comes from the one read so the two numbers describe the same window.</para>
    /// </summary>
    public async Task<(List<SignificantWaitRow> Rows, int CapturedCount)> GetSignificantWaitsWithCaptureAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetSignificantWaitsAsync", "v_system_health_events wait_info shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.WaitInfoEvent);

        var rows = new List<SignificantWaitRow>();
        foreach (var xml in xmls)
        {
            var record = SystemHealthParser.ParseSignificantWait(xml);
            if (record != null && SystemHealthSignificance.IsSignificant(record))
                rows.Add(new SignificantWaitRow(record));
        }
        return (rows, xmls.Count);
    }

    /// <summary>
    /// Newest <c>collection_time</c> of ANY stored system_health event, the source witness of the nine parse-on-read MCP
    /// tools (#3541). Null when none. Not <c>collection_log</c>, which records success for a dead session that stored
    /// nothing. Reads the rows directly, not through <see cref="StoredEventCopies"/>: a batch of only copies still proves
    /// the session was read. Darling twin: <c>DarlingSystemHealthReader.GetLastCaptureAsync</c>, keep in step.
    /// </summary>
    public async Task<DateTime?> GetLastSystemHealthCaptureAsync(int serverId)
    {
        /* The archive's newest collection_time is taken before this read's lock (the span read takes its own). The hot table is asked first, and
           the view only when the hot table holds nothing, or when the archive may hold a row newer than the hot maximum: the span says an
           archive row is newer, or it is unknown. A span taken before an archive move (the generation changed) is unknown too. */
        var spanGeneration = _duckDb.ArchiveViewGeneration;
        var archiveSpan = await GetArchiveSpanAsync("system_health_events", "collection_time", CancellationToken.None);

        using var connection = await OpenConnectionAsync();

        if (archiveSpan is ArchiveSpan span && _duckDb.ArchiveViewGeneration == spanGeneration)
        {
            using var hot = connection.CreateCommand();
            hot.CommandText = @"
SELECT MAX(collection_time)
FROM system_health_events
WHERE server_id = $1
AND   event_xml IS NOT NULL";
            hot.Parameters.Add(new DuckDBParameter { Value = serverId });
            if (await hot.ExecuteScalarAsync() is DateTime hotStamp && (span.Newest is not DateTime archiveNewest || archiveNewest <= hotStamp))
                return hotStamp;
        }

        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT MAX(collection_time)
FROM v_system_health_events
WHERE server_id = $1
AND   event_xml IS NOT NULL";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is DateTime stamp ? stamp : null;
    }

    /// <summary>
    /// Newest <c>collection_time</c> of ONE event type, run only when a window had none: tells "fired before, window
    /// quiet" from "never fired while the session was read". Darling twin:
    /// <c>DarlingSystemHealthReader.GetLastCaptureOfTypeAsync</c>. Reads rows directly, not through copies.
    /// </summary>
    public async Task<DateTime?> GetLastSystemHealthCaptureOfTypeAsync(int serverId, string eventType)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var types = SystemHealthParser.StoredTypes(eventType);
        command.CommandText = @"
SELECT MAX(collection_time)
FROM v_system_health_events
WHERE server_id = $1
AND   " + EventTypeIn(2, types.Length) + @"
AND   event_xml IS NOT NULL";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        foreach (var type in types)
            command.Parameters.Add(new DuckDBParameter { Value = type });
        return await command.ExecuteScalarAsync() is DateTime stamp ? stamp : null;
    }

    /// <summary>
    /// #6441: the note the collector's NEWEST run left, when that run succeeded (null otherwise). A truncated ring buffer is recorded only there
    /// (<see cref="PerformanceMonitor.Common.RingBufferTruncationNote"/>): the run is SUCCESS, usually with 0 rows. Darling twin: <c>DarlingSystemHealthReader.GetLatestRunNoteAsync</c>.
    /// </summary>
    public async Task<string?> GetLatestCollectorRunNoteAsync(int serverId, string collectorName)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT CASE WHEN cl.status = 'SUCCESS' THEN cl.error_message END
FROM v_collection_log AS cl
WHERE cl.server_id = $1
AND   cl.collector_name = $2
AND   cl.collection_time =
      (
          SELECT MAX(n.collection_time)
          FROM v_collection_log AS n
          WHERE n.server_id = $1
          AND   n.collector_name = $2
      )";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });
        return await command.ExecuteScalarAsync() as string;
    }

    /// <summary>
    /// Truncated ring-buffer runs of the collector for a window: count, first, last and newest note (#6827). A window is
    /// blind if ANY run that read it was truncated: those inside plus the first SUCCESS run after its end. The SQL
    /// pattern is a loose pre-filter, so <c>TruncatedStretch.FromRuns</c> decides each row. Null when none. Darling twin:
    /// <c>DarlingSystemHealthReader.GetTruncatedRunsInWindowAsync</c>.
    /// </summary>
    public async Task<PerformanceMonitor.Common.RingBufferTruncationNote.TruncatedStretch?> GetTruncatedCollectorRunsInWindowAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = $@"
SELECT cl.collection_time,
       cl.error_message
FROM v_collection_log AS cl
WHERE cl.server_id = $1
AND   cl.collector_name = $2
AND   cl.collection_time >= $3
AND   cl.collection_time <= COALESCE(
      (
          SELECT MIN(a.collection_time)
          FROM v_collection_log AS a
          WHERE a.server_id = $1
          AND   a.collector_name = $2
          AND   a.collection_time > $4
          AND   a.status = 'SUCCESS'
      ), $4)
AND   cl.status = 'SUCCESS'
AND   regexp_matches(cl.error_message, '{PerformanceMonitor.Common.RingBufferTruncationNote.TruncatedLabel}=0*[1-9]')
ORDER BY cl.collection_time";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        using var reader = await command.ExecuteReaderAsync();
        var runs = new List<(DateTime CollectionTime, string? Note)>();
        while (await reader.ReadAsync())
            runs.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        return PerformanceMonitor.Common.RingBufferTruncationNote.TruncatedStretch.FromRuns(runs);
    }

    /// <summary>
    /// #8146: the ring-buffer-loss runs of the collector that read one read's window (inclusive, naive UTC), summed, with the same window rule as
    /// <see cref="GetTruncatedCollectorRunsInWindowAsync"/> (the loss a run measures is the span BEFORE it ran). The SQL pattern is a pre-filter
    /// built from the note labels, so <c>LossWindow.FromRuns</c> decides every returned row. Null when no run logged lost events or a cut-off ring buffer.
    /// A failed read is logged and gives <c>LossWindow.Unread</c> (#14235).
    /// Darling twin: <c>DarlingSystemHealthReader.GetLossRunsInWindowAsync</c>.
    /// </summary>
    public async Task<PerformanceMonitor.Common.RingBufferLossNote.LossWindow?> GetLossRunsInWindowAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc)
    {
        try
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();

            command.CommandText = $@"
SELECT cl.collection_time,
       cl.error_message
FROM v_collection_log AS cl
WHERE cl.server_id = $1
AND   cl.collector_name = $2
AND   cl.collection_time >= $3
AND   cl.collection_time <= COALESCE(
      (
          SELECT MIN(a.collection_time)
          FROM v_collection_log AS a
          WHERE a.server_id = $1
          AND   a.collector_name = $2
          AND   a.collection_time > $4
          AND   a.status = 'SUCCESS'
      ), $4)
AND   cl.status = 'SUCCESS'
AND   regexp_matches(cl.error_message, '({PerformanceMonitor.Common.RingBufferLossNote.EvictedLabel}|{PerformanceMonitor.Common.RingBufferLossNote.DroppedLabel}|{PerformanceMonitor.Common.RingBufferLossNote.UnknownLabel}|{PerformanceMonitor.Common.RingBufferTruncationNote.TruncatedLabel})=0*[1-9]')
ORDER BY cl.collection_time";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = collectorName });
            command.Parameters.Add(new DuckDBParameter { Value = startUtc });
            command.Parameters.Add(new DuckDBParameter { Value = endUtc });
            using var reader = await command.ExecuteReaderAsync();
            var runs = new List<(DateTime CollectionTime, string? Note)>();
            while (await reader.ReadAsync())
                runs.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
            return PerformanceMonitor.Common.RingBufferLossNote.LossWindow.FromRuns(runs);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("SystemEvents", $"The {collectorName} lost-events read failed for server {serverId}: {ex.Message}");
            return PerformanceMonitor.Common.RingBufferLossNote.LossWindow.Unread(startUtc, endUtc);
        }
    }

    /// <summary>
    /// How many raw events of one type the window held BEFORE any shred or significance gate, so a zero-row answer can say "captured and gated out"
    /// (healthy) rather than "nothing here" (#3541 A12).
    /// <para>Run only on the empty path, over the same window arithmetic as the typed readers (<see cref="GetTimeRange"/> with the MCP anchor).
    /// Darling gets the number from its shared collect step, while Lite's typed readers return only surviving rows, so this is a second bounded read.</para>
    /// </summary>
    public async Task<int> CountSystemHealthEventsAsync(int serverId, string eventType, int hoursBack = 24, DateTime? asOfUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate: null, toDate: null, asOfUtc);

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var types = SystemHealthParser.StoredTypes(eventType);
        command.CommandText = @"
SELECT COUNT(*)
FROM " + StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + EventTypeIn(4, types.Length) + " AND event_xml IS NOT NULL") + @" AS ev";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var type in types)
            command.Parameters.Add(new DuckDBParameter { Value = type });
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    // ── CPU Tasks ──

    /// <summary>
    /// Significant CPU-task warnings (QUERY_PROCESSING state WARNING with pendingTasks &gt;= 10) for the window, newest first. Reads the
    /// sp_server_diagnostics feed shared with Memory Conditions and I/O Issues.
    /// </summary>
    public async Task<List<CpuTasksRow>> GetCpuTasksAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetCpuTasksAsync", "v_system_health_events sp_server_diagnostics QUERY_PROCESSING shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.SpServerDiagnosticsEvent);

        var rows = new List<CpuTasksRow>();
        foreach (var xml in xmls)
        {
            // Only the QUERY_PROCESSING component yields a record; other sp_server_diagnostics components parse to null.
            var record = SystemHealthParser.ParseCpuTasks(xml);
            if (record != null && SystemHealthSignificance.IsSignificant(record))
                rows.Add(new CpuTasksRow(record));
        }
        return rows;
    }

    // ── I/O Issues ──

    /// <summary>
    /// Significant potential-IO issues (IO_SUBSYSTEM state WARNING) for the window, newest first. An event can carry several pending-request files, so
    /// the shred fans out to one row per file (durations summed).
    /// </summary>
    public async Task<List<IoIssuesRow>> GetIoIssuesAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetIoIssuesAsync", "v_system_health_events sp_server_diagnostics IO_SUBSYSTEM shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.SpServerDiagnosticsEvent);

        var rows = new List<IoIssuesRow>();
        foreach (var xml in xmls)
        {
            // A non-IO_SUBSYSTEM component (or an event with no pending request) shreds to no records.
            foreach (var record in SystemHealthParser.ParseIoIssues(xml))
            {
                if (SystemHealthSignificance.IsSignificant(record))
                    rows.Add(new IoIssuesRow(record));
            }
        }
        return rows;
    }

    // ── System Health (Corruption + Contention counter charts) ──

    /// <summary>
    /// Every SYSTEM-component health snapshot for the window, oldest first (time-series order for the charts), from the sp_server_diagnostics feed.
    /// There is no significance filter: the Corruption Events and Contention Events chart sub-tabs plot every snapshot's counters. Records with no event
    /// time cannot sit on a time axis and are dropped.
    /// </summary>
    public async Task<List<SystemHealthRecord>> GetSystemHealthAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetSystemHealthAsync", "v_system_health_events sp_server_diagnostics SYSTEM shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.SpServerDiagnosticsEvent);

        var records = new List<SystemHealthRecord>();
        foreach (var xml in xmls)
        {
            // Only the SYSTEM component yields a record; other sp_server_diagnostics components parse to null.
            var record = SystemHealthParser.ParseSystemHealth(xml);
            if (record != null && record.EventTime.HasValue)
                records.Add(record);
        }
        records.Sort((a, b) => Nullable.Compare(a.EventTime, b.EventTime));
        /* #7416 item 1: SQL Server on Linux reports no usable host CPU, so System CPU is null there rather than a flat 100. */
        return SystemHealthHostCpu.Apply(records, await GetHostOsVersionAsync(serverId));
    }

    // ── Severe-Errors database name resolution ──

    /// <summary>
    /// database_id to name history for Severe Errors, as SQL Server reuses a dropped database's id (#5373). Read from
    /// database_size_stats, limited to the errors' range. Darling twin: <c>DatabaseNameHistoryReader.Sql</c>.
    /// <para>An id missing from the floor snapshot (offline or excluded databases are not collected) gets its newest row
    /// before it, else its oldest after. Both arms and the newest-name read look at most
    /// <see cref="DatabaseNameHistory.LookbackDays"/> days. The larger ordinal name wins a tie. Ids are literals because
    /// DuckDB takes no array parameter here.</para>
    /// </summary>
    public async Task<DatabaseNameHistory> GetDatabaseNameHistoryAsync(
        int serverId, IEnumerable<(int? DatabaseId, DateTime? EventTime)> errors)
    {
        var plan = DatabaseNameHistory.Plan(errors);
        if (plan.Ids.Length == 0)
            return DatabaseNameHistory.Empty;

        var idList = string.Join(", ", plan.Ids.Select(id => id.ToString(System.Globalization.CultureInfo.InvariantCulture)));

        using var connection = await OpenConnectionAsync();
        var changes = new List<DatabaseNameHistory.Change>();

        if (plan.Range is { } range)
        {
            using var command = connection.CreateCommand();
            command.CommandText = $@"
WITH floor_snap AS (
    SELECT COALESCE(MAX(collection_time), CAST($2 AS TIMESTAMP)) AS floor_time
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time <= $2
),
snap AS (
    SELECT DISTINCT database_id, database_name, collection_time
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time >= (SELECT floor_time FROM floor_snap)
    AND   collection_time <= $3
    AND   database_id IN ({idList})
    AND   database_name IS NOT NULL
),
runs AS (
    SELECT
        database_id,
        database_name,
        collection_time,
        LAG(database_name) OVER (PARTITION BY database_id ORDER BY collection_time, database_name) AS previous_name
    FROM snap
),
before_floor AS (
    SELECT database_id, database_name, collection_time
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time < (SELECT floor_time FROM floor_snap)
    AND   collection_time >= (SELECT floor_time FROM floor_snap) - INTERVAL '{DatabaseNameHistory.LookbackDays} days'
    AND   database_id IN ({idList})
    AND   database_name IS NOT NULL
    AND   database_id NOT IN (SELECT database_id FROM snap WHERE collection_time = (SELECT floor_time FROM floor_snap))
    QUALIFY ROW_NUMBER() OVER (PARTITION BY database_id ORDER BY collection_time DESC, database_name DESC) = 1
),
after_range AS (
    SELECT database_id, database_name, collection_time
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time > $3
    AND   collection_time <= CAST($3 AS TIMESTAMP) + INTERVAL '{DatabaseNameHistory.LookbackDays} days'
    AND   database_id IN ({idList})
    AND   database_name IS NOT NULL
    AND   database_id NOT IN (SELECT database_id FROM snap)
    AND   database_id NOT IN (SELECT database_id FROM before_floor)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY database_id ORDER BY collection_time, database_name DESC) = 1
)
SELECT database_id, database_name, collection_time
FROM runs
WHERE previous_name IS DISTINCT FROM database_name
UNION ALL
SELECT database_id, database_name, collection_time FROM before_floor
UNION ALL
SELECT database_id, database_name, collection_time FROM after_range";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = range.Min });
            command.Parameters.Add(new DuckDBParameter { Value = range.Max });
            await ReadDatabaseNameChangesAsync(command, changes);
        }

        if (plan.NeedsNewest)
        {
            using var newest = connection.CreateCommand();
            newest.CommandText = $@"
SELECT database_id, database_name, collection_time
FROM v_database_size_stats
WHERE server_id = $1
AND   database_id IN ({idList})
AND   collection_time >= $2
AND   database_name IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY database_id ORDER BY collection_time DESC, database_name DESC) = 1";
            newest.Parameters.Add(new DuckDBParameter { Value = serverId });
            newest.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow - DatabaseNameHistory.LookbackWindow });
            await ReadDatabaseNameChangesAsync(newest, changes);
        }

        return new DatabaseNameHistory(changes);
    }

    private static async Task ReadDatabaseNameChangesAsync(DuckDBCommand command, List<DatabaseNameHistory.Change> changes)
    {
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1) || reader.IsDBNull(2))
                continue;
            changes.Add(new DatabaseNameHistory.Change(reader.GetInt32(0), reader.GetString(1), reader.GetDateTime(2)));
        }
    }

    // ── Default Trace (always-on server events; the Default Trace sub-tab) ──

    /// <summary>
    /// Significant Default Trace events, newest first. StartTime is server LOCAL, so SQL pre-filters on server-local bounds
    /// widened an hour each side and rows are converted to naive-UTC at their own date before the exact UTC cut (#4766).
    /// The database filter is in SQL (#1319), the severity gate on read (<see cref="DefaultTraceEventSignificance"/>).
    /// </summary>
    /// <param name="serverClock">
    /// The server's own clock (#4766). <c>null</c> uses <see cref="ServerTimeHelper.ActiveServerClock"/>, which a caller
    /// picking its own <paramref name="serverId"/> must not take. A skipped local hour moves forward and a repeated one
    /// reads as its first occurrence (<see cref="ServerClock.ToUtc"/>).
    /// </param>
    public async Task<List<DefaultTraceEventRow>> GetDefaultTraceEventsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, ServerClock? serverClock = null) =>
        (await ReadDefaultTraceEventsAsync(serverId, hoursBack, fromDate, toDate, databaseNames, asOfUtc, serverClock, newestPerEvent: null)).Rows;

    /// <summary>
    /// The Default Trace grid's read (#13918): at least the newest <paramref name="newestPerEvent"/> events of every event name,
    /// and the names whose older events are left out. <see cref="GetDefaultTraceEventsAsync"/> reads the whole range.
    /// </summary>
    public Task<DefaultTraceEventPage> GetNewestDefaultTraceEventsAsync(
        int serverId, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<string>? databaseNames,
        ServerClock? serverClock = null, int newestPerEvent = DefaultTraceCountText.NewestPerEvent) =>
        ReadDefaultTraceEventsAsync(serverId, hoursBack, fromDate, toDate, databaseNames, asOfUtc: null, serverClock, newestPerEvent);

    private async Task<DefaultTraceEventPage> ReadDefaultTraceEventsAsync(
        int serverId, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<string>? databaseNames,
        DateTime? asOfUtc, ServerClock? serverClock, int? newestPerEvent)
    {
        using var _q = TimeQuery("GetDefaultTraceEventsAsync", "v_default_trace_events significant-set read");
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* Default Trace event_time is server-LOCAL. The exact window is UTC (fromDate/toDate arrive as naive
           UTC, #4766; a preset is anchored on UTC), and the SQL only
           pre-filters on the server-local bounds of that window widened by an hour on each side, which is
           enough to cover a daylight-saving change inside the span. Each row is then converted to UTC through
           the same clock and held to the exact window below (#4766). Bind db filter params immediately after
           the 3 fixed params ($4+), then the cut names and times. */
        var clock = serverClock ?? ServerTimeHelper.ActiveServerClock;
        DateTime windowStartUtc;
        DateTime windowEndUtc;
        if (fromDate.HasValue && toDate.HasValue)
        {
            windowStartUtc = fromDate.Value;
            windowEndUtc = toDate.Value;
        }
        else
        {
            windowEndUtc = asOfUtc ?? DateTime.UtcNow;
            windowStartUtc = windowEndUtc.AddHours(-hoursBack);
        }

        var startTime = clock.ToServerLocal(windowStartUtc).AddHours(-1);
        var endTime = clock.ToServerLocal(windowEndUtc).AddHours(1);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var cuts = newestPerEvent is { } newest
            ? await ReadDefaultTraceCutsAsync(connection, serverId, startTime, clock.ToServerLocal(windowStartUtc), clock.ToServerLocal(windowEndUtc), dbClause, dbValues, newest)
            : [];
        var firstCutParameter = 4 + dbValues.Count;
        var cutClause = string.Concat(cuts.Select((_, i) =>
            $"\nAND   NOT (event_name IS NOT DISTINCT FROM ${firstCutParameter + (2 * i)} AND event_time < ${firstCutParameter + (2 * i) + 1})"));

        /* #5644 W6: DISTINCT drops the stored copies of one event (the Begin and Commit rows of a DDL that an older
           build kept, and an event re-stored by the datetime watermark round trip): a copy repeats every column
           selected here INCLUDING event_sequence. Two real events with identical columns (the same DBCC or audit event
           from one spid in one 3.33 ms tick) carry different sequences and both stay; a row stored before the column
           existed has a NULL sequence, which DISTINCT keeps as the column-only key. filename and event_class are
           selected for the same reason as the MCP reader and the viewer key on them (the grid does not show them): two
           Data File Auto Grow rows for different files in one tick are two events. */
        command.CommandText = @"
SELECT DISTINCT
    event_time,
    event_name,
    database_name,
    object_name,
    login_name,
    host_name,
    application_name,
    spid,
    duration_us,
    integer_data,
    severity,
    error_number,
    text_data,
    filename,
    event_class,
    event_sequence
FROM v_default_trace_events
WHERE server_id = $1
AND   event_time >= $2
AND   event_time <= $3" + dbClause + cutClause + @"
ORDER BY event_time DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var cut in cuts)
        {
            command.Parameters.Add(new DuckDBParameter { Value = cut.EventName });
            command.Parameters.Add(new DuckDBParameter { Value = cut.CompleteSince });
        }

        var rows = new List<DefaultTraceEventRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* De-skew server-local StartTime -> naive-UTC so the row shares the system_health rows' UTC frame. Per row,
               through the clock: the offset in force at the row's own date, not the newest one (#4766). The SQL
               window is only a pre-filter, so the exact UTC window is applied here. */
            var eventTimeUtc = reader.IsDBNull(0) ? (DateTime?)null : clock.ToUtc(reader.GetDateTime(0));
            if (eventTimeUtc is { } convertedUtc && (convertedUtc <= windowStartUtc || convertedUtc > windowEndUtc))
                continue;
            var eventName = reader.IsDBNull(1) ? null : reader.GetString(1);
            var severity = reader.IsDBNull(10) ? (int?)null : reader.GetInt32(10);

            if (!DefaultTraceEventSignificance.IsSignificant(eventName, severity))
                continue;

            rows.Add(new DefaultTraceEventRow(
                eventTimeUtc,
                DefaultTraceEventSignificance.Classify(eventName),
                eventName,
                reader.IsDBNull(2) ? null : reader.GetString(2),   /* database_name */
                reader.IsDBNull(3) ? null : reader.GetString(3),   /* object_name */
                reader.IsDBNull(4) ? null : reader.GetString(4),   /* login_name */
                reader.IsDBNull(5) ? null : reader.GetString(5),   /* host_name */
                reader.IsDBNull(6) ? null : reader.GetString(6),   /* application_name */
                reader.IsDBNull(7) ? (int?)null : reader.GetInt32(7),   /* spid */
                reader.IsDBNull(8) ? (long?)null : reader.GetInt64(8),  /* duration_us */
                reader.IsDBNull(9) ? (long?)null : reader.GetInt64(9),  /* integer_data */
                severity,
                reader.IsDBNull(11) ? (int?)null : reader.GetInt32(11), /* error_number */
                reader.IsDBNull(12) ? null : reader.GetString(12),      /* text_data */
                reader.IsDBNull(13) ? null : reader.GetString(13)));    /* filename */
        }

        /* A cut at or before the window's start leaves nothing of the window out. */
        return new DefaultTraceEventPage(rows, cuts
            .Select(c => new DefaultTraceEventCut(c.EventName, clock.ToUtc(c.CompleteSince), clock.ToUtc(c.First)))
            .Where(c => c.CompleteSinceUtc > windowStartUtc)
            .ToList());
    }

    /// <summary>
    /// The event names with an older event in the window than their <paramref name="newestPerEvent"/>-th newest one (#13918), with
    /// both times in server-local time. <paramref name="dbClause"/> numbers its parameters from $4.
    /// </summary>
    private static async Task<List<(string EventName, DateTime CompleteSince, DateTime First)>> ReadDefaultTraceCutsAsync(
        LockedConnection connection, int serverId, DateTime preFilterStart, DateTime windowStart, DateTime windowEnd,
        string dbClause, List<object> dbValues, int newestPerEvent)
    {
        var next = 4 + dbValues.Count;
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT
    event_name,
    MIN(event_time) FILTER (WHERE newest_rank = ${next}) AS complete_since,
    MIN(event_time) FILTER (WHERE event_time > ${next + 1}) AS first_time
FROM
(
    SELECT
        event_name,
        event_time,
        ROW_NUMBER() OVER (PARTITION BY event_name ORDER BY event_time DESC) AS newest_rank
    FROM v_default_trace_events
    WHERE server_id = $1
    AND   event_time >= $2
    AND   event_time <= $3
    AND   event_name IS NOT NULL
    AND   (event_name <> 'ErrorLog' OR severity IS NULL OR severity >= {DefaultTraceEventSignificance.SevereErrorLogMinSeverity}){dbClause}
) AS ranked
GROUP BY event_name
HAVING first_time < complete_since";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = preFilterStart });
        command.Parameters.Add(new DuckDBParameter { Value = windowEnd });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = newestPerEvent });
        command.Parameters.Add(new DuckDBParameter { Value = windowStart });

        var cuts = new List<(string EventName, DateTime CompleteSince, DateTime First)>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            cuts.Add((reader.GetString(0), reader.GetDateTime(1), reader.GetDateTime(2)));

        return cuts;
    }
}

/// <summary>The Default Trace grid's events, and the kinds of event whose older ones are left out (#13918).</summary>
public sealed record DefaultTraceEventPage(List<DefaultTraceEventRow> Rows, IReadOnlyList<DefaultTraceEventCut> Cuts);
