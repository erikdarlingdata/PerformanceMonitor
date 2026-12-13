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
    /// A time converted from a STORED server wall clock (the Default Trace <c>StartTime</c>), as the plain wall time in
    /// the same zone <see cref="Local"/> uses (#4766). <see cref="ServerClock.ToUtc"/> maps both passes of a repeated
    /// local hour to the first, so the instant cannot say which pass the event was in; appending the offset would print
    /// the first pass's for an event that ran in the second. Every other time reads as <see cref="Local"/> does.
    /// </summary>
    public static string StoredWallClock(DateTime? utc) => utc.HasValue
        ? DisplayZone.ToDisplay(utc.Value, ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, ServerTimeHelper.ActiveServerClock))
            .ToString("yyyy-MM-dd HH:mm:ss")
        : "";
}

/// <summary>One scheduler-monitor utilization sample (Scheduler Issues sub-tab), flagged the way sp_HealthParser flags this section: SQL CPU pinned, other-process CPU high, or memory utilization low.</summary>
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
}

/// <summary>
/// One severe-error row (Severe Errors sub-tab). Mirrors sp_HealthParser's <c>*_SevereErrors</c>.
/// <see cref="DatabaseName"/> is resolved from the store's collected database_id -> database_name history, the name the id carried at
/// the error's time (see <see cref="DatabaseNameHistory"/>, #5373) — the pure shred left it null.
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
    public long? NewTarget => record.NewTarget;
    public long? Overall => record.Overall;
    public long? Rate => record.Rate;
    public long? CurrentlyPredicated => record.CurrentlyPredicated;
    public long? CurrentlyAllocated => record.CurrentlyAllocated;
    public long? PreviouslyAllocated => record.PreviouslyAllocated;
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
/// One significant Default Trace event (the Default Trace sub-tab) — the always-on server events no DMV
/// captures (file auto-grow/shrink stalls, severe ErrorLog writes, schema DDL, security audits, Server
/// Memory Change), classified via the shared <see cref="DefaultTraceEventSignificance.Classify"/>. Unlike
/// the system_health rows (whose event_time is the UTC XE @timestamp), the Default Trace StartTime is the
/// monitored server's LOCAL wall clock, so <see cref="LocalDataService.GetDefaultTraceEventsAsync"/> de-skews
/// it to naive-UTC BEFORE this row, so <see cref="EventTimeLocal"/> sorts consistently with every other System Events
/// grid. It renders through <see cref="SystemEventRowFormat.StoredWallClock"/>, not <see cref="SystemEventRowFormat.Local"/>:
/// the wall time is stored, so an event in the repeated autumn hour cannot say which pass it was in and never takes an
/// offset (#4766).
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
    /// Raw event_xml for one XE event type over the tab window, newest first, from the v_system_health_events
    /// archive view (hot UNION parquet). The System Events reads window on <c>event_time</c> (the XE
    /// <c>@timestamp</c> — the event's real time, which for the ring-buffer categories can lag when it was
    /// collected), not <c>collection_time</c>, so "last 24 hours" means events that happened in the last 24
    /// hours. The XE @timestamp is naive-UTC, so the UTC bounds from GetTimeRange line up.
    /// </summary>
    private async Task<List<string>> ReadSystemHealthEventXmlAsync(
        int serverId, DateTime startUtc, DateTime endUtc, string eventType)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT
    event_xml
FROM " + StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL") + @" AS ev
ORDER BY event_time DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        command.Parameters.Add(new DuckDBParameter { Value = eventType });

        var xmls = new List<string>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            xmls.Add(reader.GetString(0));

        return xmls;
    }

    // ── Scheduler Issues ──

    /// <summary>Significant scheduler-monitor warnings (WARNING status) for the window, newest first.</summary>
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
    /// Significant severe errors (severity &gt;= 19, excluding the benign connection-reset numbers) for the
    /// window, newest first, with database_id resolved to a name from the collected mapping. #1319: severe
    /// errors have no database_name column (the DB is resolved in C# from the event's database_id via the
    /// collected id -> name map), so the global database filter is applied client-side on the resolved name.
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
    /// <see cref="SystemHealthSignificance.SignificantBrokerRecords"/> keeps and counts nothing; the read that also reports what the gate
    /// left out is <see cref="GetMemoryBrokerWithCountsAsync"/>.
    /// </summary>
    public async Task<List<MemoryBrokerRow>> GetMemoryBrokerAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetMemoryBrokerAsync", "v_system_health_events memory_broker shred");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var xmls = await ReadSystemHealthEventXmlAsync(serverId, startTime, endTime, SystemHealthParser.MemoryBrokerEvent);
        return SystemHealthSignificance.SignificantBrokerRecords(xmls).Select(r => new MemoryBrokerRow(r)).ToList();
    }

    /// <summary>
    /// The significant memory-broker rows plus how many broker events of each notification value (STABLE, GROW, SHRINK) the
    /// window held before the gate (#7466), so the MCP read can show what the gate filtered out. One read of the window.
    /// <c>RawEventCount</c> is the number of stored broker events read, parsed or not, which is what the empty reply's
    /// <c>events_in_window</c> counts and what Darling reports, so a broker XML that fails to shred cannot make the two paths differ.
    /// <para>#11244: <paramref name="limit"/> is the number of rows the caller shows. <c>Rows</c> holds at most that many (the newest), and
    /// <c>SignificantCount</c> is every SHRINK row the window held, which is what <c>event_count</c> reports. Null returns every row.</para>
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
    /// #11244: the broker events of a window as <see cref="GetMemoryBrokerWithCountsAsync"/> needs them. Every statement of the read runs in one
    /// transaction, so the copies probe and the statements that follow it read one snapshot: a collector run that stores a copy of an event of the
    /// window between them cannot make the probe say no copy exists and the statements then read one. The transaction holds no lock of its own,
    /// and the connection (with the store's read lock) is held for the same statements as without it. The answer is the notification count of
    /// every plain event (SHRINK too) and the XML, newest first, of each event that is not plain and of the newest <paramref name="limit"/> plain
    /// SHRINK events (all of them when null), flagged as plain SHRINK; see <see cref="ReadBrokerEventsInSnapshotAsync"/>.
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
    /// The statements of <see cref="ReadBrokerEventsForCountingAsync"/>. A no-XML probe asks whether any (server, event time) of the window holds
    /// two rows. An identity group of the copies rule is inside its (server, event time) group, so when none does the rule can drop nothing.
    /// <para>With a possible copy, one statement reads the window through the copies rule (<see cref="StoredEventCopies.SystemHealthEvents"/>),
    /// so a stored copy is counted once, and takes an event's notification from its stored column when the row has one.</para>
    /// <para>With no <c>plain_notification</c> column in the view (a store whose column add failed, which the next start retries), the catalog read
    /// says so once at the top of the snapshot, the window's rows get a NULL column, and the one statement reads the whole window: through the
    /// copies rule when the probe found a copy, over the view's rows otherwise.</para>
    /// <para>With none, the rows are read by what they store. A row with a notification value in <c>plain_notification</c> is counted by it with no read
    /// of its XML; the XML of the newest <paramref name="limit"/> of those that are SHRINK comes from a top-N. A row the collector marked with
    /// <see cref="SystemHealthSignificance.NoStoredPlainNotification"/> has no plain notification, so its XML comes back to be shredded, as the
    /// statement returns it for an event that is not plain. A row with a NULL column (written by a build that did not keep it, or an archived file
    /// without the column) goes through that statement, which reads its XML.</para>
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
    /// One statement over <paramref name="events"/>, a relation of the window's stored events (the copies rule's, or the view's rows). The notification
    /// of each is its stored column when the row has one (a sentinel is no notification), and otherwise it is read in the store: with instr and substr
    /// when the first notification node is directly followed by &lt;value&gt; (in a plain event the value holds no '&lt;', so it ends at the first '&lt;'
    /// after it, which is the value the pattern's leftmost match captures), and through the pattern for any other first node (a type element before the
    /// value, an empty value). The pattern still decides which events are plain. A materialized CTE keeps the XML only of an event that is not plain,
    /// has no notification node or is SHRINK. The counted branch groups every event, so the group with no notification (NULL) is skipped: those events
    /// come back as XML rows. Evaluating the notification once per event, over the unfiltered CTE, is what the grouping buys.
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
    /// The same shred as <see cref="GetSignificantWaitsAsync"/>, plus the number of wait_info events that
    /// were CAPTURED in the window before the significance gate ran.
    /// <para>The count is what lets an empty answer say which nothing it is. Zero significant waits out of a
    /// hundred captured events is a healthy server; zero out of zero is a blind one, and the surviving rows
    /// alone cannot tell them apart. Returned from the one read rather than recovered by a second COUNT, so
    /// the two numbers can never describe different windows. Darling gets the same count for free from its
    /// own reader.</para>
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
    /// The newest <c>collection_time</c> at which the system_health collector stored ANY event for this
    /// server - the source witness every one of the nine parse-on-read MCP tools publishes (#3541 A12,
    /// contract rule 5: zero is a measurement). Null when nothing has ever been stored.
    /// <para>The witness is the events view itself, NOT <c>collection_log</c>: the log records a success for
    /// a run that read a dead <c>system_health</c> session and stored nothing, which is exactly the shape
    /// being mis-reported, whereas a stored event is proof the session was alive and the collector reached
    /// it. Windowless and type-less on purpose - it answers "has this server's ring buffer ever been read
    /// into the store"; the type-scoped question is <see cref="GetLastSystemHealthCaptureOfTypeAsync"/>.
    /// Reads <c>v_system_health_events</c>, the SAME rows <see cref="ReadSystemHealthEventXmlAsync"/>
    /// reads, so it cannot report a source as observed for rows the read itself can never see. It reads them
    /// directly, not through <see cref="StoredEventCopies"/>: a batch that stored only copies of events already
    /// held still read the session, so its collection_time is a true capture. Darling twin:
    /// <c>DarlingSystemHealthReader.GetLastCaptureAsync</c>; the two must stay in step so a user moving
    /// between the SKUs is not told a different story about the same state.</para>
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
    /// The newest <c>collection_time</c> at which an event of ONE type was stored for this server - the
    /// type-scoped half of the witness, run only when a window came back with no events of that type.
    /// <para>Separates "this category has fired before, the window is quiet" (widen) from "this category
    /// has never fired here while the session IS being read" - which for a rare category (a memory-node
    /// OOM, a severe error) is the healthy measurement rather than a blind spot. Succeeds the #2484
    /// <c>HasAnySystemHealthEventOfTypeAsync</c> yes/no probe, which could not say WHEN. Darling twin:
    /// <c>DarlingSystemHealthReader.GetLastCaptureOfTypeAsync</c>. Reads the rows directly, not through
    /// <see cref="StoredEventCopies"/>, for the same reason as <see cref="GetLastSystemHealthCaptureAsync"/>.</para>
    /// </summary>
    public async Task<DateTime?> GetLastSystemHealthCaptureOfTypeAsync(int serverId, string eventType)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT MAX(collection_time)
FROM v_system_health_events
WHERE server_id = $1
AND   event_type = $2
AND   event_xml IS NOT NULL";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = eventType });
        return await command.ExecuteScalarAsync() is DateTime stamp ? stamp : null;
    }

    /// <summary>
    /// #6441: the note the collector's NEWEST run left, when that run succeeded (null otherwise). A truncated ring buffer
    /// is recorded only there (<see cref="PerformanceMonitor.Common.RingBufferTruncationNote"/>): the run is SUCCESS,
    /// usually with 0 rows. Darling twin: <c>DarlingSystemHealthReader.GetLatestRunNoteAsync</c>.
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
    /// #6827: the truncated ring-buffer runs of the collector that read one read's window (inclusive, naive UTC): how many,
    /// the first and last run time, and the note of the newest one. A window is blind if ANY run that read it was truncated,
    /// however clean the run at its end, and a clean past window is not made blind by today's run. Those runs are the ones
    /// inside the window PLUS the first SUCCESS run after its end: a truncated run hides events, and the hidden ones can
    /// fall in the window's last minutes. A live read has no run after its end. Null when no run that read the window logged a truncated ring buffer. Only SUCCESS runs count, as in <see cref="GetLatestCollectorRunNoteAsync"/>.
    /// <para>The SQL pattern is only a pre-filter, built from <see cref="PerformanceMonitor.Common.RingBufferTruncationNote.TruncatedLabel"/>
    /// (a substring with a value above zero, looser than <see cref="PerformanceMonitor.Common.RingBufferTruncationNote.TryParse"/>),
    /// so <c>TruncatedStretch.FromRuns</c> decides every returned row by TryParse.</para>
    /// Darling twin: <c>DarlingSystemHealthReader.GetTruncatedRunsInWindowAsync</c>.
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
    /// #8146: the ring-buffer-loss runs of the collector that read one read's window (inclusive, naive UTC), summed: the same
    /// window rule as <see cref="GetTruncatedCollectorRunsInWindowAsync"/> (SUCCESS runs inside the window plus the first
    /// SUCCESS run after its end, because the loss a run measures is the span BEFORE it ran). The SQL pattern is only a
    /// pre-filter built from the <c>RingBufferLossNote</c> labels, so <c>LossWindow.FromRuns</c> decides every returned row.
    /// Null when no run that read the window logged lost events. Darling twin: <c>DarlingSystemHealthReader.GetLossRunsInWindowAsync</c>.
    /// </summary>
    public async Task<PerformanceMonitor.Common.RingBufferLossNote.LossWindow?> GetLossRunsInWindowAsync(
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
AND   regexp_matches(cl.error_message, '({PerformanceMonitor.Common.RingBufferLossNote.EvictedLabel}|{PerformanceMonitor.Common.RingBufferLossNote.DroppedLabel}|{PerformanceMonitor.Common.RingBufferLossNote.UnknownLabel})=0*[1-9]')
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

    /// <summary>
    /// How many raw events of one type the window held BEFORE any shred or significance gate - the count that
    /// lets a zero-row answer say "captured and gated out" (healthy) rather than "nothing here" (#3541 A12).
    /// <para>Run only on the empty path, and over the SAME window arithmetic the typed readers use
    /// (<see cref="GetTimeRange"/> with the MCP anchor), so the count describes the rows the read just
    /// looked at and not a neighbouring window. Darling gets this number for free from its shared collect
    /// step; Lite's typed readers return only the surviving rows, so the count is a second, bounded read.</para>
    /// </summary>
    public async Task<int> CountSystemHealthEventsAsync(int serverId, string eventType, int hoursBack = 24, DateTime? asOfUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate: null, toDate: null, asOfUtc);

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT COUNT(*)
FROM " + StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL") + @" AS ev";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = eventType });
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    // ── CPU Tasks ──

    /// <summary>
    /// Significant CPU-task warnings (QUERY_PROCESSING state WARNING with pendingTasks &gt;= 10) for the
    /// window, newest first. Reads the same sp_server_diagnostics feed as Memory Conditions / I/O Issues;
    /// only the QUERY_PROCESSING component yields a record.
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
    /// Significant potential-IO issues (IO_SUBSYSTEM state WARNING) for the window, newest first. Each event
    /// can carry several pending-request files, so the shred fans out to one row per file (durations summed);
    /// only the IO_SUBSYSTEM component yields records.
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
    /// Every SYSTEM-component health snapshot for the window, oldest first (time-series order for the charts).
    /// Reads the same sp_server_diagnostics feed as Memory Conditions / CPU Tasks / I/O Issues; only the
    /// SYSTEM component yields a record. Unlike the grid categories this applies NO significance filter — the
    /// Corruption Events + Contention Events chart sub-tabs plot every collected snapshot's counters over
    /// time, so this returns them all (records with no event time can't sit on a time axis and are dropped).
    /// Both chart sub-tabs read this one list and select their own columns.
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
    /// The database_id -> database_name history the Severe Errors resolve against (#5373): the name each id carried at
    /// the errors' own time, not the newest name per id (SQL Server reuses a dropped database's id, so the latest map
    /// names the wrong database for an old error). Read from the collected size-stats snapshots
    /// (database_size_stats is the only collected table carrying BOTH database_id and database_name for every online
    /// DB), limited to the errors' time range, in one query. Darling twin: <c>DatabaseNameHistoryReader.Sql</c>.
    /// <para><c>floor_snap</c> is the newest snapshot at or before the first error, <c>snap</c> every snapshot from
    /// there to the last error, and <c>runs</c> keeps the rows where an id's name differs from its previous snapshot
    /// (ties on one instant break by name, so the result is fixed). The floor snapshot is server-wide, so an id missing
    /// from it (an offline, suspect or excluded database is not collected) gets <c>before_floor</c>: its newest row
    /// before the floor, one pass for every such id. The last arm covers an id with no row up to the last error: its
    /// oldest row after it, also one pass. Both extra arms look at most <see cref="DatabaseNameHistory.LookbackDays"/>
    /// days (back from the floor, forward from the last error), and the newest-name read the last that many days from now,
    /// so an id that is never collected cannot make a refresh scan the whole history; the larger name in ordinal order
    /// wins when one id has two names at one instant, in every arm. An error with no time is named by its id's newest
    /// name, one more read made only when such an error is shown. The ids are ints and go in as literals, because DuckDB takes no
    /// array parameter through this driver.</para>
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
    /// Significant Default Trace events for the window, newest first, from the v_default_trace_events archive
    /// view. The Default Trace StartTime is the monitored server's LOCAL wall clock (ft.StartTime, stored
    /// raw), so this takes the window as exact UTC (a custom range arrives that way, #4766), uses the
    /// server-local bounds of that window, widened by an hour on each side, only as a SQL pre-filter via the
    /// server's clock, converts each row's
    /// event_time to naive-UTC with the clock at the row's own date, and keeps only the rows inside the exact
    /// UTC window, all BEFORE the row VM, so the returned timestamps share
    /// the same UTC frame as the system_health rows and render/sort consistently on the tab. #1319: the
    /// global database filter is pushed into SQL on <c>database_name</c>. The ErrorLog severity gate is
    /// applied on read via the shared <see cref="DefaultTraceEventSignificance"/>.
    /// </summary>
    /// <param name="serverClock">
    /// <paramref name="serverId"/>'s OWN clock (#4766): its time zone where one was collected, else its fixed
    /// offset. <c>null</c> means "use the desktop UI's selected-tab clock"
    /// (<see cref="ServerTimeHelper.ActiveServerClock"/>); see <see cref="LocalDataService.GetCpuUtilizationAsync"/>
    /// for why a caller that picks its own <paramref name="serverId"/> must not take that default.
    /// The window is already exact UTC, so the clock does two jobs only: the SQL windows on the server-local
    /// bounds of that span widened by one hour on each side (a pre-filter), and each returned row is converted
    /// to UTC through it, so a row on the far side of a daylight-saving change is not an hour off; the exact UTC
    /// window is then applied to the converted rows. A skipped local hour moves forward by the gap and a
    /// repeated one reads as its first occurrence (<see cref="ServerClock.ToUtc"/>), so no row throws.
    /// </param>
    public async Task<List<DefaultTraceEventRow>> GetDefaultTraceEventsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, ServerClock? serverClock = null)
    {
        using var _q = TimeQuery("GetDefaultTraceEventsAsync", "v_default_trace_events significant-set read");
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* Default Trace event_time is server-LOCAL. The exact window is UTC (fromDate/toDate arrive as naive
           UTC, #4766; a preset is anchored on UTC), and the SQL only
           pre-filters on the server-local bounds of that window widened by an hour on each side, which is
           enough to cover a daylight-saving change inside the span. Each row is then converted to UTC through
           the same clock and held to the exact window below (#4766). Bind db filter params immediately after
           the 3 fixed params ($4+). */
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
AND   event_time <= $3" + dbClause + @"
ORDER BY event_time DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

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

        return rows;
    }
}
