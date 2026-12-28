/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/*
 * System Events tab reads (system_health parity, Stage 2b). Each warning category is a parse-on-read
 * shred: the data service fetches the raw event_xml for one XE event type over the tab window from
 * v_system_health_events, hands each blob to the Common SystemHealthParser (Stage 2a) to shred into the
 * category record, then keeps only the SIGNIFICANT rows via SystemEventSignificance (Stage 2b,
 * sp_HealthParser's per-category WHERE predicates). Three categories (Memory Conditions, CPU Tasks, I/O
 * Issues) share the single sp_server_diagnostics_component_result feed and split on the event's component.
 * No persisted parsed tables — the raw table + the parser are the whole pipeline. The XML shred is
 * CPU-bound, so it runs off the UI thread (Task.Run), mirroring the deadlock-graph parse.
 *
 * The row view-models below are flat projections of the Common records (all shredded columns preserved,
 * so the grids faithfully match sp_HealthParser's per-category table shape) plus an EventTimeLocal
 * display string — the machine-local render of the event's naive-UTC XE @timestamp, via the same
 * ViewerTimeHelper.FormatForDisplay the deadlock / blocked-process grids use (a Default Trace row is a
 * stored server wall clock instead, so it renders the bare wall time through
 * SystemEventRowFormat.StoredWallClock and never takes the repeated-hour offset, #4766). Only SevereError
 * adds a resolved DatabaseName (see DatabaseNameHistory).
 */

/// <summary>Shared machine-local render of a naive-UTC event timestamp for the System Events grids.</summary>
internal static class SystemEventRowFormat
{
    /// <summary>
    /// A stored server wall clock converted to UTC (Default Trace <c>StartTime</c>, #4766), printed with no offset.
    /// <see cref="ServerClock.ToUtc"/> maps both passes of a repeated hour to the first, so an offset could be wrong.
    /// Keep it before <see cref="Local"/>: the wrapper census reads a wrapper's body up to the next signature.
    /// </summary>
    public static string StoredWallClock(DateTime? utc) =>
        utc.HasValue ? ViewerTimeHelper.ForDisplay(utc.Value).ToString("yyyy-MM-dd HH:mm:ss") : "";

    /// <summary>A REAL instant (the system_health XE <c>@timestamp</c> is UTC): the text
    /// <see cref="ViewerTimeHelper.FormatForDisplay(DateTime, string)"/> words, so the two passes of the repeated autumn
    /// hour differ by their UTC offsets.</summary>
    public static string Local(DateTime? utc) =>
        utc is { } t ? ViewerTimeHelper.FormatForDisplay(t, "yyyy-MM-dd HH:mm:ss") : "";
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
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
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
}

/// <summary>
/// One severe-error row (Severe Errors sub-tab), mirroring <c>*_SevereErrors</c>. <see cref="DatabaseName"/> is the name the database_id carried
/// at the error's time, from the store's collected history (<see cref="DatabaseNameHistory"/>, #5373).
/// </summary>
public sealed class SevereErrorRow(SevereErrorRecord record, string databaseName)
{
    public string EventTimeLocal => SystemEventRowFormat.Local(record.EventTime);
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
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
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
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
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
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
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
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
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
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
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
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
    /// <summary>Raw naive-UTC event time (the XE @timestamp): the instant <see cref="EventTimeLocal"/> is formatted from. The Event Time column sorts by it, so the grid orders by time and not by that text.</summary>
    public DateTime? EventTime => record.EventTime;
    public string? State => record.State;
    public long? IoLatchTimeouts => record.IoLatchTimeouts;
    public long? IntervalLongIos => record.IntervalLongIos;
    public long? TotalLongIos => record.TotalLongIos;
    public long? LongestPendingRequestsDurationMs => record.LongestPendingRequestsDurationMs;
    public string? LongestPendingRequestsFilePath => record.LongestPendingRequestsFilePath;
}

/// <summary>
/// One significant Default Trace event, classified by <see cref="SystemEventSignificance.ClassifyDefaultTraceEvent"/>.
/// StartTime is the server's local wall clock. <see cref="ViewerDataService.GetDefaultTraceEventsAsync"/> converts it to
/// UTC with <see cref="ServerClock"/> (#4766). It renders through <see cref="SystemEventRowFormat.StoredWallClock"/>,
/// not <see cref="SystemEventRowFormat.Local"/>: a time in the repeated autumn hour takes no offset.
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
        string? textData)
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
        /* Duration (ms) is meaningful for the auto-grow/shrink stalls; growth (MB) is the 8-KB page count on
           those (IntegerData) converted, and only meaningful for that category. */
        DurationMs = durationUs.HasValue ? durationUs.Value / 1000.0m : (decimal?)null;
        GrowthMb = category == DefaultTraceEventCategory.AutoGrowShrink && integerData.HasValue
            ? integerData.Value * 8.0m / 1024.0m
            : (decimal?)null;
        Severity = severity;
        ErrorNumber = errorNumber;
        TextData = textData;
    }

    /// <summary>The event's naive-UTC time (Kind Unspecified), converted from the server's own clock.</summary>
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
    public decimal? DurationMs { get; }
    public decimal? GrowthMb { get; }
    public int? Severity { get; }
    public int? ErrorNumber { get; }
    public string? TextData { get; }
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// Raw event_xml for one XE event type, newest first, windowed on <c>event_time</c> (UTC), not <c>collection_time</c>.
    /// $1 server_id, $2/$3 window (naive UTC), $4 event_type, $5 the <see cref="EventWindowFloor"/> for $2. It lets the
    /// planner skip hypertable chunks on <c>collection_time</c> (#4229) and drops no row: events are collected after they happen.
    /// </summary>
    public const string SystemHealthEventsByTypeSql = """
        SELECT
            event_xml
        FROM v_system_health_events
        WHERE server_id = $1
        AND   event_time > $2
        AND   event_time <= $3
        AND   event_type = ANY($4)
        AND   event_xml IS NOT NULL
        AND   collection_time >= $5
        ORDER BY event_time DESC
        """;

    /// <summary>The five System Events parameters ($1 server_id, $2/$3 naive-UTC window, $4 XE event_type,
    /// $5 the <see cref="EventWindowFloor"/> for $2).</summary>
    private static void AddSystemEventParameters(NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc, string eventType)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = SystemHealthParser.StoredTypes(eventType) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
    }

    /// <summary>Reads the raw event_xml blobs for one XE event type over the window.</summary>
    private async Task<List<string>> ReadSystemHealthEventXmlAsync(
        int serverId, DateTime startUtc, DateTime endUtc, string eventType, CancellationToken cancellationToken)
    {
        var xmls = new List<string>();

        await using var command = _dataSource.CreateCommand(SystemHealthEventsByTypeSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddSystemEventParameters(command, serverId, startUtc, endUtc, eventType);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
            xmls.Add(reader.GetString(0));

        return xmls;
    }

    // ── Scheduler Issues ──

    /// <summary>Scheduler problem events and the utilization samples <see cref="SystemEventSignificance"/> finds significant, for the window, newest first.</summary>
    public async Task<List<SchedulerIssueRow>> GetSchedulerIssuesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.SchedulerMonitorEvent, cancellationToken);
        /* #7688: SQL Server on Linux reports idle as 0, so Other-Process CPU (100 - SQL - idle) would read 100 minus the SQL figure
           on every minute and pass the significance test. Both figures are cleared before the test and the grid shows a blank. */
        var hostOs = await GetHostOsVersionAsync(serverId, cancellationToken);

        return await Task.Run(() =>
        {
            var rows = new List<SchedulerIssueRow>();
            foreach (var xml in xmls)
            {
                var parsed = SystemHealthParser.ParseSchedulerIssue(xml);
                var record = parsed is null ? null : SystemHealthHostCpu.Apply(parsed, hostOs);
                if (record != null && SystemEventSignificance.IsSignificant(record))
                    rows.Add(new SchedulerIssueRow(record));
            }
            return rows;
        }, cancellationToken);
    }

    // ── Severe Errors ──

    /// <summary>
    /// Significant severe errors (severity &gt;= 19, excluding the benign connection-reset numbers) for
    /// the window, newest first, with database_id resolved to a name from the collected mapping.
    /// </summary>
    public async Task<List<SevereErrorRow>> GetSevereErrorsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.ErrorReportedEvent, cancellationToken);

        var records = await Task.Run(() =>
        {
            var parsed = new List<SevereErrorRecord>();
            foreach (var xml in xmls)
            {
                var record = SystemHealthParser.ParseSevereError(xml);
                if (record != null && SystemEventSignificance.IsSignificant(record))
                    parsed.Add(record);
            }
            return parsed;
        }, cancellationToken);

        /* #5373: each error is named by what its database_id carried at the error's own time (the collected
           database-size snapshots), not by the server's latest name for the id: SQL Server reuses a dropped
           database's id. */
        var names = await DatabaseNameHistoryReader.ReadAsync(
            _dataSource, serverId, records.Select(r => (r.DatabaseId, r.EventTime)),
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

        /* #1319 database filter: severe_errors has no database_name column (the DB is resolved in C# from the
           event's database_id), so the filter is applied client-side on the resolved name. A null/empty
           selection leaves every row (today's behavior). #5244: it matches on the SAME per-error name the rows
           show (names.Resolve, #5373), ordinal, and an id the history never saw or an error with no database
           context is in no chosen database, as in the Darling MCP tool and Lite. */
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
    public async Task<List<MemoryConditionsRow>> GetMemoryConditionsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.SpServerDiagnosticsEvent, cancellationToken);

        return await Task.Run(() =>
        {
            var rows = new List<MemoryConditionsRow>();
            foreach (var xml in xmls)
            {
                // Only the RESOURCE component yields a record; other sp_server_diagnostics components parse to null.
                var record = SystemHealthParser.ParseMemoryConditions(xml);
                if (record != null && SystemEventSignificance.IsSignificant(record))
                    rows.Add(new MemoryConditionsRow(record));
            }
            return rows;
        }, cancellationToken);
    }

    // ── Memory Broker ──

    /// <summary>Significant memory-broker ratio changes (SHRINK, #7466) for the window, newest first.</summary>
    public async Task<List<MemoryBrokerRow>> GetMemoryBrokerAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.MemoryBrokerEvent, cancellationToken);

        return await Task.Run(
            () => SystemEventSignificance.SignificantBrokerRecords(xmls).Select(r => new MemoryBrokerRow(r)).ToList(),
            cancellationToken);
    }

    // ── Memory Node OOM ──

    /// <summary>Every memory-node OOM for the window, newest first (this category is never filtered).</summary>
    public async Task<List<MemoryNodeOomRow>> GetMemoryNodeOomAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.MemoryNodeOomEvent, cancellationToken);

        return await Task.Run(() =>
        {
            var rows = new List<MemoryNodeOomRow>();
            foreach (var xml in xmls)
            {
                var record = SystemHealthParser.ParseMemoryNodeOom(xml);
                if (record != null && SystemEventSignificance.IsSignificant(record))
                    rows.Add(new MemoryNodeOomRow(record));
            }
            return rows;
        }, cancellationToken);
    }

    // ── Significant Waits ──

    /// <summary>
    /// Significant individual waits (real session, non-BACKUP statement, duration &gt;= 500 ms, wait type
    /// not on the idle-wait ignore list) for the window, newest first.
    /// </summary>
    public async Task<List<SignificantWaitRow>> GetSignificantWaitsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.WaitInfoEvent, cancellationToken);

        return await Task.Run(() =>
        {
            var rows = new List<SignificantWaitRow>();
            foreach (var xml in xmls)
            {
                var record = SystemHealthParser.ParseSignificantWait(xml);
                if (record != null && SystemEventSignificance.IsSignificant(record))
                    rows.Add(new SignificantWaitRow(record));
            }
            return rows;
        }, cancellationToken);
    }

    // ── CPU Tasks ──

    /// <summary>
    /// Significant CPU-task warnings (QUERY_PROCESSING state WARNING with pendingTasks &gt;= 10) for the window, newest first.
    /// Reads the sp_server_diagnostics feed shared with Memory Conditions / I/O Issues, and only the QUERY_PROCESSING component yields a record.
    /// </summary>
    public async Task<List<CpuTasksRow>> GetCpuTasksAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.SpServerDiagnosticsEvent, cancellationToken);

        return await Task.Run(() =>
        {
            var rows = new List<CpuTasksRow>();
            foreach (var xml in xmls)
            {
                // Only the QUERY_PROCESSING component yields a record; other sp_server_diagnostics components parse to null.
                var record = SystemHealthParser.ParseCpuTasks(xml);
                if (record != null && SystemEventSignificance.IsSignificant(record))
                    rows.Add(new CpuTasksRow(record));
            }
            return rows;
        }, cancellationToken);
    }

    // ── I/O Issues ──

    /// <summary>
    /// Significant potential-IO issues (IO_SUBSYSTEM state WARNING) for the window, newest first. An event can carry several pending-request files,
    /// so the shred fans out to one row per file (durations summed). Only the IO_SUBSYSTEM component yields records.
    /// </summary>
    public async Task<List<IoIssuesRow>> GetIoIssuesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.SpServerDiagnosticsEvent, cancellationToken);

        return await Task.Run(() =>
        {
            var rows = new List<IoIssuesRow>();
            foreach (var xml in xmls)
            {
                // A non-IO_SUBSYSTEM component (or an event with no pending request) shreds to no records.
                foreach (var record in SystemHealthParser.ParseIoIssues(xml))
                {
                    if (SystemEventSignificance.IsSignificant(record))
                        rows.Add(new IoIssuesRow(record));
                }
            }
            return rows;
        }, cancellationToken);
    }

    // ── System Health (Corruption + Contention counter charts) ──

    /// <summary>
    /// Every SYSTEM-component health snapshot for the window, oldest first (time-series order for the charts), from the sp_server_diagnostics feed.
    /// No significance filter: the Corruption Events and Contention Events tabs plot every collected snapshot's counters, so all are returned
    /// (records with no event time cannot sit on a time axis and are dropped). Both chart sub-tabs read this list and select their own columns.
    /// </summary>
    public async Task<List<SystemHealthRecord>> GetSystemHealthAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var xmls = await ReadSystemHealthEventXmlAsync(
            serverId, startUtc, endUtc, SystemHealthParser.SpServerDiagnosticsEvent, cancellationToken);

        var rows = await Task.Run(() =>
        {
            var records = new List<SystemHealthRecord>();
            foreach (var xml in xmls)
            {
                // Only the SYSTEM component yields a record; other sp_server_diagnostics components parse to null.
                var record = SystemHealthParser.ParseSystemHealth(xml);
                if (record != null && record.EventTime.HasValue)
                    records.Add(record);
            }
            records.Sort((a, b) => Nullable.Compare(a.EventTime, b.EventTime));
            return records;
        }, cancellationToken);

        /* #7416 item 1: SQL Server on Linux reports no usable host CPU, so System CPU is null there rather than a flat 100. */
        return SystemHealthHostCpu.Apply(rows, await GetHostOsVersionAsync(serverId, cancellationToken));
    }

    /// <summary>The newest stored host platform for the server, or null when none was ever stored (#7416 item 1). Twin of
    /// <c>DarlingSystemHealthReader.HostOsVersionSql</c> and Lite's <c>GetHostOsVersionAsync</c>.</summary>
    public async Task<string?> GetHostOsVersionAsync(int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(HostOsVersionSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        return await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) as string;
    }

    private const string HostOsVersionSql = """
        SELECT host_os_version
        FROM server_properties
        WHERE server_id = $1
        AND   host_os_version IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    // ── Default Trace (always-on server events; the Default Trace sub-tab) ──

    /// <summary>
    /// Significant Default Trace events, newest first, from the base <c>default_trace_events</c> table.
    /// <c>event_time</c> is server local time and returns raw: PostgreSQL <c>AT TIME ZONE</c> cannot resolve Windows zone ids,
    /// and one offset is an hour off across a DST change (#4766). So the SQL window is a pre-filter widened by an hour and
    /// C# keeps the rows inside [$2, $3] after converting.
    /// $1 server_id, $2/$3 window (naive UTC). $5 floors <c>collection_time</c> for chunk exclusion (#4229): real time is at most
    /// collection_time, so no row is lost.
    /// <para>An event name with more than $7 events up to $6 (the window's end, server local) is read from the time of its $7th
    /// newest one on (#13918). $8 is the window's start, server local. <c>cut_local</c> is that time and <c>first_local</c> the name's oldest event in the window, both
    /// NULL for a name that is whole.</para>
    /// <para>The 16 is <see cref="DefaultTraceEventSignificance.SevereErrorLogMinSeverity"/>, which a const string cannot hold.</para>
    /// </summary>
    public const string DefaultTraceEventsByWindowSql = """
        WITH svr AS MATERIALIZED (
            SELECT make_interval(mins => COALESCE((
                SELECT sp.utc_offset_minutes
                FROM server_properties AS sp
                WHERE sp.server_id = $1
                AND   sp.utc_offset_minutes IS NOT NULL
                ORDER BY sp.collection_time DESC
                LIMIT 1), 0)) AS shift
        ), noisy AS MATERIALIZED (
            SELECT
                dte.event_name,
                MIN(dte.event_time) FILTER (WHERE dte.event_time >= $8) AS first_time
            FROM default_trace_events AS dte
            WHERE dte.server_id = $1
            AND   dte.event_time >= $2 + (SELECT shift FROM svr) - interval '1 hour'
            AND   dte.event_time <= $6
            AND   ($4::text[] IS NULL OR dte.database_name = ANY($4))
            AND   dte.collection_time >= $5
            AND   (dte.event_name IS DISTINCT FROM 'ErrorLog' OR dte.severity IS NULL OR dte.severity >= 16)
            GROUP BY dte.event_name
            HAVING COUNT(*) > $7
        ), cut AS MATERIALIZED (
            SELECT n.event_name, n.first_time, c.event_time
            FROM noisy AS n
            CROSS JOIN LATERAL (
                SELECT dte.event_time
                FROM default_trace_events AS dte
                WHERE dte.server_id = $1
                AND   dte.event_name = n.event_name
                AND   dte.event_time >= $2 + (SELECT shift FROM svr) - interval '1 hour'
                AND   dte.event_time <= $6
                AND   ($4::text[] IS NULL OR dte.database_name = ANY($4))
                AND   dte.collection_time >= $5
                AND   (dte.event_name IS DISTINCT FROM 'ErrorLog' OR dte.severity IS NULL OR dte.severity >= 16)
                ORDER BY dte.event_time DESC
                OFFSET $7 - 1 LIMIT 1
            ) AS c
            WHERE n.first_time < c.event_time
        ), cuts AS MATERIALIZED (
            SELECT array_agg(event_name) AS names, array_agg(event_time) AS times, array_agg(first_time) AS firsts
            FROM cut
        )
        SELECT
            dte.event_time AS event_time_local,
            dte.event_name,
            dte.database_name,
            dte.object_name,
            dte.login_name,
            dte.host_name,
            dte.application_name,
            dte.spid,
            dte.duration_us,
            dte.integer_data,
            dte.severity,
            dte.error_number,
            dte.text_data,
            dte.filename,
            dte.event_class,
            dte.event_sequence,
            (SELECT times FROM cuts)[array_position((SELECT names FROM cuts), dte.event_name)] AS cut_local,
            (SELECT firsts FROM cuts)[array_position((SELECT names FROM cuts), dte.event_name)] AS first_local
        FROM default_trace_events AS dte
        WHERE dte.server_id = $1
        AND   dte.event_time >= $2 + (SELECT shift FROM svr) - interval '1 hour'
        AND   dte.event_time <= $3 + (SELECT shift FROM svr) + interval '1 hour'
        AND   ($4::text[] IS NULL OR dte.database_name = ANY($4))
        AND   dte.collection_time >= $5
        AND   (dte.event_name IS DISTINCT FROM 'ErrorLog' OR dte.severity IS NULL OR dte.severity >= 16)
        AND   dte.event_time >= COALESCE((SELECT times FROM cuts)[array_position((SELECT names FROM cuts), dte.event_name)], '-infinity'::timestamp)
        ORDER BY event_time_local DESC
        """;

    /// <summary>
    /// Significant Default Trace events for the window, newest first by real UTC time. The SQL returns the server-local StartTime, this converts it with the
    /// server's <see cref="ServerClock"/> (see <see cref="DefaultTraceEventsByWindowSql"/>), and <see cref="ReadDefaultTraceEventsAsync"/> keeps the events inside the window.
    /// Gated by <see cref="SystemEventSignificance.IsSignificantDefaultTraceEvent"/> and tagged with their category.
    /// The gate is a cheap category and severity check, so it runs inline rather than off-thread like the XML-shredding system_health categories.
    /// </summary>
    public async Task<DefaultTraceEventPage> GetDefaultTraceEventsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        int newestPerEvent = DefaultTraceCountText.NewestPerEvent, CancellationToken cancellationToken = default)
    {
        var clock = ClockFor(await GetServerClocksAsync(serverId, cancellationToken), serverId);

        await using var command = _dataSource.CreateCommand(DefaultTraceEventsByWindowSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(clock.ToServerLocal(endUtc), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = newestPerEvent });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(clock.ToServerLocal(startUtc), DateTimeKind.Unspecified) });

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        var cuts = new Dictionary<string, DefaultTraceEventCut>(StringComparer.Ordinal);
        var rows = await ReadDefaultTraceEventsAndCutsAsync(reader, clock, startUtc, endUtc, cuts, cancellationToken);
        return new DefaultTraceEventPage(rows, [.. cuts.Values]);
    }

    /// <summary>
    /// Maps <see cref="DefaultTraceEventsByWindowSql"/>'s result set. The event time arrives as the server's wall clock and leaves as naive UTC via <paramref name="clock"/>.
    /// The SQL window is an hour wider on each side, so rows outside [<paramref name="startUtc"/>, <paramref name="endUtc"/>] once converted are dropped here.
    /// Rows come back newest first by that UTC time in a stable sort, so events at the same instant keep the reader's order (#4766).
    /// </summary>
    internal static Task<List<DefaultTraceEventRow>> ReadDefaultTraceEventsAsync(
        DbDataReader reader, ServerClock clock, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        ReadDefaultTraceEventsAndCutsAsync(reader, clock, startUtc, endUtc, cuts: null, cancellationToken);

    /// <summary>The same rows, and in <paramref name="cuts"/> each event name whose older events the statement left out (#13918).
    /// A cut at or before the window's start leaves nothing of the window out, so it is not one.</summary>
    private static async Task<List<DefaultTraceEventRow>> ReadDefaultTraceEventsAndCutsAsync(
        DbDataReader reader, ServerClock clock, DateTime startUtc, DateTime endUtc, Dictionary<string, DefaultTraceEventCut>? cuts,
        CancellationToken cancellationToken)
    {
        var rows = new List<DefaultTraceEventRow>();
        var seen = new HashSet<(DateTime?, string?, string?, string?, string?, string?, string?, int?, long?, long?, int?, int?, string?, string?, int?, long?)>();

        while (await reader.ReadAsync(cancellationToken))
        {
            var eventTimeUtc = reader.IsDBNull(0) ? (DateTime?)null : clock.ToUtc(reader.GetDateTime(0));
            var eventName = reader.IsDBNull(1) ? null : reader.GetString(1);
            var severity = reader.IsDBNull(10) ? (int?)null : reader.GetInt32(10);

            if (eventTimeUtc is not { } utc || utc < startUtc || utc > endUtc)
                continue;

            if (!SystemEventSignificance.IsSignificantDefaultTraceEvent(eventName, severity))
                continue;

            if (cuts is not null && eventName is not null && !reader.IsDBNull(16) && !cuts.ContainsKey(eventName)
                && clock.ToUtc(reader.GetDateTime(16)) is var completeSinceUtc && completeSinceUtc > startUtc)
            {
                cuts.Add(eventName, new DefaultTraceEventCut(eventName, completeSinceUtc, clock.ToUtc(reader.GetDateTime(17))));
            }

            var databaseName = reader.IsDBNull(2) ? null : reader.GetString(2);
            var objectName = reader.IsDBNull(3) ? null : reader.GetString(3);
            var loginName = reader.IsDBNull(4) ? null : reader.GetString(4);
            var hostName = reader.IsDBNull(5) ? null : reader.GetString(5);
            var applicationName = reader.IsDBNull(6) ? null : reader.GetString(6);
            var spid = reader.IsDBNull(7) ? (int?)null : reader.GetInt32(7);
            var durationUs = reader.IsDBNull(8) ? (long?)null : reader.GetInt64(8);
            var integerData = reader.IsDBNull(9) ? (long?)null : reader.GetInt64(9);
            var errorNumber = reader.IsDBNull(11) ? (int?)null : reader.GetInt32(11);
            var textData = reader.IsDBNull(12) ? null : reader.GetString(12);
            var filename = reader.IsDBNull(13) ? null : reader.GetString(13);
            var eventClass = reader.IsDBNull(14) ? (int?)null : reader.GetInt32(14);
            var eventSequence = reader.IsDBNull(15) ? (long?)null : reader.GetInt64(15);

            /* #5644 W6: the store holds rows that are the same event twice (an older build kept both the Begin and
               the Commit of every DDL, and re-stored an event whose datetime StartTime did not round-trip through
               the watermark parameter). A copy repeats every column read here AND the event_sequence the collector
               stores, so the first of each in reader order is kept, as the MCP reader and Lite's do, and the copies
               stop filling the grid and the page limit. Two real events with identical columns (the same DBCC or
               audit event from one spid in one 3.33 ms tick) carry different sequences, so both stay; a row stored
               before the column existed has a NULL sequence and keeps the column-only key. */
            if (!seen.Add((eventTimeUtc, eventName, databaseName, objectName, loginName, hostName, applicationName,
                    spid, durationUs, integerData, severity, errorNumber, textData, filename, eventClass, eventSequence)))
                continue;

            rows.Add(new DefaultTraceEventRow(
                eventTimeUtc,
                SystemEventSignificance.ClassifyDefaultTraceEvent(eventName),
                eventName,
                databaseName,
                objectName,
                loginName,
                hostName,
                applicationName,
                spid,
                durationUs,
                integerData,
                severity,
                errorNumber,
                textData));
        }

        /* OrderByDescending is a stable sort (List.Sort is not), so ties keep the reader's order. */
        return rows.OrderByDescending(static r => r.EventTimeUtc).ToList();
    }

    // ── Where the System Events data starts (#4966) ──

    /// <summary>
    /// Where system_health_events coverage starts for the window (<see cref="DataWindowFloor"/>). One probe serves all the
    /// System Events grids. It reads <c>collection_time</c>, but grids window on <c>event_time</c> and a first collection
    /// stores ring-buffer history, so the caller uses the earlier of this and the earliest event shown
    /// (<see cref="ViewerEventDataStart.Of"/>). Null when the window has no row and no logged run, or precedes coverage.
    /// </summary>
    public Task<DateTime?> GetSystemHealthEventsDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("system_health_events"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// The same for the Default Trace grid (default_trace_events). Its event time is the server's local wall clock, converted in <see cref="GetDefaultTraceEventsAsync"/>,
    /// but the probe reads <c>collection_time</c> (UTC), so the coverage needs no conversion and no clock.
    /// The grid's earliest event is measured on the rows the read returns, converted per row (the offset at that row's own date) and trimmed to the window in UTC,
    /// so the notice compares UTC with UTC.
    /// </summary>
    public Task<DateTime?> GetDefaultTraceDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("default_trace_events"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
}

/// <summary>The Default Trace grid's events, and the kinds of event whose older ones are left out (#13918).</summary>
public sealed record DefaultTraceEventPage(List<DefaultTraceEventRow> Rows, IReadOnlyList<DefaultTraceEventCut> Cuts);
