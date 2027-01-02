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

namespace PerformanceMonitor.Common;

/*
 * The System Events grid rows that Lite and the Viewer share: flat projections of the system_health records.
 * EventTimeLocal calls the app's formatter on every read, so it follows a display time zone change.
 * EventTime is the raw naive-UTC XE @timestamp: the Event Time column sorts by it, and the MCP layer prints it as ISO.
 */

/// <summary>One system_health snapshot row (system_health Entries sub-tab), the web table's columns.</summary>
public sealed class SystemHealthEntryRow(SystemHealthRecord record, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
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
    public static List<SystemHealthEntryRow> NewestFirst(IEnumerable<SystemHealthRecord> records, Func<DateTime?, string> formatEventTime) =>
        records.OrderByDescending(r => r.EventTime).Select(r => new SystemHealthEntryRow(r, formatEventTime)).ToList();
}

/// <summary>
/// One severe-error row (Severe Errors sub-tab), mirroring <c>*_SevereErrors</c>. <see cref="DatabaseName"/> is the name the database_id carried
/// at the error's time, from the store's collected history (<see cref="DatabaseNameHistory"/>, #5373).
/// </summary>
public sealed class SevereErrorRow(SevereErrorRecord record, string databaseName, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
    public DateTime? EventTime => record.EventTime;
    public int? ErrorNumber => record.ErrorNumber;
    public int? Severity => record.Severity;
    public int? State => record.State;
    public int? DatabaseId => record.DatabaseId;
    public string DatabaseName => databaseName;
    public string? Message => record.Message;
}

/// <summary>One RESOURCE_MEMPHYSICAL_LOW memory-conditions snapshot (Memory Conditions sub-tab). Mirrors <c>*_MemoryConditions</c>.</summary>
public sealed class MemoryConditionsRow(MemoryConditionsRecord record, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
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
public sealed class MemoryBrokerRow(MemoryBrokerRecord record, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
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
public sealed class MemoryNodeOomRow(MemoryNodeOomRecord record, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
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
public sealed class SignificantWaitRow(SignificantWaitRecord record, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
    public DateTime? EventTime => record.EventTime;
    public string? WaitType => record.WaitType;
    public long? DurationMs => record.DurationMs;
    public long? SignalDurationMs => record.SignalDurationMs;
    public string? WaitResource => record.WaitResource;
    public int? SessionId => record.SessionId;
    public string? QueryText => record.QueryText;
}

/// <summary>One CPU-task-details row (CPU Tasks sub-tab). Mirrors <c>*_CPUTasks</c> (QUERY_PROCESSING component).</summary>
public sealed class CpuTasksRow(CpuTasksRecord record, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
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
public sealed class IoIssuesRow(IoIssuesRecord record, Func<DateTime?, string> formatEventTime)
{
    public string EventTimeLocal => formatEventTime(record.EventTime);
    public DateTime? EventTime => record.EventTime;
    public string? State => record.State;
    public long? IoLatchTimeouts => record.IoLatchTimeouts;
    public long? IntervalLongIos => record.IntervalLongIos;
    public long? TotalLongIos => record.TotalLongIos;
    public long? LongestPendingRequestsDurationMs => record.LongestPendingRequestsDurationMs;
    public string? LongestPendingRequestsFilePath => record.LongestPendingRequestsFilePath;
}
