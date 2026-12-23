/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Common
{
    /*
     * App-agnostic (Common) record types for the eight unique system_health warning categories, shredded
     * from the raw system_health event XML captured by SystemHealthEventsCollector (Stage 1). Each record
     * mirrors, column-for-column, the target-table shape Erik's sp_HealthParser logs (the *_SchedulerIssues,
     * *_SevereErrors, *_MemoryConditions, *_MemoryBroker, *_MemoryNodeOOM and *_SignificantWaits tables) so
     * the monitor-side C# parse (SystemHealthParser) stays a faithful port of the T-SQL xpath extraction.
     *
     * Types mirror the sp_HealthParser .value() extraction types (bigint -> long, integer -> int, bit ->
     * bool, numeric(38,0) -> decimal), NOT the display-formatted table columns (e.g. sp_HealthParser stores
     * the already-bigint durations as nvarchar(30) only to strip trailing decimals at render time; here they
     * stay long so a consumer keeps full numeric fidelity). Every field is nullable: a raw event may omit any
     * data node, and this is a pure shred with NO warning/severity/duration filtering applied — those WHERE
     * predicates are an analysis/display concern (Stage 2b), and every column needed to re-apply them
     * (severity, duration, wait_type, status, notification, lastNotification) is preserved.
     */

    /// <summary>
    /// One scheduler-monitor utilization sample, shredded from a
    /// <c>scheduler_monitor_system_health_ring_buffer_recorded</c> event. Mirrors sp_HealthParser's
    /// "Parsing scheduler monitor data" section. It is a periodic CPU/memory sample and carries no scheduler_id,
    /// status, or per-scheduler flags and timers.
    /// </summary>
    public sealed record SchedulerIssueRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC (sp_HealthParser converts to server-local at render; kept UTC here).</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="process_utilization"]/value</c> — SQL Server's own CPU percent.</summary>
        public int? SqlCpuUtilization { get; init; }

        /// <summary>Computed: <c>100 - SqlCpuUtilization - SystemIdle</c> — the CPU percent used by everything else on the box. Null if either input is null.</summary>
        public int? OtherProcessCpu { get; init; }

        /// <summary>xpath <c>data[@name="system_idle"]/value</c> — the box's idle CPU percent.</summary>
        public int? SystemIdle { get; init; }

        /// <summary>xpath <c>data[@name="memory_utilization"]/value</c> — percent of committed memory in the working set (100 is healthy; low means the working set was trimmed).</summary>
        public int? MemoryUtilization { get; init; }

        /// <summary>xpath <c>data[@name="page_faults"]/value</c>.</summary>
        public long? PageFaults { get; init; }

        /// <summary>xpath <c>data[@name="working_set_delta"]/value</c>, bytes converted to MB (÷1,048,576), rounded to 2 decimal places.</summary>
        public decimal? WorkingSetDeltaMb { get; init; }

        /// <summary>The kind of scheduler problem in words (#12885). Null for a utilization sample, as are the fields below.</summary>
        public string? Problem { get; init; }

        /// <summary>The <c>opcode</c> text, Begin or End.</summary>
        public string? Opcode { get; init; }

        public int? NodeId { get; init; }

        public string? Scheduler { get; init; }

        public int? WorkerUtilization { get; init; }

        public long? UserModeTimeMs { get; init; }

        public long? KernelModeTimeMs { get; init; }

        /// <summary><see cref="Problem"/> with " (begin)" or " (end)" as the grids show it. Empty for a sample.</summary>
        public string ProblemLabel => Problem == null ? ""
            : string.Equals(Opcode, "Begin", StringComparison.OrdinalIgnoreCase) ? Problem + " (begin)"
            : string.Equals(Opcode, "End", StringComparison.OrdinalIgnoreCase) ? Problem + " (end)"
            : Problem;
    }

    /// <summary>
    /// One severe-error row, shredded from an <c>error_reported</c> event. Mirrors sp_HealthParser's
    /// <c>*_SevereErrors</c> table. <c>SystemHealthParser.ParseSevereError</c> applies the proc's always-on floor
    /// (severity &lt; 16 and 17830/18056 dropped) before a record exists. The warnings_only raise to severity
    /// &gt;= 19 is applied by <c>SystemHealthSignificance.IsSignificant</c>.
    /// </summary>
    public sealed record SevereErrorRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="error_number"]/value</c>.</summary>
        public int? ErrorNumber { get; init; }

        /// <summary>xpath <c>data[@name="severity"]/value</c>.</summary>
        public int? Severity { get; init; }

        /// <summary>xpath <c>data[@name="state"]/value</c>.</summary>
        public int? State { get; init; }

        /// <summary>xpath <c>data[@name="message"]/value</c>.</summary>
        public string? Message { get; init; }

        /// <summary>
        /// The database name for <see cref="DatabaseId"/>. Always null from the pure parser, because the raw event
        /// carries only the id and sp_HealthParser resolves it server-side with <c>DB_NAME</c>.
        /// </summary>
        public string? DatabaseName { get; init; }

        /// <summary>xpath <c>data[@name="database_id"]/value</c>.</summary>
        public int? DatabaseId { get; init; }
    }

    /// <summary>
    /// One memory-conditions snapshot, shredded from the RESOURCE component of an
    /// <c>sp_server_diagnostics_component_result</c> event (the <c>&lt;resource&gt;</c> node's attributes plus
    /// its <c>memoryReport</c> entries). Mirrors sp_HealthParser's <c>*_MemoryConditions</c> table.
    /// The <c>*_gb</c> fields are integer-divided as sp_HealthParser does: bytes by 1024^3, KB by 1024^2.
    /// </summary>
    public sealed record MemoryConditionsRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary><c>&lt;resource&gt;</c> attribute <c>@lastNotification</c> (e.g. RESOURCE_MEMPHYSICAL_HIGH/LOW).</summary>
        public string? LastNotification { get; init; }

        /// <summary><c>&lt;resource&gt;</c> attribute <c>@outOfMemoryExceptions</c>.</summary>
        public long? OutOfMemoryExceptions { get; init; }

        /// <summary><c>&lt;resource&gt;</c> attribute <c>@isAnyPoolOutOfMemory</c> (bit).</summary>
        public bool? IsAnyPoolOutOfMemory { get; init; }

        /// <summary><c>&lt;resource&gt;</c> attribute <c>@processOutOfMemoryPeriod</c>.</summary>
        public long? ProcessOutOfMemoryPeriod { get; init; }

        /// <summary>First <c>memoryReport/@name</c> (e.g. "Process/System Counts").</summary>
        public string? Name { get; init; }

        /// <summary>memoryReport entry "Available Physical Memory" (bytes), / 1024^3 = GB (2 decimals).</summary>
        public decimal? AvailablePhysicalMemoryGb { get; init; }

        /// <summary>memoryReport entry "Available Virtual Memory" (bytes), / 1024^3 = GB (2 decimals).</summary>
        public decimal? AvailableVirtualMemoryGb { get; init; }

        /// <summary>memoryReport entry "Available Paging File" (bytes), / 1024^3 = GB (2 decimals).</summary>
        public decimal? AvailablePagingFileGb { get; init; }

        /// <summary>memoryReport entry "Working Set" (bytes), / 1024^3 = GB (2 decimals).</summary>
        public decimal? WorkingSetGb { get; init; }

        /// <summary>memoryReport entry "Percent of Committed Memory in WS" (raw).</summary>
        public long? PercentOfCommittedMemoryInWs { get; init; }

        /// <summary>memoryReport entry "Page Faults" (raw).</summary>
        public long? PageFaults { get; init; }

        /// <summary>memoryReport entry "System physical memory high" (raw).</summary>
        public long? SystemPhysicalMemoryHigh { get; init; }

        /// <summary>memoryReport entry "System physical memory low" (raw).</summary>
        public long? SystemPhysicalMemoryLow { get; init; }

        /// <summary>memoryReport entry "Process physical memory low" (raw).</summary>
        public long? ProcessPhysicalMemoryLow { get; init; }

        /// <summary>memoryReport entry "Process virtual memory low" (raw).</summary>
        public long? ProcessVirtualMemoryLow { get; init; }

        /// <summary>memoryReport entry "VM Reserved" (KB), / 1024^2 = GB (2 decimals).</summary>
        public decimal? VmReservedGb { get; init; }

        /// <summary>memoryReport entry "VM Committed" (KB), / 1024^2 = GB (2 decimals).</summary>
        public decimal? VmCommittedGb { get; init; }

        /// <summary>memoryReport entry "Locked Pages Allocated" (raw).</summary>
        public long? LockedPagesAllocated { get; init; }

        /// <summary>memoryReport entry "Large Pages Allocated" (raw).</summary>
        public long? LargePagesAllocated { get; init; }

        /// <summary>memoryReport entry "Emergency Memory" (KB), / 1024^2 = GB (2 decimals).</summary>
        public decimal? EmergencyMemoryGb { get; init; }

        /// <summary>memoryReport entry "Emergency Memory In Use" (KB), / 1024^2 = GB (2 decimals).</summary>
        public decimal? EmergencyMemoryInUseGb { get; init; }

        /// <summary>memoryReport entry "Target Committed" (KB), / 1024^2 = GB (2 decimals).</summary>
        public decimal? TargetCommittedGb { get; init; }

        /// <summary>memoryReport entry "Current Committed" (KB), / 1024^2 = GB (2 decimals).</summary>
        public decimal? CurrentCommittedGb { get; init; }

        /// <summary>memoryReport entry "Pages Allocated" (raw).</summary>
        public long? PagesAllocated { get; init; }

        /// <summary>memoryReport entry "Pages Reserved" (raw).</summary>
        public long? PagesReserved { get; init; }

        /// <summary>memoryReport entry "Pages Free" (raw).</summary>
        public long? PagesFree { get; init; }

        /// <summary>memoryReport entry "Pages In Use" (raw).</summary>
        public long? PagesInUse { get; init; }

        /// <summary>memoryReport entry "Page Alloc Potential" (raw).</summary>
        public long? PageAllocPotential { get; init; }

        /// <summary>memoryReport entry "NUMA Growth Phase" (raw).</summary>
        public long? NumaGrowthPhase { get; init; }

        /// <summary>memoryReport entry "Last OOM Factor" (raw).</summary>
        public long? LastOomFactor { get; init; }

        /// <summary>memoryReport entry "Last OS Error" (raw).</summary>
        public long? LastOsError { get; init; }
    }

    /// <summary>
    /// One memory-broker ratio-change row, shredded from a <c>memory_broker_ring_buffer_recorded</c> event.
    /// Mirrors sp_HealthParser's <c>*_MemoryBroker</c> table. <see cref="BrokerId"/> is the event's <c>id</c>.
    /// </summary>
    public sealed record MemoryBrokerRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="id"]/value</c>.</summary>
        public long? BrokerId { get; init; }

        /// <summary>xpath <c>data[@name="pool_metadata_id"]/value</c>.</summary>
        public long? PoolMetadataId { get; init; }

        /// <summary>xpath <c>data[@name="delta_time"]/value</c>.</summary>
        public long? DeltaTime { get; init; }

        /// <summary>xpath <c>data[@name="memory_ratio"]/value</c>.</summary>
        public long? MemoryRatio { get; init; }

        /// <summary>xpath <c>data[@name="new_target"]/value</c>.</summary>
        public long? NewTarget { get; init; }

        /// <summary>The broker event counts 8 KB pages. MB to one decimal, for the grids.</summary>
        public static decimal? PagesToMb(long? pages) =>
            pages is { } p ? Math.Round(p / 128m, 1, MidpointRounding.AwayFromZero) : null;

        /// <summary>xpath <c>data[@name="overall"]/value</c>.</summary>
        public long? Overall { get; init; }

        /// <summary>xpath <c>data[@name="rate"]/value</c>.</summary>
        public long? Rate { get; init; }

        /// <summary>xpath <c>data[@name="currently_predicated"]/value</c>.</summary>
        public long? CurrentlyPredicated { get; init; }

        /// <summary>xpath <c>data[@name="currently_allocated"]/value</c>.</summary>
        public long? CurrentlyAllocated { get; init; }

        /// <summary>xpath <c>data[@name="previously_allocated"]/value</c>.</summary>
        public long? PreviouslyAllocated { get; init; }

        /// <summary>xpath <c>data[@name="broker"]/value</c> (the broker name string, e.g. MEMORYBROKER_FOR_CACHE).</summary>
        public string? Broker { get; init; }

        /// <summary>xpath <c>data[@name="notification"]/value</c> (e.g. RESOURCE_MEMPHYSICAL_HIGH/LOW).</summary>
        public string? Notification { get; init; }
    }

    /// <summary>
    /// One memory-node out-of-memory row, shredded from a <c>memory_node_oom_ring_buffer_recorded</c> event.
    /// Mirrors sp_HealthParser's <c>*_MemoryNodeOOM</c> table. <see cref="NodeId"/> is the event's <c>id</c>.
    /// The <c>is_*</c> flags stay raw text ("true"/"false"), as sp_HealthParser stores them.
    /// </summary>
    public sealed record MemoryNodeOomRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="id"]/value</c>.</summary>
        public long? NodeId { get; init; }

        /// <summary>xpath <c>data[@name="memory_node_id"]/value</c>.</summary>
        public long? MemoryNodeId { get; init; }

        /// <summary>xpath <c>data[@name="memory_utilization_pct"]/value</c>.</summary>
        public long? MemoryUtilizationPct { get; init; }

        /// <summary>xpath <c>data[@name="total_physical_memory_kb"]/value</c>.</summary>
        public long? TotalPhysicalMemoryKb { get; init; }

        /// <summary>xpath <c>data[@name="available_physical_memory_kb"]/value</c>.</summary>
        public long? AvailablePhysicalMemoryKb { get; init; }

        /// <summary>xpath <c>data[@name="total_page_file_kb"]/value</c>.</summary>
        public long? TotalPageFileKb { get; init; }

        /// <summary>xpath <c>data[@name="available_page_file_kb"]/value</c>.</summary>
        public long? AvailablePageFileKb { get; init; }

        /// <summary>xpath <c>data[@name="total_virtual_address_space_kb"]/value</c>.</summary>
        public long? TotalVirtualAddressSpaceKb { get; init; }

        /// <summary>xpath <c>data[@name="available_virtual_address_space_kb"]/value</c>.</summary>
        public long? AvailableVirtualAddressSpaceKb { get; init; }

        /// <summary>xpath <c>data[@name="target_kb"]/value</c>.</summary>
        public long? TargetKb { get; init; }

        /// <summary>xpath <c>data[@name="reserved_kb"]/value</c>.</summary>
        public long? ReservedKb { get; init; }

        /// <summary>xpath <c>data[@name="committed_kb"]/value</c>.</summary>
        public long? CommittedKb { get; init; }

        /// <summary>xpath <c>data[@name="shared_committed_kb"]/value</c> (numeric(38,0) -&gt; decimal).</summary>
        public decimal? SharedCommittedKb { get; init; }

        /// <summary>xpath <c>data[@name="awe_kb"]/value</c>.</summary>
        public long? AweKb { get; init; }

        /// <summary>xpath <c>data[@name="pages_kb"]/value</c>.</summary>
        public long? PagesKb { get; init; }

        /// <summary>xpath <c>data[@name="failure"]/text</c> (the failure enum's friendly text).</summary>
        public string? FailureType { get; init; }

        /// <summary>xpath <c>data[@name="failure"]/value</c> (the failure enum's numeric value).</summary>
        public long? FailureValue { get; init; }

        /// <summary>xpath <c>data[@name="resources"]/value</c>.</summary>
        public long? Resources { get; init; }

        /// <summary>xpath <c>data[@name="factor"]/text</c> (the factor enum's friendly text).</summary>
        public string? FactorText { get; init; }

        /// <summary>xpath <c>data[@name="factor"]/value</c> (the factor enum's numeric value).</summary>
        public long? FactorValue { get; init; }

        /// <summary>xpath <c>data[@name="last_error"]/value</c>.</summary>
        public long? LastError { get; init; }

        /// <summary>xpath <c>data[@name="pool_metadata_id"]/value</c>.</summary>
        public long? PoolMetadataId { get; init; }

        /// <summary>xpath <c>data[@name="is_process_in_job"]/value</c> (raw "true"/"false" text).</summary>
        public string? IsProcessInJob { get; init; }

        /// <summary>xpath <c>data[@name="is_system_physical_memory_high"]/value</c> (raw text).</summary>
        public string? IsSystemPhysicalMemoryHigh { get; init; }

        /// <summary>xpath <c>data[@name="is_system_physical_memory_low"]/value</c> (raw text).</summary>
        public string? IsSystemPhysicalMemoryLow { get; init; }

        /// <summary>xpath <c>data[@name="is_process_physical_memory_low"]/value</c> (raw text).</summary>
        public string? IsProcessPhysicalMemoryLow { get; init; }

        /// <summary>xpath <c>data[@name="is_process_virtual_memory_low"]/value</c> (raw text).</summary>
        public string? IsProcessVirtualMemoryLow { get; init; }
    }

    /// <summary>
    /// One significant-wait row, shredded from a <c>wait_info</c> event. Mirrors sp_HealthParser's
    /// <c>*_SignificantWaits</c> table. None of the proc's filtering (session_id, sql_text, duration, ignore list)
    /// is applied here. Every field needed to apply it downstream is kept.
    /// </summary>
    public sealed record SignificantWaitRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="wait_type"]/text</c> (the friendly wait-type name).</summary>
        public string? WaitType { get; init; }

        /// <summary>xpath <c>data[@name="duration"]/value</c> (bigint).</summary>
        public long? DurationMs { get; init; }

        /// <summary>xpath <c>data[@name="signal_duration"]/value</c> (bigint).</summary>
        public long? SignalDurationMs { get; init; }

        /// <summary>xpath <c>data[@name="wait_resource"]/value</c>.</summary>
        public string? WaitResource { get; init; }

        /// <summary>
        /// The waiting statement: action <c>sql_text</c>, with control characters (except tab/CR/LF) replaced
        /// by '?' exactly as sp_HealthParser's query_text cleanup does before it is wrapped as XML.
        /// </summary>
        public string? QueryText { get; init; }

        /// <summary>xpath action <c>session_id</c>.</summary>
        public int? SessionId { get; init; }
    }

    /// <summary>
    /// One CPU-task-details snapshot, shredded from the QUERY_PROCESSING component of an
    /// <c>sp_server_diagnostics_component_result</c> event (the <c>&lt;queryProcessing&gt;</c> node's attributes).
    /// Mirrors sp_HealthParser's <c>*_CPUTasks</c> table. <see cref="DidBlockingOccur"/> is true when a
    /// <c>blocked-process-report</c> names another session as blocker, or names none and waits on a lock. Read from <c>blockingTasks/blocked-process-report</c>.
    /// </summary>
    public sealed record CpuTasksRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="state"]/text</c> — the component state text (CLEAN/WARNING/HAS_ISSUES).</summary>
        public string? State { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@maxWorkers</c> (bigint).</summary>
        public long? MaxWorkers { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@workersCreated</c> (bigint).</summary>
        public long? WorkersCreated { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@workersIdle</c> (bigint).</summary>
        public long? WorkersIdle { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@tasksCompletedWithinInterval</c> (bigint).</summary>
        public long? TasksCompletedWithinInterval { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@pendingTasks</c> (bigint).</summary>
        public long? PendingTasks { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@oldestPendingTaskWaitingTime</c> (bigint).</summary>
        public long? OldestPendingTaskWaitingTime { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@hasUnresolvableDeadlockOccurred</c> (bit).</summary>
        public bool? HasUnresolvableDeadlockOccurred { get; init; }

        /// <summary><c>&lt;queryProcessing&gt;</c> attribute <c>@hasDeadlockedSchedulersOccurred</c> (bit).</summary>
        public bool? HasDeadlockedSchedulersOccurred { get; init; }

        /// <summary>
        /// True when the event carries a <c>queryProcessing/blockingTasks/blocked-process-report</c> node —
        /// sp_HealthParser's <c>.exist()</c> bit (always a definite true/false, never null).
        /// </summary>
        public bool? DidBlockingOccur { get; init; }
    }

    /// <summary>
    /// One potential-IO-issue row, shredded from the IO_SUBSYSTEM component of an
    /// <c>sp_server_diagnostics_component_result</c> event. Mirrors sp_HealthParser's <c>*_IOIssues</c> table.
    /// The proc fans an event out per <c>pendingRequest</c> and collapses by file path with durations summed.
    /// This record is one (event, file) row, so an event with two pending files yields two records.
    /// </summary>
    public sealed record IoIssuesRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="state"]/text</c> — the component state text (CLEAN/WARNING/HAS_ISSUES).</summary>
        public string? State { get; init; }

        /// <summary><c>&lt;ioSubsystem&gt;</c> attribute <c>@ioLatchTimeouts</c> (bigint).</summary>
        public long? IoLatchTimeouts { get; init; }

        /// <summary><c>&lt;ioSubsystem&gt;</c> attribute <c>@intervalLongIos</c> (bigint).</summary>
        public long? IntervalLongIos { get; init; }

        /// <summary><c>&lt;ioSubsystem&gt;</c> attribute <c>@totalLongIos</c> (bigint).</summary>
        public long? TotalLongIos { get; init; }

        /// <summary>
        /// SUM of <c>pendingRequest/@duration</c> for this file within the event. Kept long where sp_HealthParser
        /// stores nvarchar(30) to strip decimals at render.
        /// </summary>
        public long? LongestPendingRequestsDurationMs { get; init; }

        /// <summary><c>pendingRequest/@filePath</c> (sp_HealthParser's <c>ISNULL(..., 'N/A')</c> grouping key).</summary>
        public string? LongestPendingRequestsFilePath { get; init; }
    }

    /// <summary>
    /// One system-component health snapshot, shredded from the SYSTEM component of an
    /// <c>sp_server_diagnostics_component_result</c> event (the <c>&lt;system&gt;</c> node's attributes).
    /// Mirrors sp_HealthParser's <c>*_SystemHealth</c> table, which carries both corruption and contention counters.
    /// Counters are raw <c>bigint</c> with no unit conversion, and the spinlock-type strings are verbatim.
    /// </summary>
    public sealed record SystemHealthRecord
    {
        /// <summary>Event <c>@timestamp</c>, parsed as UTC.</summary>
        public DateTime? EventTime { get; init; }

        /// <summary>xpath <c>data[@name="state"]/text</c> — the component state text (CLEAN/WARNING/HAS_ISSUES).</summary>
        public string? State { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@spinlockBackoffs</c> (bigint).</summary>
        public long? SpinlockBackoffs { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@sickSpinlockType</c> (the sick spinlock's name, e.g. SOS_CACHESTORE).</summary>
        public string? SickSpinlockType { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@sickSpinlockTypeAfterAv</c>.</summary>
        public string? SickSpinlockTypeAfterAv { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@latchWarnings</c> (bigint).</summary>
        public long? LatchWarnings { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@isAccessViolationOccurred</c> (bigint, as sp_HealthParser stores it).</summary>
        public long? IsAccessViolationOccurred { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@writeAccessViolationCount</c> (bigint).</summary>
        public long? WriteAccessViolationCount { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@totalDumpRequests</c> (bigint).</summary>
        public long? TotalDumpRequests { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@intervalDumpRequests</c> (bigint).</summary>
        public long? IntervalDumpRequests { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@nonYieldingTasksReported</c> (bigint).</summary>
        public long? NonYieldingTasksReported { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@pageFaults</c> (bigint).</summary>
        public long? PageFaults { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@systemCpuUtilization</c> (whole-percent bigint).</summary>
        public long? SystemCpuUtilization { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@sqlCpuUtilization</c> (whole-percent bigint).</summary>
        public long? SqlCpuUtilization { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@BadPagesDetected</c> (bigint).</summary>
        public long? BadPagesDetected { get; init; }

        /// <summary><c>&lt;system&gt;</c> attribute <c>@BadPagesFixed</c> (bigint).</summary>
        public long? BadPagesFixed { get; init; }
    }

    /// <summary>
    /// The result of shredding a batch of raw system_health events, one list per warning category, filled by
    /// <see cref="SystemHealthParser.ParseEvents"/>. Each event contributes to one category. At most one record,
    /// except <see cref="IoIssues"/> (one record per distinct pending-request file).
    /// </summary>
    public sealed class SystemHealthParseResult
    {
        public List<SchedulerIssueRecord> SchedulerIssues { get; } = new();
        public List<SevereErrorRecord> SevereErrors { get; } = new();
        public List<MemoryConditionsRecord> MemoryConditions { get; } = new();
        public List<MemoryBrokerRecord> MemoryBroker { get; } = new();
        public List<MemoryNodeOomRecord> MemoryNodeOom { get; } = new();
        public List<SignificantWaitRecord> SignificantWaits { get; } = new();
        public List<CpuTasksRecord> CpuTasks { get; } = new();
        public List<IoIssuesRecord> IoIssues { get; } = new();
        public List<SystemHealthRecord> SystemHealth { get; } = new();
    }
}
