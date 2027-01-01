using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The system_health parse-on-read MCP tools over Lite's DuckDB store: raw event_xml shredded by <c>SystemHealthParser</c> and gated by
/// <c>SystemHealthSignificance</c>, windowed on the XE event_time. A tool holds its read, its row shape and the wording of its gate.
/// <see cref="AnswerAsync"/>, <see cref="DataAsync"/> and <see cref="EmptyAsync"/> hold the rest.
/// </summary>
[McpServerToolType]
public sealed class McpHealthParserTools
{
    /// <summary>
    /// The collector behind every read here, and the name of the table it fills. A test holds the name passed to the capability probe
    /// to <c>CollectorCatalog</c>, because an unknown name answers "supported" (#2511).
    /// </summary>
    private const string SystemHealthCollectorName = "system_health_events";

    [McpServerTool(Name = "get_health_parser_system_health"), Description("Gets parsed system_health health indicators (the sp_server_diagnostics component results) over an event_time window ending at as_of, newest first. Ungated: every parsed event is returned. An empty answer with status empty is a real result: nothing of this kind was recorded in this window. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets parsed system_health extended event data: overall health indicators (spinlock backoffs, sick spinlocks, latch warnings, dump requests, non-yielding tasks, SQL vs system CPU, bad pages) captured by sp_server_diagnostics. On SQL Server on Linux, system_cpu_utilization is null and system_cpu_note says why, because the host figure is not reported there. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetSystemHealth(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        AnswerAsync("get_health_parser_system_health", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            var rows = await dataService.GetSystemHealthAsync(read.ServerId, hours_back, asOfUtc: read.WindowEnd);
            if (rows.Count == 0)
                return await EmptyAsync(read, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none carried a SYSTEM component result with a timestamp (the other four sp_server_diagnostics components feed the sibling reads)");

            /* #7416 item 1: SQL Server on Linux reports no usable host CPU, so System CPU is null and this says why. */
            var cpuNote = SystemHealthHostCpu.NoteFor(await dataService.GetHostOsVersionAsync(read.ServerId));
            return await DataAsync(read, [("system_cpu_note", cpuNote), ("total_entries", rows.Count)], "entries", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                state = r.State,
                spinlock_backoffs = r.SpinlockBackoffs,
                sick_spinlock_type = r.SickSpinlockType,
                sick_spinlock_type_after_av = r.SickSpinlockTypeAfterAv,
                latch_warnings = r.LatchWarnings,
                is_access_violation_occurred = r.IsAccessViolationOccurred,
                write_access_violation_count = r.WriteAccessViolationCount,
                total_dump_requests = r.TotalDumpRequests,
                interval_dump_requests = r.IntervalDumpRequests,
                non_yielding_tasks_reported = r.NonYieldingTasksReported,
                page_faults = r.PageFaults,
                system_cpu_utilization = r.SystemCpuUtilization,
                sql_cpu_utilization = r.SqlCpuUtilization,
                bad_pages_detected = r.BadPagesDetected,
                bad_pages_fixed = r.BadPagesFixed
            });
        });

    [McpServerTool(Name = "get_health_parser_severe_errors"), Description("Gets severe errors from system_health over an event_time window ending at as_of, newest first. Gated: severity 19 or higher only, benign connection-reset error numbers excluded, so a lower-severity error is never listed. message is a preview unless full_text. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets severe errors from system_health (severity >= 19, benign connection-reset numbers excluded): error number, severity, state, database, and message. These are critical SQL Server events (stack dumps, fatal errors). message is a 300-character preview unless full_text is true: message_truncated says it was cut and message_length is the whole length. The reply is held to the 32,768-byte response budget, with full_text too: when the errors do not fit, the newest whole errors are kept and budget_truncated is true with a budget_note saying how many of how many fit and the as_of that reads the older ones. The newest error is always returned whole, even one larger than the budget by itself. error_count still counts every error in the window and shown is the number in the reply. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetSevereErrors(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Return each error's whole message instead of a 300-character preview. Default false.")] bool full_text = false) =>
        AnswerAsync("get_health_parser_severe_errors", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            /* #5244: the reader filters after the severity gate and before the counts and the cap, on the name each error's
               database_id carried at the error's time (#5373), because the store keeps no database name for these events. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            string[]? databases = database is null ? null : [database];
            var rows = await dataService.GetSevereErrorsAsync(read.ServerId, hours_back, databaseNames: databases, asOfUtc: read.WindowEnd);
            if (rows.Count == 0)
                return McpHelpers.WithDatabase(await EmptyAsync(read, SystemHealthParser.ErrorReportedEvent,
                    $"none was a significant severe error (severity {SystemHealthSignificance.SevereErrorMinSeverity}+ and off the benign connection-reset list)"
                        + McpDatabaseSelection.ForChosen(databases)), database)!;

            var reply = await DataAsync(read, [("database_name", database), ("error_count", rows.Count)], "errors", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                error_number = r.ErrorNumber,
                severity = r.Severity,
                state = r.State,
                database_id = r.DatabaseId,
                database_name = r.DatabaseName,
                message = McpResponseBudget.Preview(r.Message, TextPreviewLength, full_text).Text,
                message_truncated = !full_text && r.Message?.Length > TextPreviewLength,
                message_length = r.Message?.Length
            });
            return CapToBudget(reply, "errors", rows.Select(r => r.EventTime).ToList(), full_text, McpResponseBudget.DefaultBytes);
        });

    [McpServerTool(Name = "get_health_parser_io_issues"), Description("Gets I/O issues from system_health (IO_SUBSYSTEM component results) over an event_time window ending at as_of, newest first. Gated: WARNING-state results only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets I/O-related issues from system_health (IO_SUBSYSTEM component): 15-second I/O warnings, long I/O request counts, and the longest pending request duration with its file path. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetIOIssues(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        AnswerAsync("get_health_parser_io_issues", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            var rows = await dataService.GetIoIssuesAsync(read.ServerId, hours_back, asOfUtc: read.WindowEnd);
            if (rows.Count == 0)
                return await EmptyAsync(read, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none was an IO_SUBSYSTEM component result in the WARNING state");

            return await DataAsync(read, [("issue_count", rows.Count)], "issues", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                state = r.State,
                io_latch_timeouts = r.IoLatchTimeouts,
                interval_long_ios = r.IntervalLongIos,
                total_long_ios = r.TotalLongIos,
                longest_pending_requests_duration_ms = r.LongestPendingRequestsDurationMs,
                longest_pending_requests_file_path = r.LongestPendingRequestsFilePath
            });
        });

    [McpServerTool(Name = "get_health_parser_scheduler_issues"), Description("Gets scheduler problems (deadlocked, non-yielding, stalled) and utilization samples from system_health over an event_time window ending at as_of, newest first. Problems always show. Gated: only samples where SQL Server's own CPU is pinned, other processes are using half the box or more, or memory utilization has dropped to half or below. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> A problem row carries problem, opcode (Begin or End), node_id, scheduler, worker_utilization, user_mode_time_ms and kernel_mode_time_ms, all null on a sample. A utilization sample gives: SQL Server CPU percent, other-process CPU percent, idle CPU percent, memory utilization percent, page faults, and working-set change in MB. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetSchedulerIssues(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        AnswerAsync("get_health_parser_scheduler_issues", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            var rows = await dataService.GetSchedulerIssuesAsync(read.ServerId, hours_back, asOfUtc: read.WindowEnd);
            /* #7688: on SQL Server on Linux the read clears Other-Process CPU and Idle (idle reads 0), and the answer says why. */
            var hostOs = await dataService.GetHostOsVersionAsync(read.ServerId);
            if (rows.Count == 0)
                return SystemHealthHostCpu.WithNote(await EmptyAsync(read, SystemHealthParser.SchedulerMonitorEvent,
                    "none was a scheduler problem or a significant scheduler-monitor sample (SQL CPU, other-process CPU, or memory utilization outside the warning thresholds)"), hostOs)!;

            var cpuNote = SystemHealthHostCpu.SchedulerNoteFor(hostOs);
            return await DataAsync(read, [("system_cpu_note", cpuNote), ("issue_count", rows.Count)], "issues", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                sql_cpu_utilization = r.SqlCpuUtilization,
                other_process_cpu = r.OtherProcessCpu,
                system_idle = r.SystemIdle,
                memory_utilization = r.MemoryUtilization,
                page_faults = r.PageFaults,
                working_set_delta_mb = r.WorkingSetDeltaMb,
                problem = r.ProblemKind,
                opcode = r.Opcode,
                node_id = r.NodeId,
                scheduler = r.Scheduler,
                worker_utilization = r.WorkerUtilization,
                user_mode_time_ms = r.UserModeTimeMs,
                kernel_mode_time_ms = r.KernelModeTimeMs
            });
        });

    [McpServerTool(Name = "get_health_parser_memory_conditions"), Description("Gets memory-condition snapshots from system_health over an event_time window ending at as_of, newest first. Gated: only snapshots whose last notification is RESOURCE_MEMPHYSICAL_LOW. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory condition snapshots from system_health (RESOURCE_MEMPHYSICAL_LOW): low-memory notifications, out-of-memory exceptions, and the memory-manager report (available physical/virtual/paging memory, working set, VM reserved/committed, pages, and the physical/virtual memory-low flags). The reply is held to the 32,768-byte response budget: when the events do not fit, the newest whole events are kept and budget_truncated is true with a budget_note saying how many of how many fit, the limit that fits, and the as_of that reads the events before the oldest one shown; event_count still counts every event in the window and shown is the number of events in the reply. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetMemoryConditions(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        AnswerAsync("get_health_parser_memory_conditions", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            var rows = await dataService.GetMemoryConditionsAsync(read.ServerId, hours_back, asOfUtc: read.WindowEnd);
            if (rows.Count == 0)
                return await EmptyAsync(read, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none was a RESOURCE component result carrying a low-memory (RESOURCE_MEMPHYSICAL_LOW) notification");

            var reply = await DataAsync(read, [("event_count", rows.Count)], "events", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                last_notification = r.LastNotification,
                out_of_memory_exceptions = r.OutOfMemoryExceptions,
                is_any_pool_out_of_memory = r.IsAnyPoolOutOfMemory,
                process_out_of_memory_period = r.ProcessOutOfMemoryPeriod,
                name = r.Name,
                available_physical_memory_gb = r.AvailablePhysicalMemoryGb,
                available_virtual_memory_gb = r.AvailableVirtualMemoryGb,
                available_paging_file_gb = r.AvailablePagingFileGb,
                working_set_gb = r.WorkingSetGb,
                percent_of_committed_memory_in_ws = r.PercentOfCommittedMemoryInWs,
                page_faults = r.PageFaults,
                system_physical_memory_high = r.SystemPhysicalMemoryHigh,
                system_physical_memory_low = r.SystemPhysicalMemoryLow,
                process_physical_memory_low = r.ProcessPhysicalMemoryLow,
                process_virtual_memory_low = r.ProcessVirtualMemoryLow,
                vm_reserved_gb = r.VmReservedGb,
                vm_committed_gb = r.VmCommittedGb,
                locked_pages_allocated = r.LockedPagesAllocated,
                large_pages_allocated = r.LargePagesAllocated,
                emergency_memory_gb = r.EmergencyMemoryGb,
                emergency_memory_in_use_gb = r.EmergencyMemoryInUseGb,
                target_committed_gb = r.TargetCommittedGb,
                current_committed_gb = r.CurrentCommittedGb,
                pages_allocated = r.PagesAllocated,
                pages_reserved = r.PagesReserved,
                pages_free = r.PagesFree,
                pages_in_use = r.PagesInUse,
                page_alloc_potential = r.PageAllocPotential,
                numa_growth_phase = r.NumaGrowthPhase,
                last_oom_factor = r.LastOomFactor,
                last_os_error = r.LastOsError
            });

            /* #11243: each event is a full memory-manager report, so a long window outgrows the response budget. The oldest events are
               left off, and rows[kept - 1] is the oldest one kept. */
            return McpResponseBudget.CapArrayInReply(
                reply, "events", "newest first", "events",
                kept => McpEventListBudget.CutRemedy(kept, "oldest", rows[kept - 1].EventTime, rows[0].EventTime),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes,
                onKept: (payload, kept) => payload["shown"] = kept);
        });

    [McpServerTool(Name = "get_health_parser_cpu_tasks"), Description("Gets CPU task results from system_health (QUERY_PROCESSING component) over an event_time window ending at as_of, newest first. Gated: WARNING-state results with at least 10 pending tasks only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets CPU task events from system_health (QUERY_PROCESSING component): worker thread counts (max/created/idle), tasks completed within the interval, pending tasks and oldest pending task wait time, plus deadlock/blocking flags. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetCPUTasks(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        AnswerAsync("get_health_parser_cpu_tasks", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            var rows = await dataService.GetCpuTasksAsync(read.ServerId, hours_back, asOfUtc: read.WindowEnd);
            if (rows.Count == 0)
                return await EmptyAsync(read, SystemHealthParser.SpServerDiagnosticsEvent,
                    $"none was a QUERY_PROCESSING component result in the WARNING state with at least {SystemHealthSignificance.CpuTaskMinPendingTasks} pending tasks");

            return await DataAsync(read, [("event_count", rows.Count)], "events", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                state = r.State,
                max_workers = r.MaxWorkers,
                workers_created = r.WorkersCreated,
                workers_idle = r.WorkersIdle,
                tasks_completed_within_interval = r.TasksCompletedWithinInterval,
                pending_tasks = r.PendingTasks,
                oldest_pending_task_waiting_time = r.OldestPendingTaskWaitingTime,
                has_unresolvable_deadlock_occurred = r.HasUnresolvableDeadlockOccurred,
                has_deadlocked_schedulers_occurred = r.HasDeadlockedSchedulersOccurred,
                did_blocking_occur = r.DidBlockingOccur
            });
        });

    [McpServerTool(Name = "get_health_parser_memory_broker"), Description("Gets memory broker notifications from system_health over an event_time window ending at as_of, newest first. Gated: SHRINK notifications only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory broker events from system_health: broker ratio changes and target adjustments (currently predicated / allocated / previously allocated), with new_target, overall, currently_predicated, currently_allocated and previously_allocated in 8 KB pages, the broker name, and the notification (SHRINK; the gate returns no other). The broker carries STABLE, GROW or SHRINK, and a shrink is not always an incident, since a broker lowers its target under ordinary workload shifts too. notification_counts splits events_in_window by notification value (for example GROW 12, SHRINK 0, STABLE 40), so a window with no SHRINK still shows what the broker did. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetMemoryBroker(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        AnswerAsync("get_health_parser_memory_broker", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            /* #11244: the read lock wait and the phases go to the slow-read line, as in get_query_store_regressions. */
            using var lockWaits = ReadLockWaitTally.Begin();
            try
            {
                var (rows, significantCount, notificationCounts, rawEventCount) = await dataService.GetMemoryBrokerWithCountsAsync(
                    read.ServerId, hours_back, asOfUtc: read.WindowEnd, phases: read.Phases, limit: limit);
                if (rows.Count == 0)
                    return await EmptyAsync(read, SystemHealthParser.MemoryBrokerEvent,
                        "none carried a SHRINK notification (STABLE and GROW broker adjustments are routine; notification_counts shows what the window held)",
                        notificationCounts: notificationCounts);

                /* #7466: events_in_window and its split by notification value show what the SHRINK gate filtered out. */
                (string, object?)[] counts =
                    [("event_count", significantCount), ("events_in_window", rawEventCount), ("notification_counts", notificationCounts)];
                return await DataAsync(read, counts, "events", rows, r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    broker_id = r.BrokerId,
                    pool_metadata_id = r.PoolMetadataId,
                    delta_time = r.DeltaTime,
                    memory_ratio = r.MemoryRatio,
                    new_target = r.NewTarget,
                    overall = r.Overall,
                    rate = r.Rate,
                    currently_predicated = r.CurrentlyPredicated,
                    currently_allocated = r.CurrentlyAllocated,
                    previously_allocated = r.PreviouslyAllocated,
                    broker = r.Broker,
                    notification = r.Notification
                });
            }
            finally
            {
                ReportSlowMemoryBrokerRead(read, lockWaits);
            }
        });

    /// <summary>
    /// #11244: one Information line when a <c>get_health_parser_memory_broker</c> call took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>:
    /// the store's read lock wait over the call and the time of each phase in order. "other" is what no phase accounts for.
    /// </summary>
    private static void ReportSlowMemoryBrokerRead(SystemHealthRead read, ReadLockWaitTally lockWaits)
    {
        var total = read.Phases.Total;
        if (total <= ReadLockWaitTally.SlowReadThreshold) return;

        AppLogger.Info("McpHealthParserTools",
            $"Memory broker read took {(long)total.TotalMilliseconds} ms for {read.ServerName} (server {read.ServerId}, {read.HoursBack} hours): " +
            $"{lockWaits.DescribeLockWait()}, {read.Phases.Describe(total)}");
    }

    [McpServerTool(Name = "get_health_parser_memory_node_oom"), Description("Gets memory-node out-of-memory events from system_health over an event_time window ending at as_of, newest first. Ungated: every recorded OOM is returned. An empty answer with status empty is a real result: nothing of this kind was recorded in this window. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory node OOM events from system_health: out-of-memory conditions on specific NUMA nodes, with the node's physical/virtual/page-file memory, target/reserved/committed KB, the failure type, and the memory-low flags. Never gated: every recorded OOM is returned. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetMemoryNodeOOM(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        AnswerAsync("get_health_parser_memory_node_oom", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            var rows = await dataService.GetMemoryNodeOomAsync(read.ServerId, hours_back, asOfUtc: read.WindowEnd);
            if (rows.Count == 0)
                return await EmptyAsync(read, SystemHealthParser.MemoryNodeOomEvent,
                    "none shredded to a memory-node OOM record (this category is ungated, so a captured OOM event that parsed would be here)");

            return await DataAsync(read, [("event_count", rows.Count)], "events", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                node_id = r.NodeId,
                memory_node_id = r.MemoryNodeId,
                memory_utilization_pct = r.MemoryUtilizationPct,
                total_physical_memory_kb = r.TotalPhysicalMemoryKb,
                available_physical_memory_kb = r.AvailablePhysicalMemoryKb,
                total_page_file_kb = r.TotalPageFileKb,
                available_page_file_kb = r.AvailablePageFileKb,
                total_virtual_address_space_kb = r.TotalVirtualAddressSpaceKb,
                available_virtual_address_space_kb = r.AvailableVirtualAddressSpaceKb,
                target_kb = r.TargetKb,
                reserved_kb = r.ReservedKb,
                committed_kb = r.CommittedKb,
                shared_committed_kb = r.SharedCommittedKb,
                awe_kb = r.AweKb,
                pages_kb = r.PagesKb,
                failure_type = r.FailureType,
                failure_value = r.FailureValue,
                resources = r.Resources,
                factor_text = r.FactorText,
                factor_value = r.FactorValue,
                last_error = r.LastError,
                pool_metadata_id = r.PoolMetadataId,
                is_process_in_job = r.IsProcessInJob,
                is_system_physical_memory_high = r.IsSystemPhysicalMemoryHigh,
                is_system_physical_memory_low = r.IsSystemPhysicalMemoryLow,
                is_process_physical_memory_low = r.IsProcessPhysicalMemoryLow,
                is_process_virtual_memory_low = r.IsProcessVirtualMemoryLow
            });
        });

    [McpServerTool(Name = "get_health_parser_significant_waits"), Description("Individual waits from system_health, one row per wait_info event with its SQL text, over an event_time window ending at as_of, newest first. query_text is a preview unless full_text. Floors: real session and non-BACKUP SQL (SOS_WORKER needs neither), at least 500 ms, a non-idle wait type; shorter waits are never listed. An empty answer with status empty is a real result: nothing in this window passed the floors, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets significant individual waits from system_health: one row per wait_info event where a real session's non-BACKUP statement, or a task waiting for a worker thread (SOS_WORKER, session 0, no query_text), waited at least 500 ms on a wait type that is not idle/background - the wait type, total and signal duration, the wait resource, the session id and the waiting statement. get_wait_stats gives the instance-wide totals and can never name the statement that paid them; this is the individual waits, with their SQL text. query_text is a 300-character preview unless full_text is true: query_text_truncated says it was cut and query_text_length is the whole length. The reply is held to the 32,768-byte response budget, with full_text too: when the waits do not fit, the newest whole waits are kept and budget_truncated is true with a budget_note saying how many of how many fit and the as_of that reads the older ones. The newest wait is always returned whole, even one larger than the budget by itself. wait_count still counts every wait in the window and shown is the number in the reply. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetSignificantWaits(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each wait's whole query_text instead of a 300-character preview. Default false.")] bool full_text = false) =>
        AnswerAsync("get_health_parser_significant_waits", dataService, serverManager, server_name, hours_back, limit, as_of, async read =>
        {
            var (rows, captured) = await dataService.GetSignificantWaitsWithCaptureAsync(read.ServerId, hours_back, asOfUtc: read.WindowEnd);
            if (rows.Count == 0)
                return await EmptyAsync(read, SystemHealthParser.WaitInfoEvent,
                    $"none was significant (needs a real session and a non-BACKUP statement unless it is a worker-thread wait, at least {SystemHealthSignificance.SignificantWaitMinDurationMs} ms, and a wait type off the idle list)",
                    capturedInWindow: captured, healthyWhenNoNote: true);

            var reply = await DataAsync(read, [("wait_count", rows.Count)], "waits", rows, r => new
            {
                event_time = r.EventTime?.ToString("o"),
                wait_type = r.WaitType,
                duration_ms = r.DurationMs,
                /* Signal duration is the part spent runnable AFTER the resource was granted, so a
                   signal close to the total is CPU pressure wearing a wait type's name. */
                signal_duration_ms = r.SignalDurationMs,
                wait_resource = r.WaitResource,
                session_id = r.SessionId,
                query_text = full_text ? r.QueryText : McpHelpers.StatementPreview(r.QueryText, TextPreviewLength),
                query_text_truncated = !full_text && r.QueryText?.Length > TextPreviewLength,
                query_text_length = r.QueryText?.Length
            });
            return CapToBudget(reply, "waits", rows.Select(r => r.EventTime).ToList(), full_text, McpResponseBudget.DefaultBytes);
        });

    /// <summary>The longest <c>query_text</c> of a significant wait, or <c>message</c> of a severe error, without <c>full_text</c>. At this length a default page of 50 rows fits the response budget.</summary>
    private const int TextPreviewLength = 300;

    /// <summary>Holds a newest-first page to the response budget. The oldest rows are left off, whole.</summary>
    private static string CapToBudget(string reply, string rowsKey, IReadOnlyList<DateTime?> times, bool fullText, int budgetBytes) =>
        McpResponseBudget.CapArrayInReply(
            reply, rowsKey, "newest first", rowsKey,
            kept => (fullText ? $"Omit full_text to fit more {rowsKey} as previews. " : string.Empty)
                + McpEventListBudget.CutRemedy(kept, "oldest", times[kept - 1], times[0]),
            "budget_truncated", "budget_note", budgetBytes,
            onKept: (payload, kept) => payload["shown"] = kept);

    /// <summary>One call's server and window, once both are resolved and validated.</summary>
    private sealed record SystemHealthRead(LocalDataService Store, int ServerId, string ServerName, int HoursBack, int Limit, DateTime WindowEnd)
    {
        internal DateTime WindowStart => WindowEnd.AddHours(-HoursBack);

        internal ReadPhaseSplit Phases { get; } = new();

        internal Task<DateTime?> LastCaptureAsync() => Phases.TimeAsync("last capture", () => Store.GetLastSystemHealthCaptureAsync(ServerId));
    }

    /// <summary>Resolves the server, validates the window and the limit, and runs <paramref name="answer"/> over them.</summary>
    private static async Task<string> AnswerAsync(
        string toolName, LocalDataService dataService, ServerManager serverManager, string? serverName, int hoursBack, int limit, string? asOf,
        Func<SystemHealthRead, Task<string>> answer)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, serverName);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hoursBack, asOf, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            return await answer(new SystemHealthRead(dataService, resolved.ServerId, resolved.DisplayName, hoursBack, limit, windowEnd));
        }
        catch (Exception ex) { return McpHelpers.FormatError(toolName, ex); }
    }

    /// <summary>
    /// A data answer: the window and its coverage (#4966, always present), the source witness (#3541), the tool's own
    /// <paramref name="facts"/>, then the first <c>limit</c> rows under <paramref name="rowsKey"/>.
    /// </summary>
    private static async Task<string> DataAsync<TRow>(
        SystemHealthRead read, (string Key, object? Value)[] facts, string rowsKey, List<TRow> rows, Func<TRow, object> shape)
    {
        var lastCapturedAt = await read.LastCaptureAsync();
        var notice = await read.Phases.TimeAsync("window notice", () => WindowNoticeAsync(read));
        var payload = new Dictionary<string, object?>
        {
            ["server"] = read.ServerName,
            ["hours_back"] = read.HoursBack,
            ["effective_start"] = notice.EffectiveStart,
            ["window_truncated"] = notice.WindowTruncated,
            ["truncation_note"] = notice.TruncationNote,
            ["source_observed"] = true,
            ["last_captured_at"] = Stamp(lastCapturedAt),
        };
        foreach (var (key, value) in facts) payload[key] = value;
        payload["shown"] = Math.Min(rows.Count, read.Limit);
        payload[rowsKey] = rows.Take(read.Limit).Select(shape);
        return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The window notice (#4966), from the coverage floor over all event types on <c>event_time</c>, so no shown row is older than its
    /// floor. A data answer over a window of 90 minutes or less starts no probe, an empty one always does.
    /// </summary>
    private static async Task<McpQueryTools.McpWindowNotice> WindowNoticeAsync(SystemHealthRead read, bool emptyAnswer = false)
    {
        var notice = await McpQueryTools.WindowNoticeAsync(
            () => read.Store.GetQueryWindowFloorAsync(QueryWindowRelation.SystemHealthEvents, read.ServerId, read.WindowStart, read.WindowEnd),
            read.WindowStart, read.WindowEnd, SystemHealthCollectorName, emptyAnswer: emptyAnswer);
        if (!emptyAnswer)
        {
            return notice;
        }

        /* #12948: an empty answer is an all-clear only where the collector watched the window to its end. The row floor's own cut note
           stays only for a window that was watched from a later start to its end. */
        var verdict = await read.Store.JudgeWatchedRangeAsync(read.ServerId, SystemHealthCollectorName, read.WindowStart, read.WindowEnd);
        return notice.WindowTruncated && verdict.Kind == WatchKind.PartlyWatched && !(verdict.ToUtc < read.WindowEnd)
            ? notice with { WindowState = verdict.State }
            : notice.Judged(verdict, read.WindowEnd);
    }

    /// <summary>
    /// What zero rows means for one system_health category: not collected on this engine (#2511, first because an Azure SQL Database has
    /// no session to start), else the rung <see cref="EmptyRungAsync"/> reaches, unless the server is offline (#7167).
    /// Each tool calls this directly: the capability check follows a helper one level only.
    /// </summary>
    private static async Task<string> EmptyAsync(
        SystemHealthRead read, string eventType, string noneQualifiedBecause, int? capturedInWindow = null,
        IReadOnlyDictionary<string, int>? notificationCounts = null, bool healthyWhenNoNote = false)
    {
        var answer = await McpEngineCapability.NotCollectedStatusAsync(read.Store, read.ServerId, read.ServerName, SystemHealthCollectorName, awsRdsKind: AwsRdsKind.None)
            ?? await EmptyRungAsync(read, eventType, noneQualifiedBecause, capturedInWindow, notificationCounts, healthyWhenNoNote);
        return await McpQueryTools.OfflineInsteadOfEmptyAsync(read.Store, read.ServerId, read.WindowEnd, answer, read.WindowStart);
    }

    /// <summary>
    /// An absence must say what it is an absence of (#2484). What the window itself measured answers first, and the collector's newest
    /// run is asked only where it measured nothing (#10212). A session that has never been read is <c>unavailable</c>, never
    /// <c>empty</c> (#3541). <c>McpMissMessageParityPinTests</c> holds the sentences shared with Darling.
    /// </summary>
    private static async Task<string> EmptyRungAsync(
        SystemHealthRead read, string eventType, string noneQualifiedBecause, int? capturedInWindow,
        IReadOnlyDictionary<string, int>? notificationCounts, bool healthyWhenNoNote)
    {
        var (store, serverId, serverName, range) = (read.Store, read.ServerId, read.ServerName, (read.WindowStart, read.WindowEnd));
        var forServer = $"for {serverName} {McpHelpers.InTheLast(CountText.Plural(read.HoursBack, "hour"))}";
        var lastCapturedAt = await read.LastCaptureAsync();
        var captured = capturedInWindow ?? await store.CountSystemHealthEventsAsync(serverId, eventType, read.HoursBack, asOfUtc: read.WindowEnd);
        /* Read before any rung: rung 1 reports this type's own newest capture, not the session's. */
        var lastOfType = await store.GetLastSystemHealthCaptureOfTypeAsync(serverId, eventType);

        /* #6441: a run that found the ring buffer truncated is blind to its newest events, so none of the rungs below is true.
           #6827: any run inside this window counts, so an as_of replay answers for its own window. */
        var stretch = await store.GetTruncatedCollectorRunsInWindowAsync(serverId, SystemHealthCollectorName, read.WindowStart, read.WindowEnd);
        if (stretch is { } truncatedRuns && RingBufferTruncationNote.Describe(truncatedRuns.NewestNote) is { } truncation)
        {
            return Witness("unavailable",
                RingBufferTruncationNote.HealthParserMessage(eventType, serverName, read.HoursBack, truncation, truncatedRuns, captured, noneQualifiedBecause),
                counts: notificationCounts);
        }

        if (captured > 0)
        {
            var heldNotice = await WindowNoticeAsync(read, emptyAnswer: true);
            /* #13036: captured events are held whether or not a run was logged, so their count stays in the answer. */
            var factual = $"{CountText.Plural(captured, $"{eventType} event")} {(captured == 1 ? "was" : "were")} captured {forServer} and {noneQualifiedBecause}";
            return Witness("empty",
                heldNotice.WatchSentence is { } unwatched
                    ? $"{factual}. {unwatched}"
                    : heldNotice.QuietUnlessCut(factual, ". Events ARE being captured, so this is the healthy answer for this read rather than missing data."),
                heldNotice, counts: notificationCounts);
        }

        if (await McpRuntimePrecondition.StatusAsync(store, serverId, serverName, SystemHealthCollectorName, range: range) is { } precondition)
        {
            return precondition;
        }

        var notice = await WindowNoticeAsync(read, emptyAnswer: true);
        if (lastOfType is { } seen)
        {
            return Witness("empty",
                notice.QuietUnlessCut(
                    $"No {eventType} events were captured {forServer}. This server has captured them before (the newest was stored at {Stamp(seen)})",
                    ", so nothing happened in this window: widen hours_back to reach the most recent events."),
                notice);
        }

        /* #12948: an event of another type, or a clean newest run, proves the session is read, not that this range was watched to its end. */
        string QuietIfWatched(string quiet, string claim) =>
            (notice.WatchSentence ?? notice.TruncationNote) is { } unwatched ? $"{quiet}. {unwatched}" : quiet + claim;

        if (lastCapturedAt is { } alive)
        {
            return Witness("empty",
                QuietIfWatched(
                    $"No {eventType} events were captured {forServer}",
                    $", but its system_health session is being read (the collector last stored an event of another type at {Stamp(alive)}), so for this category the absence is a measurement: the engine did not record one in this window. Not a blind spot."),
                notice);
        }

        /* #6453: only a newest run that read the live session through its event_file target proves the session held no events. The ring
           buffer path also records SUCCESS for a dead session, so a run with its note stays unavailable below. */
        var runNote = await store.GetLatestCollectorRunNoteAsync(serverId, SystemHealthCollectorName);
        if (SystemHealthSourceNote.ReadThroughEventFile(runNote))
        {
            return Witness("empty",
                QuietIfWatched(
                    $"No system_health events of ANY type were captured {forServer}",
                    ", and that is a true negative rather than missing data: the system_health collector's newest run read the live session through its event_file target and found no events. get_collection_health shows the run history."),
                notice);
        }

        /* #10212: a newest run that succeeded and left no note at all had nothing to store.
           Only get_health_parser_significant_waits passes healthyWhenNoNote. */
        if (healthyWhenNoNote
            && string.IsNullOrWhiteSpace(runNote)
            && await McpRuntimePrecondition.HealthyEmptyMessageAsync(store, serverId, serverName, SystemHealthCollectorName, "system_health events", range) is { } healthyEmpty)
        {
            return Witness("empty", healthyEmpty, notice);
        }

        /* #7005: a server whose collector has never run answers bare, which keeps it apart from one whose collector ran and stored nothing. */
        var ranBefore = await store.HasCollectorRunAsync(serverId, SystemHealthCollectorName);
        return Witness("unavailable",
            $"No system_health events of ANY type have EVER been captured for {serverName}, so this is NOT an all-clear: there is nothing here to be clear about. This read is served from the collected system_health ring buffer: check that collection is running for this server and that its system_health session is started before concluding nothing happened.",
            ranBefore ? notice : null, sourceObserved: false);

        /* The witness sits beside status and message, and only the window notice goes under hints. The serializer writes a null member,
           so the two optional keys are added only when they have a value. */
        string Witness(
            string status, string message, McpQueryTools.McpWindowNotice? hints = null, bool sourceObserved = true,
            IReadOnlyDictionary<string, int>? counts = null)
        {
            var answer = new Dictionary<string, object?>
            {
                ["status"] = status,
                ["message"] = message,
                ["source_observed"] = sourceObserved,
                ["last_captured_at"] = Stamp(lastCapturedAt),
                ["last_captured_of_type_at"] = Stamp(lastOfType),
                ["events_in_window"] = captured,
            };
            if (counts is not null) answer["notification_counts"] = counts;
            if (hints is { } window) answer["hints"] = window.AsHints();
            return JsonSerializer.Serialize(answer, McpHelpers.JsonOptions);
        }
    }

    /// <summary>The store's naive-UTC collection stamp as a UTC instant ending in Z (#11216); null stays null.</summary>
    private static string? Stamp(DateTime? stamp) => McpHelpers.FormatUtcInstant(stamp);
}
