using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The system_health parse-on-read MCP tools over Lite's DuckDB store. Each shreds raw event_xml with
/// <c>SystemHealthParser</c> and gates it through <c>SystemHealthSignificance</c> (the viewer's System Events set, System Health
/// alone ungated), windowed on the XE event_time and capped at limit.
///
/// <para>Each publishes <c>source_observed</c> and <c>last_captured_at</c> (#3541), and a server whose session has never been
/// read answers <c>unavailable</c>, never <c>empty</c> (<see cref="EmptyAsync"/>). Darling's twin does the same.</para>
///
/// <para>#4966: data answers carry <c>effective_start</c>, <c>window_truncated</c> and <c>truncation_note</c> (under
/// <c>hints</c> when <c>empty</c>), from the coverage floor over all event types on <c>event_time</c>, so no shown row is older
/// than its floor. <c>not_collected</c> and <c>unavailable</c> answers carry no keys.</para>
/// </summary>
[McpServerToolType]
public sealed class McpHealthParserTools
{
    /// <summary>
    /// The collector every one of these nine reads is served by. Named once so the #2511 capability probe asks about the same collector
    /// on both SKUs. A test holds the names passed to the probe to <c>CollectorCatalog</c>, because an unknown name answers "supported".
    /// </summary>
    private const string SystemHealthCollectorName = "system_health_events";

    /// <summary>The table the window notice names: the one every read below is served from.</summary>
    private const string SystemHealthTable = "system_health_events";

    /// <summary>
    /// #4966: the window notice of one of the nine reads, over the window the read took. A data answer over a window of
    /// 90 minutes or less starts no probe, an empty one always does.
    /// </summary>
    private static async Task<McpQueryTools.McpWindowNotice> WindowNoticeAsync(
        LocalDataService dataService, int serverId, int hoursBack, DateTime windowEnd, bool emptyAnswer = false)
    {
        var requestedStart = windowEnd.AddHours(-hoursBack);
        var notice = await McpQueryTools.WindowNoticeAsync(
            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.SystemHealthEvents, serverId, requestedStart, windowEnd),
            requestedStart, windowEnd, SystemHealthTable, emptyAnswer: emptyAnswer);
        if (!emptyAnswer)
        {
            return notice;
        }

        /* #12948: an empty answer is an all-clear only where the collector watched the window to its end. The row floor's own cut note
           stays only for a window that was watched from a later start to its end. */
        var verdict = await dataService.JudgeWatchedRangeAsync(serverId, SystemHealthCollectorName, requestedStart, windowEnd);
        return notice.WindowTruncated && verdict.Kind == WatchKind.PartlyWatched && !(verdict.ToUtc < windowEnd)
            ? notice with { WindowState = verdict.State }
            : notice.Judged(verdict, windowEnd);
    }

    [McpServerTool(Name = "get_health_parser_system_health"), Description("Gets parsed system_health health indicators (the sp_server_diagnostics component results) over an event_time window ending at as_of, newest first. Ungated: every parsed event is returned. An empty answer with status empty is a real result: nothing of this kind was recorded in this window. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets parsed system_health extended event data: overall health indicators (spinlock backoffs, sick spinlocks, latch warnings, dump requests, non-yielding tasks, SQL vs system CPU, bad pages) captured by sp_server_diagnostics. On SQL Server on Linux, system_cpu_utilization is null and system_cpu_note says why, because the host figure is not reported there. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetSystemHealth(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var rows = await dataService.GetSystemHealthAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none carried a SYSTEM component result with a timestamp (the other four sp_server_diagnostics components feed the sibling reads)", capturedInWindow: null, lastCapturedAt), windowEnd.AddHours(-hours_back));

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #7416 item 1: SQL Server on Linux reports no usable host CPU, so System CPU is null and this says why. */
                system_cpu_note = SystemHealthHostCpu.NoteFor(await dataService.GetHostOsVersionAsync(resolved.ServerId)),
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                total_entries = rows.Count,
                shown = Math.Min(rows.Count, limit),
                entries = rows.Take(limit).Select(r => new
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
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_system_health", ex); }
    }

    [McpServerTool(Name = "get_health_parser_severe_errors"), Description("Gets severe errors from system_health over an event_time window ending at as_of, newest first. Gated: severity 19 or higher only, benign connection-reset error numbers excluded, so a lower-severity error is never listed. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets severe errors from system_health (severity >= 19, benign connection-reset numbers excluded): error number, severity, state, database, and message. These are critical SQL Server events (stack dumps, fatal errors). " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetSevereErrors(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            /* #5244: database_name appended LAST (H1). The store keeps no database name for these events, so the reader filters in C#,
               after the severity gate and before the counts and the cap, on the name each error's database_id carried AT THE ERROR'S
               TIME (#5373, the name the rows show); a blank is "no filter". */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var rows = await dataService.GetSevereErrorsAsync(
                resolved.ServerId, hours_back, databaseNames: database is null ? null : new[] { database }, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);
            if (rows.Count == 0)
                return McpHelpers.WithDatabase(await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.ErrorReportedEvent,
                    $"none was a significant severe error (severity {SystemHealthSignificance.SevereErrorMinSeverity}+ and off the benign connection-reset list)"
                        + McpDatabaseSelection.ForChosen(database is null ? null : new[] { database }), capturedInWindow: null, lastCapturedAt), windowEnd.AddHours(-hours_back)), database)!;

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                database_name = database,
                error_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                errors = rows.Take(limit).Select(r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    error_number = r.ErrorNumber,
                    severity = r.Severity,
                    state = r.State,
                    database_id = r.DatabaseId,
                    database_name = r.DatabaseName,
                    message = r.Message
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_severe_errors", ex); }
    }

    [McpServerTool(Name = "get_health_parser_io_issues"), Description("Gets I/O issues from system_health (IO_SUBSYSTEM component results) over an event_time window ending at as_of, newest first. Gated: WARNING-state results only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets I/O-related issues from system_health (IO_SUBSYSTEM component): 15-second I/O warnings, long I/O request counts, and the longest pending request duration with its file path. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetIOIssues(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var rows = await dataService.GetIoIssuesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none was an IO_SUBSYSTEM component result in the WARNING state", capturedInWindow: null, lastCapturedAt), windowEnd.AddHours(-hours_back));

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                issue_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                issues = rows.Take(limit).Select(r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    state = r.State,
                    io_latch_timeouts = r.IoLatchTimeouts,
                    interval_long_ios = r.IntervalLongIos,
                    total_long_ios = r.TotalLongIos,
                    longest_pending_requests_duration_ms = r.LongestPendingRequestsDurationMs,
                    longest_pending_requests_file_path = r.LongestPendingRequestsFilePath
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_io_issues", ex); }
    }

    [McpServerTool(Name = "get_health_parser_scheduler_issues"), Description("Gets scheduler problems (deadlocked, non-yielding, stalled) and utilization samples from system_health over an event_time window ending at as_of, newest first. Problems always show. Gated: only samples where SQL Server's own CPU is pinned, other processes are using half the box or more, or memory utilization has dropped to half or below. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> A problem row carries problem, opcode (Begin or End), node_id, scheduler, worker_utilization, user_mode_time_ms and kernel_mode_time_ms, all null on a sample. A utilization sample gives: SQL Server CPU percent, other-process CPU percent, idle CPU percent, memory utilization percent, page faults, and working-set change in MB. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetSchedulerIssues(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var rows = await dataService.GetSchedulerIssuesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);
            /* #7688: on SQL Server on Linux the read clears Other-Process CPU and Idle (idle reads 0), and the answer says why. */
            var hostOs = await dataService.GetHostOsVersionAsync(resolved.ServerId);
            if (rows.Count == 0)
                return SystemHealthHostCpu.WithNote(await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.SchedulerMonitorEvent,
                    "none was a scheduler problem or a significant scheduler-monitor sample (SQL CPU, other-process CPU, or memory utilization outside the warning thresholds)", capturedInWindow: null, lastCapturedAt), windowEnd.AddHours(-hours_back)), hostOs)!;

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                system_cpu_note = SystemHealthHostCpu.SchedulerNoteFor(hostOs),
                last_captured_at = Stamp(lastCapturedAt),
                issue_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                issues = rows.Take(limit).Select(r => new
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
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_scheduler_issues", ex); }
    }

    [McpServerTool(Name = "get_health_parser_memory_conditions"), Description("Gets memory-condition snapshots from system_health over an event_time window ending at as_of, newest first. Gated: only snapshots whose last notification is RESOURCE_MEMPHYSICAL_LOW. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory condition snapshots from system_health (RESOURCE_MEMPHYSICAL_LOW): low-memory notifications, out-of-memory exceptions, and the memory-manager report (available physical/virtual/paging memory, working set, VM reserved/committed, pages, and the physical/virtual memory-low flags). The reply is held to the 32,768-byte response budget: when the events do not fit, the newest whole events are kept and budget_truncated is true with a budget_note saying how many of how many fit, the limit that fits, and the as_of that reads the events before the oldest one shown; event_count still counts every event in the window and shown is the number of events in the reply. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetMemoryConditions(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var rows = await dataService.GetMemoryConditionsAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none was a RESOURCE component result carrying a low-memory (RESOURCE_MEMPHYSICAL_LOW) notification", capturedInWindow: null, lastCapturedAt), windowEnd.AddHours(-hours_back));

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            var reply = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                event_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                events = rows.Take(limit).Select(r => new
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
                })
            }, McpHelpers.JsonOptions);

            /* #11243: a week of low-memory snapshots, each a full memory-manager report, ran past the 32,768-byte response budget with no word of
               it. The events stay newest first and the oldest are left off, whole events only, and the reply says so (budget_truncated, budget_note
               with how many of how many fit, and the as_of that reaches the events left off).
               event_count stays the count of every event in the window and shown becomes the number of events the reply holds. rows[kept - 1]
               is the oldest event kept, since the events are newest first. Darling's twin does the same. */
            return McpResponseBudget.CapArrayInReply(
                reply, "events", "newest first", "events",
                kept => McpEventListBudget.CutRemedy(kept, "oldest", rows[kept - 1].EventTime, rows[0].EventTime),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes,
                onKept: (payload, kept) => payload["shown"] = kept);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_memory_conditions", ex); }
    }

    [McpServerTool(Name = "get_health_parser_cpu_tasks"), Description("Gets CPU task results from system_health (QUERY_PROCESSING component) over an event_time window ending at as_of, newest first. Gated: WARNING-state results with at least 10 pending tasks only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets CPU task events from system_health (QUERY_PROCESSING component): worker thread counts (max/created/idle), tasks completed within the interval, pending tasks and oldest pending task wait time, plus deadlock/blocking flags. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetCPUTasks(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var rows = await dataService.GetCpuTasksAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.SpServerDiagnosticsEvent,
                    $"none was a QUERY_PROCESSING component result in the WARNING state with at least {SystemHealthSignificance.CpuTaskMinPendingTasks} pending tasks", capturedInWindow: null, lastCapturedAt), windowEnd.AddHours(-hours_back));

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                event_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                events = rows.Take(limit).Select(r => new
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
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_cpu_tasks", ex); }
    }

    [McpServerTool(Name = "get_health_parser_memory_broker"), Description("Gets memory broker notifications from system_health over an event_time window ending at as_of, newest first. Gated: SHRINK notifications only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory broker events from system_health: broker ratio changes and target adjustments (currently predicated / allocated / previously allocated), with new_target, overall, currently_predicated, currently_allocated and previously_allocated in 8 KB pages, the broker name, and the notification (SHRINK; the gate returns no other). The broker carries STABLE, GROW or SHRINK, and a shrink is not always an incident, since a broker lowers its target under ordinary workload shifts too. notification_counts splits events_in_window by notification value (for example GROW 12, SHRINK 0, STABLE 40), so a window with no SHRINK still shows what the broker did. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetMemoryBroker(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* #11244: the call's read lock wait and phases, for the slow-read line the finally block writes, as get_query_store_regressions keeps them. */
        using var lockWaits = ReadLockWaitTally.Begin();
        var phases = new ReadPhaseSplit();
        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var (rows, significantCount, notificationCounts, rawEventCount) = await dataService.GetMemoryBrokerWithCountsAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, phases: phases, limit: limit);
            var lastCapturedAt = await phases.TimeAsync("last capture", () => dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId));
            if (rows.Count == 0)
                return await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.MemoryBrokerEvent,
                    "none carried a SHRINK notification (STABLE and GROW broker adjustments are routine; notification_counts shows what the window held)", capturedInWindow: null, lastCapturedAt, notificationCounts), windowEnd.AddHours(-hours_back));

            var notice = await phases.TimeAsync("window notice", () => WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd));

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                event_count = significantCount,
                /* #7466: every broker event the window held (the same raw count the empty reply gives) and its split by notification value, so a reader sees what the SHRINK gate filtered out. */
                events_in_window = rawEventCount,
                notification_counts = notificationCounts,
                shown = Math.Min(rows.Count, limit),
                events = rows.Take(limit).Select(r => new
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
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_memory_broker", ex); }
        finally
        {
            ReportSlowMemoryBrokerRead(resolved.DisplayName, resolved.ServerId, hours_back, phases, lockWaits);
        }
    }

    /// <summary>
    /// #11244: one Information line when a <c>get_health_parser_memory_broker</c> call took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>,
    /// like <c>get_query_store_regressions</c>: the store's read lock wait over the call and the time of each phase in order.
    /// "other" is what no phase accounts for.
    /// </summary>
    private static void ReportSlowMemoryBrokerRead(string serverName, int serverId, int hoursBack, ReadPhaseSplit phases, ReadLockWaitTally lockWaits)
    {
        var total = phases.Total;
        if (total <= ReadLockWaitTally.SlowReadThreshold) return;

        AppLogger.Info("McpHealthParserTools",
            $"Memory broker read took {(long)total.TotalMilliseconds} ms for {serverName} (server {serverId}, {hoursBack} hours): " +
            $"{lockWaits.DescribeLockWait()}, {phases.Describe(total)}");
    }

    [McpServerTool(Name = "get_health_parser_memory_node_oom"), Description("Gets memory-node out-of-memory events from system_health over an event_time window ending at as_of, newest first. Ungated: every recorded OOM is returned. An empty answer with status empty is a real result: nothing of this kind was recorded in this window. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory node OOM events from system_health: out-of-memory conditions on specific NUMA nodes, with the node's physical/virtual/page-file memory, target/reserved/committed KB, the failure type, and the memory-low flags. Never gated: every recorded OOM is returned. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetMemoryNodeOOM(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var rows = await dataService.GetMemoryNodeOomAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.MemoryNodeOomEvent,
                    "none shredded to a memory-node OOM record (this category is ungated, so a captured OOM event that parsed would be here)", capturedInWindow: null, lastCapturedAt), windowEnd.AddHours(-hours_back));

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                event_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                events = rows.Take(limit).Select(r => new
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
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_memory_node_oom", ex); }
    }

    [McpServerTool(Name = "get_health_parser_significant_waits"), Description("Gets individual waits from system_health, one row per wait_info event with the waiting statement's SQL text, over an event_time window ending at as_of, newest first. Floors: real session and non-BACKUP SQL (SOS_WORKER needs neither), at least 500 ms, a non-idle wait type; shorter waits are never listed. get_wait_stats has the instance-wide totals. An empty answer with status empty is a real result: nothing in this window passed the floors, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets significant individual waits from system_health: one row per wait_info event where a real session's non-BACKUP statement, or a task waiting for a worker thread (SOS_WORKER, session 0, no query_text), waited at least 500 ms on a wait type that is not idle/background - the wait type, total and signal duration, the wait resource, the session id and the waiting statement. get_wait_stats gives the instance-wide totals and can never name the statement that paid them; this is the individual waits, with their SQL text. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetSignificantWaits(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var (rows, captured) = await dataService.GetSignificantWaitsWithCaptureAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var lastCapturedAt = await dataService.GetLastSystemHealthCaptureAsync(resolved.ServerId);

            if (rows.Count == 0)
            {
                /*
                    The read this family's empty ladder was modelled on (#2484): events captured but none
                    significant is the healthy state and costs no extra query - the reader already counted
                    them; nothing captured in the window needs the probe to tell a quiet window from a server
                    whose wait_info has never been collected, because "no significant waits" is exactly what
                    an operator wants to hear and a caller who believes it stops looking. Since #3541 A12 the
                    ladder lives in EmptyAsync and all nine reads climb it; only the gate's own description
                    (the four conditions) is this tool's to word. Darling's twin climbs the same ladder in the
                    same words.
                */
                return await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, await EmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, SystemHealthParser.WaitInfoEvent,
                    $"none was significant (needs a real session and a non-BACKUP statement unless it is a worker-thread wait, at least {SystemHealthSignificance.SignificantWaitMinDurationMs} ms, and a wait type off the idle list)",
                    capturedInWindow: captured, lastCapturedAt, healthyWhenNoNote: true), windowEnd.AddHours(-hours_back));
            }

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's system_health data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                wait_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                waits = rows.Take(limit).Select(r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    wait_type = r.WaitType,
                    duration_ms = r.DurationMs,
                    /* Signal duration is the part spent runnable AFTER the resource was granted, so a
                       signal close to the total is CPU pressure wearing a wait type's name. */
                    signal_duration_ms = r.SignalDurationMs,
                    wait_resource = r.WaitResource,
                    session_id = r.SessionId,
                    query_text = r.QueryText
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) { return McpHelpers.FormatError("get_health_parser_significant_waits", ex); }
    }

    /* ─────────────────────────── the four nothings (#3541 A12) ─────────────────────────── */

    /// <summary>
    /// What zero rows means for one system_health category. An absence must say what it is an absence of (#2484).
    /// <list type="number">
    /// <item>Events of the type stored in the window, none past the significance gate: healthy.</item>
    /// <item>Captured before but not in this window: quiet, with the last capture time.</item>
    /// <item>This type never, but the session is read (other categories stored): healthy for a memory-node OOM or severe error.</item>
    /// <item>Nothing ever: <c>empty</c> only when the newest run is SUCCESS and read the live session through its event_file target
    /// (<c>SystemHealthSourceNote.ReadThroughEventFile</c>, #6453), else <c>unavailable</c> (#3524). The engine-capability probe
    /// (#2511) goes first, because an Azure SQL Database has no session to start.</item>
    /// </list>
    /// <para>Every rung carries <c>source_observed</c> and <c>last_captured_at</c> (#3541). The <c>empty</c> rungs also carry the
    /// window-floor keys under <c>hints</c> (#4966). Darling's <c>DarlingMcpHealthParserTools.EmptyAsync</c> is the twin, and
    /// <c>McpMissMessageParityPinTests</c> holds the shared sentences.</para>
    /// <para>The offline wrap (<c>McpQueryTools.OfflineInsteadOfEmptyAsync</c>, #7167) sits at the call sites, so the capability
    /// question stays inside this method, where the wiring scan reads it.</para>
    /// </summary>
    private static async Task<string> EmptyAsync(
        LocalDataService dataService, int serverId, string serverName, int hoursBack, DateTime windowEnd, string eventType,
        string noneQualifiedBecause, int? capturedInWindow, DateTime? lastCapturedAt, IReadOnlyDictionary<string, int>? notificationCounts = null,
        bool healthyWhenNoNote = false)
    {
        /* #10212: the engine gate first (permanent outranks fixable). The collector's newest run (a named skip: a stopped session, a refused
           grant) is asked below, after the rungs that answer from what the window measured. Darling's twin does the same. */
        if (await McpEngineCapability.NotCollectedStatusAsync(dataService, serverId, serverName, SystemHealthCollectorName, awsRdsKind: AwsRdsKind.None) is { } notCollected)
        {
            return notCollected;
        }

        var captured = capturedInWindow
            ?? await dataService.CountSystemHealthEventsAsync(serverId, eventType, hoursBack, asOfUtc: windowEnd);
        /* The type-scoped probe runs on every rung: on rung 1 the type exists in the window, and the stamp it
           returns is THIS type's newest capture rather than the server-level witness standing in for it. */
        var lastOfType = await dataService.GetLastSystemHealthCaptureOfTypeAsync(serverId, eventType);

        /* #6441, ahead of every rung: when a collection run found the ring buffer truncated, the read is blind to the newest
           events of that run, so none of "healthy", "quiet" or "never fired" is true. #6827: that is asked of the runs INSIDE
           this read's window (any one of them, not only the last), so an as_of replay answers for its own window and not
           for today's run. */
        var stretch = await dataService.GetTruncatedCollectorRunsInWindowAsync(
            serverId, SystemHealthCollectorName, windowEnd.AddHours(-hoursBack), windowEnd);
        if (stretch is { } truncatedRuns && RingBufferTruncationNote.Describe(truncatedRuns.NewestNote) is { } truncation)
        {
            return WitnessStatus(
                "unavailable",
                RingBufferTruncationNote.HealthParserMessage(eventType, serverName, hoursBack, truncation, truncatedRuns, captured, noneQualifiedBecause),
                sourceObserved: true, lastCapturedAt, lastCapturedOfTypeAt: lastOfType, eventsInWindow: captured, notificationCounts: notificationCounts);
        }

        if (captured > 0)
        {
            var notice = await WindowNoticeAsync(dataService, serverId, hoursBack, windowEnd, emptyAnswer: true);
            /* #13036: captured events are held whether or not a run was logged, so their count stays in the answer. */
            var factual = $"{CountText.Plural(captured, $"{eventType} event")} {(captured == 1 ? "was" : "were")} captured for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} and {noneQualifiedBecause}";
            return WitnessStatus(
                "empty",
                notice.WatchSentence is { } unwatched
                    ? $"{factual}. {unwatched}"
                    : notice.QuietUnlessCut(
                        factual: factual,
                        coveredClaim: ". Events ARE being captured, so this is the healthy answer for this read rather than missing data."),
                sourceObserved: true, lastCapturedAt, lastCapturedOfTypeAt: lastOfType, eventsInWindow: captured,
                hints: notice.AsHints(), notificationCounts: notificationCounts);
        }

        /* #10212: the precondition answers only where the window holds no measured answer, so it comes after rung 1 and the truncation rung above
           (events of this type captured, or a truncated run in the window, are measured) and before the rungs that say nothing was measured. */
        if (await McpRuntimePrecondition.StatusAsync(dataService, serverId, serverName, SystemHealthCollectorName, range: (windowEnd.AddHours(-hoursBack), windowEnd)) is { } precondition)
        {
            return precondition;
        }

        if (lastOfType is DateTime seen)
        {
            var notice = await WindowNoticeAsync(dataService, serverId, hoursBack, windowEnd, emptyAnswer: true);
            return WitnessStatus(
                "empty",
                notice.QuietUnlessCut(
                    factual: $"No {eventType} events were captured for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. This server has captured them before (the newest was stored at {Stamp(seen)})",
                    coveredClaim: ", so nothing happened in this window: widen hours_back to reach the most recent events."),
                sourceObserved: true, lastCapturedAt, lastCapturedOfTypeAt: seen, eventsInWindow: 0,
                hints: notice.AsHints());
        }

        if (lastCapturedAt is DateTime alive)
        {
            var notice = await WindowNoticeAsync(dataService, serverId, hoursBack, windowEnd, emptyAnswer: true);
            var quiet = $"No {eventType} events were captured for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}";
            /* #12948: an event of another type proves the session is read, not that this range was watched to its end. */
            return WitnessStatus(
                "empty",
                (notice.WatchSentence ?? notice.TruncationNote) is { } unwatched
                    ? $"{quiet}. {unwatched}"
                    : $"{quiet}, but its system_health session is being read (the collector last stored an event of another type at {Stamp(alive)}), so for this category the absence is a measurement: the engine did not record one in this window. Not a blind spot.",
                sourceObserved: true, alive, lastCapturedOfTypeAt: null, eventsInWindow: 0,
                hints: notice.AsHints());
        }

        /* #6453: nothing of any type ever, but the collector's newest run is SUCCESS and read the live session through its
           event_file target (no ring buffer fallback, no truncation): a running session was read to the end and held no
           events. That is a true negative. Every other newest run (a ring buffer read, a fallback, no run) keeps the
           unavailable text below, because the ring buffer path also records SUCCESS for a dead session. */
        var runNote = await dataService.GetLatestCollectorRunNoteAsync(serverId, SystemHealthCollectorName);
        if (SystemHealthSourceNote.ReadThroughEventFile(runNote))
        {
            var notice = await WindowNoticeAsync(dataService, serverId, hoursBack, windowEnd, emptyAnswer: true);
            var quiet = $"No system_health events of ANY type were captured for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}";
            /* #12948: the newest run speaks for its own read, so the all-clear also needs the range watched to its end. */
            return WitnessStatus(
                "empty",
                (notice.WatchSentence ?? notice.TruncationNote) is { } unwatched
                    ? $"{quiet}. {unwatched}"
                    : $"{quiet}, and that is a true negative rather than missing data: the system_health collector's newest run read the live session through its event_file target and found no events. get_collection_health shows the run history.",
                sourceObserved: true, lastCapturedAt: null, lastCapturedOfTypeAt: null, eventsInWindow: 0,
                hints: notice.AsHints());
        }

        /* #10212: get_health_parser_significant_waits only. system_health_events can finish a run with nothing to store, so a newest run that
           SUCCEEDED and left no note at all is a true negative: empty. A run that left a note (event_file_fallback and the other ring buffer
           notes) is not taken for one above, because the ring buffer path also records SUCCESS for a dead session. Darling's twin. */
        if (healthyWhenNoNote
            && string.IsNullOrWhiteSpace(runNote)
            && await McpRuntimePrecondition.HealthyEmptyMessageAsync(dataService, serverId, serverName, SystemHealthCollectorName, "system_health events", (windowEnd.AddHours(-hoursBack), windowEnd)) is { } healthyEmpty)
        {
            return WitnessStatus(
                "empty",
                healthyEmpty,
                sourceObserved: true, lastCapturedAt: null, lastCapturedOfTypeAt: null, eventsInWindow: 0,
                hints: (await WindowNoticeAsync(dataService, serverId, hoursBack, windowEnd, emptyAnswer: true)).AsHints());
        }

        /* #7005: a server whose collector has never run at all answers bare (the never-captured rule, which keeps it apart from a quiet one); one
           whose collector ran but stored no event also says whether the store holds the window, as every other rung above does. */
        var ranBefore = await dataService.HasCollectorRunAsync(serverId, SystemHealthCollectorName);
        var ranNotice = await WindowNoticeAsync(dataService, serverId, hoursBack, windowEnd, emptyAnswer: true);
        return WitnessStatus(
                "unavailable",
                $"No system_health events of ANY type have EVER been captured for {serverName}, so this is NOT an all-clear: there is nothing here to be clear about. This read is served from the collected system_health ring buffer: check that collection is running for this server and that its system_health session is started before concluding nothing happened.",
                sourceObserved: false, lastCapturedAt: null, lastCapturedOfTypeAt: null, eventsInWindow: 0,
                hints: ranBefore ? ranNotice.AsHints() : null);
    }

    /// <summary>
    /// <see cref="McpHelpers.Status"/> with the source witness beside <c>status</c> and <c>message</c>: <c>source_observed</c> and
    /// <c>last_captured_at</c> plus what this rung measured (<c>last_captured_of_type_at</c>, <c>events_in_window</c>), at the top
    /// level. Only the #4966 window-floor trio goes under <c>hints</c>, which an <c>empty</c> rung passes in.
    /// </summary>
    private static string WitnessStatus(
        string status, string message, bool sourceObserved, DateTime? lastCapturedAt, DateTime? lastCapturedOfTypeAt, int eventsInWindow,
        object? hints = null, IReadOnlyDictionary<string, int>? notificationCounts = null)
    {
        /* The serializer writes a null member, so hints is added only when there is one: the unavailable rung keeps its shape. */
        var answer = new Dictionary<string, object?>
        {
            ["status"] = status,
            ["message"] = message,
            ["source_observed"] = sourceObserved,
            ["last_captured_at"] = Stamp(lastCapturedAt),
            ["last_captured_of_type_at"] = Stamp(lastCapturedOfTypeAt),
            ["events_in_window"] = eventsInWindow,
        };
        /* #7466: only the memory-broker read passes counts. */
        if (notificationCounts is not null) answer["notification_counts"] = notificationCounts;
        if (hints is not null) answer["hints"] = hints;
        return JsonSerializer.Serialize(answer, McpHelpers.JsonOptions);
    }

    /// <summary>The store's naive-UTC collection stamp (last_captured_at, last_captured_of_type_at) as a UTC instant ending in Z (#11216); null stays null.</summary>
    private static string? Stamp(DateTime? stamp) => McpHelpers.FormatUtcInstant(stamp);
}
