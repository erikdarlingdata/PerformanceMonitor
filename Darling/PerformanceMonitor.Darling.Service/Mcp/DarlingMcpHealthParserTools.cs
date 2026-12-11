/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The system_health parse-on-read MCP tools — get_health_parser_cpu_tasks / _io_issues / _memory_broker /
/// _memory_conditions / _memory_node_oom / _scheduler_issues / _severe_errors / _significant_waits /
/// _system_health — served over Darling's Postgres store, the SAME nine tools the Dashboard's
/// <c>McpHealthParserTools</c> exposes. Where the Dashboard reads its server-side-parsed
/// <c>collect.HealthParser_*</c> tables, these PARSE ON READ: the raw <c>system_health_events</c> the
/// collector captured are shredded by the shared
/// <see cref="SystemHealthParser"/> (PerformanceMonitor.Common — reused, NOT re-implemented) and gated by
/// <see cref="SystemHealthSignificance"/>, exactly as the viewer's System Events tab does. The
/// result is the same SIGNIFICANT warning set the Dashboard surfaces (its collector runs sp_HealthParser at
/// <c>@warnings_only = 1</c>); System Health is the one UNGATED category (its corruption/contention counter
/// series plots every snapshot, matching the viewer's <c>GetSystemHealthAsync</c>).
///
/// <para>
/// Reads flow through <see cref="DarlingSystemHealthReader"/> — a STORED read (no live monitored-server hit)
/// windowed on the XE <c>event_time</c> (the event's real time, the viewer's choice). The result rows carry
/// every column sp_HealthParser logs for the category (the Common record's full field set — a superset of
/// the Dashboard tool's projection), each surfaced as the event's <c>event_time</c> plus the category
/// columns; the store's synthetic row id and collection_time (a persistence artifact of the Dashboard's
/// parsed-table architecture) have no analog in the parse-on-read record and are omitted. Severe-error
/// <c>database_name</c> is resolved from the collected size-stats mapping (the DB-free shred left it null).
/// </para>
///
/// <para>
/// Every one of the nine publishes its SOURCE WITNESS (#3541 A12): <c>source_observed</c> — whether the
/// collector has ever stored a system_health event of any type for this server, i.e. whether the ring buffer
/// has ever been read into the store — and <c>last_captured_at</c>, the collector's newest capture. A zero-row
/// window is then one of four nothings (<see cref="EmptyAsync"/>) and says which; a server whose session has
/// never been read answers <c>unavailable</c>, never <c>empty</c>. Before this, eight of the nine answered a
/// dead session with the same word a healthy quiet hour earns.
/// </para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpHealthParserTools
{
    /// <summary>
    /// The collector every one of these nine reads is served by. Named once so the #2511 capability probe
    /// asks about the same collector on every read and on both SKUs; a test scans both MCP trees for the
    /// names passed to the probe and holds them to <c>CollectorCatalog</c>, because an unknown name would
    /// answer "supported" and silently restore the old wrong message.
    /// </summary>
    private const string SystemHealthCollectorName = "system_health_events";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_system_health"), Description("Gets parsed system_health health indicators (the sp_server_diagnostics component results) over an event_time window ending at as_of, newest first. Ungated: every parsed event is returned. An empty answer with status empty is a real result: nothing of this kind was recorded in this window. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets parsed system_health extended event data: overall health indicators (spinlock backoffs, sick spinlocks, latch warnings, dump requests, non-yielding tasks, SQL vs system CPU, bad pages) captured by sp_server_diagnostics. On SQL Server on Linux, system_cpu_utilization is null and system_cpu_note says why, because the host figure is not reported there. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetSystemHealth(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            /* The corruption + contention counter series is UNGATED (no warnings-only filter) — the viewer's
               GetSystemHealthAsync keeps every SYSTEM snapshot that has a timestamp. */
            var c = await CollectAsync(postgres, server_name, hours_back, limit, as_of,
                SystemHealthParser.SpServerDiagnosticsEvent,
                xml => One(SystemHealthParser.ParseSystemHealth(xml)),
                r => r.EventTime.HasValue, cancellationToken);
            if (c.EarlyReturn != null) return c.EarlyReturn;
            if (c.Rows.Count == 0)
                return await EmptyAsync(postgres, c, hours_back, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none carried a SYSTEM component result with a timestamp (the other four sp_server_diagnostics components feed the sibling reads)", logger, cancellationToken);

            /* The earliest event is taken from every qualifying row, before the page limit applies: the read has no SQL cap, so the store
               really reaches that event, and shown / total_entries show the page cap. With a small limit, effective_start can therefore
               name an event no returned row carries. */
            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);
            /* #7416 item 1: SQL Server on Linux reports no usable host CPU, so System CPU is left out (null) and the reason named. */
            var hostOs = await DarlingSystemHealthReader.GetHostOsVersionAsync(postgres, c.ServerId, cancellationToken);
            var rows = SystemHealthHostCpu.Apply(c.Rows, hostOs);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                system_cpu_note = SystemHealthHostCpu.NoteFor(hostOs),
                source_observed = true,
                last_captured_at = Stamp(c.LastCapturedAt),
                total_entries = c.Rows.Count,
                shown = Math.Min(c.Rows.Count, limit),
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
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_system_health", ex); }
    }

    /// <summary>The web page's CPU chart (#6158): the same parsed SYSTEM snapshots, but the answer is one row per time bucket
    /// (the mean of each CPU reading) across the whole window, instead of the newest <c>limit</c> rows. A day of snapshots used
    /// to stop at the limit and draw only its newest hours. The width is <paramref name="bucket_minutes"/>, or sized so the
    /// answer fits <paramref name="budget"/> (the web page's plot-sized ask, #7661) or <see cref="TrendBudget.Chart"/>'s point budget. Not an MCP tool: the agent read keeps its shape.</summary>
    internal static async Task<string> GetSystemHealthChart(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        int? bucket_minutes,
        string? as_of,
        TrendBudget? budget = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 2, budget ?? TrendBudget.Chart, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var c = await CollectAsync(postgres, server_name, hours_back, 50, as_of,
                SystemHealthParser.SpServerDiagnosticsEvent,
                xml => One(SystemHealthParser.ParseSystemHealth(xml)),
                r => r.EventTime.HasValue, cancellationToken);
            if (c.EarlyReturn != null) return c.EarlyReturn;
            if (c.Rows.Count == 0)
                return await EmptyAsync(postgres, c, hours_back, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none carried a SYSTEM component result with a timestamp (the other four sp_server_diagnostics components feed the sibling reads)", logger, cancellationToken);

            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);
            /* #7416 item 1: as in the entries read, System CPU is null (never a flat 0 or 100) where the host cannot report it. */
            var hostOs = await DarlingSystemHealthReader.GetHostOsVersionAsync(postgres, c.ServerId, cancellationToken);
            var buckets = BucketCpu(SystemHealthHostCpu.Apply(c.Rows, hostOs), bucketMinutes);
            /* The corruption and contention charts (#6295): the Viewer's first five sick spinlock types, oldest snapshot first. */
            var (spinlockTypes, spinlockTypeCount) = SickSpinlockTypes(c.Rows);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                system_cpu_note = SystemHealthHostCpu.NoteFor(hostOs),
                source_observed = true,
                last_captured_at = Stamp(c.LastCapturedAt),
                bucket_minutes = bucketMinutes,
                snapshots = c.Rows.Count,
                sick_spinlock_types = spinlockTypes,
                /* #8187: how many sick spinlock types the window had, so the page can say "top 5 of N types" when some were left out. */
                sick_spinlock_type_count = spinlockTypeCount,
                /* Every bucket is shown, so the page's row-limit notice (total_entries above shown) never fires on this answer. */
                total_entries = buckets.Count,
                shown = buckets.Count,
                entries = buckets.Select(b => new
                {
                    event_time = b.Start.ToString("o"),
                    system_cpu_utilization = b.SystemCpu,
                    sql_cpu_utilization = b.SqlCpu,
                    snapshots = b.Snapshots,
                    /* Counters (#6295): the largest value any snapshot in the bucket carried, so one bad page is never averaged
                       away. null when no snapshot in the bucket carried the attribute (a gap, never a made-up 0); 0 is a real 0. */
                    bad_pages_detected = b.BadPagesDetected,
                    interval_dump_requests = b.IntervalDumpRequests,
                    is_access_violation_occurred = b.IsAccessViolationOccurred,
                    write_access_violation_count = b.WriteAccessViolationCount,
                    non_yielding_tasks_reported = b.NonYieldingTasksReported,
                    latch_warnings = b.LatchWarnings,
                    sick_spinlocks = b.SickSpinlocks.Where(x => spinlockTypes.Contains(x.Key))
                        .Select(x => new { type = x.Key, backoffs = x.Value })
                })
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_system_health", ex); }
    }

    /// <summary>One bucket of the chart read: where it starts, the mean of each CPU reading in it, and (#6295) the largest value of
    /// each Corruption / Contention counter and of each sick spinlock type's backoffs. A counter no snapshot in the bucket
    /// carried is null.</summary>
    internal readonly record struct CpuBucket(
        DateTime Start, double? SystemCpu, double? SqlCpu, int Snapshots,
        long? BadPagesDetected = null, long? IntervalDumpRequests = null, long? IsAccessViolationOccurred = null,
        long? WriteAccessViolationCount = null, long? NonYieldingTasksReported = null, long? LatchWarnings = null,
        IReadOnlyDictionary<string, long>? SickSpinlocksOrNull = null)
    {
        public IReadOnlyDictionary<string, long> SickSpinlocks => SickSpinlocksOrNull ?? new Dictionary<string, long>();
    }

    /// <summary>SQL Server writes "none" into sickSpinlockType when no spinlock is sick. That is the healthy answer, not a spinlock
    /// type: the web chart leaves it out (the Viewer would draw a flat line named "none").</summary>
    private static bool IsSickSpinlock(string? type) =>
        !string.IsNullOrEmpty(type) && !string.Equals(type, "none", StringComparison.OrdinalIgnoreCase);

    /// <summary>How many sick spinlock types the chart read names: the ones with the most backoffs in the window, as the Viewer's chart draws (#8187).</summary>
    internal const int SickSpinlockSeriesLimit = 5;

    /// <summary>The sick spinlock types the Viewer's Sick Spinlocks chart draws (#8187): the <see cref="SickSpinlockSeriesLimit"/> types with
    /// the most backoffs in the window (a snapshot with no count counts as 1, the value it plots as), busiest first and ties by name; and
    /// how many types there were, so the page can say when it left some out. The chart read names them once so the page draws the same
    /// series in the same order.</summary>
    internal static (List<string> Top, int Total) SickSpinlockTypes(IEnumerable<SystemHealthRecord> rows)
    {
        var ranked = rows
            .Where(r => r.EventTime.HasValue && IsSickSpinlock(r.SickSpinlockType))
            .GroupBy(r => r.SickSpinlockType!, StringComparer.Ordinal)
            .OrderByDescending(g => g.Sum(r => (double)(r.SpinlockBackoffs ?? 1)))
            .ThenBy(g => g.Key, StringComparer.Ordinal)
            .Select(g => g.Key)
            .ToList();
        return (ranked.Take(SickSpinlockSeriesLimit).ToList(), ranked.Count);
    }

    /// <summary>Groups the snapshots into <paramref name="bucketMinutes"/>-wide buckets aligned to the UTC epoch (every ladder
    /// width divides a day, so none straddles midnight) and averages each CPU reading over the snapshots that carry it.
    /// Oldest bucket first; a bucket with no snapshot is not made up.</summary>
    internal static List<CpuBucket> BucketCpu(IEnumerable<SystemHealthRecord> rows, int bucketMinutes)
    {
        var width = TimeSpan.FromMinutes(Math.Max(1, bucketMinutes)).Ticks;
        static double? Mean(IEnumerable<long?> values)
        {
            var present = values.Where(v => v.HasValue).Select(v => (double)v!.Value).ToList();
            return present.Count == 0 ? null : Math.Round(present.Average(), 1);
        }
        static long? Peak(IEnumerable<long?> values)
        {
            var present = values.Where(v => v.HasValue).Select(v => v!.Value).ToList();
            return present.Count == 0 ? null : present.Max();
        }

        return rows
            .Where(r => r.EventTime.HasValue)
            .GroupBy(r => r.EventTime!.Value.Ticks / width)
            .OrderBy(g => g.Key)
            .Select(g => new CpuBucket(
                new DateTime(g.Key * width, DateTimeKind.Utc),
                Mean(g.Select(r => r.SystemCpuUtilization)),
                Mean(g.Select(r => r.SqlCpuUtilization)),
                g.Count(),
                Peak(g.Select(r => r.BadPagesDetected)),
                Peak(g.Select(r => r.IntervalDumpRequests)),
                Peak(g.Select(r => r.IsAccessViolationOccurred)),
                Peak(g.Select(r => r.WriteAccessViolationCount)),
                Peak(g.Select(r => r.NonYieldingTasksReported)),
                Peak(g.Select(r => r.LatchWarnings)),
                /* The Viewer plots a sick spinlock's backoffs, or 1 when the snapshot names the type without a count. */
                g.Where(r => IsSickSpinlock(r.SickSpinlockType))
                    .GroupBy(r => r.SickSpinlockType!)
                    .ToDictionary(t => t.Key, t => t.Max(r => r.SpinlockBackoffs ?? 1))))
            .ToList();
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_severe_errors"), Description("Gets severe errors from system_health over an event_time window ending at as_of, newest first. Gated: severity 19 or higher only, benign connection-reset error numbers excluded, so a lower-severity error is never listed. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets severe errors from system_health (severity >= 19, benign connection-reset numbers excluded): error number, severity, state, database, and message. These are critical SQL Server events (stack dumps, fatal errors). " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetSevereErrors(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetSevereErrors(postgres, server_name, hours_back, limit, DatabaseFilter.One(database_name), as_of, logger, cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5245). The MCP tool passes <c>DatabaseFilter.One(database_name)</c> (blank is every
    /// database) and the web route the repeated keys (#5244). Every answer shape echoes <c>database_name</c> (the name for one
    /// database, "the chosen databases" for two or more, null for all). The store keeps no database name for these events, so the filter runs
    /// in C#, on the name each error's <c>database_id</c> carried AT THE ERROR'S TIME (<c>names.Resolve(id, eventTime)</c>, the name
    /// the row shows, #5373), compared ordinally, AFTER the severity gate and BEFORE the counts and the page limit:
    /// <c>error_count</c> and the page are the chosen databases' errors. An error whose id resolves to no name (no database
    /// context, or an id the collected history never saw) is in no chosen database while a filter is active. A database id
    /// reused by a second database therefore matches each error by the name it had then.
    /// </summary>
    internal static async Task<string> GetSevereErrors(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        int limit,
        DatabaseFilter databases,
        string? as_of,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var xmls = await DarlingSystemHealthReader.ReadEventXmlAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, SystemHealthParser.ErrorReportedEvent, cancellationToken);
            var lastCapturedAt = await DarlingSystemHealthReader.GetLastCaptureAsync(postgres, resolved.ServerId, cancellationToken);

            var rows = xmls
                .Select(SystemHealthParser.ParseSevereError)
                .Where(r => r != null && SystemHealthSignificance.IsSignificant(r))
                .Select(r => r!)
                .ToList();
            /* database_id → name resolution needs the collected size-stats history (the shred left it null). #5373: each
               error gets the name its id carried at the error's own time, not the server's latest name for the id.
               #5244: the database filter matches on that same per-error name (the store has none), in C#, before the counts
               and the page cap, so the history is read for every gated error under a filter and only for the errors shown
               otherwise. */
            var names = await DatabaseNameHistoryReader.ReadAsync(
                postgres, resolved.ServerId,
                (databases.IsAll ? rows.Take(limit) : rows).Select(r => (r.DatabaseId, r.EventTime)),
                McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (!databases.IsAll)
                rows = rows.Where(r => names.IsIn(r.DatabaseId, r.EventTime, databases.Names)).ToList();
            var shown = rows.Take(limit).ToList();
            if (rows.Count == 0)
                return McpHelpers.WithDatabase(await EmptyAsync(
                    postgres, new Collected<SevereErrorRecord>(null, resolved.ServerId, resolved.ServerName, resolved.DisplayName, rows, xmls.Count, lastCapturedAt, now),
                    hours_back, SystemHealthParser.ErrorReportedEvent,
                    $"none was a significant severe error (severity {SystemHealthSignificance.SevereErrorMinSeverity}+ and off the benign connection-reset list)"
                        + DarlingMcpBlockingTools.ForChosenDatabases(databases), logger, cancellationToken), databases.Describe())!;

            var collected = new Collected<SevereErrorRecord>(null, resolved.ServerId, resolved.ServerName, resolved.DisplayName, rows, xmls.Count, lastCapturedAt, now);
            var notice = await NoticeAsync(postgres, collected, hours_back, EarliestOf(rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(lastCapturedAt),
                database_name = databases.Describe(),
                error_count = rows.Count,
                shown = Math.Min(rows.Count, limit),
                errors = shown.Select(r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    error_number = r.ErrorNumber,
                    severity = r.Severity,
                    state = r.State,
                    database_id = r.DatabaseId,
                    database_name = names.Resolve(r.DatabaseId, r.EventTime),
                    message = r.Message
                })
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_severe_errors", ex); }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_io_issues"), Description("Gets I/O issues from system_health (IO_SUBSYSTEM component results) over an event_time window ending at as_of, newest first. Gated: WARNING-state results only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets I/O-related issues from system_health (IO_SUBSYSTEM component): 15-second I/O warnings, long I/O request counts, and the longest pending request duration with its file path. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetIOIssues(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            /* IO_SUBSYSTEM fans one event out to one row per pending-request file — a many-per-event shred. */
            var c = await CollectAsync(postgres, server_name, hours_back, limit, as_of,
                SystemHealthParser.SpServerDiagnosticsEvent,
                SystemHealthParser.ParseIoIssues,
                SystemHealthSignificance.IsSignificant, cancellationToken);
            if (c.EarlyReturn != null) return c.EarlyReturn;
            if (c.Rows.Count == 0)
                return await EmptyAsync(postgres, c, hours_back, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none was an IO_SUBSYSTEM component result in the WARNING state", logger, cancellationToken);

            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(c.LastCapturedAt),
                issue_count = c.Rows.Count,
                shown = Math.Min(c.Rows.Count, limit),
                issues = c.Rows.Take(limit).Select(r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    state = r.State,
                    io_latch_timeouts = r.IoLatchTimeouts,
                    interval_long_ios = r.IntervalLongIos,
                    total_long_ios = r.TotalLongIos,
                    longest_pending_requests_duration_ms = r.LongestPendingRequestsDurationMs,
                    longest_pending_requests_file_path = r.LongestPendingRequestsFilePath
                })
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_io_issues", ex); }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_scheduler_issues"), Description("Gets scheduler-monitor utilization samples from system_health over an event_time window ending at as_of, newest first. Gated: only samples where SQL Server's own CPU is pinned, other processes are using half the box or more, or memory utilization has dropped to half or below. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets scheduler-monitor utilization samples from system_health: SQL Server CPU percent, other-process CPU percent, idle CPU percent, memory utilization percent, page faults, and working-set change in MB. Significant when SQL CPU is pinned (>= 90), other-process CPU is high (>= 50), or memory utilization is low (<= 50). " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetSchedulerIssues(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var c = await CollectAsync(postgres, server_name, hours_back, limit, as_of,
                SystemHealthParser.SchedulerMonitorEvent,
                xml => One(SystemHealthParser.ParseSchedulerIssue(xml)),
                SystemHealthSignificance.IsSignificant, SystemHealthHostCpu.Apply, cancellationToken);
            if (c.EarlyReturn != null) return c.EarlyReturn;
            if (c.Rows.Count == 0)
                return SystemHealthHostCpu.WithNote(await EmptyAsync(postgres, c, hours_back, SystemHealthParser.SchedulerMonitorEvent,
                    "none was a significant scheduler-monitor sample (SQL CPU, other-process CPU, or memory utilization outside the warning thresholds)", logger, cancellationToken), c.HostOs)!;

            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                system_cpu_note = SystemHealthHostCpu.SchedulerNoteFor(c.HostOs),
                last_captured_at = Stamp(c.LastCapturedAt),
                issue_count = c.Rows.Count,
                shown = Math.Min(c.Rows.Count, limit),
                issues = c.Rows.Take(limit).Select(r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    sql_cpu_utilization = r.SqlCpuUtilization,
                    other_process_cpu = r.OtherProcessCpu,
                    system_idle = r.SystemIdle,
                    memory_utilization = r.MemoryUtilization,
                    page_faults = r.PageFaults,
                    working_set_delta_mb = r.WorkingSetDeltaMb
                })
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_scheduler_issues", ex); }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_memory_conditions"), Description("Gets memory-condition snapshots from system_health over an event_time window ending at as_of, newest first. Gated: only snapshots whose last notification is RESOURCE_MEMPHYSICAL_LOW. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory condition snapshots from system_health (RESOURCE_MEMPHYSICAL_LOW): low-memory notifications, out-of-memory exceptions, and the memory-manager report (available physical/virtual/paging memory, working set, VM reserved/committed, pages, and the physical/virtual memory-low flags). The reply is held to the 32,768-byte response budget: when the events do not fit, the newest whole events are kept and budget_truncated is true with a budget_note saying how many of how many fit, the limit that fits, and the as_of that reads the events before the oldest one shown; event_count still counts every event in the window and shown is the number of events in the reply. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static Task<string> GetMemoryConditions(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetMemoryConditions(postgres, server_name, hours_back, limit, as_of, McpResponseBudget.DefaultBytes, logger, cancellationToken);

    /// <summary>
    /// #11243: get_health_parser_memory_conditions under an explicit <paramref name="responseByteBudget"/>. The MCP tool passes
    /// <see cref="McpResponseBudget.DefaultBytes"/> and keeps the newest whole events that fit it, still newest first. A null budget keeps every
    /// event, as the web viewer's <c>/api/read</c> mirror reads it.
    /// </summary>
    internal static async Task<string> GetMemoryConditions(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? as_of,
        int? responseByteBudget, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            var c = await CollectAsync(postgres, server_name, hours_back, limit, as_of,
                SystemHealthParser.SpServerDiagnosticsEvent,
                xml => One(SystemHealthParser.ParseMemoryConditions(xml)),
                SystemHealthSignificance.IsSignificant, cancellationToken);
            if (c.EarlyReturn != null) return c.EarlyReturn;
            if (c.Rows.Count == 0)
                return await EmptyAsync(postgres, c, hours_back, SystemHealthParser.SpServerDiagnosticsEvent,
                    "none was a RESOURCE component result carrying a low-memory (RESOURCE_MEMPHYSICAL_LOW) notification", logger, cancellationToken);

            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(c.LastCapturedAt),
                event_count = c.Rows.Count,
                shown = Math.Min(c.Rows.Count, limit),
                events = c.Rows.Take(limit).Select(r => new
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
            var reply = Finish(notice, json);

            /* #11243: a week of low-memory snapshots, each a full memory-manager report, ran past the 32,768-byte response budget with no word of
               it. The MCP tool keeps the newest whole events that fit, still newest first, and says so (budget_truncated, budget_note with how
               many of how many fit, and the as_of that reaches the events left off). event_count stays the count of every event in the window and
               shown becomes the number of events the reply holds. c.Rows[kept - 1] is the oldest event kept, since the events are newest first.
               The web mirror passes no budget and keeps every event it was asked for. Lite's twin does the same. */
            return responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArrayInReply(
                    reply, "events", "newest first", "events",
                    kept => McpEventListBudget.CutRemedy(kept, "oldest", c.Rows[kept - 1].EventTime),
                    "budget_truncated", "budget_note", byteBudget,
                    onKept: (payload, kept) => payload["shown"] = kept)
                : reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_memory_conditions", ex); }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_cpu_tasks"), Description("Gets CPU task results from system_health (QUERY_PROCESSING component) over an event_time window ending at as_of, newest first. Gated: WARNING-state results with at least 10 pending tasks only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets CPU task events from system_health (QUERY_PROCESSING component): worker thread counts (max/created/idle), tasks completed within the interval, pending tasks and oldest pending task wait time, plus deadlock/blocking flags. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetCPUTasks(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var c = await CollectAsync(postgres, server_name, hours_back, limit, as_of,
                SystemHealthParser.SpServerDiagnosticsEvent,
                xml => One(SystemHealthParser.ParseCpuTasks(xml)),
                SystemHealthSignificance.IsSignificant, cancellationToken);
            if (c.EarlyReturn != null) return c.EarlyReturn;
            if (c.Rows.Count == 0)
                return await EmptyAsync(postgres, c, hours_back, SystemHealthParser.SpServerDiagnosticsEvent,
                    $"none was a QUERY_PROCESSING component result in the WARNING state with at least {SystemHealthSignificance.CpuTaskMinPendingTasks} pending tasks", logger, cancellationToken);

            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(c.LastCapturedAt),
                event_count = c.Rows.Count,
                shown = Math.Min(c.Rows.Count, limit),
                events = c.Rows.Take(limit).Select(r => new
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
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_cpu_tasks", ex); }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_memory_broker"), Description("Gets memory broker notifications from system_health over an event_time window ending at as_of, newest first. Gated: SHRINK notifications only. An empty answer with status empty is a real result: nothing in this window passed the gate, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory broker events from system_health: broker ratio changes and target adjustments (currently predicated / allocated / previously allocated), the broker name, and the notification (SHRINK; the gate returns no other). The broker carries STABLE, GROW or SHRINK, and a shrink is not always an incident, since a broker lowers its target under ordinary workload shifts too. notification_counts splits events_in_window by notification value (for example GROW 12, SHRINK 0, STABLE 40), so a window with no SHRINK still shows what the broker did. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetMemoryBroker(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            /* #11244: the store counts the events that are only counted and hands back the XML of the rest. An event in the one shape SQL Server
               writes whose notification is not SHRINK is counted and dropped by the gate, so its notification is read in the store
               (DarlingSystemHealthReader.BrokerEventsForCountingSql) and its XML never crosses into .NET. Every other event (a SHRINK, one in another
               shape, one with no notification node) comes back and is shredded, so the rows, notification_counts and events_in_window are those of
               shredding every event. The early returns are CollectAsync's own: an unknown server, then a window or limit refused. */
            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
            if (error != null) return error;

            var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            var storeRead = System.Diagnostics.Stopwatch.StartNew();
            var (stored, xmls) = await DarlingSystemHealthReader.ReadBrokerEventsForCountingAsync(
                postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, cancellationToken);
            var storeReadMs = storeRead.ElapsedMilliseconds;
            var lastCapturedAt = await DarlingSystemHealthReader.GetLastCaptureAsync(postgres, resolved.ServerId, cancellationToken);

            /* #7466: every broker event the reply can show is kept so the reply counts them by notification value before the gate drops the STABLE
               and GROW ones; the store's counts are added under the key CountBrokerNotifications gives the same value. */
            var shredTime = System.Diagnostics.Stopwatch.StartNew();
            var all = new List<MemoryBrokerRecord>();
            var rows = new List<MemoryBrokerRecord>();
            var shredded = 0;
            foreach (var xml in xmls)
            {
                var record = SystemHealthSignificance.ShredBrokerForCounting(xml, x => { shredded++; return SystemHealthParser.ParseMemoryBroker(x); });
                if (record == null) continue;
                all.Add(record);
                if (SystemHealthSignificance.IsSignificant(record)) rows.Add(record);
            }

            var notificationCounts = SystemHealthSignificance.CountBrokerNotifications(all);
            var rawEventCount = xmls.Count;
            foreach (var (notification, events) in stored)
            {
                SystemHealthSignificance.AddBrokerNotificationCount(notificationCounts, notification, events);
                rawEventCount += events;
            }

            logger?.LogInformation("get_health_parser_memory_broker server={Server} hours_back={HoursBack} store_read_ms={StoreReadMs} shred_ms={ShredMs} events_in_window={RowsRead} xml_returned={XmlReturned} shredded={Shredded} rows_returned={RowsReturned}",
                resolved.ServerName, hours_back, storeReadMs, shredTime.ElapsedMilliseconds, rawEventCount, xmls.Count, shredded, rows.Count);
            var c = new Collected<MemoryBrokerRecord>(null, resolved.ServerId, resolved.ServerName, resolved.DisplayName, rows, rawEventCount, lastCapturedAt, windowEnd,
                NotificationCounts: notificationCounts, AsOfNamed: !string.IsNullOrWhiteSpace(as_of));
            if (c.Rows.Count == 0)
                return await EmptyAsync(postgres, c, hours_back, SystemHealthParser.MemoryBrokerEvent,
                    "none carried a SHRINK notification (STABLE and GROW broker adjustments are routine; notification_counts shows what the window held)", logger, cancellationToken);

            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(c.LastCapturedAt),
                event_count = c.Rows.Count,
                events_in_window = c.RawEventCount,
                notification_counts = notificationCounts,
                shown = Math.Min(c.Rows.Count, limit),
                events = c.Rows.Take(limit).Select(r => new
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
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_memory_broker", ex); }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_memory_node_oom"), Description("Gets memory-node out-of-memory events from system_health over an event_time window ending at as_of, newest first. Ungated: every recorded OOM is returned. An empty answer with status empty is a real result: nothing of this kind was recorded in this window. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets memory node OOM events from system_health: out-of-memory conditions on specific NUMA nodes, with the node's physical/virtual/page-file memory, target/reserved/committed KB, the failure type, and the memory-low flags. Never gated: every recorded OOM is returned. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetMemoryNodeOOM(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            /* Memory-node OOM is never gated — every recorded OOM is significant (sp_HealthParser applies
               no WHERE filter to this category). */
            var c = await CollectAsync(postgres, server_name, hours_back, limit, as_of,
                SystemHealthParser.MemoryNodeOomEvent,
                xml => One(SystemHealthParser.ParseMemoryNodeOom(xml)),
                SystemHealthSignificance.IsSignificant, cancellationToken);
            if (c.EarlyReturn != null) return c.EarlyReturn;
            if (c.Rows.Count == 0)
                return await EmptyAsync(postgres, c, hours_back, SystemHealthParser.MemoryNodeOomEvent,
                    "none shredded to a memory-node OOM record (this category is ungated, so a captured OOM event that parsed would be here)", logger, cancellationToken);

            var notice = await NoticeAsync(postgres, c, hours_back, EarliestOf(c.Rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = c.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                source_observed = true,
                last_captured_at = Stamp(c.LastCapturedAt),
                event_count = c.Rows.Count,
                shown = Math.Min(c.Rows.Count, limit),
                events = c.Rows.Take(limit).Select(r => new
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
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_memory_node_oom", ex); }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_health_parser_significant_waits"), Description("Gets individual waits from system_health, one row per wait_info event with the waiting statement's SQL text, over an event_time window ending at as_of, newest first. Floors: a real session, a non-BACKUP statement, at least 500 ms, and a wait type off the idle/background list; shorter waits are never listed. get_wait_stats has the instance-wide totals. An empty answer with status empty is a real result: nothing in this window passed the floors, and events_in_window counts what was captured and filtered out. status unavailable with source_observed false is no evidence either way. <<GUIDE>> Gets significant individual waits from system_health: one row per wait_info event where a real session's non-BACKUP statement waited at least 500 ms on a wait type that is not idle/background, the wait type, total and signal duration, the wait resource, the session id and the waiting statement. get_wait_stats gives the instance-wide totals and can never name the statement that paid them; this is the individual waits, with their SQL text. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.SystemHealthEmptyWindows)]
    public static async Task<string> GetSignificantWaits(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of entries. Default 50.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            /*
                Written out rather than routed through CollectAsync because the raw event count is
                load-bearing here: zero significant waits out of a hundred captured events is a healthy
                server, and zero out of zero is a blind one. CollectAsync returns only the surviving rows,
                so the two would arrive indistinguishable.
            */
            var now = windowEnd;
            var xmls = await DarlingSystemHealthReader.ReadEventXmlAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, SystemHealthParser.WaitInfoEvent, cancellationToken);
            var lastCapturedAt = await DarlingSystemHealthReader.GetLastCaptureAsync(postgres, resolved.ServerId, cancellationToken);

            var rows = xmls
                .Select(SystemHealthParser.ParseSignificantWait)
                .Where(r => r != null && SystemHealthSignificance.IsSignificant(r))
                .Select(r => r!)
                .ToList();

            if (rows.Count == 0)
            {
                /*
                    The read this family's empty ladder was modelled on (#2484): events captured but none
                    significant is the healthy state and costs no extra query -- we already counted them;
                    nothing captured in the window needs the probe to tell a quiet window from a server
                    whose wait_info has never been collected, because "no significant waits" is exactly
                    what an operator wants to hear and a caller who believes it stops looking. Since #3541
                    A12 the ladder lives in EmptyAsync and all nine reads climb it; only the gate's own
                    description (the four conditions) is this tool's to word.
                */
                return await EmptyAsync(
                    postgres, new Collected<SignificantWaitRecord>(null, resolved.ServerId, resolved.ServerName, resolved.DisplayName, rows, xmls.Count, lastCapturedAt, now),
                    hours_back, SystemHealthParser.WaitInfoEvent,
                    $"none was significant (needs a real session, a non-BACKUP statement, at least {SystemHealthSignificance.SignificantWaitMinDurationMs} ms, and a wait type off the idle list)", healthyWhenNoNote: true, logger, cancellationToken);
            }

            var collected = new Collected<SignificantWaitRecord>(null, resolved.ServerId, resolved.ServerName, resolved.DisplayName, rows, xmls.Count, lastCapturedAt, now);
            var notice = await NoticeAsync(postgres, collected, hours_back, EarliestOf(rows.Select(r => r.EventTime)), emptyAnswer: false, logger, cancellationToken);

            return Finish(notice, JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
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
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { return McpHelpers.FormatError("get_health_parser_significant_waits", ex); }
    }

    /* ─────────────────────────── shared read + parse + filter ─────────────────────────── */

    /// <summary>The outcome of resolve + validate + read + shred + significance-filter: either an
    /// <see cref="EarlyReturn"/> string (a resolution error or #1224 validation) the tool returns verbatim,
    /// or the resolved <see cref="ServerId"/>/<see cref="ServerName"/> + the SIGNIFICANT parsed
    /// <see cref="Rows"/>. The id rides along for the #2511 engine-capability probe on the zero-row path —
    /// re-resolving the name there would be a second registry read, which could answer for a different server.</summary>
    private readonly record struct Collected<T>(
        string? EarlyReturn, int ServerId, string ServerName, string DisplayName, List<T> Rows, int RawEventCount, DateTime? LastCapturedAt, DateTime WindowEnd, IReadOnlyDictionary<string, int>? NotificationCounts = null, string? HostOs = null, bool AsOfNamed = false);

    /// <summary>
    /// Resolves the server, validates hours_back + as_of + limit, reads the raw event_xml for
    /// <paramref name="eventType"/> over the window, shreds each blob with <paramref name="shred"/> (the
    /// reused <see cref="SystemHealthParser"/> — 0..n records per event), and keeps only the rows
    /// <paramref name="significant"/> accepts. The seven gated categories pass their
    /// <see cref="SystemHealthSignificance"/> predicate; System Health passes an EventTime-present
    /// predicate (ungated, matching the viewer's chart read).
    /// <para>Also carries the two facts the payload owes under contract rule 5 (#3541 A12): how many raw
    /// events of the type the window held BEFORE the gate (so zero survivors out of a hundred captured
    /// reads as healthy, and zero out of zero does not), and the collector's newest capture of any type
    /// (so a caller can see whether the source was ever observed at all). The witness is one index-walk
    /// per call — see <see cref="DarlingSystemHealthReader.LastCaptureSql"/>.</para>
    /// </summary>
    private static Task<Collected<T>> CollectAsync<T>(
        NpgsqlDataSource postgres, string? serverName, int hoursBack, int limit, string? asOf, string eventType,
        Func<string, IEnumerable<T>> shred, Func<T, bool> significant, CancellationToken cancellationToken = default) where T : class =>
        CollectAsync(postgres, serverName, hoursBack, limit, asOf, eventType, shred, significant, null, cancellationToken);

    /// <summary><see cref="CollectAsync{T}(NpgsqlDataSource, string?, int, int, string?, string, Func{string, IEnumerable{T}}, Func{T, bool}, CancellationToken)"/>
    /// with <paramref name="hostAdjust"/> (#7688), applied to each shredded record with the server's host OS BEFORE the significance gate: the
    /// scheduler read clears the figures derived from idle CPU for a server that cannot report it.</summary>
    private static async Task<Collected<T>> CollectAsync<T>(
        NpgsqlDataSource postgres, string? serverName, int hoursBack, int limit, string? asOf, string eventType,
        Func<string, IEnumerable<T>> shred, Func<T, bool> significant, Func<T, string?, T>? hostAdjust, CancellationToken cancellationToken) where T : class
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, cancellationToken);
        if (error != null) return new Collected<T>(error, 0, "", "", new List<T>(), 0, null, default);

        var validation = DarlingReadWindow.Validate(hoursBack, asOf, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
        if (validation != null) return new Collected<T>(validation, 0, "", "", new List<T>(), 0, null, default);

        var now = windowEnd;
        var xmls = await DarlingSystemHealthReader.ReadEventXmlAsync(
            postgres, resolved.ServerId, now.AddHours(-hoursBack), now, eventType, cancellationToken);
        var lastCapturedAt = await DarlingSystemHealthReader.GetLastCaptureAsync(postgres, resolved.ServerId, cancellationToken);

        /* #7688: a read whose figures derive from the host's idle CPU clears them for a server that cannot report it BEFORE the
           significance gate, so a Linux sample does not pass the gate on a figure that is not real. */
        var hostOs = hostAdjust is null ? null : await DarlingSystemHealthReader.GetHostOsVersionAsync(postgres, resolved.ServerId, cancellationToken);

        var rows = new List<T>();
        foreach (var xml in xmls)
        {
            foreach (var parsed in shred(xml))
            {
                var record = parsed != null && hostAdjust != null ? hostAdjust(parsed, hostOs) : parsed;
                if (record != null && significant(record))
                    rows.Add(record);
            }
        }

        return new Collected<T>(null, resolved.ServerId, resolved.ServerName, resolved.DisplayName, rows, xmls.Count, lastCapturedAt, now, HostOs: hostOs, AsOfNamed: !string.IsNullOrWhiteSpace(asOf));
    }

    /* ─────────────────────────── the four nothings (#3541 A12) ─────────────────────────── */

    /// <summary>
    /// What zero rows means for one system_health category, which is four different things — and only the
    /// first two are good news. Modelled on get_health_parser_significant_waits' three-way ladder (#2484),
    /// which was the ONE read of the nine that refused to call a never-read session a clean bill; the other
    /// eight answered <c>empty</c> to everything, so a dead <c>system_health</c> session, a collector that
    /// never ran, and a healthy quiet hour all read as "no severe errors". Contract rule 5: zero is a
    /// measurement, and an absence must say what it is an absence OF.
    ///
    /// <para><b>Rung 1 — captured and gated out.</b> Events of the type WERE stored in the window; the
    /// shred + significance gate kept none. Healthy, and free: the raw count was taken on the data read.
    /// <b>Rung 2 — captured before, not in this window.</b> Quiet window; widening reaches the most recent
    /// events, and the message says when the last one was stored so the caller knows how far.
    /// <b>Rung 3 — this type never, but the session IS being read.</b> Other categories have been stored, so
    /// the ring buffer is reachable and the engine has simply never recorded one of these — for a
    /// memory-node OOM or a severe error that is the healthy measurement, not a blind spot, and it must not
    /// be called unavailable. <b>Rung 4 — nothing of any type, ever.</b> When the collector's newest run is SUCCESS and read the live
    /// session through its event_file target (<c>SystemHealthSourceNote.ReadThroughEventFile</c>, #6453) the session was read to the
    /// end and held nothing: <c>empty</c>, a true negative. Otherwise a dead session or a collector that
    /// never ran: <c>unavailable</c>, the #3524 shape, never <c>empty</c>. The #2511 engine-capability probe
    /// goes first on this rung because it is the stronger claim (an Azure SQL Database has no session to
    /// start), and its text stays exactly right for every engine that does collect this.</para>
    ///
    /// <para>Every rung carries the same two witness keys the data envelope carries
    /// (<c>source_observed</c>, <c>last_captured_at</c>) plus the rung's own evidence, at the top level
    /// beside <c>status</c> — the trend family's precedent (#3541 A2): a caller reads the witness without
    /// first checking which branch answered. The type-scoped probe runs only on the empty path, so
    /// the healthy data path costs one witness query, not two.</para>
    /// </summary>
    private static Task<string> EmptyAsync<T>(
        NpgsqlDataSource postgres, Collected<T> c, int hoursBack, string eventType, string noneQualifiedBecause,
        ILogger? logger = null, CancellationToken cancellationToken = default) =>
        EmptyAsync(postgres, c, hoursBack, eventType, noneQualifiedBecause, healthyWhenNoNote: false, logger, cancellationToken);

    /// <summary>
    /// The ladder above. <paramref name="healthyWhenNoNote"/> is get_health_parser_significant_waits' alone (#10212): a newest run that
    /// SUCCEEDED and left no note at all answers <c>empty</c> on the last rung.
    /// </summary>
    private static async Task<string> EmptyAsync<T>(
        NpgsqlDataSource postgres, Collected<T> c, int hoursBack, string eventType, string noneQualifiedBecause,
        bool healthyWhenNoNote, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        /* CollectAsync resolved as_of inside its own async frame, so the anchor InTheLast reads did not come back to this one: an
           as_of read said "in the last 168 hours" about a window that ended earlier. Set it again here, from what the read used. */
        if (c.AsOfNamed) McpHelpers.AnchorAsOf(c.WindowEnd);

        /* #10212: the engine gate first (permanent outranks fixable). The collector's newest run (a named skip: a stopped session, a refused
           grant) is asked below, after the rungs that answer from what the window measured. Lite's twin does the same. */
        if (await DarlingEngineCapability.NotCollectedStatusAsync(postgres, c.ServerId, c.DisplayName, SystemHealthCollectorName, cancellationToken) is { } notCollected)
        {
            return notCollected;
        }

        /* The type-scoped probe runs on every rung: on rung 1 the type exists in the window so the backward
           index walk stops at its first row, and the stamp it returns is THIS type's newest capture rather
           than the server-level witness standing in for it. */
        var lastOfType = await DarlingSystemHealthReader.GetLastCaptureOfTypeAsync(postgres, c.ServerId, eventType, cancellationToken);

        /* #6441, ahead of every rung: when a collection run found the ring buffer truncated, the read is blind to the newest
           events of that run, so none of "healthy", "quiet" or "never fired" is true. #6827: that is asked of the runs INSIDE
           this read's window (any one of them, not only the last), so an as_of replay answers for its own window and not
           for today's run. */
        var stretch = await DarlingSystemHealthReader.GetTruncatedRunsInWindowAsync(
            postgres, c.ServerId, SystemHealthCollectorName, c.WindowEnd.AddHours(-hoursBack), c.WindowEnd, cancellationToken);
        if (stretch is { } truncatedRuns && RingBufferTruncationNote.Describe(truncatedRuns.NewestNote) is { } truncation)
        {
            return WitnessStatus(
                "unavailable",
                RingBufferTruncationNote.HealthParserMessage(eventType, c.DisplayName, hoursBack, truncation, truncatedRuns, c.RawEventCount, noneQualifiedBecause),
                sourceObserved: true, c.LastCapturedAt, lastCapturedOfTypeAt: lastOfType, eventsInWindow: c.RawEventCount, notificationCounts: c.NotificationCounts);
        }

        if (c.RawEventCount > 0)
        {
            var notice = await NoticeAsync(postgres, c, hoursBack, null, emptyAnswer: true, logger, cancellationToken);
            return WitnessStatus(
                "empty",
                McpHelpers.QuietUnlessCut(
                    notice.WindowTruncated, notice.EffectiveStart,
                    factual: $"{CountText.Plural(c.RawEventCount, $"{eventType} event")} {(c.RawEventCount == 1 ? "was" : "were")} captured for {c.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} and {noneQualifiedBecause}",
                    coveredClaim: ". Events ARE being captured, so this is the healthy answer for this read rather than missing data."),
                sourceObserved: true, c.LastCapturedAt, lastCapturedOfTypeAt: lastOfType, eventsInWindow: c.RawEventCount, hints: notice.AsHints(), notificationCounts: c.NotificationCounts);
        }

        /* #10212: the precondition answers only where the window holds no measured answer, so it comes after rung 1 and the truncation rung above
           (events of this type captured, or a truncated run in the window, are measured) and before the rungs that say nothing was measured. */
        if (await DarlingRuntimePrecondition.StatusAsync(postgres, c.ServerId, c.DisplayName, SystemHealthCollectorName, cancellationToken) is { } precondition)
        {
            return precondition;
        }

        if (lastOfType is DateTime seen)
        {
            var notice = await NoticeAsync(postgres, c, hoursBack, null, emptyAnswer: true, logger, cancellationToken);
            /* #7167: from here on an empty ladder answer from an offline server is unavailable, as the get_pg_* reads do. */
            return await DarlingServerOfflineNote.EmptyAsync(postgres, c.ServerId, c.DisplayName, c.WindowEnd, WitnessStatus(
                "empty",
                McpHelpers.QuietUnlessCut(
                    notice.WindowTruncated, notice.EffectiveStart,
                    factual: $"No {eventType} events were captured for {c.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. This server has captured them before (the newest was stored at {Stamp(seen)})",
                    coveredClaim: ", so nothing happened in this window: widen hours_back to reach the most recent events."),
                sourceObserved: true, c.LastCapturedAt, lastCapturedOfTypeAt: seen, eventsInWindow: 0,
                hints: notice.AsHints()), cancellationToken, c.WindowEnd.AddHours(-hoursBack));
        }

        if (c.LastCapturedAt is DateTime alive)
        {
            return await DarlingServerOfflineNote.EmptyAsync(postgres, c.ServerId, c.DisplayName, c.WindowEnd, WitnessStatus(
                "empty",
                $"No {eventType} events have been captured for {c.DisplayName} at any time, but its system_health session is being read (the collector last stored an event of another type at {Stamp(alive)}), so for this category the absence is a measurement: the engine has not recorded one. Not a blind spot, and a wider window would not change it.",
                sourceObserved: true, alive, lastCapturedOfTypeAt: null, eventsInWindow: 0,
                hints: (await NoticeAsync(postgres, c, hoursBack, null, emptyAnswer: true, logger, cancellationToken)).AsHints()), cancellationToken, c.WindowEnd.AddHours(-hoursBack));
        }

        /* #6453: nothing of any type ever, but the collector's newest run is SUCCESS and read the live session through its
           event_file target (no ring buffer fallback, no truncation): a running session was read to the end and held no
           events. That is a true negative. Every other newest run (a ring buffer read, a fallback, no run) keeps the
           unavailable text below, because the ring buffer path also records SUCCESS for a dead session. Lite's
           EmptyAsync is the twin, sentence for sentence. */
        var runNote = await DarlingSystemHealthReader.GetLatestRunNoteAsync(postgres, c.ServerId, SystemHealthCollectorName, cancellationToken);
        if (SystemHealthSourceNote.ReadThroughEventFile(runNote))
        {
            return await DarlingServerOfflineNote.EmptyAsync(postgres, c.ServerId, c.DisplayName, c.WindowEnd, WitnessStatus(
                "empty",
                $"No system_health events of ANY type have been captured for {c.DisplayName}, and that is a true negative rather than missing data: the system_health collector's newest run read the live session through its event_file target and found no events. get_collection_health shows the run history.",
                sourceObserved: true, lastCapturedAt: null, lastCapturedOfTypeAt: null, eventsInWindow: 0,
                hints: (await NoticeAsync(postgres, c, hoursBack, null, emptyAnswer: true, logger, cancellationToken)).AsHints()), cancellationToken, c.WindowEnd.AddHours(-hoursBack));
        }

        /* #10212: get_health_parser_significant_waits only. system_health_events can finish a run with nothing to store, so a newest run that
           SUCCEEDED and left no note at all is a true negative: empty. A run that left a note (event_file_fallback and the other ring buffer
           notes) is not taken for one above, because the ring buffer path also records SUCCESS for a dead session. Lite's twin. */
        if (healthyWhenNoNote
            && string.IsNullOrWhiteSpace(runNote)
            && await DarlingRuntimePrecondition.HealthyEmptyMessageAsync(postgres, c.ServerId, c.DisplayName, SystemHealthCollectorName, "system_health events", cancellationToken) is { } healthyEmpty)
        {
            return await DarlingServerOfflineNote.EmptyAsync(postgres, c.ServerId, c.DisplayName, c.WindowEnd, WitnessStatus(
                "empty",
                healthyEmpty,
                sourceObserved: true, lastCapturedAt: null, lastCapturedOfTypeAt: null, eventsInWindow: 0,
                hints: (await NoticeAsync(postgres, c, hoursBack, null, emptyAnswer: true, logger, cancellationToken)).AsHints()), cancellationToken, c.WindowEnd.AddHours(-hoursBack));
        }

        return WitnessStatus(
                "unavailable",
                $"No system_health events of ANY type have EVER been captured for {c.DisplayName}, so this is NOT an all-clear: there is nothing here to be clear about. This read is served from the collected system_health ring buffer: check that collection is running for this server and that its system_health session is started before concluding nothing happened.",
                sourceObserved: false, lastCapturedAt: null, lastCapturedOfTypeAt: null, eventsInWindow: 0);
    }

    /// <summary>
    /// <see cref="McpHelpers.Status"/> with the source witness beside <c>status</c> and <c>message</c>: the
    /// same <c>source_observed</c> / <c>last_captured_at</c> pair the data envelope carries, plus what this
    /// rung measured (<c>last_captured_of_type_at</c>, <c>events_in_window</c>). Top-level rather than under
    /// <c>hints</c> so the keys sit in one place whichever branch answered.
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

    /// <summary>
    /// #4966: where the store's coverage of this window starts, for the three keys every window-floor tool writes. The nine reads
    /// window on <c>event_time</c>, while the coverage probe reads <c>collection_time</c> (the collector's own UTC clock) of the one
    /// table <c>system_health_events</c>, so it counts events of EVERY type and the collector's logged runs: a server with a rare
    /// event type is covered from when its session was first read, not from this type's first hit. A server's first collection
    /// stores the ring buffer's history, so an event can be older than the coverage; the notice names the earlier of the coverage
    /// and the earliest event shown (<paramref name="earliestShown"/>), the rule the viewer's System Events tab follows
    /// (<c>ViewerEventDataStart.Of</c>). An empty answer shows no event and is always probed; a data answer over a window of 90
    /// minutes or less starts no probe.
    /// </summary>
    private static async Task<McpWindowNotice> NoticeAsync<T>(
        NpgsqlDataSource postgres, Collected<T> c, int hoursBack, DateTime? earliestShown, bool emptyAnswer,
        ILogger? logger, CancellationToken cancellationToken)
    {
        var windowEnd = c.WindowEnd;
        var windowStart = windowEnd.AddHours(-hoursBack);
        var notice = await DarlingMcpWindowNotice.ReadAsync(
            async () =>
            {
                var floor = await DarlingMcpWindowNotice.Probe(postgres, SystemHealthTable, c.ServerName, windowStart, windowEnd, cancellationToken);
                /* The earlier of the two, and the earliest event alone when the probe found no coverage in the window. */
                return floor is DateTime covered && earliestShown is DateTime shown && shown < covered ? shown : floor ?? earliestShown;
            },
            windowStart, windowEnd, SystemHealthTable, emptyAnswer: emptyAnswer, logger: logger, cancellationToken: cancellationToken);
        return notice;
    }

    /// <summary>The table every one of the nine reads is served from.</summary>
    private const string SystemHealthTable = "system_health_events";

    private static DateTime? EarliestOf(IEnumerable<DateTime?> times) => times.Where(t => t.HasValue).Min();

    /// <summary>The payload as serialized, or without the three window-floor keys when the coverage probe failed.</summary>
    private static string Finish(McpWindowNotice notice, string json) => notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;

    /// <summary>The store's naive-UTC collection stamp (last_captured_at, last_captured_of_type_at) as a UTC instant ending in Z (#11216); null stays null.</summary>
    private static string? Stamp(DateTime? stamp) => McpHelpers.FormatUtcInstant(stamp);

    /// <summary>Wraps a single-record shred (0-or-1) as the 0..n sequence <see cref="CollectAsync"/> expects.</summary>
    private static IEnumerable<T> One<T>(T? record) where T : class =>
        record is null ? Enumerable.Empty<T>() : new[] { record };
}
