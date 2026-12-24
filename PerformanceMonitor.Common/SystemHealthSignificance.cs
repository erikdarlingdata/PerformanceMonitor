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
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Common;

/// <summary>
/// The per-category "significant / warning" predicates applied after <see cref="SystemHealthParser"/> shreds raw events,
/// shared by the Lite and Darling viewers and the Darling MCP host (Default Trace: <see cref="DefaultTraceEventSignificance"/>).
/// <para>They match sp_HealthParser at <c>@warnings_only = 1</c>, <c>@wait_duration_ms = 500</c>, the parameters of
/// <c>install/28_collect_system_health_wrapper.sql</c>. Memory-node-OOM is never gated, the wait predicate is always on.</para>
/// </summary>
public static partial class SystemHealthSignificance
{
    /// <summary>
    /// sp_HealthParser severe-error cutoff under <c>@warnings_only = 1</c>: severity &gt;= 19
    /// (sp_HealthParser.sql line 4759-4760 — the always-on floor is 16, and warnings_only raises it to 19).
    /// </summary>
    public const int SevereErrorMinSeverity = 19;

    /// <summary>
    /// sp_HealthParser <c>@wait_duration_ms</c> default (500 ms) — the minimum <c>duration</c> for a
    /// wait_info row to count as a significant wait (sp_HealthParser.sql line 1960).
    /// </summary>
    public const long SignificantWaitMinDurationMs = 500;

    /// <summary>
    /// sp_HealthParser <c>@pending_task_threshold</c> default (10) — the minimum <c>pendingTasks</c> for a
    /// QUERY_PROCESSING row to count as a significant CPU-task warning (sp_HealthParser.sql lines 54, 2981).
    /// </summary>
    public const long CpuTaskMinPendingTasks = 10;

    /// <summary>The scheduler <c>status</c> text sp_HealthParser keeps under warnings_only (line 4540).</summary>
    public const string WarningStatus = "WARNING";

    /// <summary>
    /// The low-physical-memory notification sp_HealthParser keeps under warnings_only for MemoryConditions
    /// (line 3420). The memory broker never carries it (#7466), so the broker gate uses <see cref="BrokerShrinkNotification"/>.
    /// </summary>
    public const string LowMemoryNotification = "RESOURCE_MEMPHYSICAL_LOW";

    /// <summary>
    /// The memory broker's notification for lowering a target (#7466). The broker event carries STABLE, GROW or SHRINK,
    /// never the RESOURCE_MEMPHYSICAL_* values, so SHRINK is the only value that can signal pressure.
    /// </summary>
    public const string BrokerShrinkNotification = "SHRINK";

    /// <summary>
    /// error_reported numbers sp_HealthParser always excludes: 17830 (TDS connection reset) and 18056 (client reset
    /// pool churn), severity 20 but not actionable (sp_HealthParser.sql line 4733-4734).
    /// </summary>
    public static readonly IReadOnlySet<int> IgnoredSevereErrorNumbers = new HashSet<int> { 17830, 18056 };

    /// <summary>
    /// Idle, queue and background wait types sp_HealthParser excludes from significant waits, copied from
    /// <c>#ignore_waits</c> (sp_HealthParser.sql line 1501-1520). OrdinalIgnoreCase because XE emits upper-case text.
    /// </summary>
    public static readonly IReadOnlySet<string> IgnoredWaitTypes = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        "ASYNC_IO_COMPLETION", "AZURE_IMDS_VERSIONS", "BROKER_EVENTHANDLER", "BROKER_RECEIVE_WAITFOR",
        "BROKER_TASK_STOP", "BROKER_TO_FLUSH", "BROKER_TRANSMITTER", "CHECKPOINT_QUEUE",
        "CHKPT", "CLR_AUTO_EVENT", "CLR_MANUAL_EVENT", "CLR_SEMAPHORE",
        "DBMIRROR_DBM_EVENT", "DBMIRROR_DBM_MUTEX", "DBMIRROR_EVENTS_QUEUE", "DBMIRROR_SEND",
        "DBMIRROR_WORKER_QUEUE", "DBMIRRORING_CMD", "DIRTY_PAGE_POLL", "DISPATCHER_QUEUE_SEMAPHORE",
        "FSAGENT", "FT_IFTS_SCHEDULER_IDLE_WAIT", "FT_IFTSHC_MUTEX", "HADR_CLUSAPI_CALL",
        "HADR_FILESTREAM_IOMGR_IOCOMPLETION", "HADR_LOGCAPTURE_WAIT", "HADR_NOTIFICATION_DEQUEUE", "HADR_TIMER_TASK",
        "HADR_WORK_QUEUE", "KSOURCE_WAKEUP", "LAZYWRITER_SLEEP", "LOGMGR_QUEUE",
        "MEMORY_ALLOCATION_EXT", "ONDEMAND_TASK_QUEUE", "PARALLEL_REDO_DRAIN_WORKER", "PARALLEL_REDO_LOG_CACHE",
        "PARALLEL_REDO_TRAN_LIST", "PARALLEL_REDO_WORKER_SYNC", "PARALLEL_REDO_WORKER_WAIT_WORK", "PREEMPTIVE_OS_FLUSHFILEBUFFERS",
        "PREEMPTIVE_XE_GETTARGETSTATE", "PVS_PREALLOCATE", "PWAIT_ALL_COMPONENTS_INITIALIZED", "PWAIT_DIRECTLOGCONSUMER_GETNEXT",
        "PWAIT_EXTENSIBILITY_CLEANUP_TASK", "QDS_ASYNC_QUEUE", "QDS_CLEANUP_STALE_QUERIES_TASK_MAIN_LOOP_SLEEP", "QDS_PERSIST_TASK_MAIN_LOOP_SLEEP",
        "QDS_SHUTDOWN_QUEUE", "REDO_THREAD_PENDING_WORK", "REQUEST_FOR_DEADLOCK_SEARCH", "RESOURCE_QUEUE",
        "SERVER_IDLE_CHECK", "SLEEP_DBSTARTUP", "SLEEP_DCOMSTARTUP", "SLEEP_MASTERDBREADY",
        "SLEEP_MASTERMDREADY", "SLEEP_MASTERUPGRADED", "SLEEP_MSDBSTARTUP", "SLEEP_SYSTEMTASK",
        "SLEEP_TEMPDBSTARTUP", "SNI_HTTP_ACCEPT", "SOS_WORK_DISPATCHER", "SP_SERVER_DIAGNOSTICS_SLEEP",
        "SQLTRACE_BUFFER_FLUSH", "SQLTRACE_INCREMENTAL_FLUSH_SLEEP", "SQLTRACE_WAIT_ENTRIES", "UCS_SESSION_REGISTRATION",
        "VDI_CLIENT_OTHER", "WAIT_FOR_RESULTS", "WAIT_XTP_CKPT_CLOSE", "WAIT_XTP_HOST_WAIT",
        "WAIT_XTP_OFFLINE_CKPT_NEW_LOG", "WAIT_XTP_RECOVERY", "WAITFOR", "WAITFOR_TASKSHUTDOWN",
        "XE_DISPATCHER_JOIN", "XE_DISPATCHER_WAIT", "XE_FILE_TARGET_TVF", "XE_LIVE_TARGET_TVF", "XE_TIMER_EVENT",
    };

    /// <summary>
    /// A scheduler-monitor sample is significant per sp_HealthParser's <c>@warnings_only</c> predicate: SQL CPU at
    /// or above 90, other processes at or above 50, or memory utilization at or below 50. A null comparison is
    /// false, so an all-null sample is not significant. A scheduler problem event always is (#12885).
    /// </summary>
    public static bool IsSignificant(SchedulerIssueRecord record) =>
        record.Problem is not null ||
        record.SqlCpuUtilization >= 90 ||
        record.OtherProcessCpu >= 50 ||
        record.MemoryUtilization <= 50;

    /// <summary>
    /// An error_reported row is significant when severity is at least 19 and the number is not an ignored
    /// connection-reset number, per sp_HealthParser.sql lines 4759-4767. A missing severity drops the row and a
    /// missing error number keeps it. The always-on floor of 16 is applied upstream by
    /// <see cref="SystemHealthParser.ParseSevereError"/>.
    /// </summary>
    public static bool IsSignificant(SevereErrorRecord record) =>
        record.Severity >= SevereErrorMinSeverity &&
        (record.ErrorNumber is not { } errorNumber || !IgnoredSevereErrorNumbers.Contains(errorNumber));

    /// <summary>
    /// A memory-conditions snapshot is significant when its <c>lastNotification</c> is RESOURCE_MEMPHYSICAL_LOW,
    /// per sp_HealthParser.sql line 3420 under <c>@warnings_only = 1</c>.
    /// </summary>
    public static bool IsSignificant(MemoryConditionsRecord record) =>
        string.Equals(record.LastNotification, LowMemoryNotification, StringComparison.Ordinal);

    /// <summary>
    /// A memory-broker ratio-change row is significant when <c>notification</c> is SHRINK (#7466): the broker event never carries
    /// RESOURCE_MEMPHYSICAL_LOW, so sp_HealthParser's test never passes for it. A shrink is a lead, not a diagnosis, because a
    /// broker also lowers its target under ordinary workload shifts.
    /// </summary>
    public static bool IsSignificant(MemoryBrokerRecord record) =>
        string.Equals(record.Notification, BrokerShrinkNotification, StringComparison.Ordinal);

    /// <summary>
    /// The significant memory-broker records of <paramref name="eventXmls"/>, in order, shredded with <paramref name="shred"/>
    /// (<see cref="SystemHealthParser.ParseMemoryBroker"/> by default). An unshreddable event is skipped, and one
    /// <see cref="CanBeAShrink"/> rules out is never shredded, which is most of the read's cost (#8534).
    /// </summary>
    public static List<MemoryBrokerRecord> SignificantBrokerRecords(IEnumerable<string> eventXmls, Func<string, MemoryBrokerRecord?>? shred = null)
    {
        shred ??= SystemHealthParser.ParseMemoryBroker;
        var records = new List<MemoryBrokerRecord>();
        foreach (var xml in eventXmls)
        {
            if (xml is null || !CanBeAShrink(xml))
                continue;

            if (shred(xml) is { } record && IsSignificant(record))
                records.Add(record);
        }

        return records;
    }

    /// <summary>
    /// The record the memory-broker reads count and gate a stored event by (#11244): a shred for an event that can be a SHRINK,
    /// else a stub with only its notification. The notification is read unshredded only from a <see cref="PlainBrokerEvent"/>.
    /// Any other event, or one with no notification node, is shredded, so counts and rows match shredding everything.
    /// <para>The stub is for counting and the gate only. Never show it: it has no event time or other field.</para>
    /// </summary>
    public static MemoryBrokerRecord? ShredBrokerForCounting(string xml, Func<string, MemoryBrokerRecord?>? shred = null)
    {
        shred ??= SystemHealthParser.ParseMemoryBroker;
        if (TryReadPlainNotification(xml, out var notification) && !string.Equals(notification, BrokerShrinkNotification, StringComparison.Ordinal))
            return new MemoryBrokerRecord { Notification = notification };

        return shred(xml);
    }

    /// <summary>
    /// The one shape a stored broker event has: <c>event</c>, then flat <c>data</c> elements of printable ASCII with no ampersand
    /// or angle bracket, so no reference, CDATA, comment or markup the XML reader could refuse. An empty value or text may be
    /// self-closing, as SQL Server writes call_stack (#11244). A match is well formed.
    /// </summary>
    public const string PlainBrokerEventPattern =
        "\\A<event name=\"[A-Za-z0-9_]+\" package=\"[A-Za-z0-9_]+\" timestamp=\"[0-9TZ:.+-]+\">[ \\t\\r\\n]*"
        + "(?:<data name=\"[A-Za-z0-9_]+\">(?:<type name=\"[A-Za-z0-9_]+\" package=\"[A-Za-z0-9_]+\"/>)?(?:<value>[\\x20-\\x25\\x27-\\x3B\\x3D\\x3F-\\x7E]*</value>|<value/>)(?:<text>[\\x20-\\x25\\x27-\\x3B\\x3D\\x3F-\\x7E]*</text>|<text/>)?</data>[ \\t\\r\\n]*)*"
        + "</event>[ \\t\\r\\n]*\\z";

    /// <summary>
    /// The notification value of a <see cref="PlainBrokerEventPattern"/> event, as <see cref="TryReadPlainNotification"/> reads
    /// it (one capture group). Lite's DuckDB runs it as an RE2 pattern (#11244).
    /// <para>The <c>&lt;value/&gt;</c> arm (#11452) keeps the leftmost match on the first notification node. The group then does
    /// not take part: DuckDB and .NET give empty, PostgreSQL NULL, each reading as no value.</para>
    /// </summary>
    public const string PlainBrokerNotificationPattern =
        "<data name=\"notification\">(?:<type name=\"[A-Za-z0-9_]+\" package=\"[A-Za-z0-9_]+\"/>)?(?:<value>([^<]*)</value>|<value/>)";

    [GeneratedRegex(PlainBrokerEventPattern, RegexOptions.CultureInvariant)]
    private static partial Regex PlainBrokerEvent();

    [GeneratedRegex("\\G" + PlainBrokerNotificationPattern, RegexOptions.CultureInvariant)]
    private static partial Regex PlainBrokerNotificationAtNode();

    private const string NotificationNode = "<data name=\"notification\">";

    private static bool TryReadPlainNotification(string xml, out string notification)
    {
        notification = string.Empty;
        var node = xml.IndexOf(NotificationNode, StringComparison.Ordinal);
        if (node < 0 || !PlainBrokerEvent().IsMatch(xml))
            return false;

        /* The read is anchored at the first notification node, and the pattern matches that node whatever its value holds: an empty
           self-closing <value/> there matches on its empty arm and reads as an empty notification, which counts as no notification value
           and never takes the next data element's value (#11244, #11452). */
        var read = PlainBrokerNotificationAtNode().Match(xml, node);
        if (!read.Success)
            return false;

        notification = read.Groups[1].Value;
        return true;
    }

    /// <summary>
    /// The value a store keeps beside an event's XML (Lite's <c>system_health_events.plain_notification</c>): the
    /// notification of a plain-shape event, which counts it without reading its XML, or
    /// <see cref="NoStoredPlainNotification"/> for any other event, which a read shreds. A store never keeps NULL for an
    /// event it wrote. NULL marks a row written by a build that did not keep the value.
    /// </summary>
    public static string StoredPlainNotification(string? xml) =>
        xml is not null && TryReadPlainNotification(xml, out var notification) ? notification : NoStoredPlainNotification;

    /// <summary>
    /// What a store keeps for an event with no plain notification value (see <see cref="StoredPlainNotification"/>).
    /// A plain value is the pattern's <c>[^&lt;]*</c>, which never holds a <c>&lt;</c>, so no plain value can equal
    /// this one. It is not NULL, which marks a row written before the value was kept.
    /// </summary>
    public const string NoStoredPlainNotification = "<shred>";

    /// <summary>The start of the notification followed by markup, for each place XML can split the word: <c>S&lt;</c>, <c>SH&lt;</c> and so on.</summary>
    private static readonly string[] ShrinkSplitByMarkup =
        Enumerable.Range(1, BrokerShrinkNotification.Length - 1).Select(length => BrokerShrinkNotification[..length] + "<").ToArray();

    /// <summary>The name of the event's data node that holds the notification, as <see cref="SystemHealthParser.ParseMemoryBroker"/> looks it up.</summary>
    private const string NotificationDataName = "notification";

    /// <summary>
    /// Whether an event's XML can shred to SHRINK. The value reads SHRINK only when the XML holds the word, an ampersand, a
    /// CDATA end (<c>]]&gt;</c>), or a letter straight before an angle bracket (markup splitting the word).
    /// <para>The split is looked for only from the first <c>notification</c> on: with no ampersand the node's attribute word is
    /// literal, so an earlier value ending in S is not a split notification.</para>
    /// </summary>
    internal static bool CanBeAShrink(string eventXml)
    {
        if (eventXml.Contains(BrokerShrinkNotification, StringComparison.Ordinal) || eventXml.Contains('&') || eventXml.Contains("]]>", StringComparison.Ordinal))
            return true;

        var node = eventXml.IndexOf(NotificationDataName, StringComparison.Ordinal);
        if (node < 0)
            return false;

        var fromTheNode = eventXml.AsSpan(node);
        foreach (var split in ShrinkSplitByMarkup)
        {
            if (fromTheNode.Contains(split, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Counts memory-broker events by <c>notification</c>, as the MCP reads report what a window held before the gate
    /// (#7466), for example <c>{"GROW": 12, "SHRINK": 3, "STABLE": 40}</c>. No notification counts under
    /// <see cref="NoBrokerNotification"/>. Sorted by value so the payload is stable.
    /// </summary>
    public static SortedDictionary<string, int> CountBrokerNotifications(IEnumerable<MemoryBrokerRecord> records)
    {
        var counts = new SortedDictionary<string, int>(StringComparer.Ordinal);
        foreach (var record in records)
        {
            var key = string.IsNullOrEmpty(record.Notification) ? NoBrokerNotification : record.Notification;
            counts[key] = counts.TryGetValue(key, out var n) ? n + 1 : 1;
        }
        return counts;
    }

    /// <summary>Adds <paramref name="events"/> events of one notification value to counts <see cref="CountBrokerNotifications"/> made, under the key it
    /// would have used, for a store that counted those events itself (#11244).</summary>
    public static void AddBrokerNotificationCount(SortedDictionary<string, int> counts, string? notification, int events)
    {
        var key = string.IsNullOrEmpty(notification) ? NoBrokerNotification : notification;
        counts[key] = counts.TryGetValue(key, out var n) ? n + events : events;
    }

    /// <summary>
    /// What a memory-broker read answers when the store counts the events in the plain shape itself (#11244): the SHRINK rows to show, how many
    /// SHRINK rows the window held in all, the count of events by notification value and the number of broker events read.
    /// </summary>
    public readonly record struct BrokerWindowAnswer(List<MemoryBrokerRecord> Shown, int SignificantCount, SortedDictionary<string, int> NotificationCounts, int RawEventCount, DateTime? EarliestSignificant);

    /// <summary>
    /// Folds a store's broker read into the answer shredding every event would give (#11244). <paramref name="counted"/> counts
    /// plain events by notification, SHRINK included. <paramref name="xmls"/> (newest first) is every non-plain event plus the
    /// newest plain SHRINKs, flagged <c>IsPlainShrink</c>: already counted, so shredded to show and not counted again.
    /// <paramref name="limit"/> caps rows shown (null shows all). <c>SignificantCount</c> ignores the cap.
    /// </summary>
    public static BrokerWindowAnswer FoldBrokerWindow(
        IReadOnlyList<(string Notification, int Events)> counted, IReadOnlyList<(string Xml, bool IsPlainShrink)> xmls, int? limit,
        Func<string, MemoryBrokerRecord?>? shred = null)
    {
        var records = new List<MemoryBrokerRecord>();
        var others = new List<MemoryBrokerRecord>();
        var otherEvents = 0;
        foreach (var (xml, isPlainShrink) in xmls)
        {
            var record = isPlainShrink ? (shred ?? SystemHealthParser.ParseMemoryBroker)(xml) : ShredBrokerForCounting(xml, shred);
            if (!isPlainShrink)
            {
                otherEvents++;
                if (record != null)
                    others.Add(record);
            }

            if (record != null && IsSignificant(record))
                records.Add(record);
        }

        var counts = CountBrokerNotifications(others);
        var raw = otherEvents;
        var plainShrinkEvents = 0;
        foreach (var (notification, events) in counted)
        {
            AddBrokerNotificationCount(counts, notification, events);
            raw += events;
            if (string.Equals(notification, BrokerShrinkNotification, StringComparison.Ordinal))
                plainShrinkEvents += events;
        }

        var significant = plainShrinkEvents + others.Count(IsSignificant);
        var earliest = records.Select(r => r.EventTime).Where(t => t.HasValue).Min();
        return new BrokerWindowAnswer(limit is { } cap ? records.Take(cap).ToList() : records, significant, counts, raw, earliest);
    }

    /// <summary>The key <see cref="CountBrokerNotifications"/> uses for a broker event that carried no notification value.</summary>
    public const string NoBrokerNotification = "(none)";

    /// <summary>
    /// Every recorded memory-node OOM is significant: sp_HealthParser applies no WHERE filter to this category
    /// (sp_HealthParser.sql line 3944-3946). Present so the data-service read filters uniformly.
    /// </summary>
    public static bool IsSignificant(MemoryNodeOomRecord record) => true;

    /// <summary>
    /// A wait_info row is a significant wait when it has a real session, a non-BACKUP statement, a duration of at least
    /// <see cref="SignificantWaitMinDurationMs"/> and a wait type not on the ignore list, per sp_HealthParser.sql lines
    /// 1957-1967. A worker-thread wait (#12884) has session 0 and no statement, so it needs neither. Always on, not
    /// gated by warnings_only.
    /// </summary>
    public static bool IsSignificant(SignificantWaitRecord record) =>
        (IsWorkerThreadWait(record.WaitType) ||
         (record.SessionId != 0 && !string.IsNullOrEmpty(record.QueryText))) &&     // session_id <> 0, sql_text present
        record.QueryText?.Contains("BACKUP", StringComparison.OrdinalIgnoreCase) != true && // not a BACKUP (line 1959)
        record.DurationMs >= SignificantWaitMinDurationMs &&                        // duration >= @wait_duration_ms (line 1960)
        !IgnoredWaitTypes.Contains(record.WaitType ?? string.Empty);               // wait_type NOT IN #ignore_waits (line 1961-1967)

    /// <summary>A task waiting for a worker thread: <c>SOS_WORKER</c> in the event, <c>THREADPOOL</c> in the DMVs.</summary>
    private static bool IsWorkerThreadWait(string? waitType) =>
        string.Equals(waitType, "SOS_WORKER", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(waitType, "THREADPOOL", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// A CPU-task-details row is significant when the QUERY_PROCESSING state is WARNING and <c>pendingTasks</c> is at
    /// least <see cref="CpuTaskMinPendingTasks"/>, per sp_HealthParser.sql lines 2976 and 2981 under
    /// <c>@warnings_only = 1</c>. A missing state or a null or low pendingTasks drops the row.
    /// </summary>
    public static bool IsSignificant(CpuTasksRecord record) =>
        string.Equals(record.State, WarningStatus, StringComparison.Ordinal) &&
        record.PendingTasks >= CpuTaskMinPendingTasks;

    /// <summary>
    /// A potential-IO-issue row is significant when the IO_SUBSYSTEM state is WARNING, per sp_HealthParser.sql line 2757
    /// under <c>@warnings_only = 1</c>. The "has a pending request with a duration" predicate is applied upstream in
    /// <see cref="SystemHealthParser.ParseIoIssues"/>.
    /// </summary>
    public static bool IsSignificant(IoIssuesRecord record) =>
        string.Equals(record.State, WarningStatus, StringComparison.Ordinal);
}
