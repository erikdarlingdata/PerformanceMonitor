/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Reads of the four event tables (blocked process reports, long query completions, system_health events, deadlocks). The 512 MB
/// reset or a failed watermark read makes a collector reread its fallback window, so events get stored twice. Every read goes
/// through here and drops copies after its own filter, except an EXISTS, the two last-capture MAX(collection_time) reads (copies
/// move them on purpose), and the deadlock count, bucket and MAX(deadlock_time) forms.
/// <para>Per identity (NULL-safe), the first batch's rows stay and later copies go. A run stamps one collection_time, strictly later
/// than the last run's, so identical rows of a batch all stay. A window function finds the first batch in one scan, but it
/// holds every column the caller reads, so a read of a whole window's XML groups the keys and joins the rows back: the XML of a busy
/// window in a window function breaks Lite's memory_limit (#14689).</para>
/// <para>Deadlocks keep ONE row per identity, since an Azure master run can store two copies in one batch: earliest
/// collection_time, then lowest deadlock_id, as DeadlockDuplicateCleanup. Counts use <see cref="DeadlockDistinctCount"/>, only
/// row reads use <see cref="Deadlocks"/>.</para>
/// <para>The rule is not in the archive view, where a collection_time filter could not run below it. A copy keeps its first copy's
/// event_time, so an event_time filter needs nothing more. A collection_time filter
/// passes <c>collectedFrom</c>, and the rule reads <see cref="CollectorContext.EventFallbackWindow"/> before it. This assumes the
/// monitored server's clock is not ahead of the collector's.</para>
/// </summary>
internal static class StoredEventCopies
{
    /* Each identity is the row's server, its event time and the event's own text. An event's XML is keyed by
       XmlKey, so the grouped side holds 8 bytes for it instead of the XML, which averages about 13,000 characters in
       a blocked process report. Every other part is compared exactly. */
    private static readonly string[] BlockedProcessReportIdentity = XmlEventIdentity("blocked_process_report_xml", "blocked_report_id",
        /* #4348 (R4b): a report withheld whole is the marker, so its identity adds the sessions, database and wait
           resource the collector parsed before judging it; a marker row naming neither session is never collapsed. */
        ["database_name", "blocked_spid", "blocked_ecid", "blocking_spid", "blocking_ecid", "wait_resource"],
        "blocked_spid IS NULL AND blocking_spid IS NULL");

    /* A long query completion stores no event XML: its statement text, session and XE event_sequence stand in for
       it, all compared exactly. */
    private static readonly string[] LongQueryCompletionIdentity =
        ["server_id", "database_name", "event_time", "statement_text", "session_id", "event_sequence",
         .. NeverCollapsed("statement_text", "long_query_completion_id", "event_time")];

    /* #4348 (R4b): an event withheld whole is the marker, so its identity adds the event type the collector read
       beside it; a marker row with no event type is never collapsed. */
    private static readonly string[] SystemHealthEventIdentity = XmlEventIdentity("event_xml", "system_health_event_id",
        ["event_type"], "event_type IS NULL");

    /* The one place an event's XML becomes its key: DuckDB's 64-bit hash() of the whole text. Two different events
       that share a server and event time merge only if their XML collides in 64 bits, about 2^-64 per pair. A merge
       hides one row from one read: nothing stores the key, and nothing is deleted. */
    private static string XmlKey(string xmlColumn) => $"hash({xmlColumn})";

    private static string[] XmlEventIdentity(string xmlColumn, string idColumn, string[] markerParts, string markerHasNoIdentity) =>
        ["server_id", "event_time", XmlKey(xmlColumn), .. WholeMarkerParts(xmlColumn, markerParts),
         .. NeverCollapsed(xmlColumn, idColumn, "event_time", markerHasNoIdentity)];

    /* #4348 (R4b): an event's text the statement filter withheld WHOLE is the marker, the same for every such event,
       so the text cannot tell two events at one time apart. Its identity adds the non-text columns the collector
       parsed from the raw event before judging it. Each part is the column for a marker row and NULL for every other
       row, so a row with real text keeps the identity it had. */
    private static IEnumerable<string> WholeMarkerParts(string textColumn, string[] columns) =>
        columns.Select(column => $"CASE WHEN {textColumn} = '{SensitiveStatements.PlaceholderText}' THEN {column} END");

    /* A deadlock's identity is its server, time and exact graph; a graph withheld whole adds its victim process id and
       database, and a marker graph with no victim process id is never collapsed. */
    private static readonly string[] DeadlockIdentity =
        ["server_id", "deadlock_time", XmlKey("deadlock_graph_xml"),
         .. WholeMarkerParts("deadlock_graph_xml", ["victim_process_id", "database_name"]),
         .. NeverCollapsed("deadlock_graph_xml", "deadlock_id", "deadlock_time", "victim_process_id IS NULL OR victim_process_id = ''")];

    /// <summary>The identity tuple a deadlock count distinguishes by: server, time and exact graph, plus the two
    /// never-collapse parts, so a row with no graph or no time counts on its own. The grouped side of
    /// <see cref="Deadlocks"/> keys by the same parts (one array), so a count and a row read cannot disagree on what
    /// one deadlock is. The graph enters only as hash(deadlock_graph_xml), computed after the read's own filter.</summary>
    internal static string DeadlockIdentityTuple => "(" + string.Join(", ", DeadlockIdentity) + ")";

    /// <summary>A count of the stored deadlocks that match a read's own filter, each counted once. It runs over the
    /// plain <c>v_deadlocks</c> (<c>FROM v_deadlocks AS dl WHERE …</c>), with no join back and no grouped helper: a
    /// distinct count holds only the 8-byte keys, where the helper's second scan of the rows costs far more memory per
    /// read. A copy shares its first copy's identity, so it adds nothing. A count read never selects the graph.</summary>
    internal static string DeadlockDistinctCount => $"COUNT(DISTINCT {DeadlockIdentityTuple})";

    /* A row with no usable identity (no text, or no event time) is never collapsed: these parts add the row's own
       id and collection_time to the key for it alone, and are NULL (one shared group) for every other row. They
       test the raw text, never its key, because hash(NULL) is not NULL. */
    private static string[] NeverCollapsed(string textColumn, string idColumn, string timeColumn, string? markerHasNoIdentity = null)
    {
        var unusable = $"{textColumn} IS NULL OR {textColumn} = '' OR {timeColumn} IS NULL";
        /* #4348: a withheld-whole marker row whose parsed columns are all missing has nothing to tell it apart from
           another marker row at its time, so it is kept on its own, like a row with no text. */
        if (markerHasNoIdentity is not null)
        {
            unusable += $" OR ({textColumn} = '{SensitiveStatements.PlaceholderText}' AND ({markerHasNoIdentity}))";
        }

        return [$"CASE WHEN {unusable} THEN {idColumn} END", $"CASE WHEN {unusable} THEN collection_time END"];
    }

    /// <summary>The blocked process reports that match <paramref name="where"/>, each stored event once, without the XML column,
    /// in one scan.</summary>
    /// <param name="where">The read's own filter, without its collection_time lower bound when it has one.</param>
    /// <param name="collectedFrom">That lower bound (a parameter such as <c>$2</c>), or null for a read that does
    /// not filter on collection_time from below.</param>
    public static string BlockedProcessReports(string where, string? collectedFrom = null) =>
        ReadOnce("v_blocked_process_reports", BlockedProcessReportIdentity, where, collectedFrom, leaveOut: "blocked_process_report_xml, ");

    /// <summary><see cref="BlockedProcessReports"/> with the XML column, for a read of every matching report.</summary>
    public static string BlockedProcessReportsWithXml(string where, string? collectedFrom = null) =>
        Read("v_blocked_process_reports", BlockedProcessReportIdentity, where, collectedFrom);

    /// <summary><see cref="BlockedProcessReports"/> with the XML column, for a read that orders by event_time DESC first and stops at
    /// <paramref name="limit"/> rows. Older rows than it needs can be missing.</summary>
    /// <param name="limit">The read's own LIMIT, a number or a parameter, at least 1.</param>
    public static string NewestBlockedProcessReports(string where, string limit, string? collectedFrom = null) =>
        ReadOnce("v_blocked_process_reports", BlockedProcessReportIdentity, where, collectedFrom, newest: limit);

    /// <summary>The long query completions that match <paramref name="where"/>, each stored event once.</summary>
    /// <param name="where">The read's own filter, without its collection_time lower bound when it has one.</param>
    /// <param name="collectedFrom">That lower bound (a parameter such as <c>$2</c>), or null for a read that does
    /// not filter on collection_time from below.</param>
    public static string LongQueryCompletions(string where, string? collectedFrom = null) =>
        Read("v_long_query_completions", LongQueryCompletionIdentity, where, collectedFrom);

    /// <summary><see cref="LongQueryCompletions"/> for a read that orders by event_time DESC first and stops at
    /// <paramref name="limit"/> rows. Older rows than it needs can be missing.</summary>
    /// <param name="limit">The read's own LIMIT, a number or a parameter, at least 1.</param>
    public static string NewestLongQueryCompletions(string where, string limit, string? collectedFrom = null) =>
        ReadOnce("v_long_query_completions", LongQueryCompletionIdentity, where, collectedFrom, newest: limit);

    /// <summary>The system_health events that match <paramref name="where"/>, each stored event once.</summary>
    /// <param name="where">The read's own filter, without its collection_time lower bound when it has one.</param>
    /// <param name="collectedFrom">That lower bound (a parameter such as <c>$2</c>), or null for a read that does
    /// not filter on collection_time from below.</param>
    public static string SystemHealthEvents(string where, string? collectedFrom = null) =>
        Read("v_system_health_events", SystemHealthEventIdentity, where, collectedFrom);

    /// <summary><see cref="SystemHealthEvents"/> in one scan, for an event type whose matching XML the caller holds in memory anyway.</summary>
    public static string RareSystemHealthEvents(string where, string? collectedFrom = null) =>
        ReadOnce("v_system_health_events", SystemHealthEventIdentity, where, collectedFrom);

    /// <summary>A statement that counts the rows <see cref="SystemHealthEvents"/> returns for <paramref name="where"/>, in one scan:
    /// per identity, the rows of its first batch. It holds the keys only, never the XML.</summary>
    public static string SystemHealthEventCount(string where)
    {
        var keys = string.Join(", ", SystemHealthEventIdentity.Select((part, i) => $"{part} AS k{i}"));
        var names = string.Join(", ", SystemHealthEventIdentity.Select((_, i) => $"k{i}"));
        return $"SELECT COALESCE(SUM(n), 0)::BIGINT FROM (SELECT arg_min(n, ct) AS n FROM (SELECT {names}, ct, COUNT(*) AS n FROM "
            + $"(SELECT {keys}, collection_time AS ct FROM v_system_health_events WHERE ({where})) GROUP BY {names}, ct) GROUP BY {names})";
    }

    /// <summary>The XML of the events <see cref="SystemHealthEvents"/> keeps, in the order given, from plain view rows of one server
    /// sorted by event time. Copies share an event time, so only a time stored by two batches compares any XML.</summary>
    public static List<string> FirstSystemHealthCopies(IReadOnlyList<SystemHealthRow> rows)
    {
        var kept = new List<string>(rows.Count);
        for (int start = 0, end; start < rows.Count; start = end)
        {
            var oneBatch = true;
            for (end = start + 1; end < rows.Count && rows[end].EventTime == rows[start].EventTime; end++)
                oneBatch &= rows[end].Collected == rows[start].Collected;

            var firstBatch = new Dictionary<(string Xml, string? MarkerType), DateTime>();
            for (var i = start; !oneBatch && i < end; i++)
            {
                var key = CopyKey(rows[i]);
                if (!firstBatch.TryGetValue(key, out var first) || rows[i].Collected < first)
                    firstBatch[key] = rows[i].Collected;
            }

            for (var i = start; i < end; i++)
            {
                if (oneBatch || rows[i].Xml.Length == 0 || rows[i].Collected == firstBatch[CopyKey(rows[i])])
                    kept.Add(rows[i].Xml);
            }
        }

        return kept;
    }

    /* The identity of SystemHealthEventIdentity within one server and event time. */
    private static (string Xml, string? MarkerType) CopyKey(SystemHealthRow row) =>
        (row.Xml, row.Xml == SensitiveStatements.PlaceholderText ? row.EventType : null);

    /// <summary>A stored system_health event, as <see cref="FirstSystemHealthCopies"/> compares it.</summary>
    internal readonly record struct SystemHealthRow(string Xml, string EventType, DateTime EventTime, DateTime Collected);

    /// <summary>The deadlocks that match <paramref name="where"/>, each stored deadlock once (the copy the startup cleanup keeps).</summary>
    /// <param name="where">The read's own filter, without its collection_time lower bound when it has one.</param>
    /// <param name="collectedFrom">That lower bound (a parameter such as <c>$2</c>), or null for a read that does
    /// not filter on collection_time from below.</param>
    public static string Deadlocks(string where, string? collectedFrom = null)
    {
        var (lookBack, from) = Bounds(collectedFrom);
        var keys = string.Join(", ", DeadlockIdentity.Select((part, i) => $"{part} AS k{i}"));
        var names = string.Join(", ", DeadlockIdentity.Select((_, i) => $"k{i}"));
        var on = string.Join(" AND ", DeadlockIdentity.Select((part, i) => $"({part}) IS NOT DISTINCT FROM g.k{i}"));

        return $"(SELECT v.* FROM v_deadlocks AS v JOIN (SELECT {names}, "
            + "MIN(struct_pack(ct := collection_time, id := deadlock_id)) AS first_row FROM "
            + $"(SELECT {keys}, collection_time, deadlock_id FROM v_deadlocks WHERE ({where}){lookBack}) GROUP BY {names}) AS g "
            + $"ON {on} AND v.collection_time IS NOT DISTINCT FROM g.first_row.ct AND v.deadlock_id IS NOT DISTINCT FROM g.first_row.id "
            + $"WHERE ({where}){from})";
    }

    private static (string LookBack, string From) Bounds(string? collectedFrom)
    {
        if (collectedFrom is null)
            return (string.Empty, string.Empty);

        var seconds = ((long)CollectorContext.EventFallbackWindow.TotalSeconds).ToString(CultureInfo.InvariantCulture);
        return ($" AND collection_time >= CAST({collectedFrom} AS TIMESTAMP) - INTERVAL {seconds} SECOND",
            $" AND collection_time > {collectedFrom}");
    }

    /* A parenthesized relation for a FROM clause, so a caller adds its own alias. The grouped side reads only the
       identity's keys and collection_time. The rows come from a second scan with the same filter, joined to the
       group on every key with IS NOT DISTINCT FROM and to its first batch on collection_time. */
    private static string Read(string view, string[] identity, string where, string? collectedFrom)
    {
        var keys = string.Join(", ", identity.Select((part, i) => $"{part} AS k{i}"));
        var names = string.Join(", ", identity.Select((_, i) => $"k{i}"));
        var on = string.Join(" AND ", identity.Select((part, i) => $"({part}) IS NOT DISTINCT FROM g.k{i}"));
        var (lookBack, from) = Bounds(collectedFrom);

        return $"(SELECT v.* FROM {view} AS v JOIN (SELECT {names}, MIN(ct) AS first_ct FROM "
            + $"(SELECT {keys}, collection_time AS ct FROM {view} WHERE ({where}){lookBack}) GROUP BY {names}) AS g "
            + $"ON {on} AND v.collection_time = g.first_ct WHERE ({where}){from})";
    }

    /* The rows of Read in one scan of the text. DuckDB computes the keys below the window function and holds only the columns the
       caller reads, so leaveOut keeps a large column out of it. The batch that stored an event time first is always kept, so each
       time first collected inside the read's window gives at least one row: the newest N such times hold the newest N rows, and a
       scan without the text finds where they start. */
    private static string ReadOnce(string view, string[] identity, string where, string? collectedFrom, string leaveOut = "", string? newest = null)
    {
        var keys = string.Join(", ", identity.Select((part, i) => $"{part} AS copy_k{i}"));
        var names = string.Join(", ", identity.Select((_, i) => $"copy_k{i}"));
        var (lookBack, from) = Bounds(collectedFrom);
        var start = newest is null
            ? string.Empty
            : $" AND (event_time IS NULL OR event_time >= COALESCE((SELECT event_time FROM {view} WHERE ({where}){lookBack} AND event_time IS NOT NULL "
                + $"GROUP BY event_time{(collectedFrom is null ? "" : $" HAVING MIN(collection_time) > {collectedFrom}")} "
                + $"ORDER BY event_time DESC LIMIT 1 OFFSET (CAST({newest} AS BIGINT) - 1)), TIMESTAMP '0001-01-01'))";

        return $"(SELECT * EXCLUDE ({leaveOut}{names}, copy_first_ct) FROM (SELECT *, MIN(collection_time) OVER (PARTITION BY {names}) AS copy_first_ct "
            + $"FROM (SELECT v.*, {keys} FROM {view} AS v WHERE ({where}){lookBack}{start})) WHERE collection_time = copy_first_ct{from})";
    }
}
