/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Reads of the four event tables whose rows a later collection cycle can store again: blocked process reports, long query completions,
/// system_health events and deadlocks. After the 512 MB reset (ArchiveService.ArchiveAllAndResetAsync), or when the watermark read fails,
/// the collector reads its fallback window again, so the archive can hold an event's first copy and a later batch a second.
/// Every read of these tables goes through here and drops the copies after its own filter. Exceptions: an EXISTS, the two last-capture
/// MAX(collection_time) reads (a later batch's copies move them on purpose), and the deadlock count, bucket and MAX(deadlock_time) forms.
///
/// <para>The rule: per identity, every row of the first batch that stored it stays and later copies go (each identity's MIN(collection_time),
/// joined back on every identity part with IS NOT DISTINCT FROM so a NULL part matches a NULL part). A collector stamps one collection_time
/// on a run, strictly later than the previous run's (CollectionTimeClock.NextStrictlyAfter), so identical rows of one batch all stay.
/// The minimum is grouped and not a window, because a window carries every row, XML included, through the operator and a large read
/// would break Lite's memory_limit.</para>
///
/// <para>Deadlocks keep ONE row per identity: a run at an Azure SQL Database master stamps one collection_time on every database, so a deadlock's
/// telemetry copy and ring-buffer copy can share a batch. The keeper is the one the startup cleanup (DeadlockDuplicateCleanup) keeps: the earliest
/// collection_time, the lowest deadlock_id breaking a tie. Deadlock COUNT and bucket reads use <see cref="DeadlockDistinctCount"/> over v_deadlocks
/// instead, and only reads that return deadlock rows use <see cref="Deadlocks"/>.</para>
///
/// <para>The rule runs after the read's own filter, not in the archive view, where a collection_time filter could not run below it and the rule
/// would cover the whole archive. An event_time filter needs nothing more: a copy keeps its first copy's event_time. A collection_time filter passes
/// its lower bound as <c>collectedFrom</c>, and the rule also reads <see cref="CollectorContext.EventFallbackWindow"/> before it, so a copy inside
/// the window whose first copy came just before it goes too. This assumes the monitored server's clock (which stamps event_time) is not ahead of the
/// collector's: if it is, a copy stored just inside the window's start is read though its first copy was stored before it.</para>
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

    /// <summary>The blocked process reports that match <paramref name="where"/>, each stored event once.</summary>
    /// <param name="where">The read's own filter, without its collection_time lower bound when it has one.</param>
    /// <param name="collectedFrom">That lower bound (a parameter such as <c>$2</c>), or null for a read that does
    /// not filter on collection_time from below.</param>
    public static string BlockedProcessReports(string where, string? collectedFrom = null) =>
        Read("v_blocked_process_reports", BlockedProcessReportIdentity, where, collectedFrom);

    /// <summary>The long query completions that match <paramref name="where"/>, each stored event once.</summary>
    /// <param name="where">The read's own filter, without its collection_time lower bound when it has one.</param>
    /// <param name="collectedFrom">That lower bound (a parameter such as <c>$2</c>), or null for a read that does
    /// not filter on collection_time from below.</param>
    public static string LongQueryCompletions(string where, string? collectedFrom = null) =>
        Read("v_long_query_completions", LongQueryCompletionIdentity, where, collectedFrom);

    /// <summary>The system_health events that match <paramref name="where"/>, each stored event once.</summary>
    /// <param name="where">The read's own filter, without its collection_time lower bound when it has one.</param>
    /// <param name="collectedFrom">That lower bound (a parameter such as <c>$2</c>), or null for a read that does
    /// not filter on collection_time from below.</param>
    public static string SystemHealthEvents(string where, string? collectedFrom = null) =>
        Read("v_system_health_events", SystemHealthEventIdentity, where, collectedFrom);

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
}
