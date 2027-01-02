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

/// <summary>
/// #5644: what ONE blocking event is, for the alert engine, the fleet "Blocking N" tile and the BLOCKING_EVENTS analysis
/// fact, in Darling and in Lite. SQL Server re-reports a still-blocked session every <c>blocked process threshold</c>
/// seconds, and a session that waits for several blockers has one row per blocker. One event is one blocked session and
/// wait start, whatever its number of blockers, reporting the longest wait time. <see cref="WaitGrouping"/> is the exception.
/// <para>The wait start is derived (report time minus <c>wait_time_ms</c>). Reports of one blocked session are
/// one wait when derived starts are within <see cref="WaitStartToleranceMs"/> of the previous one.</para>
/// <para>DMV snapshots (#5743) can catch two short waits under 2 s apart, so a row also starts a new wait when its
/// derived start is more than <see cref="WaitStartJitterMs"/> after the LATEST event time of the preceding rows.</para>
/// <para>Written twice: <see cref="Collapse"/> in memory and <see cref="WaitsCteSql"/> in the store. A test runs both.</para>
/// </summary>
public static class BlockingWaits
{
    /// <summary>
    /// #6645: true for a real wait, false for a parallel query's thread waiting on its own session (same non-zero spid).
    /// A (0, 0) row is a report that named no session and stays an event, hence <c>blocked_spid &lt;&gt; 0</c>. A NULL spid
    /// is kept via COALESCE. Column names are unqualified. <see cref="Collapse{T}"/> applies the same rule.
    /// </summary>
    public const string NotSelfWaitSql = "NOT " + SelfWaitSql;

    /// <summary>
    /// #10168: <see cref="NotSelfWaitSql"/> positively: true for a parallel query's thread waiting on its own session.
    /// <see cref="NotSelfWaitSql"/> is built from this text, so the <c>self_wait</c> flag of the raw blocking lists and the
    /// counting reads' filter cannot disagree. Select it as a column: <c>SelfWaitSql AS self_wait</c>.
    /// </summary>
    public const string SelfWaitSql = "COALESCE(blocked_spid = blocking_spid AND blocked_spid <> 0, FALSE)";

    /// <summary>The <c>source</c> of a blocking chart row counted from blocked process reports.</summary>
    public const string ReportSource = "blocked-process-report";

    /// <summary>The <c>source</c> of a blocking chart row counted from the DMV snapshots.</summary>
    public const string SnapshotSource = "DMV snapshot";

    /// <summary>#13667: the <c>source</c> where both kinds of row were counted: each database of an Azure SQL Database server has its own, and so has each minute of the trend and the duration charts (#14516, #14539).</summary>
    public const string MixedSource = ReportSource + " and " + SnapshotSource;

    /// <summary>What the counts of a blocking read mean when its <c>source</c> is <see cref="MixedSource"/>. <paramref name="perDatabase"/> is true for Azure
    /// SQL Database, where each database has its own source and one minute can add reports to blocked sessions.</summary>
    public static string MixedCountNote(bool perDatabase) => perDatabase
        ? "Each database counts reports in a minute that has them, else blocked sessions, and a minute's count is the sum over the databases."
        : "A minute with reports counts reports, any other minute counts blocked sessions.";

    /// <summary>The <c>source</c> of a group of rows that each carry <see cref="ReportSource"/> or <see cref="SnapshotSource"/>. Twin of <see cref="Combine"/>.</summary>
    public const string CombinedSourceSql = "CASE WHEN MIN(source) = MAX(source) THEN MIN(source) ELSE '" + MixedSource + "' END";

    /// <summary>The one <c>source</c> of an answer: the tag its points share, else <see cref="MixedSource"/>. Null when no point carries a known tag.</summary>
    public static string? Combine(IEnumerable<string?> sources)
    {
        ArgumentNullException.ThrowIfNull(sources);
        var reports = false;
        var snapshots = false;
        foreach (var source in sources)
        {
            reports |= source is ReportSource or MixedSource;
            snapshots |= source is SnapshotSource or MixedSource;
        }

        return reports && snapshots ? MixedSource : reports ? ReportSource : snapshots ? SnapshotSource : null;
    }

    /// <summary>How far apart (milliseconds) two reports' derived wait starts may be and still be one wait. The
    /// threshold is at least 5 s, so 2 s cannot merge two blocked-process-report waits and is far above the few
    /// milliseconds of timestamp jitter between reports of one wait. It alone is not enough for DMV snapshots: see <see cref="WaitStartJitterMs"/>.</summary>
    public const long WaitStartToleranceMs = 2000;

    /// <summary>
    /// #5743: how far (ms) a derived wait start may sit after the latest event time of its key and still be the same wait.
    /// A DMV snapshot's <c>event_time</c> is stamped before the connections open and the query reads <c>wait_duration_ms</c>,
    /// so derived starts vary by each run's lead time. 150 ms stays under the 200 ms re-block gap #5743 reports.
    /// </summary>
    public const long WaitStartJitterMs = 150;

    /// <summary>The wait start of one report in epoch milliseconds: event time minus its wait time.</summary>
    public static double WaitStartEpochMs(DateTime eventTime, long waitTimeMs) =>
        (eventTime - DateTime.UnixEpoch).TotalMilliseconds - waitTimeMs;

    /// <summary>What one wait is grouped by, next to its derived start.</summary>
    public enum WaitGrouping
    {
        /// <summary>The blocked session: a wait counts once, whatever its number of blockers. A row that names no blocked
        /// session (spid 0 or NULL) also keeps its blocker in the key, or unrelated reports would merge.</summary>
        PerSession,

        /// <summary>The blocked session and its blocker: for reads that list or charge each blocker.</summary>
        PerBlocker,
    }

    /// <summary>
    /// The number of waits with a sleeping blocker, over the CTE <c>{name}_ranked</c> of <see cref="WaitsCteSql"/> with
    /// <c>session_scope</c> and <c>blocking_status</c>. Only each wait's longest sample counts, with all its blockers: a blocker
    /// that slept in an earlier sample and then ran has abandoned no transaction.
    /// </summary>
    public static string SleepingBlockerWaitsSql(string name) => $@"(
        SELECT COUNT(*) FROM (
            SELECT DISTINCT k.session_scope, k.blocked_spid, k.wait_blocker, k.wait_no
            FROM (
                SELECT r.*, RANK() OVER (PARTITION BY r.session_scope, r.blocked_spid, r.wait_blocker, r.wait_no ORDER BY r.wait_time_ms DESC NULLS LAST, r.event_time DESC NULLS LAST) AS sample_rank
                FROM {name}_ranked AS r
            ) AS k
            WHERE k.sample_rank = 1 AND k.blocking_status = 'sleeping'
        ) AS sleeping_waits
    )";

    /// <summary>
    /// Collapses reports to one row per wait, keeping the longest wait time (on a tie the latest, then the highest blocker).
    /// Self-waits (#6645) are dropped. <paramref name="partition"/> keeps rows apart that must never merge. A row with no
    /// event or wait time stays its own wait, as in SQL. Newest first.
    /// </summary>
    public static List<T> Collapse<T>(
        IEnumerable<T> reports,
        Func<T, string> partition,
        Func<T, int> blockedSpid,
        Func<T, int> blockingSpid,
        Func<T, DateTime?> eventTime,
        Func<T, long?> waitTimeMs,
        WaitGrouping grouping = WaitGrouping.PerSession)
    {
        var result = new List<T>();
        var placeable = new List<(T Row, double Start, DateTime Time, long Wait)>();
        foreach (var row in reports)
        {
            /* #6645: a parallel query's threads report waits on their own session (same spid, different ecid).
               That is the query waiting on itself, not blocking. Spid 0 is a report that named no session (the
               collector stores 0, not NULL, when a report has no spid: BlockedProcessReportCollector), which is
               still a blocking event: NotSelfWaitSql keeps (0, 0) rows too, by the same `<> 0` test. */
            if (blockedSpid(row) == blockingSpid(row) && blockedSpid(row) != 0)
            {
                continue;
            }

            var time = eventTime(row);
            var wait = waitTimeMs(row);
            if (time is null || wait is null)
            {
                result.Add(row);
                continue;
            }

            placeable.Add((row, WaitStartEpochMs(time.Value, wait.Value), time.Value, wait.Value));
        }

        int BlockerKey(T row) => grouping == WaitGrouping.PerBlocker || blockedSpid(row) == 0 ? blockingSpid(row) : 0;
        foreach (var group in placeable.GroupBy(p => (partition(p.Row), blockedSpid(p.Row), BlockerKey(p.Row))))
        {
            var ordered = group.OrderBy(p => p.Start).ThenBy(p => p.Time).ToList();
            var best = ordered[0];
            var previousStart = ordered[0].Start;
            var latestTime = ordered[0].Time;
            for (var i = 1; i < ordered.Count; i++)
            {
                var current = ordered[i];
                /* #5743: a new wait cannot start before the previous one was last seen alive. latestTime is the
                   latest event time over ALL preceding rows of the key (not only the current wait), in the
                   same start order the SQL form's window uses. */
                var latestEpochMs = (latestTime - DateTime.UnixEpoch).TotalMilliseconds;
                if (current.Start - previousStart > WaitStartToleranceMs
                    || current.Start - latestEpochMs > WaitStartJitterMs)
                {
                    result.Add(best.Row);
                    best = current;
                }
                else if ((current.Wait, current.Time, blockingSpid(current.Row)).CompareTo((best.Wait, best.Time, blockingSpid(best.Row))) >= 0)
                {
                    best = current;
                }

                previousStart = current.Start;
                if (current.Time > latestTime)
                {
                    latestTime = current.Time;
                }
            }

            result.Add(best.Row);
        }

        return result
            .OrderByDescending(r => eventTime(r) ?? DateTime.MinValue)
            .ToList();
    }

    /// <summary>
    /// One row per session of each DMV snapshot (PostgreSQL and DuckDB): <paramref name="snapshotKey"/>, <c>session_scope</c>,
    /// <c>blocked_spid</c>, <c>session_wait_ms</c> (its longest real wait, <see cref="NotSelfWaitSql"/>) and
    /// <c>is_blocked</c> (it has one). A session that waits for several blockers has one snapshot row per blocker with the
    /// same wait. A session with only self-waits keeps its row, so its snapshot still reads as one with nothing blocked.
    /// <paramref name="snapshots"/> gives the key, <c>session_scope</c>, both spids and <c>wait_time_ms</c>.
    /// </summary>
    public static string SnapshotSessionWaitsSql(string snapshotKey, string snapshots) => $@"SELECT {snapshotKey}, session_scope, blocked_spid,
        MAX(wait_time_ms) FILTER (WHERE {NotSelfWaitSql}) AS session_wait_ms,
        BOOL_OR({NotSelfWaitSql}) AS is_blocked
    FROM ({snapshots}) AS snapshot_rows
    GROUP BY {snapshotKey}, session_scope, blocked_spid";

    /// <summary>
    /// A column of DMV snapshot rows (PostgreSQL and DuckDB): 1 on one row per session and snapshot, the one with the longest wait.
    /// Count and sum the rows that hold 1, and count blockers over all rows. A row with no blocked session (0 or NULL) stands for
    /// its blocker. Filter the rows, self-waits too (<see cref="NotSelfWaitSql"/>), in the same SELECT.
    /// </summary>
    public static string SnapshotSessionRowSql(string snapshotKey, string sessionScope) => $@"ROW_NUMBER() OVER (
                    PARTITION BY {snapshotKey}, {sessionScope}, blocked_spid, CASE WHEN COALESCE(blocked_spid, 0) = 0 THEN blocking_spid END
                    ORDER BY wait_time_ms DESC NULLS LAST)";

    /// <summary>
    /// One DMV snapshot's total blocked wait in ms over the rows of <see cref="SnapshotSessionWaitsSql"/>, 0 when none. The
    /// cast is needed in both stores: PostgreSQL sums to numeric, DuckDB to HUGEINT.
    /// </summary>
    public const string SnapshotTotalWaitMsSql = "CAST(COALESCE(SUM(session_wait_ms), 0) AS bigint)";

    /// <summary>
    /// #7028: a server's effective <c>dmv_blocking_snapshot</c> cadence in minutes, as a SQL scalar (PostgreSQL only). The
    /// server's schedule row wins when it carries a frequency, even 0, else the fleet row (NULL <c>server_id</c>), else the
    /// default. A resolved 0 (on-load) becomes <paramref name="defaultCadenceMinutes"/>, as
    /// <c>DarlingAlertReadAdapter.ResolveCadence</c> does, so band and alert share one cadence.
    /// </summary>
    public static string SnapshotCadenceMinutesSql(string serverIdSql, int defaultCadenceMinutes) =>
        "COALESCE(NULLIF(COALESCE("
        + "(SELECT MAX(c.frequency_minutes) FROM config_collector_schedules AS c WHERE c.server_id = " + serverIdSql
        + " AND c.collector_name = 'dmv_blocking_snapshot'), "
        + "(SELECT MAX(c.frequency_minutes) FROM config_collector_schedules AS c WHERE c.server_id IS NULL"
        + " AND c.collector_name = 'dmv_blocking_snapshot')), 0), "
        + Math.Max(1, defaultCadenceMinutes).ToString(System.Globalization.CultureInfo.InvariantCulture) + ")";

    /// <summary>
    /// #7028: how far BEFORE a window's start the gate must read snapshots so a streak that began before the window is seen:
    /// <c>(breachSamples - 1)</c> adjacency gaps of the slowest cadence a server in scope runs (<paramref name="serverIdSql"/>
    /// is null for the fleet, or the one server's id, such as <c>$1</c>). A SQL timestamp expression. Reading more history
    /// than one server needs changes nothing: only the snapshots before an in-window snapshot feed its value.
    /// </summary>
    public static string SnapshotLookbackFloorSql(
        string windowStartSql, string? serverIdSql, int breachSamples, double gapFactor, int defaultCadenceMinutes)
    {
        var inv = System.Globalization.CultureInfo.InvariantCulture;
        var slowest = $"GREATEST({Math.Max(1, defaultCadenceMinutes).ToString(inv)}, COALESCE((SELECT MAX(c.frequency_minutes) "
            + "FROM config_collector_schedules AS c WHERE c.collector_name = 'dmv_blocking_snapshot'"
            + (serverIdSql is null ? string.Empty : " AND (c.server_id IS NULL OR c.server_id = " + serverIdSql + ")")
            + "), 0))";
        return $"({windowStartSql} - {Math.Max(0, breachSamples - 1).ToString(inv)} * {slowest} * interval '{(gapFactor * 60.0).ToString("R", inv)} seconds')";
    }

    /// <summary>
    /// #7028: the blocking band's snapshot arm value (PostgreSQL only). A CTE chain ending in <paramref name="name"/>, one
    /// row per server (per day with <paramref name="byDay"/>): <c>server_id</c>, <c>d</c>, <c>peak_snapshot_wait_ms</c>.
    /// It mirrors the <c>Blocking Wait Time</c> paging gate, so a snapshot that would not page does not colour the band.
    /// <para><paramref name="snapshots"/> holds every row of each snapshot (<c>server_id</c>, <c>collection_time</c>,
    /// <c>session_scope</c>, <c>wait_time_ms</c>, <c>blocked_spid</c>, <c>blocking_spid</c>), read from <see cref="SnapshotLookbackFloorSql"/>
    /// before the window start.</para>
    /// <para>Gate, per server in time order and never split at a day or window edge: the larger of (a) the smallest total
    /// over the last <paramref name="breachSamples"/> adjacent snapshots (0 if fewer) and (b) the total divided by
    /// <paramref name="singleSnapshotMultiplier"/>. Adjacent means within <paramref name="gapFactor"/> cadences
    /// (<see cref="SnapshotCadenceMinutesSql"/>, <c>AlertEngine.BlockingWaitEpisodeGapFactor</c>).</para>
    /// <para>The value is the largest over snapshots at or after <paramref name="windowStartSql"/> and before
    /// <paramref name="windowEndSql"/> (inclusive with <paramref name="endInclusive"/>). No trailing comma.</para>
    /// </summary>
    public static string GatedSnapshotWaitSql(
        string name, string snapshots, string windowStartSql, string? windowEndSql, bool endInclusive,
        int breachSamples, int singleSnapshotMultiplier, double gapFactor, int defaultCadenceMinutes, bool byDay = false)
    {
        var inv = System.Globalization.CultureInfo.InvariantCulture;
        var samples = Math.Max(1, breachSamples);
        var keep = $"f.collection_time >= {windowStartSql}"
            + (windowEndSql is null ? string.Empty : $" AND f.collection_time {(endInclusive ? "<=" : "<")} {windowEndSql}");
        var dayCol = byDay ? "date_trunc('day', f.collection_time) AS d, " : string.Empty;
        var groupBy = byDay ? "f.server_id, date_trunc('day', f.collection_time)" : "f.server_id";
        return $@"
{name}_totals AS (
    SELECT s.server_id, s.collection_time, {SnapshotTotalWaitMsSql} AS total_wait_ms
    FROM ({SnapshotSessionWaitsSql("server_id, collection_time", snapshots)}) AS s
    GROUP BY s.server_id, s.collection_time
),
{name}_cad AS MATERIALIZED (
    /* Materialized: inlined, the planner ran the schedule lookup once per snapshot instead of once per server. */
    SELECT sv.server_id, {SnapshotCadenceMinutesSql("sv.server_id", defaultCadenceMinutes)} * interval '{(gapFactor * 60.0).ToString("R", inv)} seconds' AS gap
    FROM (SELECT DISTINCT server_id FROM {name}_totals) AS sv
),
{name}_gaps AS (
    SELECT t.*, c.gap, t.collection_time - LAG(t.collection_time) OVER (PARTITION BY t.server_id ORDER BY t.collection_time) AS since_prev
    FROM {name}_totals AS t
    JOIN {name}_cad AS c ON c.server_id = t.server_id
),
{name}_episodes AS (
    SELECT g.*,
        SUM(CASE WHEN g.since_prev IS NULL OR g.since_prev > g.gap THEN 1 ELSE 0 END)
            OVER (PARTITION BY g.server_id ORDER BY g.collection_time) AS episode
    FROM {name}_gaps AS g
),
{name}_framed AS (
    SELECT e.*,
        MIN(e.total_wait_ms) OVER w AS streak_min,
        COUNT(*) OVER w AS streak_len
    FROM {name}_episodes AS e
    WINDOW w AS (PARTITION BY e.server_id, e.episode ORDER BY e.collection_time ROWS BETWEEN {(samples - 1).ToString(inv)} PRECEDING AND CURRENT ROW)
),
{name} AS (
    SELECT f.server_id, {dayCol}MAX(GREATEST(
        CASE WHEN f.streak_len >= {samples.ToString(inv)} THEN CAST(f.streak_min AS double precision) ELSE 0 END,
        CAST(f.total_wait_ms AS double precision) / {Math.Max(1, singleSnapshotMultiplier).ToString(inv)})) AS peak_snapshot_wait_ms
    FROM {name}_framed AS f
    WHERE {keep}
    GROUP BY {groupBy}
)";
    }

    /// <summary>
    /// #7028: the blocking alerts' per-hour source choice over a longer window. CTE
    /// <paramref name="name"/>, one row per wait: in each (partition, hour) the XE waits if any, else the DMV waits
    /// (<c>AlertContextBuilders.BlockingWaitRows</c>). A wait belongs to its representative report's hour.
    /// <paramref name="xeWaits"/> and <paramref name="dmvWaits"/> are <see cref="WaitsCteSql"/> CTEs. Hours are
    /// whole hours from <paramref name="originSql"/>. <paramref name="singleBucket"/> (window of an hour or less) uses
    /// one bucket. <paramref name="reportCount"/> carries <c>wait_reports</c> through, from <see cref="WaitsCteSql"/> CTEs built with it.
    /// No trailing comma.
    /// </summary>
    public static string HourlyChosenWaitsSql(
        string name, string xeWaits, string dmvWaits, string originSql, bool singleBucket = false,
        IReadOnlyList<string>? partitionColumns = null, string xeTimeColumn = "event_time", string dmvTimeColumn = "event_time",
        SqlDialect dialect = SqlDialect.Postgres, bool reportCount = false)
    {
        var cols = PartitionList(partitionColumns, string.Empty);
        string Bucket(string alias, string timeColumn) => singleBucket
            ? $"CAST({originSql} AS timestamp)"
            : dialect == SqlDialect.DuckDb
                ? $"time_bucket(INTERVAL '1 hour', {alias}.{timeColumn}, {originSql})"
                : $"date_bin('1 hour', {alias}.{timeColumn}, {originSql})";
        string Reports(string prefix) => reportCount ? $", {prefix}wait_reports" : string.Empty;
        var match = string.Concat((partitionColumns ?? Array.Empty<string>()).Select(c => $"x.{c} = d.{c} AND "));
        var dcols = PartitionList(partitionColumns, "d.");
        return $@"
{name}_xe AS (
    SELECT {PartitionList(partitionColumns, "x.")}{Bucket("x", xeTimeColumn)} AS bucket, x.{xeTimeColumn} AS event_time, x.wait_time_ms{Reports("x.")}
    FROM {xeWaits} AS x
),
{name}_dmv AS (
    SELECT {dcols}{Bucket("d", dmvTimeColumn)} AS bucket, d.{dmvTimeColumn} AS event_time, d.wait_time_ms{Reports("d.")}
    FROM {dmvWaits} AS d
),
{name}_xe_hours AS (
    /* One row per (partition, hour) that holds an XE wait: the anti-join below then probes a set, not every wait. */
    SELECT DISTINCT {cols}bucket
    FROM {name}_xe
),
{name} AS (
    SELECT {cols}bucket, event_time, wait_time_ms, TRUE AS from_xe{Reports(string.Empty)}
    FROM {name}_xe
    UNION ALL
    SELECT {dcols}d.bucket, d.event_time, d.wait_time_ms, FALSE{Reports("d.")}
    FROM {name}_dmv AS d
    WHERE NOT EXISTS (SELECT 1 FROM {name}_xe_hours AS x WHERE {match}x.bucket = d.bucket)
)";
    }

    /// <summary>
    /// #13667: a relation for a FROM clause, in either store: the rows of <paramref name="dmvWaits"/> whose partition holds no wait in
    /// <paramref name="xeWaits"/>. Together with all of <paramref name="xeWaits"/> they are the waits the blocking alert counts over one
    /// window (<c>AlertContextBuilders.BlockingWaitRows</c>). Both are <see cref="WaitsCteSql"/> CTEs that carry the
    /// <paramref name="partitionColumns"/>, which are never NULL. Without partition columns one XE wait hides every DMV wait.
    /// </summary>
    public static string DmvWaitsWithoutXeSql(string xeWaits, string dmvWaits, IReadOnlyList<string>? partitionColumns = null)
    {
        var match = string.Join(" AND ", (partitionColumns ?? Array.Empty<string>()).Select(c => $"x.{c} = d.{c}"));
        return $"(SELECT d.* FROM {dmvWaits} AS d WHERE NOT EXISTS (SELECT 1 FROM {xeWaits} AS x{(match.Length == 0 ? string.Empty : " WHERE " + match)}))";
    }

    /// <summary>#13667: the number of waits over one window as a scalar: every XE wait plus the <see cref="DmvWaitsWithoutXeSql"/> rows.</summary>
    public static string ChosenWaitCountSql(string xeWaits, string dmvWaits, IReadOnlyList<string>? partitionColumns = null) =>
        $"((SELECT COUNT(*) FROM {xeWaits}) + (SELECT COUNT(*) FROM {DmvWaitsWithoutXeSql(xeWaits, dmvWaits, partitionColumns)} AS u))";

    /// <summary>"a, b, " for the columns with the alias prefix, or empty: a SELECT list prefix.</summary>
    private static string PartitionList(IReadOnlyList<string>? columns, string alias) =>
        columns is { Count: > 0 } ? string.Concat(columns.Select(c => alias + c + ", ")) : string.Empty;

    /// <summary>Which store's SQL dialect <see cref="WaitsCteSql"/> writes the epoch conversion in.</summary>
    public enum SqlDialect
    {
        /// <summary>PostgreSQL (Darling's store).</summary>
        Postgres,

        /// <summary>DuckDB (Lite's store).</summary>
        DuckDb,
    }

    /// <summary>A timestamp column as epoch milliseconds, in the SQL of the given store.</summary>
    private static string EpochMsSql(SqlDialect dialect, string column) =>
        dialect == SqlDialect.DuckDb
            ? $"(CAST(epoch_us({column}) AS DOUBLE) / 1000.0)"
            : $"(date_part('epoch', {column}) * 1000.0)";

    /// <summary>
    /// The CTE chain that turns reports into one row per wait, for both stores. <paramref name="source"/> must return
    /// <c>blocked_spid</c>, <c>blocking_spid</c>, <c>event_time</c>, <c>wait_time_ms</c> and any
    /// <paramref name="partitionColumns"/>. Other columns come from the representative report. Ends in CTE
    /// <paramref name="name"/> with the longest <c>wait_time_ms</c> per wait, no trailing comma.
    /// <para><paramref name="reportCount"/> adds <c>wait_reports</c>, for the health band tiers measured in reports (#5644):
    /// the samples (distinct event times) of each wait, or per blocker the source rows it collapsed.</para>
    /// <para>CTE <c>{name}_marked</c> holds every source row that is no self-wait, and <c>{name}_ranked</c> those rows with
    /// their wait: one wait is one (partition columns, <c>blocked_spid</c>, <c>wait_blocker</c>, <c>wait_no</c>).</para>
    /// </summary>
    public static string WaitsCteSql(
        SqlDialect dialect, string name, string source, IReadOnlyList<string>? partitionColumns = null,
        bool reportCount = false, WaitGrouping grouping = WaitGrouping.PerSession)
    {
        var partition = string.Join(
            ", ", (partitionColumns ?? Array.Empty<string>()).Concat(new[] { "blocked_spid", "wait_blocker" }));
        var waitBlocker = grouping == WaitGrouping.PerBlocker
            ? "s.blocking_spid"
            : "CASE WHEN COALESCE(s.blocked_spid, 0) = 0 THEN s.blocking_spid END";
        /* The blockers of one wait tie on start and event time. The last key gives every window the same row order. */
        var order = "wait_start_ms NULLS LAST, event_time NULLS LAST, blocking_spid NULLS LAST";
        var countSamples = reportCount && grouping == WaitGrouping.PerSession;
        var reportColumn = !reportCount
            ? string.Empty
            : $", COUNT({(countSamples ? "CASE WHEN n.sample_row = 1 THEN 1 END" : "*")}) OVER (PARTITION BY {partition}, n.wait_no) AS wait_reports";
        /* PostgreSQL takes no COUNT(DISTINCT event_time) as a window, so the first row of each sample is marked. */
        var rankedFrom = name + (countSamples ? "_sampled" : "_numbered");
        var sampled = countSamples
            ? $@"
{name}_sampled AS (
    SELECT c.*, ROW_NUMBER() OVER (PARTITION BY {partition}, c.wait_no, c.event_time ORDER BY c.blocking_spid) AS sample_row
    FROM {name}_numbered AS c
),"
            : string.Empty;
        var epochMs = EpochMsSql(dialect, "s.event_time");
        var epochMsM = EpochMsSql(dialect, "m.event_time");
        var tolerance = WaitStartToleranceMs.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var jitter = WaitStartJitterMs.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return $@"
{name}_marked AS (
    SELECT s.*, {epochMs} - s.wait_time_ms AS wait_start_ms, {waitBlocker} AS wait_blocker
    FROM ({source}) AS s
    /* #6645: a parallel query's threads write reports with blocked_spid = blocking_spid (different ecid). That is
       the query waiting on itself, not blocking: it is no wait, no head blocker and no report. NotSelfWaitSql
       keeps a report that names no session (spids 0/0, or NULL). */
    WHERE {NotSelfWaitSql}
),
{name}_gapped AS (
    SELECT m.*,
        CASE
            WHEN m.wait_start_ms IS NULL THEN 1
            WHEN LAG(m.wait_start_ms) OVER (PARTITION BY {partition} ORDER BY {order}) IS NULL
              OR m.wait_start_ms - LAG(m.wait_start_ms) OVER (PARTITION BY {partition} ORDER BY {order}) > {tolerance}
              /* #5743: a new wait cannot start before the previous one was last seen alive. The latest event
                 time over ALL preceding rows of the key; NULL (no preceding row) puts no constraint. */
              OR m.wait_start_ms - MAX({epochMsM}) OVER (PARTITION BY {partition} ORDER BY {order} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) > {jitter}
            THEN 1 ELSE 0
        END AS starts_wait
    FROM {name}_marked AS m
),
{name}_numbered AS (
    SELECT g.*,
        SUM(g.starts_wait) OVER (PARTITION BY {partition} ORDER BY {order} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS wait_no
    FROM {name}_gapped AS g
),{sampled}
{name}_ranked AS (
    SELECT n.*,
        ROW_NUMBER() OVER (PARTITION BY {partition}, n.wait_no ORDER BY n.wait_time_ms DESC NULLS LAST, n.event_time DESC NULLS LAST, n.blocking_spid DESC NULLS LAST) AS wait_rank{reportColumn}
    FROM {rankedFrom} AS n
),
{name} AS (
    SELECT r.*
    FROM {name}_ranked AS r
    WHERE r.wait_rank = 1
)";
    }
}
