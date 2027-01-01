/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /* filled by lane 17 of #3691 — the blocking / active-query family (design §2a). The marker stays, as v1's did. */

    /// <summary>
    /// Every blocked-to-blocking edge in the window, without statement text. A NULL duration is <c>-1</c> ("not known"), which the
    /// reconstructor ignores. Ordered by capture so the reader can group. Not capped: a cut capture would rebuild a false chain.
    /// <para><c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).</para>
    /// </summary>
    public const string PgTargetBlockingEdgesSql = @"
SELECT
    collection_time,
    blocked_pid,
    blocking_pid,
    coalesce(blocked_wait_ms, blocked_query_duration_ms, -1) AS blocked_query_ms,
    coalesce(blocked_xact_duration_ms, -1)           AS blocked_xact_ms,
    coalesce(blocking_is_idle_in_transaction, false) AS blocking_is_idle_in_transaction,
    coalesce(database_name, '')                      AS database_name,
    coalesce(blocking_application_name, '')          AS blocking_application_name,
    coalesce(blocking_username, '')                  AS blocking_username,
    coalesce(blocking_query_duration_ms, -1)         AS blocking_query_ms,
    coalesce(blocking_xact_duration_ms, -1)          AS blocking_xact_ms,
    coalesce(query_text_may_be_truncated, false)     AS query_text_may_be_truncated
FROM pg_blocking_edges
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   blocked_pid IS NOT NULL
AND   blocking_pid IS NOT NULL
ORDER BY collection_time, blocking_pid, blocked_pid";

    /// <summary>
    /// The capture counts <c>get_pg_blocking</c> uses (<see cref="DarlingPgBlockingReader.PgBlockingCaptureCountsSql"/>), so fact and
    /// tool agree. Only <c>collection_log</c> tells "no blocking" from "not sampled". <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window.
    /// </summary>
    public const string PgTargetBlockingCaptureCountsSql = DarlingPgBlockingReader.PgBlockingCaptureCountsSql;

    /// <summary>
    /// <c>deadlock_timeout</c> (context, never a bar) and <c>log_lock_waits</c> (off makes the event fact <c>unavailable</c>, not zero),
    /// from the latest <c>pg_server_config</c> snapshot at or before the window's end. <c>$1</c> server_id, <c>$2</c> window end,
    /// <c>$3</c> the lower bound from <see cref="ConfigSnapshotLowerBounds"/> (#3928).
    /// </summary>
    public const string PgTargetBlockingSettingsSql = @"
SELECT
    c.name,
    c.setting,
    c.unit
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   coalesce(c.source, '') NOT IN ('user', 'database', 'database user')
/* V138 (#3691): server-wide rows only. pg_server_config now also holds the per-database and per-role
   overrides, which repeat a setting's NAME under a different scope; this read is keyed on the name, so an
   override row would shadow the server-wide value. The inner MAX(collection_time) is per SERVER and needs
   no predicate. */
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN ('deadlock_timeout', 'log_lock_waits')";

    /// <summary>
    /// The window's <c>lock_wait</c> lines of <c>pg_log_events</c> (#3601). PostgreSQL can log one wait several times
    /// (<c>still waiting</c> on each latch wake), then <c>acquired</c> or a deadlock line.
    /// <para>Each stored line counts once, at its first sighting, since the resumed log read re-reads an overlap. This assumes the
    /// target's clock is not ahead of the store's.</para>
    /// <para>Each wait counts once, at its opener: no earlier line with the same pid and lock text, a smaller <c>after N ms</c> and
    /// an <c>occurred_at</c> within N plus a second before (the pad covers whole-second <c>%t</c> stamps). A re-wait on the same
    /// lock within a second folds into the previous one.</para>
    /// <para>The duration and relation are read off <c>message</c> and <c>CONTEXT</c>, because the parser leaves those columns NULL
    /// on lock_wait rows (#3944). The window is on <c>collection_time</c>. <c>log_captures</c> tells "no lines" from "nobody
    /// read the log". <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window.</para>
    /// </summary>
    public const string PgTargetLockWaitEventsSql = @"
WITH in_window AS (
    SELECT DISTINCT ON (e.raw_line_hash)
        e.raw_line_hash,
        e.message,
        e.occurred_at,
        e.statement_fingerprint,
        e.pid,
        e.relation_name,
        e.context,
        e.duration_ms,
        e.collection_time AS first_collected
    FROM pg_log_events AS e
    WHERE e.server_id = $1
    AND   e.collection_time >= $2
    AND   e.collection_time <= $3
    AND   e.family = 'lock_wait'
    AND   e.raw_line_hash IS NOT NULL
    ORDER BY e.raw_line_hash, e.collection_time
),
first_seen AS (
    SELECT w.*
    FROM in_window AS w
    WHERE w.occurred_at >= $2
    OR    NOT EXISTS (
              SELECT 1
              FROM pg_log_events AS p
              WHERE p.server_id = $1
              AND   p.collection_time >= coalesce(w.occurred_at, '-infinity'::timestamp)
              AND   p.collection_time < $2
              AND   p.raw_line_hash = w.raw_line_hash)
),
lines AS (
    SELECT
        f.raw_line_hash,
        f.first_collected,
        f.message,
        f.occurred_at,
        f.statement_fingerprint,
        coalesce(f.relation_name, substring(coalesce(f.context, '') from 'in relation ""([^""]+)""')) AS relation_name,
        coalesce(f.duration_ms::DOUBLE PRECISION,
                 NULLIF(substring(f.message from 'after ([0-9]+(?:\.[0-9]+)?) ms'), '')::DOUBLE PRECISION) AS wait_ms,
        coalesce(substring(f.message from '^process ([0-9]+) ')::INT, f.pid) AS wait_pid,
        substring(f.message from '^process [0-9]+ still waiting for (.+) after [0-9.]+ ms') AS lock_text
    FROM first_seen AS f
),
waits AS (
    SELECT l.*
    FROM lines AS l
    WHERE l.message LIKE 'process % still waiting for %'
    AND   NOT EXISTS (
              SELECT 1
              FROM pg_log_events AS p
              WHERE p.server_id = $1
              AND   p.family = 'lock_wait'
              AND   p.collection_time >= l.occurred_at - (l.wait_ms + 1000) * INTERVAL '1 millisecond'
              AND   p.collection_time <= l.first_collected
              AND   p.occurred_at >= l.occurred_at - (l.wait_ms + 1000) * INTERVAL '1 millisecond'
              AND   p.occurred_at <= l.occurred_at
              AND   p.raw_line_hash <> l.raw_line_hash
              AND   coalesce(substring(p.message from '^process ([0-9]+) ')::INT, p.pid) = l.wait_pid
              AND   substring(p.message from '^process [0-9]+ still waiting for (.+) after [0-9.]+ ms') = l.lock_text
              AND   NULLIF(substring(p.message from 'after ([0-9]+(?:\.[0-9]+)?) ms'), '')::DOUBLE PRECISION < l.wait_ms)
),
shape AS (
    SELECT
        (SELECT COUNT(*) FROM waits)                                                         AS still_waiting,
        COUNT(*) FILTER (WHERE message LIKE 'process % acquired %')                          AS acquired,
        COUNT(*) FILTER (WHERE message LIKE 'process % detected deadlock %')                 AS deadlocks,
        COUNT(*)                                                                             AS lines,
        MAX(wait_ms)                                                                         AS max_wait_ms,
        coalesce(SUM(wait_ms) FILTER (WHERE message LIKE 'process % acquired %'), 0)         AS acquired_wait_ms,
        MAX(occurred_at)                                                                     AS last_event_at
    FROM lines
),
top_relation AS (
    SELECT relation_name, COUNT(*) AS waits
    FROM waits
    WHERE relation_name IS NOT NULL
    GROUP BY relation_name
    ORDER BY waits DESC, relation_name
    LIMIT 1
),
top_fingerprint AS (
    SELECT statement_fingerprint, COUNT(*) AS waits
    FROM waits
    WHERE statement_fingerprint IS NOT NULL
    GROUP BY statement_fingerprint
    ORDER BY waits DESC, statement_fingerprint
    LIMIT 1
),
looked AS (
    SELECT
        COUNT(*)                                                                             AS log_captures,
        MAX(collection_time)                                                                 AS last_log_read_at,
        MAX(collection_time) FILTER (WHERE error_message LIKE ANY ($4::TEXT[]))              AS last_lost_lines_at,
        MAX(collection_time) FILTER (WHERE error_message LIKE ANY ($5::TEXT[]))              AS last_behind_at
    FROM collection_log
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   collector_name = 'pg_log_events'
    AND   status = 'SUCCESS'
)
SELECT
    s.still_waiting,
    s.acquired,
    s.deadlocks,
    s.lines,
    s.max_wait_ms,
    s.acquired_wait_ms,
    s.last_event_at,
    (SELECT relation_name FROM top_relation)        AS top_relation,
    (SELECT waits FROM top_relation)                AS top_relation_waits,
    (SELECT statement_fingerprint FROM top_fingerprint) AS top_fingerprint,
    (SELECT waits FROM top_fingerprint)             AS top_fingerprint_waits,
    l.log_captures,
    l.last_log_read_at,
    l.last_lost_lines_at,
    l.last_behind_at
FROM shape AS s
CROSS JOIN looked AS l";

    /// <summary><c>$4</c> of <see cref="PgTargetLockWaitEventsSql"/>: LIKE patterns for the notes of a successful log read that left lines out for good.</summary>
    public static string[] LostLogLinesPatterns { get; } =
        [.. PgServerLogTail.LostLinesNotes.Select(ContainsPattern)];

    /// <summary><c>$5</c> of <see cref="PgTargetLockWaitEventsSql"/>: LIKE patterns for the notes of a run that did not reach the end of the log. The next read goes on from there.</summary>
    public static string[] LogReadBehindPatterns { get; } =
        [ContainsPattern(PgServerLogTail.GoogleLogBehindNoteWords), ContainsPattern(CollectorHealthClassifier.DidNotLookNoteWords)];

    private static string ContainsPattern(string words) =>
        "%" + words.Replace(@"\", @"\\", StringComparison.Ordinal).Replace("%", @"\%", StringComparison.Ordinal).Replace("_", @"\_", StringComparison.Ordinal) + "%";

    /// <summary>
    /// Long-running <c>active</c> statements on client backends at or over <c>$4</c> ms, grouped by runner, longest first.
    /// <c>Lock</c> waits belong to the blocking chain and would count twice. Redacted rows are excluded because redaction NULLs
    /// <c>state</c> and durations. A NULL <c>query_id</c> (pre-14) groups as 0. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window.
    /// </summary>
    public const string PgTargetLongRunningQuerySql = @"
WITH runners AS (
    SELECT
        collection_time,
        pid,
        coalesce(query_id, 0)               AS query_id,
        query_duration_ms,
        coalesce(application_name, '')      AS application_name,
        coalesce(username, '')              AS username,
        coalesce(database_name, '')         AS database_name,
        wait_event_type
    FROM pg_session_states
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   state = 'active'
    AND   coalesce(backend_type, '') = 'client backend'
    AND   NOT coalesce(state_is_redacted, false)
    AND   coalesce(wait_event_type, '') <> 'Lock'
    AND   query_duration_ms >= $4
),
identities AS (
    SELECT
        pid,
        query_id,
        application_name,
        username,
        database_name,
        COUNT(DISTINCT collection_time)                              AS captures_seen,
        MAX(query_duration_ms)                                       AS max_query_ms,
        MAX(collection_time)                                         AS last_seen_at,
        COUNT(*) FILTER (WHERE wait_event_type IS NOT NULL)          AS waiting_sightings
    FROM runners
    GROUP BY pid, query_id, application_name, username, database_name
),
shape AS (
    SELECT
        COUNT(DISTINCT collection_time)       AS captures_with_runners,
        COUNT(*)                              AS runner_rows,
        COUNT(DISTINCT (pid, query_id))       AS runners
    FROM runners
)
SELECT
    i.pid,
    i.query_id,
    i.application_name,
    i.username,
    i.database_name,
    i.captures_seen,
    i.max_query_ms,
    i.last_seen_at,
    i.waiting_sightings,
    s.captures_with_runners,
    s.runner_rows,
    s.runners
FROM identities AS i
CROSS JOIN shape AS s
ORDER BY i.max_query_ms DESC, i.captures_seen DESC, i.pid
LIMIT 25";

    /// <summary>
    /// <c>PG_BLOCKING_CHAIN</c>, <c>PG_LOCK_WAIT_EVENTS</c> and <c>PG_LONG_RUNNING_QUERY</c>. Settings are read first and the chain
    /// precedes the events so their advice can name the chain's root. The family runs last so the graph can join other facts by key.
    /// <para>A store before V129 or V71 raises 42P01, which is classified quiet and costs the whole family this pass (#2826).
    /// An abandonment is not swallowed (#2443).</para>
    /// </summary>
    private async partial Task CollectBlockingFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        /* The event fact's per-hour rate divides by observed time; an unobserved window has nothing to rate and the
           pass is "unavailable" on the coverage witness regardless. */
        if (context.ObservedDurationMs <= 0)
            return;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            var windowEnd = AsNaive(context.TimeRangeEnd);

            var settings = await ReadBlockingSettingsAsync(connection, context);
            var lastBlockingAt = await ReadBlockingChainAsync(connection, context, facts, settings, windowEnd);
            await ReadLockWaitEventsAsync(connection, context, facts, settings, windowEnd, lastBlockingAt);
            await ReadLongRunningQueryAsync(connection, context, facts, windowEnd);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The two settings as the snapshot has them: <c>DeadlockTimeoutMs</c> is the engine default when the
    /// snapshot lacks the name; <c>LogLockWaitsOn</c> is null when the snapshot lacks it (unknown, not off).</summary>
    internal readonly record struct PgBlockingSettings(double DeadlockTimeoutMs, bool DeadlockTimeoutFromSnapshot, bool? LogLockWaitsOn);

    private async Task<PgBlockingSettings> ReadBlockingSettingsAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        var deadlockTimeoutMs = PgTargetScorer.DeadlockTimeoutDefaultMs;
        var fromSnapshot = false;
        bool? logLockWaitsOn = null;

        /* #3928: the day first, and every retained snapshot only when that found nothing. */
        foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
        {
            using var cmd = new NpgsqlCommand(PgTargetBlockingSettingsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(lowerBound);

            var found = false;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                found = true;
                var name = reader.GetString(0);
                var setting = reader.IsDBNull(1) ? null : reader.GetString(1);
                var unit = reader.IsDBNull(2) ? null : reader.GetString(2);
                if (name == "deadlock_timeout" && ParseDurationMs(setting, unit) is { } ms)
                {
                    deadlockTimeoutMs = ms;
                    fromSnapshot = true;
                }
                else if (name == "log_lock_waits" && setting is not null)
                {
                    /* pg_settings spells booleans "on" / "off" (never true/false) — the same rule the config family's
                       autovacuum convention check reads by. */
                    logLockWaitsOn = string.Equals(setting, "on", StringComparison.OrdinalIgnoreCase);
                }
            }

            if (found) break;
        }

        return new PgBlockingSettings(deadlockTimeoutMs, fromSnapshot, logLockWaitsOn);
    }

    /// <summary><c>pg_settings</c> stores a duration as a number in the setting's own unit (<c>deadlock_timeout</c>:
    /// <c>1000</c> with unit <c>ms</c>); the unit is applied, a unitless value is taken as milliseconds.</summary>
    internal static double? ParseDurationMs(string? setting, string? unit)
    {
        if (!double.TryParse(setting, NumberStyles.Float, CultureInfo.InvariantCulture, out var value) || value < 0)
            return null;
        return unit switch
        {
            "us" => value / 1_000.0,
            "s" => value * 1_000.0,
            "min" => value * 60_000.0,
            "h" => value * 3_600_000.0,
            "d" => value * 86_400_000.0,
            _ => value,
        };
    }

    /* ── the chain: reconstruction over the window's sampled edges ── */

    /// <summary>One sampled edge, as <see cref="PgTargetBlockingEdgesSql"/> returns it. Durations are the collector's
    /// own (<c>-1</c> = not known).</summary>
    internal readonly record struct PgBlockingEdgeSample(
        DateTime CapturedAt,
        int BlockedPid,
        int BlockingPid,
        long BlockedQueryMs,
        long BlockedXactMs,
        bool BlockingIsIdleInTransaction,
        string DatabaseName,
        string BlockingApplicationName,
        string BlockingUsername,
        long BlockingQueryMs,
        long BlockingXactMs,
        bool QueryTextTruncated);

    /// <summary>One head blocker in one capture: a blocker that is not itself blocked in that capture, with the
    /// sessions behind it (every waiter reachable through the blocked → blocking edges), the longest of their shortest
    /// distances from it, and the head's own state as the edge rows carried it.</summary>
    internal sealed record PgBlockingHead(
        int Pid,
        string ApplicationName,
        string Username,
        string DatabaseName,
        bool IsIdleInTransaction,
        int Depth,
        int BlockedSessions,
        long MaxBlockedQueryMs,
        long MaxBlockedXactMs,
        long QueryMs,
        long XactMs,
        bool QueryTextTruncated);

    /// <summary>One capture reconstructed: its heads, how many distinct sessions were blocked in it at all, and
    /// whether some blocked session was reachable from NO head (a cycle in flight — a deadlock the detector had not
    /// yet broken when the sample landed; counted, never attributed).</summary>
    internal sealed record PgBlockingCapture(DateTime CapturedAt, IReadOnlyList<PgBlockingHead> Heads, int BlockedSessions, bool HasCycle);

    /// <summary>
    /// Reconstructs one capture's edge list. A head is a <c>blocking_pid</c> no row lists as blocked, and depth is the largest
    /// shortest distance from it. A waiter blocked by two pids counts behind each head. A visited set tolerates cycles, and a
    /// blocked pid no head reaches is a cycle in flight.
    /// </summary>
    internal static PgBlockingCapture ReconstructBlockingCapture(DateTime capturedAt, IReadOnlyList<PgBlockingEdgeSample> edges)
    {
        ArgumentNullException.ThrowIfNull(edges);

        var waitersBehind = new Dictionary<int, List<PgBlockingEdgeSample>>();
        var blocked = new HashSet<int>();
        foreach (var edge in edges)
        {
            blocked.Add(edge.BlockedPid);
            if (!waitersBehind.TryGetValue(edge.BlockingPid, out var list))
                waitersBehind[edge.BlockingPid] = list = [];
            list.Add(edge);
        }

        var reached = new HashSet<int>();
        var heads = new List<PgBlockingHead>();
        foreach (var (headPid, direct) in waitersBehind.Where(kv => !blocked.Contains(kv.Key)).OrderBy(kv => kv.Key))
        {
            var visited = new HashSet<int> { headPid };
            var depth = 0;
            var maxBlockedQueryMs = -1L;
            var maxBlockedXactMs = -1L;
            var frontier = new Queue<(int Pid, int Level)>();
            frontier.Enqueue((headPid, 0));
            while (frontier.Count > 0)
            {
                var (pid, level) = frontier.Dequeue();
                if (!waitersBehind.TryGetValue(pid, out var behind))
                    continue;
                foreach (var edge in behind)
                {
                    maxBlockedQueryMs = Math.Max(maxBlockedQueryMs, edge.BlockedQueryMs);
                    maxBlockedXactMs = Math.Max(maxBlockedXactMs, edge.BlockedXactMs);
                    if (!visited.Add(edge.BlockedPid))
                        continue;
                    reached.Add(edge.BlockedPid);
                    depth = Math.Max(depth, level + 1);
                    frontier.Enqueue((edge.BlockedPid, level + 1));
                }
            }

            /* The head's own state and identity ride every direct edge alike (one backend, one capture); the idle flag
               is OR-ed so a row that carried it wins over a row that did not. */
            var first = direct[0];
            heads.Add(new PgBlockingHead(
                headPid,
                first.BlockingApplicationName,
                first.BlockingUsername,
                first.DatabaseName,
                direct.Any(e => e.BlockingIsIdleInTransaction),
                depth,
                visited.Count - 1,
                maxBlockedQueryMs,
                maxBlockedXactMs,
                direct.Max(e => e.BlockingQueryMs),
                direct.Max(e => e.BlockingXactMs),
                direct.Any(e => e.QueryTextTruncated)));
        }

        return new PgBlockingCapture(capturedAt, heads, blocked.Count, blocked.Any(pid => !reached.Contains(pid)));
    }

    /// <summary>The identity a head persists under across captures: a pid is one backend's lifetime, and the
    /// application and role guard the rare recycled pid inside one window.</summary>
    private readonly record struct HeadKey(int Pid, string ApplicationName, string Username);

    private sealed class HeadTally
    {
        public int Captures;
        public long BlockedSessions;
        public int MaxDepth;
        public long MaxBlockedQueryMs = -1;
        public PgBlockingHead Worst = null!;
        public DateTime LastSeenAt;
    }

    /// <summary>
    /// <c>PG_BLOCKING_CHAIN</c>: every edge in the window, reconstructed per capture. The named head is the one with the most
    /// sessions behind it over its captures, and persistence is the most captures any head was root of.
    /// <see cref="PgTargetScorer.BlockingMaxBlockedQueryMsKey"/> grades. <c>captures_total</c> keeps sampled captures from reading
    /// as events. No edge gives no fact.
    /// </summary>
    private async Task<DateTime?> ReadBlockingChainAsync(
        NpgsqlConnection connection, AnalysisContext context, List<Fact> facts, PgBlockingSettings settings, DateTime windowEnd)
    {
        var captures = new List<PgBlockingCapture>();
        using (var cmd = new NpgsqlCommand(PgTargetBlockingEdgesSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
        {
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            DateTime? current = null;
            var edges = new List<PgBlockingEdgeSample>();
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var capturedAt = reader.GetDateTime(0);
                if (current is { } open && open != capturedAt)
                {
                    captures.Add(ReconstructBlockingCapture(open, edges));
                    edges = [];
                }
                current = capturedAt;
                edges.Add(new PgBlockingEdgeSample(
                    capturedAt,
                    reader.GetInt32(1),
                    reader.GetInt32(2),
                    ToInt64(reader.GetValue(3)),
                    ToInt64(reader.GetValue(4)),
                    reader.GetBoolean(5),
                    reader.GetString(6),
                    reader.GetString(7),
                    reader.GetString(8),
                    ToInt64(reader.GetValue(9)),
                    ToInt64(reader.GetValue(10)),
                    reader.GetBoolean(11)));
            }
            if (current is { } last)
                captures.Add(ReconstructBlockingCapture(last, edges));
        }

        if (captures.Count == 0)
            return null;

        /* The denominator, by alias to the reader get_pg_blocking uses. */
        long capturesTotal = 0, capturesWithBlockingLogged = 0;
        using (var cmd = new NpgsqlCommand(PgTargetBlockingCaptureCountsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
        {
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (await reader.ReadAsync(context.CancellationToken))
            {
                capturesWithBlockingLogged = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
                capturesTotal = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            }
        }

        var tallies = new Dictionary<HeadKey, HeadTally>();
        long maxBlockedQueryMs = -1, maxBlockedXactMs = -1;
        var longestDepth = 0;
        var peakBlocked = 0;
        DateTime? peakAt = null;
        var cycleCaptures = 0;
        foreach (var capture in captures)
        {
            if (capture.HasCycle) cycleCaptures++;
            if (capture.BlockedSessions > peakBlocked || (capture.BlockedSessions == peakBlocked && peakAt is { } p && capture.CapturedAt > p))
            {
                peakBlocked = capture.BlockedSessions;
                peakAt = capture.CapturedAt;
            }
            foreach (var seen in capture.Heads)
            {
                longestDepth = Math.Max(longestDepth, seen.Depth);
                maxBlockedQueryMs = Math.Max(maxBlockedQueryMs, seen.MaxBlockedQueryMs);
                maxBlockedXactMs = Math.Max(maxBlockedXactMs, seen.MaxBlockedXactMs);
                var key = new HeadKey(seen.Pid, seen.ApplicationName, seen.Username);
                if (!tallies.TryGetValue(key, out var tally))
                    tallies[key] = tally = new HeadTally { Worst = seen };
                tally.Captures++;
                tally.BlockedSessions += seen.BlockedSessions;
                tally.MaxDepth = Math.Max(tally.MaxDepth, seen.Depth);
                tally.MaxBlockedQueryMs = Math.Max(tally.MaxBlockedQueryMs, seen.MaxBlockedQueryMs);
                tally.LastSeenAt = capture.CapturedAt;
                /* The worst sighting names the head: most sessions behind it, then deepest, then the latest. */
                if (seen.BlockedSessions > tally.Worst.BlockedSessions
                    || (seen.BlockedSessions == tally.Worst.BlockedSessions && seen.Depth >= tally.Worst.Depth))
                    tally.Worst = seen;
            }
        }

        if (tallies.Count == 0)
        {
            /* Every capture was a pure cycle (deadlocks in flight, no head anywhere): the deadlock family owns that
               story and the chain fact would have no root to name. Logged, no fact. */
            _logger?.LogDebug(
                "[PgTargetFactCollector] CollectBlockingFactsAsync on server {ServerId} ({ServerName}) saw {Captures} capture(s) of blocking edges, all of them cycles with no head; no chain fact this pass.",
                context.ServerId, context.ServerName, captures.Count);
            return null;
        }

        var named = tallies
            .OrderByDescending(kv => kv.Value.BlockedSessions)
            .ThenByDescending(kv => kv.Value.Captures)
            .ThenBy(kv => kv.Key.Pid)
            .First();
        var recurringHeadCaptures = tallies.Values.Max(t => t.Captures);
        var head = named.Value.Worst;

        var fact = new Fact
        {
            Source = PgTargetSources.BlockingSource,
            Key = PgTargetFactKeys.BlockingChain,
            Value = Math.Max(0, maxBlockedQueryMs) / 1_000.0,
            ServerId = context.ServerId,
            DatabaseName = string.IsNullOrEmpty(head.DatabaseName) ? null : head.DatabaseName,
            ObjectName = head.Pid == 0 ? "A prepared transaction" : $"{(string.IsNullOrEmpty(head.ApplicationName) ? "(no application_name)" : head.ApplicationName)} as {(string.IsNullOrEmpty(head.Username) ? "(unknown role)" : head.Username)}",
            Metadata =
            {
                [PgTargetScorer.BlockingMaxBlockedQueryMsKey] = Math.Max(0, maxBlockedQueryMs),
                [PgTargetScorer.BlockingMaxBlockedXactMsKey] = Math.Max(0, maxBlockedXactMs),
                [PgTargetScorer.BlockingHeadPidKey] = head.Pid,
                [PgTargetScorer.BlockingHeadIsIdleInTransactionKey] = head.IsIdleInTransaction ? 1 : 0,
                [PgTargetScorer.BlockingHeadBlockedSessionsKey] = named.Value.BlockedSessions,
                [PgTargetScorer.BlockingHeadPeakBlockedSessionsKey] = head.BlockedSessions,
                [PgTargetScorer.BlockingHeadCapturesKey] = named.Value.Captures,
                [PgTargetScorer.BlockingRecurringHeadCapturesKey] = recurringHeadCaptures,
                ["head_depth"] = named.Value.MaxDepth,
                ["head_query_ms"] = Math.Max(0, head.QueryMs),
                ["head_xact_ms"] = Math.Max(0, head.XactMs),
                [PgTargetScorer.BlockingHeadQueryTruncatedKey] = head.QueryTextTruncated ? 1 : 0,
                ["distinct_heads"] = tallies.Count,
                [PgTargetScorer.BlockingLongestChainDepthKey] = longestDepth,
                [PgTargetScorer.BlockingPeakBlockedSessionsKey] = peakBlocked,
                [PgTargetScorer.BlockingCapturesWithBlockingKey] = captures.Count,
                [PgTargetScorer.BlockingCapturesTotalKey] = capturesTotal,
                ["captures_with_blocking_logged"] = capturesWithBlockingLogged,
                [PgTargetScorer.BlockingCycleCapturesKey] = cycleCaptures,
                [PgTargetScorer.BlockingDeadlockTimeoutMsKey] = settings.DeadlockTimeoutMs,
                [PgTargetScorer.BlockingDeadlockTimeoutFromSnapshotKey] = settings.DeadlockTimeoutFromSnapshot ? 1 : 0,
                ["observed_ms"] = context.ObservedDurationMs,
            },
        };
        if (named.Value.MaxBlockedQueryMs >= 0)
            fact.Metadata[PgTargetScorer.BlockingHeadMaxBlockedQueryMsKey] = named.Value.MaxBlockedQueryMs;
        fact.Metadata["head_last_seen_age_s"] = Math.Max(0, (windowEnd - AsNaive(named.Value.LastSeenAt)).TotalSeconds);
        if (peakAt is { } at)
            fact.Metadata["peak_age_s"] = Math.Max(0, (windowEnd - AsNaive(at)).TotalSeconds);

        facts.Add(fact);
        return captures[^1].CapturedAt;
    }

    /* ── the events: the engine's own record ── */

    /// <summary>
    /// <c>PG_LOCK_WAIT_EVENTS</c>. Events give a graded fact. No events is a measured zero (<c>no_events = 1</c>) only with
    /// <c>log_lock_waits</c> on, a log read at or after the last sampled blocking and no lines left out in the window, else <c>unavailable</c>. An event that arrived settles it
    /// whatever the snapshot says.
    /// <para>The silent shapes are emitted only beside a chain fact (<paramref name="lastBlockingAt"/> is its newest capture), so a quiet server has no
    /// facts.</para>
    /// </summary>
    private async Task ReadLockWaitEventsAsync(
        NpgsqlConnection connection, AnalysisContext context, List<Fact> facts, PgBlockingSettings settings, DateTime windowEnd, DateTime? lastBlockingAt)
    {
        using var cmd = new NpgsqlCommand(PgTargetLockWaitEventsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(LostLogLinesPatterns);
        cmd.Parameters.AddWithValue(LogReadBehindPatterns);

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
            return;

        var stillWaiting = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
        var acquired = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
        var deadlocks = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
        var lines = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
        var maxWaitMs = reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4), CultureInfo.InvariantCulture);
        var acquiredWaitMs = reader.IsDBNull(5) ? 0.0 : Convert.ToDouble(reader.GetValue(5), CultureInfo.InvariantCulture);
        var lastEventAt = reader.IsDBNull(6) ? (DateTime?)null : reader.GetDateTime(6);
        var topRelation = reader.IsDBNull(7) ? null : reader.GetString(7);
        var topRelationWaits = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));
        var topFingerprintWaits = reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10));
        var logCaptures = reader.IsDBNull(11) ? 0L : ToInt64(reader.GetValue(11));
        var lastLogReadAt = reader.IsDBNull(12) ? (DateTime?)null : reader.GetDateTime(12);
        var lastLostLinesAt = reader.IsDBNull(13) ? (DateTime?)null : reader.GetDateTime(13);
        var lastBehindAt = reader.IsDBNull(14) ? (DateTime?)null : reader.GetDateTime(14);

        if (lines == 0 && lastBlockingAt is null)
            return;

        var fact = new Fact
        {
            Source = PgTargetSources.BlockingSource,
            Key = PgTargetFactKeys.LockWaitEvents,
            Value = maxWaitMs / 1_000.0,
            ServerId = context.ServerId,
            ObjectName = string.IsNullOrEmpty(topRelation) ? null : topRelation,
            Metadata =
            {
                [PgTargetScorer.LockWaitEventsCountKey] = stillWaiting,
                ["acquired_events"] = acquired,
                [PgTargetScorer.LockWaitEventsDeadlocksKey] = deadlocks,
                ["lines"] = lines,
                [PgTargetScorer.LockWaitEventsMaxMsKey] = maxWaitMs,
                [PgTargetScorer.LockWaitEventsAcquiredMsKey] = acquiredWaitMs,
                [PgTargetScorer.LockWaitEventsPerHourKey] = stillWaiting / (context.ObservedDurationMs / 3_600_000.0),
                ["top_relation_waits"] = topRelationWaits,
                ["top_fingerprint_waits"] = topFingerprintWaits,
                ["log_captures"] = logCaptures,
                [PgTargetScorer.BlockingDeadlockTimeoutMsKey] = settings.DeadlockTimeoutMs,
                [PgTargetScorer.BlockingDeadlockTimeoutFromSnapshotKey] = settings.DeadlockTimeoutFromSnapshot ? 1 : 0,
                ["observed_ms"] = context.ObservedDurationMs,
            },
        };
        if (settings.LogLockWaitsOn is { } on)
            fact.Metadata[PgTargetScorer.LockWaitLogLockWaitsOnKey] = on ? 1 : 0;
        if (lastEventAt is { } last)
            fact.Metadata["last_event_age_s"] = Math.Max(0, (windowEnd - AsNaive(last)).TotalSeconds);

        if (lastLogReadAt is { } logRead)
            fact.Metadata[PgTargetScorer.LockWaitLogReadAtKey] = new DateTimeOffset(DateTime.SpecifyKind(logRead, DateTimeKind.Utc)).ToUnixTimeSeconds();

        if (lines == 0)
        {
            /* The silences, told apart. Precedence: the setting first (off means the engine wrote nothing, whether or not
               anyone read the log), then the reader (nobody collected, not since the blocking, or not all of the log), then the measured zero. */
            if (settings.LogLockWaitsOn == false)
            {
                fact.Metadata[PgTargetScorer.LockWaitUnavailableKey] = 1;
                fact.Metadata[PgTargetScorer.LockWaitReasonLogLockWaitsOffKey] = 1;
            }
            else if (settings.LogLockWaitsOn is null)
            {
                fact.Metadata[PgTargetScorer.LockWaitUnavailableKey] = 1;
                fact.Metadata[PgTargetScorer.LockWaitReasonSettingUnknownKey] = 1;
            }
            else if (logCaptures == 0)
            {
                fact.Metadata[PgTargetScorer.LockWaitUnavailableKey] = 1;
                fact.Metadata[PgTargetScorer.LockWaitReasonLogCollectorSilentKey] = 1;
            }
            /* The engine writes the line only once the wait has lasted deadlock_timeout, which can end after the sample that saw it. */
            else if (lastLogReadAt < lastBlockingAt?.AddMilliseconds(settings.DeadlockTimeoutMs))
            {
                fact.Metadata[PgTargetScorer.LockWaitUnavailableKey] = 1;
                fact.Metadata[PgTargetScorer.LockWaitReasonLogReadTooEarlyKey] = 1;
            }
            /* The zero speaks of the whole window, and no later run returns to lost lines. A read that is behind has caught up once a later run says nothing. */
            else if (lastLostLinesAt is not null || (lastBehindAt is not null && lastBehindAt == lastLogReadAt))
            {
                fact.Metadata[PgTargetScorer.LockWaitUnavailableKey] = 1;
                fact.Metadata[PgTargetScorer.LockWaitReasonLogReadIncompleteKey] = 1;
            }
            else
            {
                fact.Metadata[PgTargetScorer.LockWaitNoEventsKey] = 1;
            }
        }

        facts.Add(fact);
    }

    /* ── the long runner: the active-query half of §2a ── */

    /// <summary>
    /// <c>PG_LONG_RUNNING_QUERY</c>: one fact for the window, named for the longest runner, or none when nothing is over the floor.
    /// Its pid links to the chain's head. Runs inside the caller's <c>try</c>.
    /// </summary>
    private async Task ReadLongRunningQueryAsync(NpgsqlConnection connection, AnalysisContext context, List<Fact> facts, DateTime windowEnd)
    {
        using var cmd = new NpgsqlCommand(PgTargetLongRunningQuerySql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        /* The scorer's WARNING bar IS the read floor (unmeasured, stated on the constant): a row under it is not a
           runner this fact speaks of, and the constant is passed so the SQL cannot carry a second copy. */
        cmd.Parameters.AddWithValue((long)PgTargetScorer.LongRunningQueryWarningMs);

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
            return;

        /* Row 1 is the longest runner (ORDER BY max_query_ms DESC); the window shape repeats on every row. */
        var pid = reader.GetInt32(0);
        var queryId = ToInt64(reader.GetValue(1));
        var applicationName = reader.GetString(2);
        var username = reader.GetString(3);
        var databaseName = reader.GetString(4);
        var runnerCaptures = ToInt64(reader.GetValue(5));
        var maxQueryMs = ToInt64(reader.GetValue(6));
        var lastSeenAt = reader.IsDBNull(7) ? (DateTime?)null : reader.GetDateTime(7);
        var waitingSightings = ToInt64(reader.GetValue(8));
        var capturesWithRunners = ToInt64(reader.GetValue(9));
        var runnerRows = ToInt64(reader.GetValue(10));
        var runners = ToInt64(reader.GetValue(11));

        if (maxQueryMs <= 0)
            return;

        var recurringCaptures = runnerCaptures;
        while (await reader.ReadAsync(context.CancellationToken))
            recurringCaptures = Math.Max(recurringCaptures, ToInt64(reader.GetValue(5)));

        var fact = new Fact
        {
            Source = PgTargetSources.BlockingSource,
            Key = PgTargetFactKeys.LongRunningQuery,
            Value = maxQueryMs / 1_000.0,
            ServerId = context.ServerId,
            DatabaseName = string.IsNullOrEmpty(databaseName) ? null : databaseName,
            ObjectName = $"{(string.IsNullOrEmpty(applicationName) ? "(no application_name)" : applicationName)} as {(string.IsNullOrEmpty(username) ? "(unknown role)" : username)}",
            /* 0 is the read's stand-in for a row with no query_id. */
            QueryId = queryId == 0 ? null : queryId,
            Metadata =
            {
                [PgTargetScorer.LongRunningQueryMaxMsKey] = maxQueryMs,
                [PgTargetScorer.LongRunningQueryPidKey] = pid,
                ["runner_captures_seen"] = runnerCaptures,
                [PgTargetScorer.LongRunningQueryCapturesKey] = recurringCaptures,
                [PgTargetScorer.LongRunningQueryWaitingKey] = waitingSightings > 0 ? 1 : 0,
                ["runner_waiting_sightings"] = waitingSightings,
                ["runners"] = runners,
                ["runner_rows"] = runnerRows,
                ["captures_with_runners"] = capturesWithRunners,
                ["floor_ms"] = PgTargetScorer.LongRunningQueryWarningMs,
                ["observed_ms"] = context.ObservedDurationMs,
            },
        };
        if (lastSeenAt is { } last)
            fact.Metadata["runner_last_seen_age_s"] = Math.Max(0, (windowEnd - AsNaive(last)).TotalSeconds);

        facts.Add(fact);
    }
}
