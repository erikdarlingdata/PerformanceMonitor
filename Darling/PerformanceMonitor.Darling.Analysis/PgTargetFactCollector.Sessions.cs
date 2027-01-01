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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The window's PEAK and NEWEST capture from <c>pg_session_states</c>, plus its shape. $1 server_id, $2/$3 window (UTC).
    /// <para>Uses the denormalised totals via <c>MAX()</c> per <c>collection_time</c>: the table is an exception table, so
    /// counting rows gives a subset. <c>total_sessions</c> includes background processes, so the ratio reads slightly high,
    /// the safe direction. The redacted share is over rows, and <c>coalesce</c> handles pre-flag NULLs.</para>
    /// </summary>
    public const string PgTargetSessionPeakSql = @"
WITH captures AS (
    SELECT
        collection_time,
        MAX(total_sessions)                                        AS total_sessions,
        MAX(active_sessions)                                       AS active_sessions,
        MAX(idle_in_transaction_sessions)                          AS idle_in_transaction_sessions,
        COUNT(*)                                                   AS rows_stored,
        COUNT(*) FILTER (WHERE coalesce(state_is_redacted, false)) AS rows_redacted
    FROM pg_session_states
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    GROUP BY collection_time
),
peak AS (
    SELECT collection_time, total_sessions, active_sessions, idle_in_transaction_sessions
    FROM captures
    ORDER BY total_sessions DESC NULLS LAST, collection_time DESC
    LIMIT 1
),
latest AS (
    SELECT collection_time, total_sessions, active_sessions, idle_in_transaction_sessions
    FROM captures
    ORDER BY collection_time DESC
    LIMIT 1
),
window_shape AS (
    SELECT
        COUNT(*)                        AS captures_with_rows,
        CAST(SUM(rows_stored) AS bigint)   AS rows_stored,
        CAST(SUM(rows_redacted) AS bigint) AS rows_redacted
    FROM captures
)
SELECT
    p.total_sessions                AS peak_total_sessions,
    p.active_sessions               AS peak_active_sessions,
    p.idle_in_transaction_sessions  AS peak_idle_in_transaction_sessions,
    p.collection_time               AS peak_at,
    l.total_sessions                AS latest_total_sessions,
    l.active_sessions               AS latest_active_sessions,
    l.idle_in_transaction_sessions  AS latest_idle_in_transaction_sessions,
    l.collection_time               AS latest_at,
    w.captures_with_rows,
    w.rows_stored,
    w.rows_redacted
FROM window_shape AS w
CROSS JOIN peak AS p
CROSS JOIN latest AS l";

    /// <summary>
    /// The window's peak of <c>numbackends</c> summed over databases at ONE instant (#3716). $1 server_id, $2/$3 window (UTC).
    /// <para>SUM per <c>collection_time</c>, then peak: a window sum would be backends times minutes. NULL means not
    /// sampled, never 0. <c>LEFT JOIN … ON true</c> keeps the shape row when no instant was sampled.</para>
    /// </summary>
    public const string PgTargetNumbackendsPeakSql = @"
WITH instants AS (
    SELECT
        collection_time,
        SUM(numbackends) AS numbackends
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    GROUP BY collection_time
),
shape AS (
    SELECT
        COUNT(*)                                        AS database_stats_samples,
        COUNT(*) FILTER (WHERE numbackends IS NOT NULL) AS numbackends_samples
    FROM instants
),
peak AS (
    SELECT collection_time, numbackends
    FROM instants
    WHERE numbackends IS NOT NULL
    ORDER BY numbackends DESC, collection_time DESC
    LIMIT 1
)
SELECT
    s.database_stats_samples,
    s.numbackends_samples,
    p.numbackends       AS peak_numbackends,
    p.collection_time   AS peak_at
FROM shape AS s
LEFT JOIN peak AS p ON true";

    /// <summary>
    /// Which numerator the saturation fact divides by the ceiling, from the two counts <see cref="PgTargetNumbackendsPeakSql"/> returns: <c>numbackends</c> when the
    /// sampled instants cover at least <see cref="PgTargetScorer.NumbackendsCoverageFloor"/> of the window's <c>pg_database_stats</c> instants, else the capture peak.
    /// <c>Partial</c> when some instant carried the column but coverage fell under the floor (a store mid-migration). No instant at all is the capture peak, not partial.
    /// </summary>
    public readonly record struct SaturationNumeratorChoice(bool UseNumbackends, bool Partial);

    /// <summary>The pure half of the numerator decision — see <see cref="SaturationNumeratorChoice"/>. Static and
    /// public so the three shapes (none → capture; all → numbackends; part → capture + partial) are pinned
    /// without a store.</summary>
    public static SaturationNumeratorChoice ChooseSaturationNumerator(long databaseStatsSamples, long numbackendsSamples)
    {
        if (databaseStatsSamples <= 0 || numbackendsSamples <= 0)
            return new SaturationNumeratorChoice(UseNumbackends: false, Partial: false);

        var coverage = numbackendsSamples / (double)databaseStatsSamples;
        return coverage >= PgTargetScorer.NumbackendsCoverageFloor
            ? new SaturationNumeratorChoice(UseNumbackends: true, Partial: false)
            : new SaturationNumeratorChoice(UseNumbackends: false, Partial: true);
    }

    /// <summary>
    /// Idle-in-transaction holders (#3691) with <c>xact_duration_ms</c> at or over $4, grouped by application, user and
    /// database. $1 server_id, $2/$3 window (UTC).
    /// <para>Redacted rows are excluded (<c>state</c> is NULL there), and the caller skips this read for a majority-redacted
    /// window. <c>horizon_age</c> keeps the <c>-1</c> sentinel, and the scorer escalates only at the PG_XMIN_HOLD age bar.</para>
    /// <para>The per-identity maxima can come from different transactions, so the last two columns measure one: the identity's newest
    /// row with a horizon age, and the earliest such row of the same pid whose transaction started within 5 seconds of it.</para>
    /// </summary>
    public const string PgTargetIdleInTransactionSql = @"
WITH holders AS (
    SELECT
        collection_time,
        pid,
        coalesce(application_name, '')     AS application_name,
        coalesce(username, '')             AS username,
        coalesce(database_name, '')        AS database_name,
        xact_duration_ms,
        coalesce(horizon_age, -1)          AS horizon_age,
        coalesce(is_horizon_holder, false) AS is_horizon_holder
    FROM pg_session_states
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   coalesce(is_idle_in_transaction, false)
    AND   NOT coalesce(state_is_redacted, false)
    AND   xact_duration_ms >= $4
),
per_capture AS (
    SELECT
        collection_time,
        COUNT(*)              AS holders_in_capture,
        MAX(xact_duration_ms) AS max_xact_duration_ms
    FROM holders
    GROUP BY collection_time
),
window_shape AS (
    SELECT
        COUNT(*)                                              AS captures_with_holders,
        CAST(coalesce(SUM(holders_in_capture), 0) AS bigint)  AS holder_rows,
        coalesce(MAX(holders_in_capture), 0)                  AS peak_concurrent_holders
    FROM per_capture
),
peak_capture AS (
    SELECT collection_time, holders_in_capture
    FROM per_capture
    ORDER BY holders_in_capture DESC, max_xact_duration_ms DESC, collection_time DESC
    LIMIT 1
),
identities AS (
    SELECT
        application_name,
        username,
        database_name,
        COUNT(DISTINCT collection_time) AS captures_seen,
        MAX(xact_duration_ms)           AS max_xact_duration_ms,
        MAX(horizon_age)                AS max_horizon_age,
        bool_or(is_horizon_holder)      AS is_horizon_holder,
        MAX(collection_time)            AS last_seen_at
    FROM holders
    GROUP BY application_name, username, database_name
),
newest_hold AS (
    SELECT DISTINCT ON (application_name, username, database_name)
        application_name,
        username,
        database_name,
        pid,
        collection_time                                                AS hold_last_seen_at,
        collection_time - xact_duration_ms * interval '1 millisecond' AS xact_started_at
    FROM holders
    WHERE horizon_age >= 0
    ORDER BY application_name, username, database_name, collection_time DESC, xact_duration_ms DESC, pid
),
holds AS (
    SELECT
        n.application_name,
        n.username,
        n.database_name,
        MIN(h.collection_time) AS hold_first_seen_at,
        n.hold_last_seen_at
    FROM newest_hold AS n
    JOIN holders AS h
      ON  h.application_name = n.application_name
      AND h.username = n.username
      AND h.database_name = n.database_name
      AND h.pid = n.pid
      AND h.horizon_age >= 0
      AND h.collection_time - h.xact_duration_ms * interval '1 millisecond'
          BETWEEN n.xact_started_at - interval '5 seconds' AND n.xact_started_at + interval '5 seconds'
    GROUP BY n.application_name, n.username, n.database_name, n.hold_last_seen_at
)
SELECT
    i.application_name,
    i.username,
    i.database_name,
    i.captures_seen,
    i.max_xact_duration_ms,
    i.max_horizon_age,
    i.is_horizon_holder,
    i.last_seen_at,
    w.captures_with_holders,
    w.holder_rows,
    w.peak_concurrent_holders,
    p.collection_time      AS peak_at,
    p.holders_in_capture   AS peak_holders,
    d.hold_first_seen_at,
    d.hold_last_seen_at
FROM identities AS i
CROSS JOIN window_shape AS w
CROSS JOIN peak_capture AS p
LEFT JOIN holds AS d
  ON  d.application_name = i.application_name
  AND d.username = i.username
  AND d.database_name = i.database_name
ORDER BY i.max_xact_duration_ms DESC, i.captures_seen DESC, i.application_name, i.username, i.database_name
LIMIT 25";

    /// <summary>
    /// <c>PG_CONNECTION_SATURATION</c> or <c>PG_MONITORING_PERMISSIONS</c>, plus <c>PG_IDLE_IN_TRANSACTION</c> (#3691).
    /// <para>Numerator: <c>numbackends</c> when at least half the instants carry it, else the capture peak (#3716). With no
    /// capture, capture-derived keys are omitted, not zeroed: a share of 0 would claim nothing was parked.</para>
    /// <para>A majority-redacted window emits only the advisory, and the idle read is skipped: no rows would read as an
    /// all-clear. No ceiling emits nothing. usable = max_connections minus the reserved slots.</para>
    /// </summary>
    private async partial Task CollectSessionFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        /* Not a rate — nothing here divides by observed time — but an unobserved window has no peak worth
           stating either, and the pass is "unavailable" on the coverage witness regardless. */
        if (context.ObservedDurationMs <= 0)
            return;

        /* On its own, ahead of the returns below: it needs neither a capture nor a ceiling (#12769). */
        await ReadDroppedSessionsAsync(context, facts);

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetSessionPeakSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

            long peakTotal = 0, peakActive = 0, peakIdleInTransaction = 0, latestTotal = 0, latestActive = 0, latestIdleInTransaction = 0, capturesWithRows = 0, rowsStored = 0, rowsRedacted = 0;
            DateTime? peakAt = null, latestAt = null;
            /* The reader is closed before the second read runs — Npgsql allows one open reader per connection. */
            using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
            {
                /* The CROSS JOIN against the two LIMIT 1 CTEs yields no row at all when the window stored no capture —
                   the exception table's honest empty. Since lane 26 of #3691 that is NOT this family's empty: the
                   zeroed locals say "no capture", and the level below may still grade the pool alone. */
                if (await reader.ReadAsync(context.CancellationToken))
                {
                    peakTotal = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
                    peakActive = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
                    peakIdleInTransaction = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
                    peakAt = reader.IsDBNull(3) ? (DateTime?)null : reader.GetDateTime(3);
                    latestTotal = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
                    latestActive = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
                    latestIdleInTransaction = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
                    latestAt = reader.IsDBNull(7) ? (DateTime?)null : reader.GetDateTime(7);
                    capturesWithRows = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));
                    rowsStored = reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9));
                    rowsRedacted = reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10));
                }
            }

            /* A capture is one that stored rows and counted a positive peak; anything else is "no capture" — the
               level-only path, where the capture-derived keys are ABSENT rather than zero. */
            var hasCapture = rowsStored > 0 && peakTotal > 0;
            if (!hasCapture)
                capturesWithRows = 0;

            var windowEnd = AsNaive(context.TimeRangeEnd);
            var redactedShare = hasCapture ? rowsRedacted / (double)rowsStored : 0.0;

            /* ── Redaction first: the login's blindness is the finding, and no ratio is built on blank rows. Only a
               window WITH stored rows can be redacted — zero rows are neither blank nor visible. ── */
            if (hasCapture && redactedShare >= PgTargetScorer.RedactedShareMajority)
            {
                var advisory = new Fact
                {
                    Source = PgTargetSources.SessionsSource,
                    Key = PgTargetFactKeys.MonitoringPermissions,
                    Value = redactedShare,
                    ServerId = context.ServerId,
                    Metadata =
                    {
                        ["rows_redacted_share"] = redactedShare,
                        ["rows_redacted"] = rowsRedacted,
                        ["rows_stored"] = rowsStored,
                        ["captures_with_rows"] = capturesWithRows,
                        /* A count, not a share of anything: count(*) is not a privileged read. */
                        ["peak_total_sessions"] = peakTotal,
                        /* The idle-in-transaction read is NOT run on blank rows: the family's silence on parked
                           transactions this pass is the login's, and the stamp says so instead of a false zero. */
                        [PgTargetScorer.IdleInTransactionUnobservableKey] = 1,
                    },
                };
                if (peakAt is { } redactedPeakAt)
                    advisory.Metadata["peak_age_s"] = Math.Max(0, (windowEnd - AsNaive(redactedPeakAt)).TotalSeconds);
                facts.Add(advisory);
                return;
            }

            /* ── The parked transactions, on the same connection: graded on duration alone, so they need no ceiling
               and are stated before the ceiling lookup can return early. Skipped without a capture: the holders
               are the captures' rows, and "no row over the floor" is not a finding when there are no rows. ── */
            if (hasCapture)
                await ReadIdleInTransactionAsync(connection, context, facts, capturesWithRows, redactedShare, windowEnd);

            /* ── The ceiling, off lane 2's context facts (emission order: Config before Sessions). The third is
               PostgreSQL 16+'s reserved_connections (pg_use_reserved_connections); absent on a pre-16 snapshot and
               then 0, so the two mandatory facts alone still make a ceiling. ── */
            var maxConnections = facts.Find(f => f.Key == PgTargetFactKeys.ConfigMaxConnections);
            var reserved = facts.Find(f => f.Key == PgTargetFactKeys.ConfigSuperuserReserved);
            var reservedForRole = facts.Find(f => f.Key == PgTargetFactKeys.ConfigReservedConnections)?.Value ?? 0;
            if (maxConnections is null || reserved is null)
            {
                _logger?.LogDebug(
                    "[PgTargetFactCollector] CollectSessionFactsAsync on server {ServerId} ({ServerName}) saw a peak of {PeakSessions} sessions over {Captures} captures but no max_connections / superuser_reserved_connections context fact to grade it against (no pg_server_config snapshot at or before the window's end); no saturation fact this pass.",
                    context.ServerId, context.ServerName, peakTotal, capturesWithRows);
                return;
            }

            var usable = maxConnections.Value - reserved.Value - reservedForRole;
            /* PostgreSQL refuses to start with superuser_reserved_connections + reserved_connections >= max_connections,
               so a non-positive ceiling is a snapshot that does not describe a running server; no claim. */
            if (usable <= 0)
                return;

            /* ── The level (#3691 lane 25): read only once there is a ceiling to divide by, so a window this family
               would not grade costs no third query. Same connection, same deadline, same degrade. ── */
            var level = await ReadNumbackendsPeakAsync(connection, context);
            var choice = ChooseSaturationNumerator(level.DatabaseStatsSamples, level.NumbackendsSamples);
            /* A sampled instant always yields a peak row (the CTE filters on the same IS NOT NULL the count did); the
               pattern match is the belt to that brace, so a store that somehow said "sampled" with no peak grades the
               capture rather than a null. */
            var numerator = peakTotal;
            var useNumbackends = false;
            if (choice.UseNumbackends && level.PeakNumbackends is { } levelPeak)
            {
                numerator = levelPeak;
                useNumbackends = true;
            }
            else if (!hasCapture)
            {
                /* No capture AND the level did not decide (a pre-V133 store, or one mid-migration): there is no
                   numerator that is not the capture-peak lie in a new coat, and no capture peak to fall back to —
                   v1's silence, kept on purpose (#3691 lane 26). */
                _logger?.LogDebug(
                    "[PgTargetFactCollector] CollectSessionFactsAsync on server {ServerId} ({ServerName}) stored no session capture in the window and pg_stat_database.numbackends covered {Sampled} of {Instants} instants (under the floor); no saturation fact this pass.",
                    context.ServerId, context.ServerName, level.NumbackendsSamples, level.DatabaseStatsSamples);
                return;
            }

            var ratio = numerator / usable;
            var fact = new Fact
            {
                Source = PgTargetSources.SessionsSource,
                Key = PgTargetFactKeys.ConnectionSaturation,
                Value = ratio,
                ServerId = context.ServerId,
                Metadata =
                {
                    ["saturation_ratio"] = ratio,
                    /* Which instrument the ratio's top came from, and how much of the window the level covered —
                       stamped either way so get_analysis_facts shows the verdict on every saturation fact. */
                    [PgTargetScorer.SaturationNumeratorSourceKey] = useNumbackends ? PgTargetScorer.SaturationNumeratorNumbackends : PgTargetScorer.SaturationNumeratorCapturePeak,
                    [PgTargetScorer.NumbackendsPartialKey] = choice.Partial ? 1 : 0,
                    [PgTargetScorer.NumbackendsSamplesKey] = level.NumbackendsSamples,
                    [PgTargetScorer.DatabaseStatsSamplesKey] = level.DatabaseStatsSamples,
                },
            };
            /* The capture-derived keys, in lane 3's order (a reader of the persisted payload sees the keys as it always
               did). ABSENT on the level-only card (#3691 lane 26): every reader of these keys treats absence as "not
               measured" — a zero share would claim "nothing parked" of states nobody observed. */
            if (hasCapture)
            {
                /* The capture peak stays under its v1 name whichever numerator decided: #3713's compare banding
                   reads it, and the breakdown below is ITS breakdown. */
                fact.Metadata["peak_total_sessions"] = peakTotal;
                fact.Metadata["peak_active_sessions"] = peakActive;
                fact.Metadata["peak_idle_in_transaction_sessions"] = peakIdleInTransaction;
                /* Neither active nor idle-in-transaction: idle client sessions AND PostgreSQL's own background
                   processes, which this series cannot tell apart (backend_type redacts). */
                fact.Metadata["peak_other_sessions"] = Math.Max(0, peakTotal - peakActive - peakIdleInTransaction);
                fact.Metadata["peak_idle_in_transaction_share"] = peakIdleInTransaction / (double)peakTotal;
                fact.Metadata["latest_total_sessions"] = latestTotal;
                fact.Metadata["latest_active_sessions"] = latestActive;
                fact.Metadata["latest_idle_in_transaction_sessions"] = latestIdleInTransaction;
            }
            fact.Metadata["max_connections"] = maxConnections.Value;
            fact.Metadata["superuser_reserved_connections"] = reserved.Value;
            fact.Metadata["reserved_connections"] = reservedForRole;
            fact.Metadata["usable_connections"] = usable;
            fact.Metadata["max_connections_pending_restart"] = maxConnections.Metadata.GetValueOrDefault("pending_restart");
            fact.Metadata["config_snapshot_age_s"] = maxConnections.Metadata.GetValueOrDefault("snapshot_age_s");
            /* 0 on the level-only card — the one capture-side key that IS stamped there, because "no capture" is a
               count the reader can act on, where a share or a split would be a claim about unobserved states. */
            fact.Metadata["captures_with_rows"] = capturesWithRows;
            if (hasCapture)
            {
                fact.Metadata["rows_redacted_share"] = redactedShare;
                if (peakAt is { } at)
                    fact.Metadata["peak_age_s"] = Math.Max(0, (windowEnd - AsNaive(at)).TotalSeconds);
                if (latestAt is { } lastAt)
                    fact.Metadata["latest_age_s"] = Math.Max(0, (windowEnd - AsNaive(lastAt)).TotalSeconds);
            }
            /* Both readings side by side whenever the level exists at all — including the partial fallback, where
               the reader should see the number that was NOT used and why. A pre-V133 window has no level to show. */
            if (level.PeakNumbackends is { } peakLevel)
            {
                fact.Metadata[PgTargetScorer.PeakNumbackendsKey] = peakLevel;
                if (level.PeakAt is { } levelAt)
                    fact.Metadata[PgTargetScorer.NumbackendsPeakAgeKey] = Math.Max(0, (windowEnd - AsNaive(levelAt)).TotalSeconds);
            }

            facts.Add(fact);

            var peakInstant = useNumbackends ? level.PeakAt : peakAt;
            if (peakInstant is { } instant)
                await ReadSaturationHoldersAsync(connection, context, fact, AsNaive(instant));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_session_states arrived in V86; a pre-migration store raises 42P01 here, which the reporter
               classifies quiet. Degrades to "no facts" so one unavailable input cannot cost this server its
               other facts, and WHY is reported, not assumed (#2826). An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Each database's sessions established, abandoned, fatal and killed over the window (#12769). $1 server_id, $2/$3 window (UTC).
    /// The rules of <see cref="DarlingPgTrendReader.DatabaseTrendSql"/>, for every database in one pass: the session counters are
    /// differenced between filled rows only, and a fallen counter, or a restart on any row since the last filled one, takes the new value whole
    /// unless <see cref="DarlingPgTrendReader.StampHeldSql"/> says that nothing was reset. A step to another node since the last filled row counts nothing (#13421).
    /// </summary>
    public const string PgTargetSessionEndingsSql = @"
WITH stepped AS (
    SELECT database_name,
           tup_returned IS NOT NULL AS filled,
           sessions, sessions_abandoned, sessions_fatal, sessions_killed,
           coalesce(LEAST(xact_commit - LAG(xact_commit) OVER series, xact_rollback - LAG(xact_rollback) OVER series,
                          blks_read - LAG(blks_read) OVER series, blks_hit - LAG(blks_hit) OVER series,
                          temp_files - LAG(temp_files) OVER series, temp_bytes - LAG(temp_bytes) OVER series,
                          deadlocks - LAG(deadlocks) OVER series) < 0, false) AS fell,
           " + DarlingPgTrendReader.StampHeldSql + @" AS stamp_held,
           " + PostmasterRestart.OtherNodeByStatsResetSql + @" AS other_node,
           COUNT(tup_returned) OVER series - CASE WHEN tup_returned IS NULL THEN 0 ELSE 1 END AS segment
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (PARTITION BY database_name ORDER BY collection_time)
),
segments AS (
    /* A segment is the rows after one filled row up to and including the next, so it holds one filled row at most. */
    SELECT database_name, segment, bool_or(fell AND NOT stamp_held) AS rewound, bool_and(stamp_held) AS stamp_held, bool_or(other_node) AS other_node,
           max(sessions) FILTER (WHERE filled) AS sessions,
           max(sessions_abandoned) FILTER (WHERE filled) AS abandoned,
           max(sessions_fatal) FILTER (WHERE filled) AS fatal,
           max(sessions_killed) FILTER (WHERE filled) AS killed
    FROM stepped
    GROUP BY database_name, segment
),
steps AS (
    SELECT database_name, rewound, stamp_held, other_node, sessions, abandoned, fatal, killed,
           sessions - LAG(sessions) OVER series AS d_sessions,
           abandoned - LAG(abandoned) OVER series AS d_abandoned,
           fatal - LAG(fatal) OVER series AS d_fatal,
           killed - LAG(killed) OVER series AS d_killed
    FROM segments
    WINDOW series AS (PARTITION BY database_name ORDER BY segment)
)
SELECT database_name,
       CAST(coalesce(SUM(CASE WHEN d_sessions IS NULL THEN NULL WHEN other_node THEN 0 WHEN rewound OR (d_sessions < 0 AND NOT stamp_held) THEN sessions ELSE GREATEST(d_sessions, 0) END), 0) AS bigint),
       CAST(coalesce(SUM(CASE WHEN d_abandoned IS NULL THEN NULL WHEN other_node THEN 0 WHEN rewound OR (d_abandoned < 0 AND NOT stamp_held) THEN abandoned ELSE GREATEST(d_abandoned, 0) END), 0) AS bigint),
       CAST(coalesce(SUM(CASE WHEN d_fatal IS NULL THEN NULL WHEN other_node THEN 0 WHEN rewound OR (d_fatal < 0 AND NOT stamp_held) THEN fatal ELSE GREATEST(d_fatal, 0) END), 0) AS bigint),
       CAST(coalesce(SUM(CASE WHEN d_killed IS NULL THEN NULL WHEN other_node THEN 0 WHEN rewound OR (d_killed < 0 AND NOT stamp_held) THEN killed ELSE GREATEST(d_killed, 0) END), 0) AS bigint)
FROM steps
GROUP BY database_name";

    /// <summary>
    /// The three largest users and applications of the connection capture nearest $4, at or before the window's end, then the capture's totals
    /// and the connections in the row that holds the groups past the collector's cap (#13474).
    /// $1 server_id, $2/$3 window (UTC).
    /// </summary>
    public const string PgTargetSaturationHoldersSql = @"
WITH capture AS (
    SELECT collection_time, total_connections
    FROM pg_connection_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3 AND is_total
    ORDER BY abs(extract(epoch FROM (collection_time - $4::timestamp))), collection_time DESC
    LIMIT 1
),
groups AS (
    SELECT s.username, s.application_name, s.is_other, s.connections, s.long_idle_connections
    FROM pg_connection_stats AS s
    JOIN capture AS c ON s.collection_time = c.collection_time
    WHERE s.server_id = $1 AND s.collection_time >= $2 AND s.collection_time <= $3 AND NOT s.is_total
)
(SELECT 'user' AS kind, coalesce(username, '(none)') AS name, sum(connections)::bigint AS held, sum(long_idle_connections)::bigint AS idle
 FROM groups WHERE NOT is_other GROUP BY 2 ORDER BY 3 DESC, 2 LIMIT 3)
UNION ALL
(SELECT 'application', coalesce(nullif(application_name, ''), '(not set)'), sum(connections)::bigint, sum(long_idle_connections)::bigint
 FROM groups WHERE NOT is_other GROUP BY 2 ORDER BY 3 DESC, 2 LIMIT 3)
UNION ALL
(SELECT 'total', '', c.total_connections::bigint, coalesce((SELECT sum(long_idle_connections) FROM groups), 0)::bigint
 FROM capture AS c)
UNION ALL
(SELECT 'unnamed', '', sum(connections)::bigint, coalesce(sum(long_idle_connections), 0)::bigint
 FROM groups WHERE is_other HAVING sum(connections) > 0)";

    /// <summary>Names the holders on the saturation fact (#12769). No capture leaves the fact as it is.</summary>
    private async Task ReadSaturationHoldersAsync(NpgsqlConnection connection, AnalysisContext context, Fact fact, DateTime peakAt)
    {
        try
        {
            using var cmd = new NpgsqlCommand(PgTargetSaturationHoldersSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(peakAt);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var kind = reader.GetString(0);
                var name = reader.GetString(1);
                long held = reader.GetInt64(2), idle = reader.GetInt64(3);
                if (kind == "total")
                {
                    fact.Metadata[PgTargetConnectionNames.HoldersTotal] = held;
                    fact.Metadata[PgTargetConnectionNames.HoldersLongIdle] = idle;
                }
                else if (kind == "unnamed")
                {
                    fact.Metadata[PgTargetConnectionNames.HoldersUnnamed] = held;
                }
                else
                {
                    var user = kind == "user";
                    fact.Metadata[(user ? PgTargetConnectionNames.UserHolder : PgTargetConnectionNames.ApplicationHolder) + name] = held;
                    fact.Metadata[(user ? PgTargetConnectionNames.UserHolderIdle : PgTargetConnectionNames.ApplicationHolderIdle) + name] = idle;
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* The saturation fact is already stated, and only loses its names. */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// <c>PG_SESSIONS_DROPPED</c> (#12769): abandoned, fatal and killed sessions in the window against the sessions established in it,
    /// differenced by <see cref="PgTargetSessionEndingsSql"/>, so a counter reset reads the same as on the database trend.
    /// </summary>
    private async Task ReadDroppedSessionsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var perDatabase = new List<(string? Database, long Sessions, long Abandoned, long Fatal, long Killed)>();
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken))
            {
                using var cmd = new NpgsqlCommand(PgTargetSessionEndingsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                    perDatabase.Add((reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4)));
            }

            long sessions = perDatabase.Sum(d => d.Sessions), abandoned = perDatabase.Sum(d => d.Abandoned),
                fatal = perDatabase.Sum(d => d.Fatal), killed = perDatabase.Sum(d => d.Killed);
            var dropped = abandoned + fatal + killed;
            /* No share when no session was established: the count alone decides. */
            double? share = sessions > 0 ? dropped / (double)sessions : null;
            if (dropped < PgTargetScorer.DroppedSessionsMinimum || share < PgTargetScorer.DroppedSessionsShare)
                return;

            /* The database holding the most of the dominant kind, as the advice names it. */
            Func<(string? Database, long Sessions, long Abandoned, long Fatal, long Killed), long> dominant =
                abandoned >= fatal && abandoned >= killed ? d => d.Abandoned : fatal >= killed ? d => d.Fatal : d => d.Killed;
            var top = perDatabase.OrderByDescending(dominant).ThenBy(d => d.Database, StringComparer.Ordinal).First().Database;

            var fact = new Fact
            {
                Source = PgTargetSources.SessionsSource,
                Key = PgTargetFactKeys.SessionsDropped,
                Value = dropped,
                ServerId = context.ServerId,
                DatabaseName = top,
                ObjectName = top is null ? null : $"database `{top}`",
                Metadata =
                {
                    ["dropped_sessions"] = dropped,
                    ["sessions_abandoned"] = abandoned,
                    ["sessions_fatal"] = fatal,
                    ["sessions_killed"] = killed,
                    ["sessions"] = sessions,
                },
            };
            if (share is { } measured)
                fact.Metadata["dropped_share"] = measured;
            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The one row <see cref="PgTargetNumbackendsPeakSql"/> returns: the window's instant count, how many
    /// carried the level, and the peak instant (NULL when none did).</summary>
    private readonly record struct NumbackendsPeak(long DatabaseStatsSamples, long NumbackendsSamples, long? PeakNumbackends, DateTime? PeakAt);

    /// <summary>
    /// The level's window shape from <see cref="PgTargetNumbackendsPeakSql"/>, inside the caller's <c>try</c> and connection. The shape row always exists
    /// (an empty window reads 0 / 0 / NULL) and a missing row reads the same way, so the caller's decision is one code path.
    /// </summary>
    private async Task<NumbackendsPeak> ReadNumbackendsPeakAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        using var cmd = new NpgsqlCommand(PgTargetNumbackendsPeakSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
            return new NumbackendsPeak(0, 0, null, null);

        return new NumbackendsPeak(
            DatabaseStatsSamples: reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0)),
            NumbackendsSamples: reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1)),
            PeakNumbackends: reader.IsDBNull(2) ? null : ToInt64(reader.GetValue(2)),
            PeakAt: reader.IsDBNull(3) ? null : reader.GetDateTime(3));
    }

    /// <summary>
    /// <c>PG_IDLE_IN_TRANSACTION</c>: no rows means no fact. Otherwise ONE fact for the longest holder identity, not one
    /// per identity, so the story can be muted once. <c>holder_identities</c> shows the cap on identities read.
    /// </summary>
    private async Task ReadIdleInTransactionAsync(
        NpgsqlConnection connection, AnalysisContext context, List<Fact> facts,
        long capturesWithRows, double redactedShare, DateTime windowEnd)
    {
        using var cmd = new NpgsqlCommand(PgTargetIdleInTransactionSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        /* The scorer's WARNING bar IS the read floor (measured, 2026-09-19 — see the constant): a row under it is
           not a holder this fact speaks of, and the constant is passed so the SQL cannot carry a second copy. */
        cmd.Parameters.AddWithValue((long)PgTargetScorer.IdleInTransactionWarningMs);

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
            return;

        /* Row 1 is the longest holder (ORDER BY max_xact_duration_ms DESC); the window shape and the peak
           capture repeat on every row, so they are read once, here. */
        var applicationName = reader.GetString(0);
        var username = reader.GetString(1);
        var databaseName = reader.GetString(2);
        var holderCapturesSeen = ToInt64(reader.GetValue(3));
        var holderMaxMs = ToInt64(reader.GetValue(4));
        var holderHorizonAge = reader.IsDBNull(5) ? -1L : ToInt64(reader.GetValue(5));
        var holderIsHorizonHolder = !reader.IsDBNull(6) && reader.GetBoolean(6);
        var holderLastSeenAt = reader.IsDBNull(7) ? (DateTime?)null : reader.GetDateTime(7);
        var capturesWithHolders = ToInt64(reader.GetValue(8));
        var holderRows = ToInt64(reader.GetValue(9));
        var peakConcurrentHolders = ToInt64(reader.GetValue(10));
        var peakAt = reader.IsDBNull(11) ? (DateTime?)null : reader.GetDateTime(11);
        var holdFirstSeenAt = reader.IsDBNull(13) ? (DateTime?)null : reader.GetDateTime(13);
        var holdLastSeenAt = reader.IsDBNull(14) ? (DateTime?)null : reader.GetDateTime(14);

        if (holderMaxMs <= 0)
            return;

        /* Every identity: the recurrence witness is the MOST captures any one of them was seen in, and how many
           pinned the horizon at some sighting — the chronic path need not be the longest holder. */
        var identities = 1L;
        var recurringCaptures = holderCapturesSeen;
        var identitiesPinningHorizon = holderHorizonAge >= 0 ? 1L : 0L;
        while (await reader.ReadAsync(context.CancellationToken))
        {
            identities++;
            recurringCaptures = Math.Max(recurringCaptures, ToInt64(reader.GetValue(3)));
            if (!reader.IsDBNull(5) && ToInt64(reader.GetValue(5)) >= 0)
                identitiesPinningHorizon++;
        }

        var fact = new Fact
        {
            Source = PgTargetSources.SessionsSource,
            Key = PgTargetFactKeys.IdleInTransaction,
            Value = holderMaxMs / 1_000.0,
            ServerId = context.ServerId,
            DatabaseName = string.IsNullOrEmpty(databaseName) ? null : databaseName,
            /* The identity the advice names; application_name is what the client set and is operator-facing. */
            ObjectName = $"{(string.IsNullOrEmpty(applicationName) ? "(no application_name)" : applicationName)} as {(string.IsNullOrEmpty(username) ? "(unknown role)" : username)}",
            Metadata =
            {
                [PgTargetScorer.IdleInTransactionDurationMsKey] = holderMaxMs,
                [PgTargetScorer.IdleInTransactionHolderHorizonAgeKey] = holderHorizonAge,
                ["holder_is_horizon_holder"] = holderIsHorizonHolder ? 1 : 0,
                ["holder_captures_seen"] = holderCapturesSeen,
                [PgTargetScorer.IdleInTransactionRecurringCapturesKey] = recurringCaptures,
                ["holder_identities"] = identities,
                ["holder_identities_pinning_horizon"] = identitiesPinningHorizon,
                ["captures_with_holders"] = capturesWithHolders,
                ["captures_with_rows"] = capturesWithRows,
                ["holder_rows"] = holderRows,
                ["peak_concurrent_holders"] = peakConcurrentHolders,
                ["floor_ms"] = PgTargetScorer.IdleInTransactionWarningMs,
                ["rows_redacted_share"] = redactedShare,
            },
        };
        if (holderLastSeenAt is { } lastSeen)
            fact.Metadata["holder_last_seen_age_s"] = Math.Max(0, (windowEnd - AsNaive(lastSeen)).TotalSeconds);
        if (holdFirstSeenAt is { } holdFirst && holdLastSeenAt is { } holdLast)
        {
            fact.Metadata[PgTargetScorer.IdleInTransactionHorizonHoldMsKey] = (holdLast - holdFirst).TotalMilliseconds;
            fact.Metadata[PgTargetScorer.IdleInTransactionHorizonHoldLastSeenAgeKey] = Math.Max(0, (windowEnd - AsNaive(holdLast)).TotalSeconds);
        }
        if (peakAt is { } at)
            fact.Metadata["peak_age_s"] = Math.Max(0, (windowEnd - AsNaive(at)).TotalSeconds);

        facts.Add(fact);
    }
}
