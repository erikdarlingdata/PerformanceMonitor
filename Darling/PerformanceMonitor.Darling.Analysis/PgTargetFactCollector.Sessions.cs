/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// Session picture of the window from <c>pg_session_states</c> in one read: the PEAK capture (highest denormalised <c>total_sessions</c>, ties to the newest),
    /// the NEWEST capture, and the window's shape (captures that stored rows, and how many rows were <c>state_is_redacted</c>). <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// The denormalised totals are used, not a row count: the table is an exception table (a capture stores up to a hundred rows for sessions over the collector's
    /// floors) and the instance-wide counts repeat on every stored row (V86), so <c>MAX()</c> per <c>collection_time</c> is a pick, and counting rows would report the
    /// reportable subset, never the pool.
    /// A capture with no session over a floor stores NOTHING, so the peak is over captures that had something to report, and <c>captures_with_rows</c> rides the fact.
    /// <c>pg_database_stats.numbackends</c> (V133, #3716) is the universal numerator where the store carries it (<see cref="PgTargetNumbackendsPeakSql"/>);
    /// this peak is the fallback and the only source of the state breakdown.
    /// <c>total_sessions</c> counts every backend <c>pg_stat_activity</c> reports, background processes included, minus the collector's session and parallel workers
    /// (<c>backend_type</c> redacts to NULL without <c>pg_read_all_stats</c>, so it cannot be filtered). They hold no <c>max_connections</c> slot, so the ratio reads
    /// a few points high, the safe direction for a cliff detector, and the advice says so.
    /// The redacted share is over ROWS: redaction is per backend and ownership-based (V86), so an ungranted login redacts nearly every stored row.
    /// <c>coalesce(…, false)</c> is the reader's NULL rule for a flag a pre-flag row cannot carry.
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
    /// The window's peak of <c>pg_stat_database.numbackends</c> summed over the databases at ONE instant, from <c>pg_database_stats</c> (V133, #3716).
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC). One row always: distinct <c>collection_time</c>s in the window, how many carried the column,
    /// and the peak instant's sum and time (NULL when none did).
    /// SUM per <c>collection_time</c>, then the peak over instants: a sum over the window would be backends × minutes. <c>numbackends</c> is a level, never
    /// differenced, so the reset-aware machinery is absent on purpose.
    /// NULL means "not sampled", never 0: a pre-V133 row carries NULL. The shared-relations row (NULL <c>database_name</c>) reads <c>0</c> on PostgreSQL 18
    /// (<c>pg_stat_get_db_numbackends(0)</c>), so it sums as nothing. An instant is sampled when <c>COUNT(numbackends) &gt; 0</c>, and an all-NULL instant is not a
    /// peak candidate. The caller decides from the two counts whether coverage suffices (<see cref="ChooseSaturationNumerator"/>).
    /// The level counts backends attached to a database: clients plus autovacuum, parallel, logical-replication and per-database extension workers
    /// (a fresh TimescaleDB store reads 2 with one client), and none of the database-less processes <c>pg_session_states.total_sessions</c> counted.
    /// Workers hold no <c>max_connections</c> slot, so the ratio can still read a hair high, the safe direction.
    /// <c>LEFT JOIN … ON true</c> against the peak CTE so the shape row survives a window with no sampled instant.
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
    /// The window's idle-in-transaction HOLDERS from <c>pg_session_states</c> (#3691): stored rows that were <c>is_idle_in_transaction</c> with <c>xact_duration_ms</c> at
    /// or over <c>$4</c> (the scorer's WARNING bar, passed so SQL and constant agree), grouped by <c>application_name</c> + <c>username</c> + <c>database_name</c>, with
    /// the captures each was seen in, longest transaction, largest <c>horizon_age</c> and last seen. The window's shape and peak capture ride every row.
    /// Longest holder first, at most 25 identities. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// Identity, not pid: the table stores no query text, and the chronic shape is a code path that parks a transaction on a fresh connection each time.
    /// <c>COUNT(DISTINCT collection_time)</c> is the recurrence, so three parked sessions in one capture count once. Names are <c>coalesce</c>d to the empty
    /// string so a client that set no <c>application_name</c> still groups.
    /// The explicit <c>NOT coalesce(state_is_redacted, false)</c> excludes redacted rows (<c>state</c> is NULL under redaction). The caller skips this read
    /// for a majority-redacted window and stamps the permissions advisory instead of reading zero holders off blank rows.
    /// <c>horizon_age</c> keeps the collector's <c>-1</c> sentinel (pins nothing, V86) through <c>coalesce(…, -1)</c> and <c>MAX()</c>. The scorer escalates on <c>&gt; 0</c> only.
    /// </summary>
    public const string PgTargetIdleInTransactionSql = @"
WITH holders AS (
    SELECT
        collection_time,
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
    p.holders_in_capture   AS peak_holders
FROM identities AS i
CROSS JOIN window_shape AS w
CROSS JOIN peak_capture AS p
ORDER BY i.max_xact_duration_ms DESC, i.captures_seen DESC, i.application_name, i.username, i.database_name
LIMIT 25";

    /// <summary>
    /// <c>PG_CONNECTION_SATURATION</c> (the window's peak backend count over the ceiling from the config facts) or <c>PG_MONITORING_PERMISSIONS</c> when the <c>state_is_redacted</c>
    /// share says the login could not see session state, plus <c>PG_IDLE_IN_TRANSACTION</c> from <see cref="PgTargetIdleInTransactionSql"/> (#3691).
    /// Three reads on one connection: <see cref="PgTargetSessionPeakSql"/> first (it decides whether the others can be trusted), the holders, then
    /// <see cref="PgTargetNumbackendsPeakSql"/> once a ceiling exists. At most two facts: the idle fact and either the ratio or the advisory.
    /// Numerator: <c>numbackends</c> when the store carries it on at least half of the window's instants (<see cref="ChooseSaturationNumerator"/>), else the capture peak,
    /// which ran high on servers that capture often and blind on ones that never do. The fact says which (<see cref="PgTargetScorer.SaturationNumeratorSourceKey"/>,
    /// <see cref="PgTargetScorer.NumbackendsPartialKey"/>). Both readings ride the metadata when both exist: <c>peak_total_sessions</c> for #3713's compare banding and the state
    /// breakdown, <see cref="PgTargetScorer.PeakNumbackendsKey"/> for the level. <c>peak_idle_in_transaction_share</c> keeps the capture's <c>total_sessions</c> as denominator,
    /// since <c>numbackends</c> has no state.
    /// A window with no capture still grades the level (#3691): when the level decides, the fact is emitted with <c>numerator_source = 1</c> and none of the capture-derived keys,
    /// because a share of 0 would claim "nothing parked" when nothing observed the states. Readers treat an absent key as "not measured": the parked-share amplifier and the
    /// saturation to idle edge gate need the key, and <c>ComparisonBanding.BaselinedValueFor</c> returns null without <c>peak_total_sessions</c>. No capture means no
    /// redaction verdict and no idle read. When the level does not decide either, the family is silent.
    /// The idle read does not need the ceiling: it runs after the redaction gate and before the ceiling lookup. Under a redacted majority it is skipped (state and durations are NULL
    /// for backends the login does not own, so no rows would read as an all-clear) and the advisory carries <see cref="PgTargetScorer.IdleInTransactionUnobservableKey"/> <c>= 1</c>.
    /// The ceiling comes from the in-memory fact list (<c>CONFIG_PG_MAX_CONNECTIONS</c> and <c>CONFIG_PG_SUPERUSER_RESERVED</c> from <c>PgTargetFactCollector.Config.cs</c>, emitted first),
    /// because the scoring seam receives one fact and the ratio must already be on it. The three numbers ride the fact as metadata.
    /// usable = max_connections - superuser_reserved_connections - reserved_connections: PostgreSQL refuses the connection that would take the last reserved slots, so an ordinary role
    /// sees the cliff there. <c>reserved_connections</c> is PostgreSQL 16+ and absent counts as 0.
    /// Redaction comes first: a majority-redacted window emits the advisory and returns with no ratio, because the state columns and the collector's duration floors are NULL for backends
    /// the login does not own (V86), so what the captures say is the login's blindness. <c>total_sessions</c> is a bare <c>count(*)</c> and survives, so the advisory states a count, never a share.
    /// No ceiling (no config snapshot, or the rows did not normalise) emits nothing, since a value that is not the ratio would change what <see cref="Fact.Value"/> means. Logged at debug.
    /// </summary>
    private async partial Task CollectSessionFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        /* Not a rate — nothing here divides by observed time — but an unobserved window has no peak worth
           stating either, and the pass is "unavailable" on the coverage witness regardless. */
        if (context.ObservedDurationMs <= 0)
            return;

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
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_session_states arrived in V86; a pre-migration store raises 42P01 here, which the reporter
               classifies quiet. Degrades to "no facts" so one unavailable input cannot cost this server its
               other facts, and WHY is reported, not assumed (#2826). An abandonment is NOT swallowed (#2443). */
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
    /// <c>PG_IDLE_IN_TRANSACTION</c> from <see cref="PgTargetIdleInTransactionSql"/>. No rows over the floor means no fact: the exception table's honest empty, stated by the saturation
    /// card's state breakdown and not by a zero fact. Otherwise ONE fact named for the longest holder identity (<see cref="Fact.ObjectName"/> <c>application as role</c>,
    /// <see cref="Fact.DatabaseName"/> its database), <see cref="Fact.Value"/> that holder's longest transaction in seconds, and metadata for the ms the scorer grades, horizon claim,
    /// recurrence, the most captures any identity recurred in (the amplifier's witness), identity count, window shape and peak capture.
    /// One fact, not one per identity: the story is "parked transactions on this server" and per-identity facts would be N cards muted one at a time.
    /// <c>holder_identities</c> states the count read so the 25-identity cap is visible. Ages are from the window end.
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

        if (holderMaxMs <= 0)
            return;

        /* Every identity: the recurrence witness is the MOST captures any one of them was seen in, and how many
           pinned the horizon at some sighting — the chronic path need not be the longest holder. */
        var identities = 1L;
        var recurringCaptures = holderCapturesSeen;
        var identitiesPinningHorizon = holderHorizonAge > 0 ? 1L : 0L;
        while (await reader.ReadAsync(context.CancellationToken))
        {
            identities++;
            recurringCaptures = Math.Max(recurringCaptures, ToInt64(reader.GetValue(3)));
            if (!reader.IsDBNull(5) && ToInt64(reader.GetValue(5)) > 0)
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
        if (peakAt is { } at)
            fact.Metadata["peak_age_s"] = Math.Max(0, (windowEnd - AsNaive(at)).TotalSeconds);

        facts.Add(fact);
    }
}
