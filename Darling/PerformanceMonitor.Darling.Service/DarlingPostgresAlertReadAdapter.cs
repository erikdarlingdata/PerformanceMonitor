/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Darling's <see cref="IPostgresAlertReadAdapter"/>: the three Tier 0 predictors plus the poison wait pressure read
/// (#2711), out of the store.
/// <para>The Tier 0 queries take the latest reading per subject because those three are levels. The poison wait read
/// accumulates, see <see cref="PoisonWaitSql"/>.</para>
/// </summary>
public sealed class DarlingPostgresAlertReadAdapter : IPostgresAlertReadAdapter
{
    private readonly NpgsqlDataSource _postgres;

    /// <summary>
    /// How far back a reading may be and still count as current. Two hours covers the slowest cadence (wraparound, 5 minutes)
    /// with room for a missed sweep, and refuses to alert off a stale row after collection stops.
    /// </summary>
    internal static readonly TimeSpan Freshness = TimeSpan.FromHours(2);

    /// <summary>
    /// Told when a read that only adds text to a finding fails (#12133: the top table of a wraparound finding): the exception and the milliseconds the read ran. The adapter has no
    /// logger or failure counter of its own, so the worker passes the pair every other isolated read of the group uses. Null drops the report, and the read goes on either way.
    /// </summary>
    private readonly Action<Exception, long>? _onExtraReadFailed;

    public DarlingPostgresAlertReadAdapter(NpgsqlDataSource postgres, Action<Exception, long>? onExtraReadFailed = null)
    {
        _postgres = postgres;
        _onExtraReadFailed = onExtraReadFailed;
    }

    /// <summary>
    /// Latest row per database, with the server's <c>autovacuum_freeze_max_age</c> so the evaluator scales its thresholds to
    /// this cluster. The two ages are kept separate: which counter is worse decides the remedy the alert names.
    /// <para>#10136: <c>xid_over_line_since</c> and <c>multixact_over_line_since</c> are, per counter, the earliest sample after
    /// the latest sample under that counter's setting times <c>$3</c>
    /// (<see cref="PostgresAlertEvaluator.WraparoundWarningFractionOfFreezeMaxAge"/>) inside the window, or the window's first
    /// sample when none is under the line. NULL means the counter is not in a run now. The first sample over the line is a run of zero.</para>
    /// </summary>
    internal const string WraparoundSql = """
        WITH samples AS (
            SELECT
                database_name,
                collection_time,
                frozen_xid_age,
                min_multixid_age,
                autovacuum_freeze_max_age,
                autovacuum_multixact_freeze_max_age,
                frozen_xid_age   >= autovacuum_freeze_max_age * $3           AS xid_over,
                min_multixid_age >= autovacuum_multixact_freeze_max_age * $3 AS multixact_over
            FROM pg_wraparound_stats
            WHERE server_id = $1
            AND   collection_time >= $2
        ),
        marked AS (
            SELECT
                s.*,
                MAX(collection_time) FILTER (WHERE NOT xid_over)       OVER (PARTITION BY database_name) AS last_xid_under_at,
                MAX(collection_time) FILTER (WHERE NOT multixact_over) OVER (PARTITION BY database_name) AS last_multixact_under_at
            FROM samples AS s
        )
        SELECT DISTINCT ON (database_name)
            database_name,
            frozen_xid_age,
            min_multixid_age,
            autovacuum_freeze_max_age,
            autovacuum_multixact_freeze_max_age,
            MAX(frozen_xid_age) OVER w AS window_peak_xid_age,
            MAX(min_multixid_age) OVER w AS window_peak_multixact_age,
            MIN(collection_time) FILTER (
                WHERE xid_over
                AND   (last_xid_under_at IS NULL OR collection_time > last_xid_under_at)
            ) OVER w AS xid_over_line_since,
            MIN(collection_time) FILTER (
                WHERE multixact_over
                AND   (last_multixact_under_at IS NULL OR collection_time > last_multixact_under_at)
            ) OVER w AS multixact_over_line_since,
            collection_time AS newest_sample_utc
        FROM marked
        WINDOW w AS (PARTITION BY database_name)
        ORDER BY database_name, collection_time DESC
        """;

    /// <summary>
    /// #12133: for each database in the newest <c>pg_wraparound_tables</c> capture, the oldest relation by each counter: one row
    /// per database and counter, <c>counter</c> being <c>XID</c> or <c>MultiXact</c> as <see cref="PostgresAlertInfo"/>'s
    /// <c>WorstCounter</c> uses. The relation must be the oldest by the alerted counter, since ranking by the older raw age named
    /// the MultiXact holder for an XID alert. No freshness bound: the capture is hourly and the alert detail says when it was
    /// taken. <c>$1</c> is the server id.
    /// </summary>
    internal const string WraparoundTopTableSql = """
        WITH latest AS (
            SELECT max(collection_time) AS collection_time FROM pg_wraparound_tables WHERE server_id = $1
        )
        (
            SELECT DISTINCT ON (t.database_name)
                'XID'::text AS counter,
                t.database_name, t.schema_name, t.relation_name, t.xid_age, t.multixid_age, t.is_temp, t.owner_schema, t.owner_table, t.collection_time
            FROM pg_wraparound_tables AS t
            JOIN latest AS l ON l.collection_time = t.collection_time
            WHERE t.server_id = $1
            ORDER BY t.database_name, t.xid_age DESC NULLS LAST, t.schema_name, t.relation_name
        )
        UNION ALL
        (
            SELECT DISTINCT ON (t.database_name)
                'MultiXact'::text AS counter,
                t.database_name, t.schema_name, t.relation_name, t.xid_age, t.multixid_age, t.is_temp, t.owner_schema, t.owner_table, t.collection_time
            FROM pg_wraparound_tables AS t
            JOIN latest AS l ON l.collection_time = t.collection_time
            WHERE t.server_id = $1
            ORDER BY t.database_name, t.multixid_age DESC NULLS LAST, t.schema_name, t.relation_name
        )
        """;

    /// <summary>
    /// The current winning holder, plus how persistently that holder has won across the window.
    /// <para>Computed here because it needs the whole window. The observation total counts distinct collection times, since
    /// several sources are recorded per collection.</para>
    /// <para>Held is counted per (source, holder), not per source: sixty sessions each winning once must not read as one chronic
    /// holder.</para>
    /// <para>The denominator counts only collections that recorded a holder (the collector emits no rows when the horizon is
    /// unheld), so the ratio means "of the times something held it, how often was it this one".</para>
    /// <para>#3537: <c>observations_above_threshold</c> counts collections whose winning age was at or above the warning
    /// threshold, holder ignored, because a horizon pinned by a parade of distinct holders never accumulates one holder's
    /// fraction. The threshold is a bind from <see cref="PostgresAlertEvaluator.XminAgeWarningThreshold"/> so the two cannot
    /// drift.</para>
    /// <para><c>captures_in_window</c> comes from this collector's SUCCESS rows in <c>collection_log</c>, not this table, whose
    /// distinct times count only holder-bearing collections and would read the first holder after quiet hours as 1 of 1. The
    /// log has a row per run including zero-row runs. ERROR / ABANDONED / PERMISSIONS / YIELDED runs are excluded, since a
    /// cycle that could not look is no evidence the horizon was clear. A skipped log write can undercount, which only inflates
    /// a horizon already above threshold, and the evaluator's minimum-captures floor stops a near-empty log from firing.</para>
    /// </summary>
    internal const string XminSql = """
        WITH latest AS (
            SELECT source, holder, xmin_age, detail, collection_time
            FROM pg_xmin_horizon
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   is_winner
            ORDER BY collection_time DESC, xmin_age DESC
            LIMIT 1
        ),
        window_stats AS (
            SELECT
                COUNT(DISTINCT collection_time) AS observations_total,
                COUNT(DISTINCT collection_time) FILTER (
                    WHERE is_winner
                    AND   source = (SELECT source FROM latest)
                    AND   holder IS NOT DISTINCT FROM (SELECT holder FROM latest)
                ) AS observations_held,
                COUNT(DISTINCT collection_time) FILTER (
                    WHERE is_winner
                    AND   xmin_age >= $3
                ) AS observations_above_threshold
            FROM pg_xmin_horizon
            WHERE server_id = $1
            AND   collection_time >= $2
        ),
        captures AS (
            SELECT COUNT(*) AS captures_in_window
            FROM collection_log
            WHERE server_id = $1
            AND   collector_name = 'pg_xmin_horizon'
            AND   collection_time >= $2
            AND   status = 'SUCCESS'
        )
        SELECT
            l.source,
            l.holder,
            l.xmin_age,
            w.observations_held,
            w.observations_total,
            l.detail,
            w.observations_above_threshold,
            c.captures_in_window,
            l.collection_time AS newest_sample_utc
        FROM latest AS l
        CROSS JOIN window_stats AS w
        CROSS JOIN captures AS c
        """;

    /// <summary>
    /// Latest state per slot plus its earliest retained figure in the window, so the evaluator can tell whether the pile is
    /// still growing (a consumer behind versus a volume filling).
    /// </summary>
    internal const string SlotSql = """
        WITH latest AS (
            SELECT DISTINCT ON (slot_name)
                slot_name, wal_status, is_active, retained_wal_bytes, inactive_since, collection_time
            FROM collect.pg_replication_slot_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            ORDER BY slot_name, collection_time DESC
        ),
        earliest AS (
            SELECT DISTINCT ON (slot_name)
                slot_name, retained_wal_bytes AS first_retained
            FROM collect.pg_replication_slot_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            ORDER BY slot_name, collection_time ASC
        )
        SELECT
            l.slot_name,
            l.wal_status,
            l.is_active,
            l.retained_wal_bytes,
            GREATEST(l.retained_wal_bytes - e.first_retained, 0) AS growth_bytes,
            l.inactive_since,
            l.collection_time AS newest_sample_utc
        FROM latest AS l
        JOIN earliest AS e ON e.slot_name = l.slot_name
        """;

    /// <summary>
    /// Summed per-interval deltas for the poison wait pair over the evaluator's window (#2711).
    /// <para>Deltas, not levels, because the poison condition is recent accrual and the counters never reset. Summing
    /// <c>delta_wait_time_us</c> is restart-safe: <c>CollectorDeltaCalculator</c> writes 0 for first sightings, resets and gap
    /// re-baselines, so a disruption only undercounts.</para>
    /// <para>Matched by lower-cased NAME, not event id: the ids have no published stability contract and name casing differs
    /// between Aurora majors. A NULL name cannot match.</para>
    /// <para>Sums are cast to bigint because SUM(bigint) returns numeric, which Npgsql surfaces as decimal and GetInt64 refuses
    /// at runtime.</para>
    /// <para>Grouped on <c>lower()</c> with <c>MAX()</c> picking a display casing: a window across an Aurora major upgrade can
    /// hold both casings of one event, and grouping on raw names would split its accumulation. The subject can flip casing once,
    /// changing its dedup fingerprint for one fire.</para>
    /// <para>#3653: <c>captures_in_window</c> counts the <c>pg_wait_stats</c> collector's SUCCESS rows in
    /// <c>collection_log</c> in the same window, as <see cref="XminSql"/> does (#3537). Since #2694 a quiet poison event writes
    /// a zero-row run, so the accumulation rows cannot witness their own absence. The host needs it to tell "the storm ended"
    /// from "the collector stopped" before announcing Cleared (<see cref="PostgresPoisonWaitWindow"/>). Joined
    /// <c>captures LEFT JOIN accumulated ON true</c>, so the read returns one witness-only row (NULL accumulation) when no
    /// event wrote, else one row per event with the same count.</para>
    /// <para>#3597: sub-second under the alert pass's 10 s deadline (one server, ten minutes, two event literals, the
    /// <c>idx_collection_log_time</c> index). No LIMIT, since a limit on a count undercounts.</para>
    /// </summary>
    internal const string PoisonWaitSql = """
        WITH captures AS (
            SELECT COUNT(*)::int AS captures_in_window
            FROM collection_log
            WHERE server_id = $1
            AND   collector_name = 'pg_wait_stats'
            AND   collection_time >= $2
            AND   status = 'SUCCESS'
        ),
        accumulated AS (
            SELECT
                MAX(wait_type) AS wait_type,
                MAX(wait_event) AS wait_event,
                (SUM(delta_wait_time_us) FILTER (WHERE collection_time >= $2) / 1000)::bigint AS accumulated_wait_ms,
                SUM(delta_waits) FILTER (WHERE collection_time >= $2)::bigint AS accumulated_waits,
                MAX(collection_time) FILTER (WHERE collection_time >= $2) AS newest_collection_time,
                (COALESCE(SUM(delta_wait_time_us) FILTER (WHERE collection_time < $2), 0) / 1000)::bigint AS prior_window_wait_ms
            FROM pg_wait_stats
            WHERE server_id = $1
            AND   collection_time >= $3
            AND   lower(wait_type) = 'ipc'
            AND   lower(wait_event) IN ('btreepage', 'bufferio')
            GROUP BY lower(wait_type), lower(wait_event)
            HAVING COUNT(*) FILTER (WHERE collection_time >= $2) > 0
        )
        SELECT
            a.wait_type,
            a.wait_event,
            a.accumulated_wait_ms,
            a.accumulated_waits,
            a.newest_collection_time,
            c.captures_in_window,
            a.prior_window_wait_ms
        FROM captures AS c
        LEFT JOIN accumulated AS a ON true
        """;

    public async Task<PostgresPoisonWaitWindow> GetPoisonWaitPressureAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<PostgresPoisonWaitAlertInfo>();
        var capturesInWindow = 0;
        await using var command = _postgres.CreateCommand(PoisonWaitSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        /* The evaluator's window, not this adapter's 2-hour Freshness: the window IS the denominator the
           threshold normalizes against, so read and evaluation must agree on it or the "average backends
           stuck" arithmetic silently means something else. The SAME bind bounds the witness count, so
           "observed" and "accumulated over" describe one window by construction. */
        var windowStart = NaiveUtcNow().AddMinutes(-PostgresAlertEvaluator.PoisonWaitWindowMinutes);
        command.Parameters.AddWithValue(windowStart);
        /* #7082: the window before this one, read in the same statement so a Warning can be held until the
           episode has lasted two back-to-back windows. */
        command.Parameters.AddWithValue(windowStart.AddMinutes(-PostgresAlertEvaluator.PoisonWaitWindowMinutes));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* ordinal 5 rides on every row (the captures CTE is one aggregate row); the witness-only row —
               no poison event wrote inside the window — has NULL accumulation columns and contributes
               nothing to the list. wait_type cannot be NULL on a matched row (the WHERE requires it), so
               its nullness IS the LEFT JOIN miss. */
            capturesInWindow = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
            if (reader.IsDBNull(0))
            {
                continue;
            }

            rows.Add(new PostgresPoisonWaitAlertInfo(
                reader.GetString(0),
                reader.IsDBNull(1) ? "(unknown)" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? DateTime.MinValue : reader.GetDateTime(4),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6)));
        }

        return new PostgresPoisonWaitWindow(rows, capturesInWindow);
    }

    /// <summary>The top three wait events of the window by summed wait time, idle classes left out (#7082).</summary>
    internal const string PoisonTopEventsSql = """
        SELECT MAX(wait_type), MAX(wait_event), (SUM(delta_wait_time_us) / 1000)::bigint AS wait_ms
        FROM pg_wait_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   delta_wait_time_us > 0
        AND   lower(coalesce(wait_type, '')) NOT IN ('activity', 'client')
        GROUP BY lower(wait_type), lower(wait_event)
        ORDER BY wait_ms DESC
        LIMIT 3
        """;

    /// <summary>
    /// The top three statements by sampled waits on one event over the window (#7082). Same differencing as
    /// <c>DarlingPgWaitSamplingReader.PgWaitSamplingSql</c>: newest cumulative count less the window's first capture, or the
    /// whole count after a profile reset. A statement first seen after the first capture starts from 0 when that capture is an
    /// extension-arm one, and from its first row when it is a sampler capture (#12055, the reader's <c>FirstSnapshotCte</c>
    /// rule, built through <c>PgWaitSamplingLookback.Ctes</c> with no upper bound). The base row is the newest at or before the
    /// first capture within the reader's lookback (#12233, <c>StartingReading</c>), because the collector writes only when its
    /// tally moved. Query id 0 and NULL name no statement.
    /// </summary>
    internal static readonly string PoisonStatementsSampledSql = $$"""
        WITH {{PgWaitSamplingLookback.Ctes(server: 1, start: 2, end: null)}}
        SELECT x.query_id, x.samples, t.query_text
        FROM (
            SELECT e.query_id,
                   CASE WHEN e.newest_sample_count < b.sample_count
                        THEN e.newest_sample_count
                        ELSE e.newest_sample_count - coalesce(b.sample_count, 0)
                   END AS samples
            FROM (
                SELECT query_id,
                       (array_agg(sample_count ORDER BY collection_time DESC, sample_count DESC) FILTER (WHERE collection_time > $2))[1] AS newest_sample_count,
                       max(collection_time) FILTER (WHERE {{PgWaitSamplingLookback.BaseRows}}) AS base_collection_time,
                       (array_agg(sample_count ORDER BY collection_time DESC, sample_count ASC) FILTER (WHERE {{PgWaitSamplingLookback.BaseRows}}))[1] AS base_sample_count,
                       min(collection_time) FILTER (WHERE collection_time > $2) AS first_collection_time,
                       (array_agg(sample_count ORDER BY collection_time ASC, sample_count ASC) FILTER (WHERE collection_time > $2))[1] AS first_sample_count
                FROM pg_wait_sampling
                CROSS JOIN first_snapshot AS f
                WHERE server_id = $1
                AND   collection_time >= $2::timestamp - interval '{{PgWaitSamplingLookback.Minutes}} minutes'
                AND   lower(event_type) = lower($3)
                AND   lower(event) = lower($4)
                AND   query_id IS NOT NULL
                AND   query_id <> 0
                GROUP BY query_id
            ) AS e
            CROSS JOIN first_snapshot AS f
            CROSS JOIN lookback AS l
            CROSS JOIN LATERAL (SELECT {{DarlingPgWaitSamplingReader.StartingReading}} AS sample_count) AS b
            /* A statement with no sample after the window's start has no newest reading and is not a wait that happened in it. */
            WHERE e.newest_sample_count IS NOT NULL
        ) AS x
        LEFT JOIN pg_statement_text AS t ON t.server_id = $1 AND t.queryid = x.query_id
        WHERE x.samples > 0
        ORDER BY x.samples DESC, x.query_id
        LIMIT 3
        """;

    /// <summary>
    /// The same question from the session captures, the fallback for a window the sampler has not written yet (Aurora has
    /// sampler rows since #12055): how many captures had a backend running each statement on this event (#7082).
    /// </summary>
    internal const string PoisonStatementsSessionSql = """
        SELECT s.query_id, COUNT(*)::bigint AS captures, MAX(t.query_text)
        FROM pg_session_states AS s
        LEFT JOIN pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.query_id
        WHERE s.server_id = $1
        AND   s.collection_time >= $2
        AND   lower(s.wait_event_type) = lower($3)
        AND   lower(s.wait_event) = lower($4)
        AND   s.query_id IS NOT NULL
        AND   s.query_id <> 0
        AND   NOT coalesce(s.state_is_redacted, false)
        GROUP BY s.query_id
        ORDER BY captures DESC, s.query_id
        LIMIT 3
        """;

    /// <summary>
    /// What the Poison Wait detail text names (#7082): the window's top three wait events by average waiting backends, and the
    /// top three statements waiting on the finding's event (<c>pg_wait_sampling</c> first, <c>pg_session_states</c> when that
    /// holds nothing). Statement text follows <paramref name="dataDetail"/>: as stored for <see cref="McpDataDetail.Full"/>,
    /// literals replaced for <see cref="McpDataDetail.MaskLiterals"/>, id and count only for
    /// <see cref="McpDataDetail.MetadataOnly"/>.
    /// </summary>
    public async Task<PostgresPoisonWaitDetail> GetPoisonWaitDetailAsync(
        int serverId, string waitType, string waitEvent, McpDataDetail dataDetail,
        CancellationToken cancellationToken = default)
    {
        var windowStart = NaiveUtcNow().AddMinutes(-PostgresAlertEvaluator.PoisonWaitWindowMinutes);
        var windowMs = PostgresAlertEvaluator.PoisonWaitWindowMinutes * 60_000.0;

        var topEvents = new List<PostgresPoisonWaitTopEvent>();
        await using (var command = _postgres.CreateCommand(PoisonTopEventsSql))
        {
            command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(windowStart);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                topEvents.Add(new PostgresPoisonWaitTopEvent(
                    reader.IsDBNull(0) ? "(unknown)" : reader.GetString(0),
                    reader.IsDBNull(1) ? "(unknown)" : reader.GetString(1),
                    (reader.IsDBNull(2) ? 0 : reader.GetInt64(2)) / windowMs));
            }
        }

        var statements = await ReadPoisonStatementsAsync(
            PoisonStatementsSampledSql, "pg_wait_sampling", serverId, windowStart, waitType, waitEvent, dataDetail, cancellationToken);
        if (statements.Count == 0)
        {
            statements = await ReadPoisonStatementsAsync(
                PoisonStatementsSessionSql, "pg_session_states", serverId, windowStart, waitType, waitEvent, dataDetail, cancellationToken);
        }

        return new PostgresPoisonWaitDetail(topEvents, statements);
    }

    private async Task<List<PostgresPoisonWaitStatement>> ReadPoisonStatementsAsync(
        string sql, string source, int serverId, DateTime windowStart, string waitType, string waitEvent,
        McpDataDetail dataDetail, CancellationToken cancellationToken)
    {
        var statements = new List<PostgresPoisonWaitStatement>();
        await using var command = _postgres.CreateCommand(sql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(windowStart);
        command.Parameters.AddWithValue(waitType);
        command.Parameters.AddWithValue(waitEvent);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var raw = reader.IsDBNull(2) ? null : reader.GetString(2);
            statements.Add(new PostgresPoisonWaitStatement(
                reader.GetInt64(0), PoisonStatementTextAt(raw, dataDetail), reader.GetInt64(1), source));
        }

        return statements;
    }

    /// <summary>A statement at the <c>mcp.dataDetail</c> level (#7082): as stored, literals replaced, or withheld.</summary>
    internal static string? PoisonStatementTextAt(string? statement, McpDataDetail mode) =>
        string.IsNullOrWhiteSpace(statement) || mode == McpDataDetail.MetadataOnly
            ? null
            : mode == McpDataDetail.MaskLiterals ? McpDataDetailMasker.MaskLiterals(statement) : statement;

    /// <summary>#12133: the oldest relation per database and counter from the newest capture, keyed by database name and <c>WorstCounter</c> word. Empty when the server has no capture.</summary>
    private async Task<Dictionary<(string Database, string Counter), PostgresWraparoundTopTable>> ReadWraparoundTopTablesAsync(int serverId, CancellationToken cancellationToken)
    {
        var tops = new Dictionary<(string Database, string Counter), PostgresWraparoundTopTable>();
        await using var command = _postgres.CreateCommand(WraparoundTopTableSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            if (S(0) is not { } counter || S(1) is not { } database || S(3) is not { } relation)
            {
                continue;
            }

            tops[(database, counter)] = new PostgresWraparoundTopTable(
                S(2), relation, L(4), L(5), !reader.IsDBNull(6) && reader.GetBoolean(6), S(7), S(8), AsUtc(reader, 9) ?? default);
        }

        return tops;
    }

    public async Task<List<PostgresWraparoundAlertInfo>> GetWraparoundRiskAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<PostgresWraparoundAlertInfo>();
        await using var command = _postgres.CreateCommand(WraparoundSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NaiveUtcNow() - Freshness);
        /* The evaluator's own relative Warning line, not a local copy: the SQL finds the run over the line and
           the evaluator grades the same line, so the two cannot drift apart. */
        command.Parameters.AddWithValue(PostgresAlertEvaluator.WraparoundWarningFractionOfFreezeMaxAge);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PostgresWraparoundAlertInfo(
                reader.IsDBNull(0) ? "(unknown)" : reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                /* ordinal 4: autovacuum_multixact_freeze_max_age. The collector has stored it since V63 and
                   this adapter simply never selected it, so the evaluator graded MultiXact age against the
                   XID setting — half the size by default, hence warnings at 2.2x premature. 0 reads as
                   "cannot judge that counter", which is the correct fail-quiet. */
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                /* ordinals 5/6: the window's peak for each counter (#2689), read over this SAME freshness
                   window rather than a separate one, so "has it come down" and "is this reading current"
                   answer consistently off one query. 0 reads as "no window data" -> FreezingIsKeepingUp
                   false, the conservative default. */
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                /* ordinal 9: the row's collection_time, the instant the alert's age line is counted from (#5642). */
                AsUtc(reader, 9),
                /* ordinals 7/8: when each counter's current run over its setting began (#10136). NULL reads as
                   "not in a run", which never counts as sustained. */
                OverLineSinceUtc(reader, 7),
                OverLineSinceUtc(reader, 8)));
        }

        /* #12133: read only when some database is being judged, on its own connection from the data source. It adds text to a finding, never a reason to fire one, so a
           failed or timed out read leaves TopTable null (the finding says the list is not collected yet) and is reported, and the wraparound read goes on. A cancellation is
           not a failure of this read: it propagates. */
        if (rows.Count > 0)
        {
            var topClock = Stopwatch.StartNew();
            try
            {
                var topTables = await ReadWraparoundTopTablesAsync(serverId, cancellationToken);
                for (var i = 0; i < rows.Count; i++)
                {
                    if (topTables.TryGetValue((rows[i].DatabaseName, rows[i].WorstCounter), out var top))
                    {
                        rows[i] = rows[i] with { TopTable = top };
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
            {
                _onExtraReadFailed?.Invoke(ex, topClock.ElapsedMilliseconds);
            }
        }

        return rows;
    }

    public async Task<PostgresXminHorizonAlertInfo?> GetXminHorizonAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _postgres.CreateCommand(XminSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NaiveUtcNow() - Freshness);
        /* The evaluator's own age threshold, not a local copy: the SQL counts "collections above
           threshold" and the evaluator fractions that count against the SAME bar, so read and evaluation
           must agree on it or the horizon arm silently means something else — the PoisonWaitSql window
           discipline, applied to a level. */
        command.Parameters.AddWithValue(PostgresAlertEvaluator.XminAgeWarningThreshold);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new PostgresXminHorizonAlertInfo(
            reader.IsDBNull(0) ? "(unknown)" : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
            reader.IsDBNull(3) ? 0 : (int)reader.GetInt64(3),
            reader.IsDBNull(4) ? 0 : (int)reader.GetInt64(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            /* ordinals 6/7: the #3537 horizon-arm figures. 0 reads as "no window data" in both — the
               evaluator's floor keeps that from firing, the same conservative default the wraparound
               window peaks take. */
            reader.IsDBNull(6) ? 0 : (int)reader.GetInt64(6),
            reader.IsDBNull(7) ? 0 : (int)reader.GetInt64(7),
            /* ordinal 8: the winning row's collection_time (#5642). */
            AsUtc(reader, 8));
    }

    public async Task<List<PostgresSlotAlertInfo>> GetReplicationSlotRiskAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<PostgresSlotAlertInfo>();
        await using var command = _postgres.CreateCommand(SlotSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NaiveUtcNow() - Freshness);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PostgresSlotAlertInfo(
                reader.IsDBNull(0) ? "(unknown)" : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                !reader.IsDBNull(2) && reader.GetBoolean(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetDateTime(5),
                /* ordinal 6: this slot's latest collection_time (#5642). */
                AsUtc(reader, 6)));
        }

        return rows;
    }

    /// <summary>The window the archiver is judged in: three five-minute snapshots, so a collector that has stopped leaves no stale finding.</summary>
    internal const int ArchiverWindowMinutes = 15;

    /// <summary>
    /// #12096: the WAL archiver of a server that archives, judged on its newest two <c>pg_disk_usage</c> snapshots in the last
    /// <see cref="ArchiverWindowMinutes"/> minutes. Null for a server with archiving off, no fresh snapshot, or no archiver counter.
    /// </summary>
    public async Task<PostgresArchiverAlertInfo?> GetWalArchiverAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var end = DateTime.UtcNow;
        var rows = await DarlingPgDiskUsageReader.ReadAsync(_postgres, serverId, end.AddMinutes(-ArchiverWindowMinutes), end, cancellationToken);
        return GradeArchiver(rows);
    }

    /// <summary>#12096: the newest snapshot is the one judged, the one before it the baseline the failures are counted from. Pure, so it is tested without a store.</summary>
    internal static PostgresArchiverAlertInfo? GradeArchiver(IReadOnlyList<DarlingPgDiskUsageReader.PgDiskUsageRow> rows)
    {
        if (rows.Count == 0)
        {
            return null;
        }

        var newest = rows[^1];
        if (!DarlingPgDiskUsageReader.ArchivingOn(newest.ArchiveMode) || newest.FailedCount is null)
        {
            return null;
        }

        var earlier = rows.Count >= 2 ? rows[^2] : null;
        return new PostgresArchiverAlertInfo(
            DarlingPgDiskUsageReader.FailuresBetween(earlier, newest) ?? 0,
            newest.ArchiveReadyFiles,
            newest.LastFailedWal,
            newest.LastFailedTime,
            newest.LastArchivedTime,
            newest.CapturedAt,
            earlier?.ArchiveReadyFiles);
    }

    /// <summary>
    /// #12103: the pg_cron jobs that had a failed run ending in the last <paramref name="lookbackMinutes"/> minutes, newest failure first, over
    /// <see cref="DarlingPgCronJobReader.ReadFailuresAsync"/>. Empty for a server with no pg_cron or no stored run rows.
    /// </summary>
    public async Task<List<PostgresCronFailureAlertInfo>> GetCronFailuresAsync(
        int serverId, int lookbackMinutes, CancellationToken cancellationToken = default)
    {
        var end = DateTime.UtcNow;
        var rows = await DarlingPgCronJobReader.ReadFailuresAsync(
            _postgres, serverId, end.AddMinutes(-Math.Max(1, lookbackMinutes)), end,
            DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, cancellationToken);
        return rows
            .Select(r => new PostgresCronFailureAlertInfo(r.JobId, r.DatabaseName, r.JobName, r.Failures, r.LastFailureEnd, r.LastMessage))
            .ToList();
    }

    /// <summary>
    /// #12274: the backend count at the newest <c>pg_database_stats</c> instant ($2 floor) and the three connection settings of the
    /// newest server-wide <c>pg_server_config</c> snapshot ($3 floor). The count is the SUM of <c>numbackends</c> at that
    /// instant, the numerator of <c>PG_CONNECTION_SATURATION</c>'s window peak. <c>$1</c> is the server id. Only server-wide
    /// setting rows count, since the snapshot also holds per-database and per-role overrides.
    /// </summary>
    internal const string ConnectionSaturationSql = """
        SELECT
            n.newest,
            b.backends,
            k.max_connections,
            k.superuser_reserved,
            k.reserved
        FROM (
            SELECT max(collection_time) AS newest
            FROM pg_database_stats
            WHERE server_id = $1
            AND   collection_time >= $2
        ) AS n
        CROSS JOIN LATERAL (
            SELECT sum(d.numbackends) AS backends
            FROM pg_database_stats AS d
            WHERE d.server_id = $1
            AND   d.collection_time = n.newest
        ) AS b
        CROSS JOIN LATERAL (
            SELECT
                max(c.setting) FILTER (WHERE c.name = 'max_connections')                AS max_connections,
                max(c.setting) FILTER (WHERE c.name = 'superuser_reserved_connections') AS superuser_reserved,
                max(c.setting) FILTER (WHERE c.name = 'reserved_connections')           AS reserved
            FROM pg_server_config AS c
            WHERE c.server_id = $1
            AND   c.collection_time =
            (
                SELECT max(x.collection_time)
                FROM pg_server_config AS x
                WHERE x.server_id = $1
                AND   x.collection_time >= $3
            )
            AND   c.database_name IS NULL
            AND   c.role_name IS NULL
            AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
            AND   c.name IN ('max_connections', 'superuser_reserved_connections', 'reserved_connections')
        ) AS k
        """;

    /// <summary>
    /// #12274: the current connection saturation on the usable ceiling <c>PG_CONNECTION_SATURATION</c> divides by
    /// (max_connections less superuser_reserved_connections less reserved_connections, 0 when absent), at the newest sample.
    /// <see cref="PostgresReadStatus.NoSample"/> when no instant is inside <see cref="DarlingPgInstanceReader.ConnectionsFreshness"/>,
    /// the instant has no <c>numbackends</c> (pre-V133), or no snapshot inside <see cref="DarlingPgInstanceReader.ConfigFreshness"/>
    /// states the two settings.
    /// </summary>
    public async Task<PostgresConnectionSaturationRead> GetConnectionSaturationAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        await using var command = _postgres.CreateCommand(ConnectionSaturationSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(now - DarlingPgInstanceReader.ConnectionsFreshness, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(now - DarlingPgInstanceReader.ConfigFreshness, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new PostgresConnectionSaturationRead(PostgresReadStatus.NoSample);
        }

        DateTime? newest = reader.IsDBNull(0) ? null : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
        long? backends = reader.IsDBNull(1) ? null : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
        return GradeConnectionSaturation(
            newest, backends,
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4));
    }

    /// <summary>
    /// #12274: the ceiling and percent from the stored figures. No sample unless the count, <c>max_connections</c> and
    /// <c>superuser_reserved_connections</c> all read and the ceiling is positive. An absent <c>reserved_connections</c> is 0,
    /// its default on PostgreSQL 16 and later.
    /// </summary>
    internal static PostgresConnectionSaturationRead GradeConnectionSaturation(
        DateTime? newest, long? backends, string? maxConnections, string? superuserReserved, string? reserved)
    {
        if (newest is null || backends is null
            || !long.TryParse(maxConnections, NumberStyles.Integer, CultureInfo.InvariantCulture, out var max)
            || !long.TryParse(superuserReserved, NumberStyles.Integer, CultureInfo.InvariantCulture, out var superuser))
        {
            return new PostgresConnectionSaturationRead(PostgresReadStatus.NoSample, newest);
        }

        var hasReserved = long.TryParse(reserved, NumberStyles.Integer, CultureInfo.InvariantCulture, out var reservedSlots);
        var usable = max - superuser - (hasReserved ? reservedSlots : 0);
        if (usable <= 0)
        {
            return new PostgresConnectionSaturationRead(PostgresReadStatus.NoSample, newest);
        }

        return new PostgresConnectionSaturationRead(
            PostgresReadStatus.Ok, newest, backends.Value, usable,
            backends.Value * 100.0 / usable,
            hasReserved
                ? "max_connections less superuser_reserved_connections less reserved_connections"
                : "max_connections less superuser_reserved_connections (this server reports no reserved_connections setting)");
    }

    /// <summary>
    /// #12274: in the newest <c>pg_session_states</c> capture inside the floor ($2, naive UTC), per database the longest-idle
    /// session among those idle in a transaction for at least $3 ms that hold the vacuum horizon (<c>horizon_age</c> above 0, -1
    /// being the "holds nothing" sentinel), with the count of such sessions. A row with only the capture time when none qualify.
    /// <c>$1</c> is the server id.
    /// <c>quiet_run_time</c> (#12287) is the collector's latest SUCCESS in <c>collection_log</c> inside the floor when it stored
    /// zero rows and is logged after the newest capture (or there is no capture). The table is an exception table, so a run
    /// storing nothing is the collector finding no holder, which capture rows cannot say. A run that stored rows is logged after
    /// them and changes nothing, as in <c>DarlingPgSubscriptionReader</c>.
    /// </summary>
    internal const string IdleInTransactionSql = """
        WITH recent AS (
            SELECT max(collection_time) AS capture_time
            FROM pg_session_states
            WHERE server_id = $1
            AND   collection_time >= $2
        ),
        last_run AS (
            SELECT l.collection_time, l.rows_collected
            FROM collection_log AS l
            WHERE l.server_id = $1
            AND   l.collector_name = 'pg_session_states'
            AND   l.status = 'SUCCESS'
            AND   l.collection_time >= $2
            ORDER BY l.collection_time DESC
            LIMIT 1
        ),
        held AS (
            SELECT
                coalesce(s.database_name, '(unknown)') AS database_name,
                s.pid,
                s.username,
                s.application_name,
                s.state_duration_ms,
                s.horizon_age,
                row_number() OVER (
                    PARTITION BY coalesce(s.database_name, '(unknown)')
                    ORDER BY s.state_duration_ms DESC, s.horizon_age DESC, s.pid) AS rn,
                count(*) OVER (PARTITION BY coalesce(s.database_name, '(unknown)')) AS holders
            FROM pg_session_states AS s
            JOIN recent AS r
              ON  s.collection_time = r.capture_time
            WHERE s.server_id = $1
            AND   s.is_idle_in_transaction
            AND   s.state_duration_ms >= $3
            AND   s.horizon_age > 0
        )
        SELECT
            r.capture_time,
            h.database_name,
            h.pid,
            h.username,
            h.application_name,
            h.state_duration_ms,
            h.horizon_age,
            h.holders,
            (SELECT q.collection_time
             FROM last_run AS q
             WHERE q.rows_collected = 0
             AND   (r.capture_time IS NULL OR q.collection_time > r.capture_time)) AS quiet_run_time
        FROM recent AS r
        LEFT JOIN held AS h
          ON  h.rn = 1
        ORDER BY h.state_duration_ms DESC NULLS LAST, h.database_name
        """;

    /// <summary>
    /// #12274: the idle-in-transaction holders of the newest <c>pg_session_states</c> capture inside
    /// <see cref="DarlingPgInstanceReader.ConnectionsFreshness"/>. The table is an exception table, so with no capture and no
    /// quiet collector run inside the floor the read is <see cref="PostgresReadStatus.NoSample"/> and a standing alert stays
    /// standing. A zero-row collector run after the newest capture answers <see cref="PostgresReadStatus.Ok"/> with no holders (#12287).
    /// </summary>
    public async Task<PostgresIdleInTransactionRead> GetIdleInTransactionAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        await using var command = _postgres.CreateCommand(IdleInTransactionSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(now - DarlingPgInstanceReader.ConnectionsFreshness, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(PostgresAlertEvaluator.IdleInTransactionMinutes * 60_000L);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        DateTime? capture = null;
        DateTime? quietRun = null;
        var holders = new List<PostgresIdleInTransactionHolder>();
        while (await reader.ReadAsync(cancellationToken))
        {
            capture ??= reader.IsDBNull(0) ? null : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
            quietRun ??= reader.IsDBNull(8) ? null : DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc);
            if (reader.IsDBNull(1))
            {
                continue;
            }

            holders.Add(new PostgresIdleInTransactionHolder(
                reader.GetString(1),
                reader.IsDBNull(2) ? 0 : (int)Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                Convert.ToInt64(reader.GetValue(5), CultureInfo.InvariantCulture) / 60_000L,
                Convert.ToInt64(reader.GetValue(6), CultureInfo.InvariantCulture),
                (int)Convert.ToInt64(reader.GetValue(7), CultureInfo.InvariantCulture)));
        }

        return GradeIdleInTransaction(capture, quietRun, holders);
    }

    /// <summary>
    /// #12287: a collector run that stored nothing, logged after the newest capture, is the collector finding no holder:
    /// <see cref="PostgresReadStatus.Ok"/> with no holders at the run's time, so a standing alert clears. With neither capture
    /// nor run the read is <see cref="PostgresReadStatus.NoSample"/> (silence is not health).
    /// </summary>
    internal static PostgresIdleInTransactionRead GradeIdleInTransaction(
        DateTime? capture, DateTime? quietRun, List<PostgresIdleInTransactionHolder> holders)
    {
        if (quietRun is not null)
        {
            return new PostgresIdleInTransactionRead(PostgresReadStatus.Ok, quietRun, new List<PostgresIdleInTransactionHolder>());
        }

        return capture is null
            ? new PostgresIdleInTransactionRead(PostgresReadStatus.NoSample, null, holders)
            : new PostgresIdleInTransactionRead(PostgresReadStatus.Ok, capture, holders);
    }

    /// <summary>#12274: how far back a standby counts as known for the missing-standby rule. A standby removed on purpose ages out of the alert after this and its notice clears.</summary>
    internal static readonly TimeSpan ReplicationKnownLookback = TimeSpan.FromHours(24);

    /// <summary>
    /// #12274: each standby stored in the lookback ($2, naive UTC), against the collector's clock: the
    /// <c>pg_replication_stats</c> collector's latest SUCCESS in <c>collection_log</c> inside the freshness floor ($3), as the
    /// exception tables use (#12287). <c>bytes</c> and <c>lag_ms</c> are the standby's newest sample. The consecutive-sample rule
    /// of <c>PG_STANDBY_STALLED</c> is the host's, through <c>AlertPersistenceGate</c>. <c>missing</c> is the fact's
    /// <c>standby_gone</c> rule: the last row is older than twice the collector cadence ($4 minutes, at least 2) before that run.
    /// The clock is the collector's log, not its table (the only standby leaving would leave nothing newer to measure from) and
    /// not another collector's table (#12303), since with this collector stopped every standby would read missing.
    /// <c>$1</c> is the server id. One clock-only row when no standby was stored, an answered read that clears a standing alert.
    /// A NULL clock is a read with no sample.
    /// </summary>
    internal const string ReplicationLagSql = """
        WITH clock AS (
            SELECT max(l.collection_time) AS newest
            FROM collection_log AS l
            WHERE l.server_id = $1
            AND   l.collector_name = 'pg_replication_stats'
            AND   l.status = 'SUCCESS'
            AND   l.collection_time >= $3
        ),
        ranked AS (
            SELECT application_name, client_addr, collection_time, replay_bytes_behind, replay_lag_ms,
                   row_number() OVER (PARTITION BY application_name, client_addr ORDER BY collection_time DESC) AS rn
            FROM pg_replication_stats
            WHERE server_id = $1
            AND   collection_time >= $2
        ),
        agg AS (
            SELECT application_name, client_addr,
                   max(collection_time) AS last_seen,
                   max(replay_bytes_behind) FILTER (WHERE rn = 1) AS bytes,
                   max(replay_lag_ms) FILTER (WHERE rn = 1) AS lag_ms
            FROM ranked
            GROUP BY application_name, client_addr
        )
        SELECT
            c.newest,
            a.application_name,
            a.client_addr,
            a.bytes,
            a.lag_ms,
            coalesce(a.last_seen < c.newest - greatest(make_interval(mins => $4::int * 2), INTERVAL '2 minutes'), FALSE) AS missing
        FROM clock AS c
        LEFT JOIN agg AS a
          ON  TRUE
        ORDER BY a.application_name, a.client_addr
        """;

    /// <summary>#12274: the CloudWatch lag signals, as seconds, in the one place the unit is decided. <c>ReplicaLag</c> is published in seconds, <c>AuroraReplicaLag</c> and
    /// <c>AuroraReplicaLagMaximum</c> (the only lag an Aurora writer target collects, #12303) in milliseconds (<c>RdsCloudWatchReader</c>); any other signal is not a replica lag and is null.</summary>
    internal static double? CloudWatchLagSeconds(string metricName, double value) => metricName switch
    {
        "ReplicaLag" => value,
        "AuroraReplicaLag" or "AuroraReplicaLagMaximum" => value / 1000.0,
        _ => null,
    };

    /// <summary>#12303: the alert source of a CloudWatch lag signal. The Aurora signals are judged on age alone, so they carry their own source. Plain RDS <c>ReplicaLag</c> is
    /// <see cref="PostgresReplicationLagSources.CloudWatch"/>, which needs the primary's byte figure.</summary>
    internal static string CloudWatchLagSource(string metricName) => metricName switch
    {
        "AuroraReplicaLag" => PostgresReplicationLagSources.Aurora,
        "AuroraReplicaLagMaximum" => PostgresReplicationLagSources.AuroraCluster,
        _ => PostgresReplicationLagSources.CloudWatch,
    };

    /// <summary>
    /// #12274: the standbys of a server from every source: the primary's view, then the CloudWatch replica lag, then the server's
    /// own standby state. A CloudWatch age has no byte count and an idle primary produces an age alone, so it is paired with the
    /// worst byte figure the primary holds, and never fires when the primary shows no bytes behind. It is left out once the
    /// primary's view has a standby over both bars, so one lag is one alert. Aurora lags are storage apply, not streaming
    /// replay, so they carry no byte figure and are judged on age (#12303).
    /// </summary>
    public async Task<PostgresReplicationLagRead> GetReplicationLagAsync(
        int serverId, int collectorMinutes, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        var standbys = new List<PostgresReplicationLagStandby>();
        DateTime? newest;
        await using (var command = _postgres.CreateCommand(ReplicationLagSql))
        {
            command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(now - ReplicationKnownLookback, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(now - DarlingPgInstanceReader.ConnectionsFreshness, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(collectorMinutes);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            newest = null;
            while (await reader.ReadAsync(cancellationToken))
            {
                newest ??= reader.IsDBNull(0) ? null : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
                if (reader.IsDBNull(1) && reader.IsDBNull(2))
                {
                    continue;
                }

                var name = reader.IsDBNull(1) ? "(no application name)" : reader.GetString(1);
                var address = reader.IsDBNull(2) ? null : reader.GetString(2);
                standbys.Add(new PostgresReplicationLagStandby(
                    address is null ? name : $"{name} ({address})",
                    reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture),
                    reader.IsDBNull(4) ? null : Convert.ToDouble(reader.GetValue(4), CultureInfo.InvariantCulture) / 1000.0,
                    PostgresReplicationLagSources.Primary,
                    Missing: reader.GetBoolean(5)));
            }
        }

        if (newest is null)
        {
            return new PostgresReplicationLagRead(PostgresReadStatus.NoSample, null, standbys);
        }

        /* CloudWatch, when the target publishes it. */
        var primaryCarriesLag = standbys.Any(s => !s.Missing && s.Bytes >= PostgresAlertEvaluator.ReplicationLagBytes && s.Seconds > PostgresAlertEvaluator.ReplicationLagSeconds);
        var primaryBytes = standbys.Where(s => !s.Missing && s.Bytes is not null).Select(s => s.Bytes).DefaultIfEmpty(null).Max();
        var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(
            _postgres, serverId, now - DarlingPgInstanceReader.ConnectionsFreshness, now, cancellationToken);
        foreach (var signal in signals)
        {
            if (CloudWatchLagSeconds(signal.MetricName, signal.Value) is not { } seconds)
            {
                continue;
            }

            /* #12303: a signal keeps its last datapoint for the whole window, so one that stopped publishing is no sample for its standby, judged by the collector's bar
               (the larger of two cycles and ten minutes), and never counts as a fresh breach at each new collection. */
            if (DarlingWorker.IsPgLongRunningSampleStale(signal.MetricTimeUtc, now, collectorMinutes))
            {
                continue;
            }

            var source = CloudWatchLagSource(signal.MetricName);
            /* An Aurora reader is not a row of the writer's pg_replication_stats, so the primary never carries its lag: it is judged on its own age whatever the primary shows (#12303). */
            if (source != PostgresReplicationLagSources.CloudWatch)
            {
                standbys.Add(new PostgresReplicationLagStandby(signal.SourceId, null, seconds, source));
            }
            else if (!primaryCarriesLag)
            {
                standbys.Add(new PostgresReplicationLagStandby(signal.SourceId, primaryBytes, seconds, source));
            }
        }

        /* The monitored server's own state when it is a standby: the stalled fact's lag rule, applied to its newest samples. */
        var standbyRow = await DarlingPgStandbyStatsReader.GetPgStandbyStatsAsync(
            _postgres, serverId, now - TimeSpan.FromMinutes(StandbyStalledFinding.FreshMinutes), now, cancellationToken);
        if (standbyRow is not null
            && StandbyStalledFinding.Decide(standbyRow.ReceiverStatus, standbyRow.ReplayPauseState, standbyRow.ReplayLagBytes, standbyRow.ReplayLagSeconds, standbyRow.ApplyDelaySeconds) is { ReplayLagging: true })
        {
            standbys.Add(new PostgresReplicationLagStandby(
                "this standby",
                standbyRow.ReplayLagBytes,
                standbyRow.ReplayLagSeconds,
                PostgresReplicationLagSources.Standby,
                ApplyDelaySeconds: standbyRow.ApplyDelaySeconds ?? 0));
        }

        return new PostgresReplicationLagRead(PostgresReadStatus.Ok, newest, standbys);
    }

    /// <summary>#12274: the newest <c>pg_host_stats</c> row inside the freshness floor ($2, naive UTC) that carries a disk figure, and when it was collected. <c>$1</c> is the server id.</summary>
    internal const string StorageHostSql = """
        SELECT collection_time, data_dir_mount, data_dir_total_bytes, data_dir_free_bytes, disks
        FROM pg_host_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   (data_dir_free_bytes IS NOT NULL OR disks IS NOT NULL)
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>#12274: how far back an instance signal still names a target as a managed one. <c>AllocatedStorage</c> is written when the endpoint check describes the instance, hours apart, so it has its own, longer reach than a free-space sample.</summary>
    internal static readonly TimeSpan StorageSignalLookback = TimeSpan.FromDays(3);

    /// <summary>#12274: the collector outcomes that mean <c>system_stats</c> is not usable on the server: the extension is not created, or the login lacks <c>monitor_system_stats</c>.</summary>
    internal static bool IsStoragePrecondition(string? collectorStatus) =>
        string.Equals(collectorStatus, "EXTENSION_MISSING", StringComparison.Ordinal) || string.Equals(collectorStatus, "PERMISSIONS", StringComparison.Ordinal);

    /// <summary>
    /// #12274: the volumes of a server. A target with a <c>FreeStorageSpace</c> or <c>FreeLocalStorage</c> signal in
    /// <see cref="StorageSignalLookback"/> is managed and read from its signals: RDS with its stored allocated size (no percent
    /// when <c>MaxAllocatedStorage</c> is stored, since the size is then a growing ceiling), Aurora's local storage alone. Any other
    /// target is read from the newest <c>pg_host_stats</c> row inside <see cref="DarlingPgInstanceReader.ConnectionsFreshness"/>.
    /// With no such row, a <c>pg_host_stats</c> collector that last hit a missing extension or grant is
    /// <see cref="PostgresReadStatus.Precondition"/>, otherwise <see cref="PostgresReadStatus.NoSample"/>.
    /// </summary>
    public async Task<PostgresStorageRead> GetStorageAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        var floor = now - DarlingPgInstanceReader.ConnectionsFreshness;
        var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(_postgres, serverId, now - StorageSignalLookback, now, cancellationToken);
        var storage = signals.Where(s => s.MetricName is "FreeStorageSpace" or "FreeLocalStorage").ToList();
        if (storage.Count > 0)
        {
            return GradeCloudStorage(signals, floor);
        }

        DateTime? newest = null;
        string? dataMount = null;
        double? dataTotal = null;
        double? dataFree = null;
        string? disks = null;
        await using (var command = _postgres.CreateCommand(StorageHostSql))
        {
            command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(floor, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                newest = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
                dataMount = reader.IsDBNull(1) ? null : reader.GetString(1);
                dataTotal = reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture);
                dataFree = reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture);
                disks = reader.IsDBNull(4) ? null : reader.GetString(4);
            }
        }

        if (newest is null)
        {
            string? status = null;
            await using var outcome = _postgres.CreateCommand(CollectorOutcomeStatements.LatestCollectorOutcomeSql);
            outcome.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
            outcome.Parameters.AddWithValue(serverId);
            outcome.Parameters.AddWithValue("pg_host_stats");
            await using var outcomeReader = await outcome.ExecuteReaderAsync(cancellationToken);
            if (await outcomeReader.ReadAsync(cancellationToken) && !outcomeReader.IsDBNull(0))
            {
                status = outcomeReader.GetString(0);
            }

            return new PostgresStorageRead(
                IsStoragePrecondition(status) ? PostgresReadStatus.Precondition : PostgresReadStatus.NoSample, null, []);
        }

        return GradeHostStorage(newest.Value, dataMount, dataTotal, dataFree, disks);
    }

    /// <summary>#12274: the host volumes of one <c>pg_host_stats</c> row, through the same mount rules as the <c>PG_HOST_MOUNT_LOW</c> fact (<see cref="PgTargetHostMounts.AlertVolumes"/>).</summary>
    internal static PostgresStorageRead GradeHostStorage(DateTime collectedUtc, string? dataMount, double? dataTotal, double? dataFree, string? disks)
    {
        var mounts = disks is null ? [] : PgTargetHostMounts.Parse(disks);
        var volumes = PgTargetHostMounts.AlertVolumes(mounts, dataMount, dataTotal, dataFree)
            .Select(m => new PostgresStorageVolume(
                m.Path, (long)m.FreeBytes, (long)m.TotalBytes, m.FreeBytes / m.TotalBytes * 100, PostgresStorageSources.HostStats))
            .ToList();
        return volumes.Count == 0
            ? new PostgresStorageRead(PostgresReadStatus.NoSample, null, [])
            : new PostgresStorageRead(PostgresReadStatus.Ok, collectedUtc, volumes);
    }

    /// <summary>
    /// #12274: the managed volumes of a target from its newest instance signals. A <c>FreeStorageSpace</c> older than <paramref name="floorUtc"/> is no sample. The allocated size makes a percent only when it is
    /// stored, is not under the free figure, and no <c>MaxAllocatedStorage</c> is stored (storage autoscaling on: the size is a ceiling that grows, so only the GB floor is honest).
    /// </summary>
    internal static PostgresStorageRead GradeCloudStorage(IReadOnlyList<DarlingPgInstanceEventsReader.PgInstanceSignalRow> signals, DateTime floorUtc)
    {
        var volumes = new List<PostgresStorageVolume>();
        DateTime? newest = null;
        foreach (var signal in signals.Where(s => s.MetricName is "FreeStorageSpace" or "FreeLocalStorage" && s.MetricTimeUtc >= floorUtc))
        {
            var free = (long)signal.Value;
            newest = newest is null || signal.MetricTimeUtc > newest ? signal.MetricTimeUtc : newest;
            if (signal.MetricName == "FreeLocalStorage")
            {
                volumes.Add(new PostgresStorageVolume($"Aurora local storage ({signal.SourceId})", free, null, null, PostgresStorageSources.AuroraLocal));
                continue;
            }

            long? total = null;
            var allocatedRow = signals.Where(s => s.MetricName == "AllocatedStorage" && s.SourceId == signal.SourceId)
                .Select(s => (DarlingPgInstanceEventsReader.PgInstanceSignalRow?)s).FirstOrDefault();
            /* A MaxAllocatedStorage row older than the AllocatedStorage row is a leftover from before autoscaling was turned off (the ingestor stores the ceiling only while it is set), so it
               counts only when it is at least as new as the allocated size (#12314). */
            var autoscaling = allocatedRow is { } allocatedSignal
                && signals.Any(s => s.MetricName == "MaxAllocatedStorage" && s.SourceId == signal.SourceId && s.MetricTimeUtc >= allocatedSignal.MetricTimeUtc);
            if (!autoscaling && allocatedRow is { } sized && sized.Value >= free && sized.Value > 0)
            {
                total = (long)sized.Value;
            }

            volumes.Add(new PostgresStorageVolume(
                $"RDS storage ({signal.SourceId})", free, total, total is { } t ? (double)free / t * 100 : null, PostgresStorageSources.Rds));
        }

        return volumes.Count == 0
            ? new PostgresStorageRead(PostgresReadStatus.NoSample, null, [])
            : new PostgresStorageRead(PostgresReadStatus.Ok, newest, volumes);
    }

    /// <summary>
    /// #12052: the newest stored capture per sequence, from each database's newest capture, over the last <see cref="PgSequenceHeadroomFinding.WindowHours"/> hours,
    /// graded by <see cref="GradeSequences"/>. The window is a week, not <see cref="Freshness"/>, because the collector is daily.
    /// </summary>
    public async Task<List<PostgresSequenceAlertInfo>> GetSequenceHeadroomAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var end = DateTime.UtcNow;
        var rows = await DarlingPgSequenceCapacityReader.ReadAsync(
            _postgres, serverId, end.AddHours(-PgSequenceHeadroomFinding.WindowHours), end, null, cancellationToken);
        return GradeSequences(rows);
    }

    /// <summary>
    /// #12052: the newest <c>collection_time</c> in the sequence headroom window and the row count stored at it, or null. Two
    /// index reads, so the 30 second alert sweep can tell whether the daily collector stored anything new. The row count is
    /// part of the answer because one run takes one time for every database but commits each database's batch separately, so the
    /// time alone stays put while later databases land and a sweep between commits would keep the partial capture.
    /// </summary>
    public async Task<(DateTime Newest, long Rows)?> GetSequenceNewestCaptureAsync(int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _postgres.CreateCommand(
            "SELECT collection_time, count(*) FROM pg_sequence_capacity WHERE server_id = $1 AND collection_time = "
            + "(SELECT max(collection_time) FROM pg_sequence_capacity WHERE server_id = $1 AND collection_time > $2) GROUP BY collection_time");
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-PgSequenceHeadroomFinding.WindowHours), DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? (DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.GetInt64(1))
            : null;
    }

    /// <summary>
    /// #12052: grades each row with <see cref="PgSequenceHeadroom.Evaluate"/>, as <c>get_pg_sequence_capacity</c> and the
    /// analysis result do, and keeps the warning band or worse. Cycling, unreadable and unbounded sequences have no figure and
    /// drop out, so the alert never pages on one.
    /// </summary>
    internal static List<PostgresSequenceAlertInfo> GradeSequences(IEnumerable<DarlingPgSequenceCapacityReader.PgSequenceRow> rows)
    {
        var graded = new List<PostgresSequenceAlertInfo>();
        foreach (var r in rows)
        {
            var result = PgSequenceHeadroom.Evaluate(
                r.LastValue, r.MinValue, r.MaxValue, r.IncrementBy, r.Cycle, r.Readable, r.ColumnType,
                r.FirstValue, r.FirstAt, r.CapturedAt);
            if (result.Status != "ok" || result.PercentUsed is not { } percent || PgSequenceHeadroom.Rank(result.Band) < 1)
            {
                continue;
            }

            graded.Add(new PostgresSequenceAlertInfo(
                r.DatabaseName ?? "(unknown)", r.SchemaName ?? "(unknown)", r.SequenceName ?? "(unknown)",
                r.OwnerTable is null ? null : $"{r.OwnerSchema}.{r.OwnerTable}", r.OwnerColumn,
                result.Band!, percent, result.DaysToExhaustion, result.LimitedBy, r.CapturedAt));
        }

        return graded;
    }

    /// <summary>A store timestamp column read as a UTC instant, or null (#5642). The store keeps naive UTC, so the
    /// Kind is stamped, never converted.</summary>
    private static DateTime? AsUtc(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);

    /// <summary>The instant a counter's current run over its setting began (#10136), or null when it is not in one.
    /// Named apart from <see cref="AsUtc"/> because the newest-sample column is the one the shape pin counts.</summary>
    private static DateTime? OverLineSinceUtc(NpgsqlDataReader reader, int ordinal) => AsUtc(reader, ordinal);

    /// <summary>Naive-UTC now, Kind-Unspecified - the product's PG timestamp discipline (the same
    /// helper DarlingAlertReadAdapter carries). Kind=Utc binds infer timestamptz and shift the freshness
    /// window by the store session's zone offset: east of UTC the three Tier 0 alerts silently never
    /// fire. The doc blocks on the window SQL always said naive UTC; now the binds do too.</summary>
    private static DateTime NaiveUtcNow() =>
        DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
}
