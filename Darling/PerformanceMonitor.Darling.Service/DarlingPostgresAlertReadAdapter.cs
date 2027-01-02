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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The PostgreSQL-only alert reads, kept off <see cref="IAlertReadAdapter"/>, which Lite implements too: the three Tier 0 predictors plus the poison wait pressure read
/// (#2711), out of the store.
/// <para>The Tier 0 queries take the latest reading per subject because those three are levels. The poison wait read
/// accumulates, see <see cref="PoisonWaitSql"/>.</para>
/// </summary>
public sealed class DarlingPostgresAlertReadAdapter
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
    /// Latest row per database, with <c>autovacuum_freeze_max_age</c> so thresholds scale to this cluster. The two ages stay
    /// separate because the worse counter decides the remedy.
    /// <para>#10136: <c>xid_over_line_since</c> and <c>multixact_over_line_since</c> are, per counter, the earliest sample after the
    /// latest one under the counter's setting times <c>$3</c>
    /// (<see cref="PostgresAlertEvaluator.WraparoundWarningFractionOfFreezeMaxAge"/>),
    /// else the window's first sample. NULL means no current run, and a first sample over the line is a run of zero.</para>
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
    /// #12133: per database in the newest <c>pg_wraparound_tables</c> capture, the oldest relation by each counter (<c>XID</c> or
    /// <c>MultiXact</c>, as <see cref="PostgresAlertInfo"/>'s <c>WorstCounter</c>). Ranking by the alerted counter matters, or an
    /// XID alert names the MultiXact holder. No freshness bound: the capture is hourly. <c>$1</c> is the server id.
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
    /// The current winning holder and how persistently it won across the window.
    /// <para>The observation total counts distinct collection times, since several sources are recorded per collection. Held is
    /// counted per (source, holder), so sixty sessions each winning once do not read as one chronic holder.</para>
    /// <para>The denominator counts only collections that recorded a holder: no rows are written when the horizon is unheld.</para>
    /// <para>#3537: <c>observations_above_threshold</c> ignores holder, since a parade of distinct holders never builds one
    /// holder's fraction. The threshold is bound from <see cref="PostgresAlertEvaluator.XminAgeWarningThreshold"/>.</para>
    /// <para><c>captures_in_window</c> comes from SUCCESS rows in <c>collection_log</c> (zero-row runs included), or the first
    /// holder after quiet hours reads as 1 of 1. ERROR / ABANDONED / PERMISSIONS / YIELDED runs are no evidence the horizon was
    /// clear. A lost log write only inflates a horizon already above threshold, and the minimum-captures floor covers a near-empty
    /// log.</para>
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
    /// <para>Summing <c>delta_wait_time_us</c> is restart-safe: <c>CollectorDeltaCalculator</c> writes 0 on first sightings, resets
    /// and gaps, so a disruption only undercounts.</para>
    /// <para>Matched by lower-cased name, since event ids have no stability contract and casing differs between Aurora majors.
    /// <c>MAX()</c> picks a display casing, so the subject can flip casing once and change its dedup fingerprint.</para>
    /// <para>SUM(bigint) returns numeric, which Npgsql's GetInt64 refuses, hence the bigint casts.</para>
    /// <para>#3653: <c>captures_in_window</c> counts SUCCESS rows in <c>collection_log</c>, as <see cref="XminSql"/> does (#3537),
    /// because a quiet event writes a zero-row run (#2694). The host needs it to tell "storm ended" from "collector stopped"
    /// (<see cref="PostgresPoisonWaitWindow"/>). With no event, the <c>LEFT JOIN</c> returns one row with NULL accumulation.</para>
    /// <para>#3597: no LIMIT, since a limit on a count undercounts.</para>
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

    /// <summary>
    /// Accumulated wait time per poison wait event over the alert's window (#2711), the one read here that is not a current
    /// state (see <see cref="PostgresAlertEvaluator.PoisonWaitWindowMinutes"/>).
    /// <para>An empty <see cref="PostgresPoisonWaitWindow.Waits"/> is the healthy case and the only possible answer where the engine does
    /// not populate the source (cumulative wait counters are Aurora-only), and both are silence. An unobserved window
    /// is not (#3653): a standing alert clears only when <see cref="PostgresPoisonWaitWindow.Observed"/> says the
    /// window was looked at.</para>
    /// </summary>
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

    /// <summary>The top three wait events of the window by summed wait time, idle classes and the idle Extension wait left out (#7082).</summary>
    internal const string PoisonTopEventsSql = $"""
        SELECT MAX(wait_type), MAX(wait_event), (SUM(delta_wait_time_us) / 1000)::bigint AS wait_ms
        FROM pg_wait_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   delta_wait_time_us > 0
        AND   lower(coalesce(wait_type, '')) NOT IN ('activity', 'client')
        AND   {PgIdleWaits.EngineNotIdleSql}
        GROUP BY lower(wait_type), lower(wait_event)
        ORDER BY wait_ms DESC
        LIMIT 3
        """;

    /// <summary>
    /// The top three statements by sampled waits on one event over the window (#7082), differenced as
    /// <c>DarlingPgWaitSamplingReader.PgWaitSamplingSql</c> does (#12055 <c>FirstSnapshotCte</c>, #12233 <c>StartingReading</c>,
    /// because the collector writes only when its tally moved). Query id 0 and NULL name no statement.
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
                AND   collection_time > f.run_after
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
    /// Poison Wait detail (#7082): the top three wait events by average waiting backends, and the top three statements on the
    /// finding's event (<c>pg_wait_sampling</c>, else <c>pg_session_states</c>). Statement text follows
    /// <paramref name="dataDetail"/>: as stored, literals masked, or id and count only.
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

    /// <summary>
    /// Freeze headroom per database: the worst (oldest) of XID and MultiXact age.
    /// <para>Exhausted transaction IDs stop all writes and the remedy is hours of vacuuming, so the alert fires while
    /// there is still time to act.</para>
    /// </summary>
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

        await reader.CloseAsync(); // #13139: the next read takes its own connection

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

    /// <summary>
    /// What is holding back the xmin horizon, and for how long.
    /// <para>Persistence is part of the read: it separates a chronic holder from a query that ran long.</para>
    /// </summary>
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

    /// <summary>
    /// Replication slots that are retaining WAL, with whether the pile is still growing.
    /// <para>Growth separates a consumer that is behind from a volume filling up. Per-instance: slots live on the writer.</para>
    /// </summary>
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
    /// #12274: connection saturation at the newest sample, on the usable ceiling <c>PG_CONNECTION_SATURATION</c> divides by.
    /// <see cref="PostgresReadStatus.NoSample"/> when no instant is inside <see cref="DarlingPgInstanceReader.ConnectionsFreshness"/>,
    /// it has no <c>numbackends</c> (pre-V133), or no snapshot inside <see cref="DarlingPgInstanceReader.ConfigFreshness"/> states
    /// the settings.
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
    /// #12274: in the newest <c>pg_session_states</c> capture inside the floor ($2), per database the longest-idle session idle in a
    /// transaction at least $3 ms that holds the vacuum horizon (<c>horizon_age</c> above 0, -1 means none), plus the count. A row
    /// with only the capture time when none qualify. <c>$1</c> is the server id.
    /// <c>quiet_run_time</c> (#12287) is the latest zero-row SUCCESS logged after the newest capture: the table stores only
    /// exceptions, so capture rows cannot say that the collector found no holder.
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
    /// #12274: each standby stored in the lookback ($2), aged against the latest <c>pg_replication_stats</c> SUCCESS in
    /// <c>collection_log</c> inside the freshness floor ($3, #12287). <c>missing</c> means the last row is older than twice the
    /// cadence ($4 minutes, at least 2) before that run. A standby that is gone after less than 15 minutes is left out (#13226).
    /// So is one that another standby of its instance replaced (#13234): each join replaces one leave, from 15 minutes before that leave on,
    /// newest leave first. A leave that no join can take is a new low in <c>spare</c>, so it does not count against the older ones.
    /// An AlloyDB node name is the instance name plus a random ending, so the ending is cut off to find the instance.
    /// The clock is the collector's log, not its table (the only standby leaving would leave nothing newer) nor another collector's
    /// (#12303), or a stopped collector reads every standby as missing.
    /// <c>$1</c> is the server id. One clock-only row when no standby is stored clears a standing alert. A NULL clock is no sample.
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
                   min(collection_time) AS first_seen,
                   max(replay_bytes_behind) FILTER (WHERE rn = 1) AS bytes,
                   max(replay_lag_ms) FILTER (WHERE rn = 1) AS lag_ms
            FROM ranked
            GROUP BY application_name, client_addr
        ),
        known AS (
            SELECT a.*,
                   regexp_replace(coalesce(a.application_name, ''), '-[0-9a-f]{8}-[0-9a-z]{4}(-rep)?$', '') AS instance,
                   coalesce(a.last_seen < c.newest - greatest(make_interval(mins => $4::int * 2), INTERVAL '2 minutes'), FALSE) AS gone
            FROM agg AS a
            CROSS JOIN clock AS c
        ),
        lasting AS (
            SELECT k.*,
                   row_number() OVER (PARTITION BY instance, gone ORDER BY last_seen DESC, application_name, client_addr) AS leaves
            FROM known AS k
            WHERE NOT k.gone OR k.last_seen - k.first_seen >= INTERVAL '15 minutes'
        ),
        slack AS (
            SELECT l.*,
                   (SELECT count(*)
                    FROM lasting AS o
                    WHERE o.instance = l.instance
                    AND   o.first_seen > l.last_seen - INTERVAL '15 minutes') - l.leaves AS spare
            FROM lasting AS l
        ),
        judged AS (
            SELECT s.*,
                   s.spare < least(0, min(s.spare) OVER (PARTITION BY s.instance, s.gone ORDER BY s.leaves
                                                         ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)) AS unreplaced
            FROM slack AS s
        )
        SELECT
            c.newest,
            j.application_name,
            j.client_addr,
            j.bytes,
            j.lag_ms,
            coalesce(j.gone, FALSE) AS missing
        FROM clock AS c
        LEFT JOIN judged AS j
          ON  NOT j.gone
          OR  j.unreplaced
        ORDER BY j.application_name, j.client_addr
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

    /// <summary>The subject of a monitored server that is itself a standby.</summary>
    private const string ThisStandby = "this standby";

    /// <summary>
    /// #12274: a server's standbys from the primary's view, CloudWatch replica lag, then its own standby state. A CloudWatch age
    /// has no byte count, so it pairs with the primary's worst bytes and never fires when the primary shows none behind. It is
    /// dropped once the primary's view is over both bars. Aurora lag is storage apply, so it is judged on age only (#12303).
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

        var sampledAt = new Dictionary<string, DateTime>(StringComparer.Ordinal);

        /* CloudWatch, when the target publishes it. */
        var primaryCarriesLag = standbys.Any(s => !s.Missing && s.Bytes >= PostgresAlertEvaluator.ReplicationLagBytes && s.Seconds > PostgresAlertEvaluator.ReplicationLagSeconds);
        var primaryBytes = standbys.Where(s => !s.Missing && s.Bytes is not null).Select(s => s.Bytes).DefaultIfEmpty(null).Max();
        var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(
            _postgres, serverId, now - DarlingPgInstanceReader.ConnectionsFreshness, now, cancellationToken: cancellationToken);
        foreach (var signal in signals)
        {
            if (CloudWatchLagSeconds(signal.MetricName, signal.Value) is not { } seconds)
            {
                continue;
            }

            /* #13387: set for a stale or dropped signal too. A 5-minute datapoint can cross the staleness bar before the next one, and that gap is not a clear sample. */
            if (!sampledAt.TryGetValue(signal.SourceId, out var known) || signal.MetricTimeUtc > known)
            {
                sampledAt[signal.SourceId] = signal.MetricTimeUtc;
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
        if (standbyRow is not null)
        {
            sampledAt[ThisStandby] = standbyRow.CapturedAt;
        }

        if (standbyRow is not null
            && StandbyStalledFinding.Decide(standbyRow.ReceiverStatus, standbyRow.ReplayPauseState, standbyRow.ReplayLagBytes, standbyRow.ReplayLagSeconds, standbyRow.ApplyDelaySeconds) is { ReplayLagging: true })
        {
            standbys.Add(new PostgresReplicationLagStandby(
                ThisStandby,
                standbyRow.ReplayLagBytes,
                standbyRow.ReplayLagSeconds,
                PostgresReplicationLagSources.Standby,
                ApplyDelaySeconds: standbyRow.ApplyDelaySeconds ?? 0));
        }

        return new PostgresReplicationLagRead(PostgresReadStatus.Ok, newest, standbys) { SampledAtUtc = sampledAt };
    }

    /// <summary>
    /// #12875: the newest snapshot of server <c>$1</c> within the floor <c>$2</c>, and the members of the same scope seen since then and
    /// absent from it. The two arrays hold each other enabled server id whose newest snapshot is of the same cluster, and that snapshot's time:
    /// the lower ids, and every id when this server's own snapshot is older than <c>$3</c>.
    /// A standby cluster can share the scope and the system identifier, so the two snapshots must also share a member name.
    /// </summary>
    internal const string PatroniSql = """
        WITH recent AS (
            SELECT collection_time, row_kind, scope, system_identifier, paused, member_name, role, state
            FROM pg_patroni_cluster
            WHERE server_id = $1
            AND   collection_time >= $2
        ),
        newest AS (
            SELECT * FROM recent WHERE collection_time = (SELECT MAX(collection_time) FROM recent)
        ),
        head AS (
            SELECT collection_time, scope, system_identifier, paused FROM newest WHERE row_kind = 'cluster' LIMIT 1
        ),
        member AS (
            SELECT member_name, role, state, FALSE AS gone FROM newest WHERE row_kind = 'member' AND member_name IS NOT NULL
            UNION ALL
            SELECT DISTINCT r.member_name, NULL, NULL, TRUE
            FROM recent AS r
            JOIN head AS h ON r.scope IS NOT DISTINCT FROM h.scope
            WHERE r.row_kind = 'member'
            AND   r.member_name IS NOT NULL
            AND   NOT EXISTS (SELECT 1 FROM newest AS n WHERE n.row_kind = 'member' AND n.member_name = r.member_name)
        ),
        other AS (
            SELECT s.server_id, o.collection_time
            FROM head AS h
            JOIN servers AS s ON s.server_id <> $1 AND s.is_enabled AND (s.server_id < $1 OR h.collection_time < $3)
            JOIN LATERAL (
                SELECT p.collection_time, p.scope, p.system_identifier
                FROM pg_patroni_cluster AS p
                WHERE p.server_id = s.server_id
                AND   p.row_kind = 'cluster'
                AND   p.collection_time >= $2
                ORDER BY p.collection_time DESC
                LIMIT 1
            ) AS o ON TRUE
            WHERE o.system_identifier = h.system_identifier
            AND   o.scope IS NOT DISTINCT FROM h.scope
            AND   EXISTS (
                SELECT 1
                FROM pg_patroni_cluster AS p
                JOIN newest AS n ON n.row_kind = 'member' AND n.member_name = p.member_name
                WHERE p.server_id = s.server_id
                AND   p.collection_time = o.collection_time
                AND   p.row_kind = 'member'
            )
        )
        SELECT
            h.collection_time,
            h.scope,
            h.paused,
            ARRAY(SELECT o.server_id FROM other AS o ORDER BY o.server_id) AS other_ids,
            ARRAY(SELECT o.collection_time FROM other AS o ORDER BY o.server_id) AS other_times,
            m.member_name,
            m.role,
            m.state,
            m.gone
        FROM head AS h
        LEFT JOIN member AS m ON TRUE
        ORDER BY m.member_name
        LIMIT 500
        """;

    /// <summary>#12875: the lowest server id whose newest snapshot is within this many of its own collection intervals raises a cluster's alerts.</summary>
    internal const int PatroniOwnerFreshIntervals = 3;

    /// <summary>#12875: the Patroni snapshot the two cluster alerts judge, in one round trip.</summary>
    public async Task<PostgresPatroniRead> GetPatroniAsync(int serverId, Func<int, int> collectorMinutesOf, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        TimeSpan FreshFor(int id) => TimeSpan.FromMinutes(PatroniOwnerFreshIntervals * Math.Max(1, collectorMinutesOf(id)));
        await using var command = _postgres.CreateCommand(PatroniSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(now - TimeSpan.FromHours(24), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(now - FreshFor(serverId), DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        DateTime? newest = null;
        var scope = "(no scope)";
        var paused = false;
        var taken = false;
        var members = new List<PostgresPatroniMember>();
        while (await reader.ReadAsync(cancellationToken))
        {
            newest = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
            scope = reader.IsDBNull(1) ? scope : reader.GetString(1);
            paused = !reader.IsDBNull(2) && reader.GetBoolean(2);
            var otherIds = reader.GetFieldValue<int[]>(3);
            var otherTimes = reader.GetFieldValue<DateTime[]>(4);
            taken = otherIds.Where((id, i) =>
                now - DateTime.SpecifyKind(otherTimes[i], DateTimeKind.Utc) <= FreshFor(id)).Any();
            if (!reader.IsDBNull(5))
            {
                members.Add(new PostgresPatroniMember(
                    reader.GetString(5),
                    reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.GetBoolean(8)));
            }
        }

        var status = newest is null || taken || DarlingWorker.IsPgLongRunningSampleStale(newest, now, collectorMinutesOf(serverId))
            ? PostgresReadStatus.NoSample
            : PostgresReadStatus.Ok;
        return new PostgresPatroniRead(status, newest, scope, paused, members, taken);
    }

    /// <summary>
    /// #12844: of server <c>$1</c>'s runs since <c>$2</c>, each address's newest answered run and its pools at or over <c>$3</c> waiters and
    /// <c>$4</c> microseconds, worst wait first.
    /// </summary>
    internal const string PgBouncerPoolsSql = """
        WITH recent AS (
            SELECT collection_time, pgbouncer_address, is_total, console_status, database_name, username, clients_waiting, max_wait_us,
                   servers_active, servers_tested, servers_login, pool_size, paused, so_reuseport
            FROM pg_pgbouncer_pools
            WHERE server_id = $1
            AND   collection_time >= $2
        ),
        answered AS (
            SELECT pgbouncer_address, MAX(collection_time) AS judged, bool_or(so_reuseport) AS shares_port
            FROM recent
            WHERE is_total AND console_status = 'ok'
            GROUP BY pgbouncer_address
        ),
        breach AS (
            SELECT r.*
            FROM recent AS r
            JOIN answered AS a ON a.pgbouncer_address = r.pgbouncer_address AND a.judged = r.collection_time
            WHERE NOT r.is_total
            AND   r.clients_waiting >= $3
            AND   r.max_wait_us >= $4
            ORDER BY r.max_wait_us DESC
            LIMIT 200
        )
        SELECT
            h.newest,
            a.pgbouncer_address,
            a.judged,
            b.database_name,
            b.username,
            b.clients_waiting,
            b.max_wait_us,
            b.servers_active + b.servers_tested + b.servers_login AS servers_in_use,
            b.pool_size,
            b.paused,
            a.shares_port
        FROM (SELECT MAX(collection_time) AS newest FROM recent) AS h
        LEFT JOIN answered AS a ON TRUE
        LEFT JOIN breach AS b ON b.pgbouncer_address = a.pgbouncer_address
        ORDER BY b.max_wait_us DESC NULLS LAST
        """;

    /// <summary>#12844: the PgBouncer pools the waiting alert judges, in one round trip.</summary>
    public async Task<PostgresPgBouncerRead> GetPgBouncerPoolsAsync(
        int serverId, int collectorMinutes, bool manyAddresses, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        var freshFor = TimeSpan.FromMinutes(Math.Max(
            (double)DarlingWorker.PgLongRunningSampleMaxCycles * Math.Max(1, collectorMinutes), DarlingWorker.PgLongRunningSampleFloorMinutes));
        await using var command = _postgres.CreateCommand(PgBouncerPoolsSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(now - freshFor, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(PostgresAlertEvaluator.PgBouncerWaitMicroseconds);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        DateTime? newest = null;
        var judged = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var pools = new List<PostgresPgBouncerPool>();
        while (await reader.ReadAsync(cancellationToken))
        {
            newest = reader.IsDBNull(0) ? null : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
            if (reader.IsDBNull(1))
            {
                continue;
            }

            var address = reader.GetString(1);
            judged[address] = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
            if (!reader.IsDBNull(3) && !reader.IsDBNull(4))
            {
                pools.Add(new PostgresPgBouncerPool(
                    address,
                    reader.GetString(3),
                    reader.GetString(4),
                    reader.IsDBNull(5) ? null : reader.GetInt64(5),
                    reader.IsDBNull(6) ? null : reader.GetInt64(6),
                    reader.IsDBNull(7) ? null : reader.GetInt64(7),
                    reader.IsDBNull(8) ? null : reader.GetInt64(8),
                    reader.IsDBNull(9) ? null : reader.GetBoolean(9),
                    !reader.IsDBNull(10) && reader.GetBoolean(10)));
            }
        }

        var status = newest is null || DarlingWorker.IsPgLongRunningSampleStale(newest, now, collectorMinutes)
            ? PostgresReadStatus.NoSample
            : PostgresReadStatus.Ok;
        return new PostgresPgBouncerRead(status, newest, manyAddresses, pools, judged);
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
    /// #12274: a server's volumes. A target with a storage signal in <see cref="StorageSignalLookback"/> is managed and read from
    /// signals (no percent when <c>MaxAllocatedStorage</c> is stored, since the size is then a growing ceiling). Others use the newest
    /// <c>pg_host_stats</c> row, and without one a missing extension or grant is <see cref="PostgresReadStatus.Precondition"/>,
    /// otherwise <see cref="PostgresReadStatus.NoSample"/>.
    /// </summary>
    public async Task<PostgresStorageRead> GetStorageAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        var floor = now - DarlingPgInstanceReader.ConnectionsFreshness;
        var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(_postgres, serverId, now - StorageSignalLookback, now, cancellationToken: cancellationToken);
        if (signals.Any(s => s.MetricName is "FreeStorageSpace" or "FreeLocalStorage" or "storage_free"))
        {
            /* Azure and Cloud SQL store the same metric names, so the engine kind tells them apart. */
            var isGoogle = signals.Any(s => s.MetricName == "storage_free")
                && MonitoredEngineKind.IsGooglePostgres(await DarlingSqlLimitsReader.ReadEngineKindAsync(
                    _postgres, serverId, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, cancellationToken));
            return GradeCloudStorage(signals, floor, isGoogle);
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

    /// <summary>How far apart an Azure or Cloud SQL server's free and used readings may be and still add up to its storage size.</summary>
    internal static readonly TimeSpan AzureStoragePairing = TimeSpan.FromMinutes(15);

    /// <summary>
    /// #12274: the managed volumes of a target from its newest instance signals. A <c>FreeStorageSpace</c> older than <paramref name="floorUtc"/> is no sample. The allocated size makes a percent only when it is
    /// stored, is not under the free figure, and no <c>MaxAllocatedStorage</c> is stored (storage autoscaling on: the size is a ceiling that grows, so only the GB floor is honest).
    /// </summary>
    /// <remarks>Azure, and Cloud SQL when <paramref name="isGoogle"/>: <c>storage_free</c>, with a percent only when a <c>storage_used</c> of the same source is within <see cref="AzureStoragePairing"/> of it.</remarks>
    internal static PostgresStorageRead GradeCloudStorage(IReadOnlyList<DarlingPgInstanceEventsReader.PgInstanceSignalRow> signals, DateTime floorUtc, bool isGoogle = false)
    {
        var volumes = new List<PostgresStorageVolume>();
        var sampledAt = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        DateTime? newest = null;
        foreach (var signal in signals.Where(s => s.MetricName is "FreeStorageSpace" or "FreeLocalStorage" or "storage_free" && s.MetricTimeUtc >= floorUtc))
        {
            var free = (long)signal.Value;
            newest = newest is null || signal.MetricTimeUtc > newest ? signal.MetricTimeUtc : newest;
            if (signal.MetricName == "FreeLocalStorage")
            {
                Add(new PostgresStorageVolume($"Aurora local storage ({signal.SourceId})", free, null, null, PostgresStorageSources.AuroraLocal), signal.MetricTimeUtc);
                continue;
            }

            if (signal.MetricName == "storage_free")
            {
                long? size = signals.Where(s => s.MetricName == "storage_used" && s.SourceId == signal.SourceId
                        && (s.MetricTimeUtc - signal.MetricTimeUtc).Duration() <= AzureStoragePairing && s.Value + signal.Value > 0)
                    .Select(s => (long?)(s.Value + signal.Value)).FirstOrDefault();
                Add(new PostgresStorageVolume(
                    $"{(isGoogle ? "Cloud SQL" : "Azure")} storage ({signal.SourceId})", free, size, size is { } whole ? (double)free / whole * 100 : null,
                    isGoogle ? PostgresStorageSources.CloudSql : PostgresStorageSources.Azure), signal.MetricTimeUtc);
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

            Add(new PostgresStorageVolume(
                $"RDS storage ({signal.SourceId})", free, total, total is { } t ? (double)free / t * 100 : null, PostgresStorageSources.Rds), signal.MetricTimeUtc);
        }

        void Add(PostgresStorageVolume volume, DateTime at)
        {
            volumes.Add(volume);
            sampledAt[volume.Volume] = at;
        }

        return volumes.Count == 0
            ? new PostgresStorageRead(PostgresReadStatus.NoSample, null, [])
            : new PostgresStorageRead(PostgresReadStatus.Ok, newest, volumes) { SampledAtUtc = sampledAt };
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
    /// part of the answer, so rows that land later at the same time are read too.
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
