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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>collect.pg_log_events</c> (#3601) for <c>get_pg_log_events</c>, the Viewer's log-events panel and
/// <c>get_pg_autovacuum_health</c>'s run history (#3603).
/// <para>Dedupes on <c>raw_line_hash</c> like <see cref="DarlingPgDeadlockReader"/> (<c>pg_read_file</c> re-reads an
/// overlapping tail), taking the earliest sighting.</para>
/// <para>Windowed on <c>occurred_at</c>, with <c>collection_time</c> bounded too so older chunks are excluded.</para>
/// <para>#3594, #3613: the tool fetches one row past <c>LIMIT</c> to see truncation, and <c>window_total</c> counts
/// before it. Text columns are read for the page's rows only (#10110).</para>
/// </summary>
public static class DarlingPgLogEventReader
{
    public readonly record struct PgLogEventRow(
        DateTime OccurredAtUtc,
        string Family,
        string Severity,
        string? SqlState,
        string? DatabaseName,
        string? UserName,
        string? ApplicationName,
        int? Pid,
        string Message,
        string? Detail,
        string? Context,
        int TimesSeen,
        PgLogEventMetricsRow Metrics,
        string? ClientAddress = null);

    /// <summary>
    /// The V130 columns (#3602, #3603), as the collector wrote them: null on a family that has none, and on a row stored under V129. The tool
    /// publishes each only when non-null.
    /// </summary>
    public readonly record struct PgLogEventMetricsRow(
        string? RelationName,
        long? Bytes,
        long? DurationMs,
        long? PagesRemoved,
        long? PagesRemaining,
        long? TuplesRemoved,
        long? TuplesRemaining,
        long? BufferHits,
        long? BufferMisses,
        long? BufferDirtied,
        long? WalRecords,
        long? WalBytes,
        bool? IsAnalyze);

    /// <summary>The rows plus the window's distinct-event count under the same filters.</summary>
    public readonly record struct PgLogEventsPage(IReadOnlyList<PgLogEventRow> Rows, int WindowTotal);

    /// <summary>
    /// One completed autovacuum or autoanalyze run (#3603), for the <c>recent_runs</c> block of <c>get_pg_autovacuum_health</c>: the cost of a run
    /// beside the catalog's "did it run".
    /// </summary>
    public readonly record struct PgAutovacuumRunRow(
        DateTime OccurredAtUtc,
        string? DatabaseName,
        string RelationName,
        bool IsAnalyze,
        long? DurationMs,
        long? PagesRemoved,
        long? PagesRemaining,
        long? TuplesRemoved,
        long? TuplesRemaining,
        long? BufferHits,
        long? BufferMisses,
        long? BufferDirtied,
        long? WalRecords,
        long? WalBytes);

    /// <summary>
    /// The seriousness ranking, as SQL. MUST agree with <c>PgLogEntry.RankOf</c> (pinned by test), which turns the caller's <c>min_severity</c>
    /// label into the rank this CASE is compared against. Seriousness order, not <c>log_min_messages</c>' order, where LOG ranks above ERROR.
    /// </summary>
    public const string SeverityRankSql = """
        CASE e.severity
            WHEN 'PANIC'   THEN 6
            WHEN 'FATAL'   THEN 5
            WHEN 'ERROR'   THEN 4
            WHEN 'WARNING' THEN 3
            WHEN 'NOTICE'  THEN 2
            WHEN 'INFO'    THEN 1
            WHEN 'LOG'     THEN 1
            ELSE 0
        END
        """;

    /// <summary>
    /// Events in the window, newest first, one row per distinct event, optionally one family and at least
    /// one severity. <c>$4</c> is the family or NULL for all; <c>$5</c> is the minimum rank (0 for all); <c>$7</c>-<c>$10</c> are the exact
    /// database, user, application and SQLSTATE, or NULL for all (#12817).
    /// </summary>
    public static readonly string EventsSql = $$"""
        WITH sightings AS (
            /* Keys only (#10110): the dedupe, the sightings count and the newest-first order run over the hash and the two times, never over the
               message, detail and context text, so a wide window is held as narrow rows. The first sighting of an entry is its earliest collection. */
            SELECT DISTINCT ON (e.raw_line_hash)
                e.raw_line_hash,
                e.collection_time,
                e.occurred_at,
                /* Sightings of the SAME entry, never a count of events -- see the class remarks. Evaluated
                   before DISTINCT ON, so it counts every sighting the distinct then collapses. */
                COUNT(*) OVER (PARTITION BY e.raw_line_hash)::int AS times_seen,
                (e.client_address IS NULL) AS no_client
            FROM pg_log_events AS e
            WHERE e.server_id = $1
            AND   e.occurred_at > $2
            AND   e.occurred_at <= $3
            AND   e.collection_time >= $2
            AND   e.raw_line_hash IS NOT NULL
            AND   ($4::text IS NULL OR e.family = $4)
            AND   {{SeverityRankSql}} >= $5
            AND   ($7::text IS NULL OR e.database_name = $7)
            AND   ($8::text IS NULL OR e.user_name = $8)
            AND   ($9::text IS NULL OR e.application_name = $9)
            AND   ($10::text IS NULL OR e.sqlstate = $10)
            AND   ($11::text IS NULL OR $11 = '{{PgLogFilters.NoClient}}' OR e.client_address = $11)
            /* #12817: of two copies of one event, the one that has a client address wins. */
            ORDER BY e.raw_line_hash, (e.client_address IS NULL), e.collection_time
        ),
        /* "No address" is decided after the dedupe: an event with one copy that has an address has one. */
        first_sightings AS MATERIALIZED (
            SELECT s.raw_line_hash, s.collection_time, s.occurred_at, s.times_seen
            FROM sightings AS s
            WHERE $11 IS DISTINCT FROM '{{PgLogFilters.NoClient}}' OR s.no_client
        ),
        page AS (
            SELECT f.raw_line_hash, f.collection_time, f.occurred_at, f.times_seen
            FROM first_sightings AS f
            ORDER BY f.occurred_at DESC
            LIMIT $6
        ),
        distinct_events AS (
            SELECT DISTINCT ON (e.raw_line_hash)
                e.occurred_at,
                e.family,
                e.severity,
                e.sqlstate,
                e.database_name,
                e.user_name,
                e.application_name,
                e.pid,
                e.message,
                e.detail,
                e.context,
                e.statement_fingerprint,
                e.raw_line_hash,
                p.times_seen,
                /* V130 (#3602, #3603): the family's numbers, null wherever the family has none. */
                e.relation_name,
                e.bytes,
                e.duration_ms,
                e.pages_removed,
                e.pages_remaining,
                e.tuples_removed,
                e.tuples_remaining,
                e.buffer_hits,
                e.buffer_misses,
                e.buffer_dirtied,
                e.wal_records,
                e.wal_bytes,
                e.is_analyze,
                e.client_address
            FROM page AS p
            JOIN pg_log_events AS e
              ON  e.server_id = $1
              AND e.raw_line_hash = p.raw_line_hash
              AND e.collection_time = p.collection_time
              AND e.collection_time >= $2
            ORDER BY e.raw_line_hash, (e.client_address IS NULL)
        )
        SELECT
            d.occurred_at,
            d.family,
            d.severity,
            d.sqlstate,
            d.database_name,
            d.user_name,
            d.application_name,
            d.pid,
            d.message,
            d.detail,
            d.context,
            /* statement_fingerprint and raw_line_hash stay inside the store (#3996, #4004): keyed identities the
               reads dedupe on above, never a column any surface returns, so the page does not carry them. */
            d.times_seen,
            /* The window's distinct-event count under the SAME filters, on the SAME statement: after the
               distinct, before the limit. The page is what LIMIT admits; this is what it was cut from. It is a
               count of the keys, so no row of the page's wide text is held to know it (#10110). */
            (SELECT COUNT(*) FROM first_sightings)::int AS window_total,
            d.relation_name,
            d.bytes,
            d.duration_ms,
            d.pages_removed,
            d.pages_remaining,
            d.tuples_removed,
            d.tuples_remaining,
            d.buffer_hits,
            d.buffer_misses,
            d.buffer_dirtied,
            d.wal_records,
            d.wal_bytes,
            d.is_analyze,
            d.client_address
        FROM distinct_events AS d
        ORDER BY d.occurred_at DESC
        LIMIT $6
        """;

    /// <summary>
    /// The completed autovacuum or autoanalyze runs in the window for the relations named, newest first, one row per distinct run (#3603).
    /// <c>$4</c> is the relation list (<c>schema.table</c>, matched exactly against <c>relation_name</c>). <c>$5</c> caps the rows PER RELATION after the
    /// dedupe and ordering, so a table that ran two hundred times does not starve the others. Same chunk-excluding <c>collection_time</c> bound and dedupe as the events read.
    /// <c>$6</c> true keeps only vacuum runs, ahead of the per-relation cap (#12362: the advice ranks vacuum runs, so analyze runs do not use up the cap). A null <c>is_analyze</c> is a vacuum run, as the row reader says.
    /// </summary>
    public const string AutovacuumRunsSql = """
        WITH distinct_runs AS (
            SELECT DISTINCT ON (e.raw_line_hash)
                e.occurred_at,
                e.database_name,
                e.relation_name,
                e.is_analyze,
                e.duration_ms,
                e.pages_removed,
                e.pages_remaining,
                e.tuples_removed,
                e.tuples_remaining,
                e.buffer_hits,
                e.buffer_misses,
                e.buffer_dirtied,
                e.wal_records,
                e.wal_bytes
            FROM pg_log_events AS e
            WHERE e.server_id = $1
            AND   e.occurred_at > $2
            AND   e.occurred_at <= $3
            AND   e.collection_time >= $2
            AND   e.family = 'autovacuum'
            AND   e.relation_name = ANY($4::text[])
            AND   (NOT $6::boolean OR coalesce(e.is_analyze, false) = false)
            AND   e.raw_line_hash IS NOT NULL
            ORDER BY e.raw_line_hash, e.collection_time
        ),
        ranked AS (
            SELECT
                r.*,
                ROW_NUMBER() OVER (PARTITION BY r.database_name, r.relation_name ORDER BY r.occurred_at DESC) AS rn
            FROM distinct_runs AS r
        )
        SELECT
            occurred_at,
            database_name,
            relation_name,
            is_analyze,
            duration_ms,
            pages_removed,
            pages_remaining,
            tuples_removed,
            tuples_remaining,
            buffer_hits,
            buffer_misses,
            buffer_dirtied,
            wal_records,
            wal_bytes
        FROM ranked
        WHERE rn <= $5
        ORDER BY relation_name, occurred_at DESC
        """;

    public static Task<IReadOnlyList<PgAutovacuumRunRow>> GetAutovacuumRunsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        IReadOnlyList<string> relationNames,
        int runsPerRelation,
        CancellationToken cancellationToken = default) =>
        ReadAutovacuumRunsAsync(dataSource, serverId, startUtc, endUtc, relationNames, runsPerRelation, vacuumOnly: false, cancellationToken);

    /// <summary>The same read as <see cref="GetAutovacuumRunsAsync"/> with the analyze runs left out before the per-relation cap (#12362).</summary>
    public static Task<IReadOnlyList<PgAutovacuumRunRow>> GetAutovacuumVacuumRunsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        IReadOnlyList<string> relationNames,
        int runsPerRelation,
        CancellationToken cancellationToken = default) =>
        ReadAutovacuumRunsAsync(dataSource, serverId, startUtc, endUtc, relationNames, runsPerRelation, vacuumOnly: true, cancellationToken);

    private static async Task<IReadOnlyList<PgAutovacuumRunRow>> ReadAutovacuumRunsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        IReadOnlyList<string> relationNames,
        int runsPerRelation,
        bool vacuumOnly,
        CancellationToken cancellationToken)
    {
        var rows = new List<PgAutovacuumRunRow>();

        if (relationNames.Count == 0)
        {
            return rows;
        }

        await using var command = dataSource.CreateCommand(AutovacuumRunsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter<string[]>
        {
            TypedValue = relationNames.ToArray(),
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
        });
        command.Parameters.AddWithValue(runsPerRelation);
        command.Parameters.AddWithValue(vacuumOnly);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgAutovacuumRunRow(
                OccurredAtUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                DatabaseName: reader.IsDBNull(1) ? null : reader.GetString(1),
                RelationName: reader.GetString(2),
                /* A V129-era autovacuum row has a null is_analyze; the header said "vacuum" or "analyze" but
                   nothing lifted it. Read as vacuum — the commoner run and the one the health read's
                   cost question is about — rather than dropped, so the count of runs stays honest. */
                IsAnalyze: !reader.IsDBNull(3) && reader.GetBoolean(3),
                DurationMs: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                PagesRemoved: reader.IsDBNull(5) ? null : reader.GetInt64(5),
                PagesRemaining: reader.IsDBNull(6) ? null : reader.GetInt64(6),
                TuplesRemoved: reader.IsDBNull(7) ? null : reader.GetInt64(7),
                TuplesRemaining: reader.IsDBNull(8) ? null : reader.GetInt64(8),
                BufferHits: reader.IsDBNull(9) ? null : reader.GetInt64(9),
                BufferMisses: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                BufferDirtied: reader.IsDBNull(11) ? null : reader.GetInt64(11),
                WalRecords: reader.IsDBNull(12) ? null : reader.GetInt64(12),
                WalBytes: reader.IsDBNull(13) ? null : reader.GetInt64(13)));
        }

        return rows;
    }

    public static Task<PgLogEventsPage> GetEventsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        string? family,
        int minSeverityRank,
        int limit,
        CancellationToken cancellationToken = default) =>
        GetEventsAsync(dataSource, serverId, startUtc, endUtc, family, minSeverityRank, limit, default(PgLogFilters), cancellationToken);

    /// <summary>The same read under the exact-match filters the log summary takes (#12817).</summary>
    public static async Task<PgLogEventsPage> GetEventsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        string? family,
        int minSeverityRank,
        int limit,
        PgLogFilters filters,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgLogEventRow>();
        var windowTotal = 0;

        await using var command = dataSource.CreateCommand(EventsSql);
        /* The MCP-read regime's deadline (#2874), chosen rather than inherited — every reader in this project
           sets one, and StorageCommandTimeoutTests sweeps for the one that does not. */
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter<string?>
        {
            TypedValue = string.IsNullOrWhiteSpace(family) ? null : family,
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text,
        });
        command.Parameters.AddWithValue(minSeverityRank);
        command.Parameters.AddWithValue(limit);
        PgLogFilters.Add(command.Parameters, filters.Database);
        PgLogFilters.Add(command.Parameters, filters.User);
        PgLogFilters.Add(command.Parameters, filters.Application);
        PgLogFilters.Add(command.Parameters, filters.SqlState);
        PgLogFilters.Add(command.Parameters, filters.Client);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            /* Read ahead of the row: the stored SQLSTATE keys which of the row's fields carry row values in
               PostgreSQL's own formats, so a row stored under the earlier rules is brought to these on the way out. */
            var sqlState = reader.IsDBNull(3) ? null : reader.GetString(3);
            rows.Add(new PgLogEventRow(
                OccurredAtUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                Family: reader.IsDBNull(1) ? PerformanceMonitor.Collectors.PgLogFamilies.Other : reader.GetString(1),
                Severity: reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                SqlState: sqlState,
                DatabaseName: reader.IsDBNull(4) ? null : reader.GetString(4),
                UserName: reader.IsDBNull(5) ? null : reader.GetString(5),
                ApplicationName: reader.IsDBNull(6) ? null : reader.GetString(6),
                Pid: reader.IsDBNull(7) ? null : reader.GetInt32(7),
                /* #3920, #3944: PgLogEvent.From normalized the SQL in these on the way in, and they are brought to
                   this build's rules again on the way out. Rows an earlier build stored kept the SQL shapes this one
                   added (a remote command, a portal's or a STRICT row count's parameters, an auto_explain plan) with
                   prose masking only, bare numbers included. The three functions are idempotent and leave prose as
                   written, so a newer row comes back unchanged, and the 30-day retention ages the older ones out. A
                   stored DETAIL carries no proof it is whole, so a deadlock report is read the fail-closed way (#3996's
                   review); a row this build wrote reads the same, because its withheld queries read to their end. */
                Message: PerformanceMonitor.Collectors.PgLogTextRedactor.RedactMessage(reader.IsDBNull(8) ? string.Empty : reader.GetString(8), sqlState: sqlState) ?? string.Empty,
                Detail: reader.IsDBNull(9) ? null : PerformanceMonitor.Collectors.PgLogTextRedactor.RedactDetail(reader.GetString(9), sqlState: sqlState),
                Context: reader.IsDBNull(10) ? null : PerformanceMonitor.Collectors.PgLogTextRedactor.RedactContext(reader.GetString(10)),
                TimesSeen: reader.GetInt32(11),
                Metrics: new PgLogEventMetricsRow(
                    RelationName: reader.IsDBNull(13) ? null : reader.GetString(13),
                    Bytes: reader.IsDBNull(14) ? null : reader.GetInt64(14),
                    DurationMs: reader.IsDBNull(15) ? null : reader.GetInt64(15),
                    PagesRemoved: reader.IsDBNull(16) ? null : reader.GetInt64(16),
                    PagesRemaining: reader.IsDBNull(17) ? null : reader.GetInt64(17),
                    TuplesRemoved: reader.IsDBNull(18) ? null : reader.GetInt64(18),
                    TuplesRemaining: reader.IsDBNull(19) ? null : reader.GetInt64(19),
                    BufferHits: reader.IsDBNull(20) ? null : reader.GetInt64(20),
                    BufferMisses: reader.IsDBNull(21) ? null : reader.GetInt64(21),
                    BufferDirtied: reader.IsDBNull(22) ? null : reader.GetInt64(22),
                    WalRecords: reader.IsDBNull(23) ? null : reader.GetInt64(23),
                    WalBytes: reader.IsDBNull(24) ? null : reader.GetInt64(24),
                    IsAnalyze: reader.IsDBNull(25) ? null : reader.GetBoolean(25)),
                ClientAddress: reader.IsDBNull(26) ? null : reader.GetString(26)));

            windowTotal = reader.GetInt32(12);
        }

        return new PgLogEventsPage(rows, windowTotal);
    }
}
