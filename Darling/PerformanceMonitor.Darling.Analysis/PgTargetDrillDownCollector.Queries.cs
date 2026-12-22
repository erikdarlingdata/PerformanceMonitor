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
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetDrillDownCollector
{
    /// <summary>
    /// How much of the normalised statement text the drill-down carries. The PostgreSQL text is already normalised at capture (literals
    /// replaced by placeholders, whitespace collapsed), so no privacy cut is needed and the cap is the finding row's size.
    /// </summary>
    internal const int StatementTextCap = 2000;

    /// <summary>How many temp-writing statements a spill-rooted finding carries — the offenders, not the
    /// catalogue; <c>get_pg_top_queries</c> is one call away for the rest.</summary>
    internal const int TempSpillStatementCap = 5;

    /// <summary>
    /// The top temp-block writers in the window for a <c>PG_TEMP_SPILL</c> root: $1 server_id, $2/$3 window (naive UTC), $4 row cap.
    /// The reader cuts the text to <see cref="StatementTextCap"/> (#5320). <c>temp_blks_written</c> is a lifetime counter, differenced
    /// inside the window. Written and read back means a sort or hash overflowed, only written means a materialize.
    /// <para>Text is <c>pg_statement_text</c>'s, never live SQL, NULL when not captured. It is joined after the cap (#8054) on the
    /// list's own grain, so the join cannot multiply rows.</para>
    /// </summary>
    public const string PgTargetTempSpillStatementsSql = @"
WITH stmt_series AS (
    SELECT
        queryid,
        database_id,
        delta_calls,
        delta_total_exec_time_ms,
        GREATEST(temp_blks_written - LAG(temp_blks_written) OVER identity, 0) AS d_temp_blks_written,
        GREATEST(temp_blks_read    - LAG(temp_blks_read)    OVER identity, 0) AS d_temp_blks_read
    FROM pg_statement_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW identity AS (
        PARTITION BY queryid, database_id, user_id, toplevel
        ORDER BY collection_time
    )
),
/* #8054: the ranked offenders, every figure but the text. The text is joined onto these rows below, after the
   ORDER BY and the LIMIT, so the store is read once per returned row and never per sample. */
ranked AS (
    SELECT
        s.queryid,
        CAST(COALESCE(SUM(s.d_temp_blks_written), 0) AS bigint)      AS temp_blks_written,
        CAST(COALESCE(SUM(s.d_temp_blks_read), 0) AS bigint)         AS temp_blks_read,
        CAST(COALESCE(SUM(s.delta_calls), 0) AS bigint)              AS calls,
        CAST(COALESCE(SUM(s.delta_total_exec_time_ms), 0) AS bigint) AS total_exec_ms,
        COUNT(DISTINCT s.database_id)                                AS database_count
    FROM stmt_series AS s
    GROUP BY s.queryid
    HAVING SUM(s.d_temp_blks_written) > 0
    ORDER BY SUM(s.d_temp_blks_written) DESC
    LIMIT $4
)
SELECT
    r.queryid,
    r.temp_blks_written,
    r.temp_blks_read,
    r.calls,
    r.total_exec_ms,
    r.database_count,
    t.query_text                                                 AS query_text,
    hashtext(t.query_text)                                       AS text_hash
FROM ranked AS r
LEFT JOIN pg_statement_text AS t
       ON  t.server_id = $1
       AND t.queryid = r.queryid
ORDER BY r.temp_blks_written DESC
LIMIT $4";

    /// <summary>
    /// One statement's window for a <c>PG_BAD_ACTOR_&lt;queryid&gt;</c> fact: deltas, block figures, per-database breakdown, text and hash.
    /// $1 server_id, $2/$3 window (naive UTC), $4 queryid. The reader cuts the text to <see cref="StatementTextCap"/> (#5320).
    /// <para>Differencing matches <c>DarlingPgStatementReader.PgTopQueriesSql</c> (#7909), so figures agree with <c>get_pg_top_queries</c>:
    /// block and WAL counters seed each series from its latest row before the window
    /// (<see cref="DarlingPgStatementReader.SeedLookbackSql"/>), and seed rows are dropped before aggregating. A sample with
    /// <c>delta_calls = calls</c> counts its cumulative figure, one with <c>delta_calls = 0</c> counts nothing.
    /// <c>database_id</c> OIDs are listed, not summed away, as an OID is reused (#3540).</para>
    /// <para><c>wal_bytes</c> is NULL when no statement in the window has WAL above zero (#12244), asked over every statement, where
    /// <c>get_pg_top_queries</c> asks only its ranked ones.</para>
    /// <para>Text is normalised, never live SQL. Its <c>hashtext()</c> and <c>first_seen</c> survive the <c>queryid</c> re-key of a major
    /// upgrade.</para>
    /// </summary>
    public const string PgTargetBadActorDetailSql = @"
WITH in_window AS (
    SELECT
        queryid,
        database_id,
        user_id,
        toplevel,
        collection_time,
        calls,
        delta_calls,
        delta_total_exec_time_ms,
        delta_rows,
        max_exec_time_ms,
        shared_blks_hit,
        shared_blks_read,
        temp_blks_read,
        temp_blks_written,
        wal_bytes
    FROM pg_statement_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   queryid = $4
),
/* #7909: each series' latest stored row before the window, the baseline the first in-window sample's block and WAL
   increments are taken against: the seed PgTopQueriesSql reads, bounded to DarlingPgStatementReader.SeedLookbackSql
   before the window start and filtered to this statement's series the window holds, never the series' whole history. */
seed AS (
    SELECT DISTINCT ON (p.queryid, p.database_id, p.user_id, p.toplevel)
        p.queryid,
        p.database_id,
        p.user_id,
        p.toplevel,
        p.collection_time,
        p.calls,
        p.delta_calls,
        p.delta_total_exec_time_ms,
        p.delta_rows,
        p.max_exec_time_ms,
        p.shared_blks_hit,
        p.shared_blks_read,
        p.temp_blks_read,
        p.temp_blks_written,
        p.wal_bytes
    FROM pg_statement_stats AS p
    WHERE p.server_id = $1
    AND   p.collection_time < $2
    AND   p.collection_time >= $2 - " + DarlingPgStatementReader.SeedLookbackSql + @"
    AND   p.queryid = $4
    AND   EXISTS (SELECT 1
                  FROM in_window AS w
                  WHERE w.queryid = p.queryid
                  AND   w.database_id = p.database_id
                  AND   w.user_id = p.user_id
                  AND   w.toplevel = p.toplevel)
    ORDER BY p.queryid, p.database_id, p.user_id, p.toplevel, p.collection_time DESC
),
differenced AS (
    SELECT
        queryid,
        database_id,
        collection_time,
        delta_calls,
        delta_total_exec_time_ms,
        delta_rows,
        max_exec_time_ms,
        /* #7909: the increment follows how the collector classified the sample's interval, as PgTopQueriesSql reads it.
           delta_calls equal to calls is a first sighting or a reset the collector could date, credited with the entry's
           whole accrual, so the block figure is the cumulative value. delta_calls of 0 is an interval it could not
           measure, and the block figure is 0 beside it. Otherwise the increment is the difference from the series'
           previous row, the seed row for the first in-window sample, clamped at 0. */
        CASE WHEN delta_calls = calls THEN shared_blks_hit   WHEN delta_calls = 0 THEN 0 ELSE GREATEST(shared_blks_hit   - LAG(shared_blks_hit)   OVER identity, 0) END AS d_shared_blks_hit,
        CASE WHEN delta_calls = calls THEN shared_blks_read  WHEN delta_calls = 0 THEN 0 ELSE GREATEST(shared_blks_read  - LAG(shared_blks_read)  OVER identity, 0) END AS d_shared_blks_read,
        CASE WHEN delta_calls = calls THEN temp_blks_read    WHEN delta_calls = 0 THEN 0 ELSE GREATEST(temp_blks_read    - LAG(temp_blks_read)    OVER identity, 0) END AS d_temp_blks_read,
        CASE WHEN delta_calls = calls THEN temp_blks_written WHEN delta_calls = 0 THEN 0 ELSE GREATEST(temp_blks_written - LAG(temp_blks_written) OVER identity, 0) END AS d_temp_blks_written,
        wal_bytes                                                                                                                                    AS raw_wal_bytes,
        CASE WHEN delta_calls = calls THEN wal_bytes         WHEN delta_calls = 0 THEN 0 ELSE GREATEST(wal_bytes         - LAG(wal_bytes)         OVER identity, 0) END AS d_wal_bytes
    FROM (SELECT * FROM in_window UNION ALL SELECT * FROM seed) AS samples
    WINDOW identity AS (
        PARTITION BY queryid, database_id, user_id, toplevel
        ORDER BY collection_time
    )
),
/* #12244: the flag WalBytesWindowSql reads. The probe is server-wide, not limited to this queryid: it ends at the first row with a WAL figure above zero,
   and on a server with none (stored zeros, read as NULL) it reads the server's statement rows of the window. */
wal_signal AS (
    SELECT EXISTS (SELECT 1
                   FROM pg_statement_stats
                   WHERE server_id = $1
                   AND   collection_time >= $2
                   AND   collection_time <= $3
                   AND   " + DarlingPgStatementReader.WalReportedRowSql + @") AS window_reports_wal
),
/* The seed rows are the baseline for the first in-window sample and are not samples of the window. */
stmt_series AS (
    SELECT *
    FROM differenced
    WHERE collection_time >= $2
),
per_database AS (
    SELECT
        database_id,
        CAST(COALESCE(SUM(delta_calls), 0) AS bigint)              AS calls,
        CAST(COALESCE(SUM(delta_total_exec_time_ms), 0) AS bigint) AS total_exec_ms
    FROM stmt_series
    GROUP BY database_id
)
SELECT
    CAST(COALESCE(SUM(s.delta_calls), 0) AS bigint)              AS calls,
    CAST(COALESCE(SUM(s.delta_total_exec_time_ms), 0) AS bigint) AS total_exec_ms,
    CAST(COALESCE(SUM(s.delta_rows), 0) AS bigint)               AS rows_returned,
    MAX(s.max_exec_time_ms)                                      AS max_exec_ms,
    CAST(COALESCE(SUM(s.d_shared_blks_hit), 0) AS bigint)        AS shared_blks_hit,
    CAST(COALESCE(SUM(s.d_shared_blks_read), 0) AS bigint)       AS shared_blks_read,
    CAST(COALESCE(SUM(s.d_temp_blks_read), 0) AS bigint)         AS temp_blks_read,
    CAST(COALESCE(SUM(s.d_temp_blks_written), 0) AS bigint)      AS temp_blks_written,
    " + DarlingPgStatementReader.WalBytesWindowSql + @" AS wal_bytes,
    COUNT(DISTINCT s.collection_time)                            AS snapshot_count,
    MIN(s.collection_time)                                       AS first_snapshot,
    MAX(s.collection_time)                                       AS last_snapshot,
    (SELECT array_agg(pd.database_id ORDER BY pd.total_exec_ms DESC) FROM per_database AS pd)   AS database_ids,
    (SELECT array_agg(pd.calls ORDER BY pd.total_exec_ms DESC) FROM per_database AS pd)         AS database_calls,
    (SELECT array_agg(pd.total_exec_ms ORDER BY pd.total_exec_ms DESC) FROM per_database AS pd) AS database_total_exec_ms,
    MAX(t.query_text)                                            AS query_text,
    hashtext(MAX(t.query_text))                                  AS text_hash,
    MAX(t.first_seen)                                            AS text_first_seen
FROM stmt_series AS s
CROSS JOIN wal_signal
LEFT JOIN pg_statement_text AS t
       ON  t.server_id = $1
       AND t.queryid = $4
HAVING COUNT(*) > 0";

    /// <summary>
    /// One detail object per <c>PG_BAD_ACTOR_*</c> key on the story path, under <c>pg_bad_actor_statements</c> keyed by fact key
    /// (<see cref="PgTargetBadActorDetailSql"/>). An unparseable key is skipped. No <c>DeSkew</c>: <c>pg_statement_stats</c> stamps
    /// <c>collection_time</c> in host UTC. A <c>PG_TEMP_SPILL</c> path adds <c>pg_temp_spill_statements</c>, omitted when empty.
    /// </summary>
    private async partial Task CollectTopStatementsAsync(AnalysisFinding finding, AnalysisContext context, HashSet<string> pathKeys)
    {
        var badActorKeys = pathKeys
            .Where(k => k.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal))
            .OrderBy(k => k, StringComparer.Ordinal)
            .ToList();

        if (badActorKeys.Count > 0)
        {
            var details = new Dictionary<string, object>(StringComparer.Ordinal);
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

            foreach (var key in badActorKeys)
            {
                if (!long.TryParse(key.AsSpan(PgTargetFactKeys.BadActorKeyPrefix.Length), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var queryId))
                    continue;

                var detail = await ReadBadActorDetailAsync(connection, context, queryId);
                if (detail is not null)
                    details[key] = detail;
            }

            if (details.Count > 0)
                finding.DrillDown!["pg_bad_actor_statements"] = details;
        }

        if (pathKeys.Contains(PgTargetFactKeys.TempSpill))
        {
            var offenders = await ReadTempSpillStatementsAsync(context);
            if (offenders.Count > 0)
                finding.DrillDown!["pg_temp_spill_statements"] = offenders;
        }
    }

    private async Task<List<object>> ReadTempSpillStatementsAsync(AnalysisContext context)
    {
        var offenders = new List<object>(TempSpillStatementCap);
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        using var cmd = new NpgsqlCommand(PgTargetTempSpillStatementsSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(TempSpillStatementCap);

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            var queryId = Convert.ToInt64(reader.GetValue(0));
            var tempBlksWritten = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1));
            var calls = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3));
            offenders.Add(new
            {
                /* A string, as get_pg_top_queries returns it and as the bad-actor detail above does. */
                queryid = queryId.ToString(CultureInfo.InvariantCulture),
                temp_blks_written = tempBlksWritten,
                /* 8 kB pages, stated in bytes so the figure sits beside the spill fact's temp_bytes on one axis. */
                temp_bytes_written = tempBlksWritten * 8192L,
                temp_blks_read = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2)),
                calls,
                total_exec_ms = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                /* Null, not 0, for a mean over no calls. */
                temp_blks_written_per_call = calls > 0 ? Math.Round((double)tempBlksWritten / calls, 2) : (double?)null,
                database_count = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                /* Null when no text has been captured for this queryid yet — never "". */
                query_text = reader.IsDBNull(6) ? null : AnalysisStatementText.Preview(reader.GetString(6), StatementTextCap),
                text_hash = reader.IsDBNull(7) ? (int?)null : Convert.ToInt32(reader.GetValue(7)),
            });
        }

        return offenders;
    }

    private async Task<object?> ReadBadActorDetailAsync(NpgsqlConnection connection, AnalysisContext context, long queryId)
    {
        using var cmd = new NpgsqlCommand(PgTargetBadActorDetailSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(queryId);

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
            return null;

        var calls = reader.IsDBNull(0) ? 0L : Convert.ToInt64(reader.GetValue(0));
        var totalExecMs = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1));
        var databaseIds = reader.IsDBNull(12) ? [] : reader.GetFieldValue<long[]>(12);
        var databaseCalls = reader.IsDBNull(13) ? [] : reader.GetFieldValue<long[]>(13);
        var databaseTotals = reader.IsDBNull(14) ? [] : reader.GetFieldValue<long[]>(14);

        return new
        {
            /* A string, as get_pg_top_queries returns it: a signed 64-bit id spread over the whole int8 range
               does not survive a JSON number decoded as a double. */
            queryid = queryId.ToString(CultureInfo.InvariantCulture),
            calls,
            total_exec_ms = totalExecMs,
            /* Null, not 0, for a mean over no calls. */
            mean_exec_ms = calls > 0 ? Math.Round((double)totalExecMs / calls, 2) : (double?)null,
            max_exec_ms = reader.IsDBNull(3) ? (double?)null : Math.Round(Convert.ToDouble(reader.GetValue(3)), 2),
            rows_returned = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2)),
            shared_blks_hit = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
            shared_blks_read = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
            temp_blks_read = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6)),
            temp_blks_written = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)),
            /* Null, not 0, when the target never reported WAL (#6836) or no statement of the window carries any (#12244): a zero here reads as a measurement. */
            wal_bytes = reader.IsDBNull(8) ? (long?)null : Convert.ToInt64(reader.GetValue(8)),
            snapshot_count = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
            first_snapshot = reader.IsDBNull(10) ? null : reader.GetDateTime(10).ToString("o", CultureInfo.InvariantCulture),
            last_snapshot = reader.IsDBNull(11) ? null : reader.GetDateTime(11).ToString("o", CultureInfo.InvariantCulture),
            /* One entry per database OID the shape ran against, heaviest first — the collector's key, as written. */
            databases = databaseIds.Select((id, i) => new
            {
                database_id = id,
                calls = i < databaseCalls.Length ? databaseCalls[i] : 0L,
                total_exec_ms = i < databaseTotals.Length ? databaseTotals[i] : 0L,
            }).ToList(),
            /* Null when no text has been captured for this queryid yet — never "". */
            query_text = reader.IsDBNull(15) ? null : AnalysisStatementText.Preview(reader.GetString(15), StatementTextCap),
            text_hash = reader.IsDBNull(16) ? (int?)null : Convert.ToInt32(reader.GetValue(16)),
            text_first_seen = reader.IsDBNull(17) ? null : reader.GetDateTime(17).ToString("o", CultureInfo.InvariantCulture),
            queryid_note = "queryid is stable within a PostgreSQL major and re-keyed by a major upgrade or a compute_query_id change; text_hash is the hash of the normalised text and is how the same statement is recognised across that re-key.",
        };
    }
}
