/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads per-index usage (<c>pg_index_usage_stats</c>), ranked by the size of an index nothing is scanning.
/// </summary>
public static class DarlingPgIndexUsageReader
{
    public sealed record PgIndexUsageRow(
        string? DatabaseName,
        string? SchemaName,
        string? TableName,
        string? IndexName,
        DateTime MeasuredAt,
        long TotalScans,
        long? ScansInWindow,
        long TuplesRead,
        long TuplesFetched,
        long BlocksRead,
        long BlocksHit,
        long IndexBytes,
        long TableBytes,
        bool IsUnique,
        bool IsPrimaryKey,
        bool IsValid,
        bool IsReady,
        bool IsReplicaIdentity,
        bool IsPartial,
        bool IsExpression,
        bool SupportsConstraint,
        string? IndexMethod,
        int ColumnCount,
        string? IndexDefinition,
        DateTime? LastScan,
        DateTime? StatsReset,
        DateTime FirstSeenAt,
        int SampleCount,
        bool StatsWereResetInWindow,
        bool IsUnscannedCandidate = false);

    /// <summary>
    /// Below this many samples the read has not watched the index long enough to say anything about disuse. Two is the floor: the
    /// minimum at which <c>scans_in_window</c> is a difference rather than a single reading.
    /// </summary>
    public const int MinimumSamplesForADisuseClaim = 2;

    /// <summary>
    /// The two per-index sets both the page and the whole-window tally read (#7575): the latest sample, and the earliest sample with the
    /// sample count and its counter-fell flag, over the same server and window. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string WindowCtesSql = """
        WITH latest AS (
            SELECT DISTINCT ON (database_name, schema_name, table_name, index_name)
                database_name, schema_name, table_name, index_name, collection_time,
                index_scans, tuples_read, tuples_fetched, blocks_read, blocks_hit,
                index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
                is_replica_identity, is_partial, is_expression, supports_constraint,
                index_method, column_count, index_definition, last_scan, stats_reset
            FROM pg_index_usage_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            ORDER BY database_name, schema_name, table_name, index_name, collection_time DESC
        ),
        earliest AS (
            /* The earliest reading per index AND the whole window's sample count and counter_fell (#7456), in ONE set, so the page
               and the tally join two sets and not three (#7575). A third set joined on top of an under-estimated first join was run
               once per index by the planner: 150 seconds for 3,000 indexes.

               counter_fell: this index's scan counter was LOWER than the sample before it. Crash recovery and an immediate shutdown
               discard every statistics counter without touching pg_stat_database.stats_reset (it stays NULL on a database never
               reset by hand), so the timestamp comparison cannot see them; the counter itself can. LAG per index, so a fall in the
               middle of the window shows even when the counter climbed back past its old value before the last sample. */
            SELECT DISTINCT ON (database_name, schema_name, table_name, index_name)
                database_name, schema_name, table_name, index_name,
                index_scans AS first_scans,
                stats_reset AS first_stats_reset,
                collection_time AS first_seen_at,
                count(*) OVER (PARTITION BY database_name, schema_name, table_name, index_name) AS sample_count,
                COALESCE(bool_or(fell) OVER (PARTITION BY database_name, schema_name, table_name, index_name), false) AS counter_fell
            FROM (
                SELECT database_name, schema_name, table_name, index_name, index_scans, stats_reset, collection_time,
                       index_scans < LAG(index_scans) OVER (
                           PARTITION BY database_name, schema_name, table_name, index_name
                           ORDER BY collection_time) AS fell
                FROM pg_index_usage_stats
                WHERE server_id = $1
                AND   collection_time >= $2
                AND   collection_time <= $3
            ) AS ordered
            ORDER BY database_name, schema_name, table_name, index_name, collection_time ASC
        )
        """;

    /// <summary>
    /// The join of the two sets, one row per index. Aliases <c>l</c> and <c>e</c>. The IS NOT DISTINCT FROM lines say what
    /// matches (a NULL name matches a NULL name); the COALESCE equalities beside them change no row but give the planner a key it can
    /// HASH or MERGE (#7575). IS NOT DISTINCT FROM alone cannot be hashed or merged, and the planner priced the join at one row, so a
    /// third set joined after it ran as a nested loop that re-ran its aggregate once per index: 150 seconds for 3,000 indexes, past the
    /// read's deadline. There are two sets now, joined once, so no plan can repeat a set per row. A real name is never the empty
    /// string (PostgreSQL rejects a zero-length identifier), so the COALESCE default cannot equal a real value, and the IS NOT DISTINCT
    /// FROM lines stay beside it: the two conditions together match exactly the rows the IS NOT DISTINCT FROM lines alone matched.
    /// </summary>
    public const string WindowJoinSql = """
        FROM latest AS l
        JOIN earliest AS e
          ON  e.database_name IS NOT DISTINCT FROM l.database_name
          AND e.schema_name   IS NOT DISTINCT FROM l.schema_name
          AND e.table_name    IS NOT DISTINCT FROM l.table_name
          AND e.index_name    IS NOT DISTINCT FROM l.index_name
          AND COALESCE(e.database_name, '') = COALESCE(l.database_name, '')
          AND COALESCE(e.schema_name, '') = COALESCE(l.schema_name, '')
          AND COALESCE(e.table_name, '') = COALESCE(l.table_name, '')
          AND COALESCE(e.index_name, '') = COALESCE(l.index_name, '')
        """;

    /// <summary>
    /// A reset inside the window, over the <c>l</c> and <c>e</c> aliases. IS DISTINCT FROM, not &lt;&gt;, because stats_reset is NULL
    /// until a database's statistics are reset for the first time: the first reset a database ever has moves the column NULL -> timestamp,
    /// and &lt;&gt; would evaluate to NULL and miss precisely the case the counters also cannot see. The flag is also set when the index's
    /// own counter fell between two samples (#7456).
    /// </summary>
    public const string StatsResetConditionSql = "(l.stats_reset IS DISTINCT FROM e.first_stats_reset OR e.counter_fell)";

    /// <summary>
    /// The unscanned rule as SQL, the one copy the page's classing and the whole-window tiles both splice in (#7575; the pattern of
    /// <see cref="DarlingPgTableBloatReader.UnpublishableConditionSql"/>): no scans in the window, no reset, valid, nothing structural
    /// holding it, and enough samples to claim disuse. $4 is <see cref="MinimumSamplesForADisuseClaim"/>, bound by every reader that runs this
    /// condition so the floor has one definition. A NULL maps the way the row reader maps it: valid when NULL, a blocker when
    /// <c>supports_constraint</c> is NULL, not a blocker for the other flags.
    /// </summary>
    public const string UnscannedConditionSql =
        "(GREATEST(l.index_scans - e.first_scans, 0) = 0 AND NOT " + StatsResetConditionSql
        + " AND COALESCE(l.is_valid, TRUE) AND NOT COALESCE(l.is_primary_key, FALSE) AND NOT COALESCE(l.supports_constraint, TRUE)"
        + " AND NOT COALESCE(l.is_unique, FALSE) AND NOT COALESCE(l.is_replica_identity, FALSE)"
        + " AND e.sample_count >= $4)";

    /// <summary>The invalid rule as SQL: an index whose <c>is_valid</c> is false. A NULL reads as valid, as the row reader does.</summary>
    public const string InvalidConditionSql = "NOT COALESCE(l.is_valid, TRUE)";

    /// <summary>
    /// Latest state per index, joined to that index's EARLIEST reading in the window.
    ///
    /// <para><b>Two different "unused" claims come out of this, and they are not the same claim.</b>
    /// <c>total_scans</c> is the server's own lifetime counter since its statistics were reset — the only
    /// number <c>pg_stat_user_indexes</c> can give anyone. <c>scans_in_window</c> is the difference across
    /// the stored samples, which is the more useful of the two and exists only because the store keeps
    /// history the server does not: an index with nine million lifetime scans and zero in ninety days is
    /// dead weight today, and no query against the live catalog can see that.</para>
    ///
    /// <para><c>scans_in_window</c> is <c>GREATEST(last - first, 0)</c>. The clamp is not decoration: a
    /// statistics reset inside the window makes the counter go backwards and an unclamped difference would
    /// report a NEGATIVE scan count, which would sort to the very top of a list whose whole purpose is to
    /// rank least-used first. The clamp alone would then hide the reset, so <c>stats_were_reset_in_window</c>
    /// travels beside it, taken from the server's own <c>stats_reset</c> timestamp moving between the two
    /// samples rather than inferred from the counters — a reset followed by enough scans to climb back past
    /// the old value leaves every difference positive and is invisible to the arithmetic. The timestamp is
    /// NULL before and after a crash restart, which discards the counters without recording a reset (#7456),
    /// so the flag is also set when the index's own counter fell between two consecutive samples.</para>
    ///
    /// <para><b><c>first_seen_at</c> and <c>sample_count</c> are what make the answer honest rather than
    /// confident.</b> An index created twenty minutes ago has zero scans for the same reason a genuinely
    /// dead one does, and PostgreSQL records no creation time anywhere — so the only available evidence is
    /// how long WE have been watching, which is exactly what these two columns are. The tool refuses to call
    /// anything unused on the strength of a window it has only one sample of.</para>
    ///
    /// <para>Ordered by the bytes of an index nothing scanned in the window, largest first, because the
    /// finding is the space and write cost being paid for nothing — and an index nobody has scanned is
    /// interesting in proportion to its size, not its name. Indexes that WERE scanned sort below all of
    /// them regardless of size.</para>
    ///
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 the disuse sample floor (<see cref="MinimumSamplesForADisuseClaim"/>), $5 row limit.</para>
    /// </summary>
    public const string PgIndexUsageSql = $"""
        {WindowCtesSql}
        SELECT
            l.database_name,
            l.schema_name,
            l.table_name,
            l.index_name,
            l.collection_time,
            l.index_scans                                        AS total_scans,
            /* Clamped per the reset argument above; the flag beside it says when the clamp fired for a
               reason rather than because nothing happened. */
            CASE WHEN e.sample_count >= $4 THEN GREATEST(l.index_scans - e.first_scans, 0) END AS scans_in_window,
            l.tuples_read,
            l.tuples_fetched,
            l.blocks_read,
            l.blocks_hit,
            l.index_bytes,
            l.table_bytes,
            l.is_unique,
            l.is_primary_key,
            l.is_valid,
            l.is_ready,
            l.is_replica_identity,
            l.is_partial,
            l.is_expression,
            l.supports_constraint,
            l.index_method,
            l.column_count,
            l.index_definition,
            l.last_scan,
            l.stats_reset,
            e.first_seen_at,
            e.sample_count,
            {StatsResetConditionSql} AS stats_were_reset_in_window,
            /* The page's own class of the row, from the one shared rule (#7575): the tiles tally the same condition over every index. */
            {UnscannedConditionSql} AS is_unscanned_candidate
        {WindowJoinSql}
        /* Biggest unscanned index first. An INVALID index sorts above everything: it is the one case where
           "unused" and "safe to drop" genuinely coincide (the planner will not use it, writes still
           maintain it), so it should never be pushed under the LIMIT by a larger index that is merely
           idle. */
        ORDER BY
            l.is_valid ASC,
            CASE WHEN e.sample_count >= $4 AND GREATEST(l.index_scans - e.first_scans, 0) = 0 THEN l.index_bytes ELSE -1 END DESC,
            l.index_bytes DESC
        LIMIT $5
        """;

    public static async Task<List<PgIndexUsageRow>> GetPgIndexUsageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgIndexUsageRow>();
        await using var command = postgres.CreateCommand(PgIndexUsageSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then resolves the comparison against these naive
           timestamp columns by converting THEM at the store session's TimeZone - east of UTC every fresh
           row falls out of the window and the read silently returns nothing. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(MinimumSamplesForADisuseClaim);
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgIndexUsageRow(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetDateTime(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? (long?)null : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                /* -1, not 0, for an unmeasured size: 0 would read as "this index occupies nothing", which
                   is a claim, where -1 is visibly not a byte count. */
                reader.IsDBNull(11) ? -1 : reader.GetInt64(11),
                reader.IsDBNull(12) ? -1 : reader.GetInt64(12),
                !reader.IsDBNull(13) && reader.GetBoolean(13),
                !reader.IsDBNull(14) && reader.GetBoolean(14),
                /* A NULL is_valid defaults to TRUE, deliberately the opposite direction from its
                   siblings: is_valid = false is what the tool reports as "safe to drop", so an absent
                   value must never manufacture that finding. */
                reader.IsDBNull(15) || reader.GetBoolean(15),
                reader.IsDBNull(16) || reader.GetBoolean(16),
                !reader.IsDBNull(17) && reader.GetBoolean(17),
                !reader.IsDBNull(18) && reader.GetBoolean(18),
                !reader.IsDBNull(19) && reader.GetBoolean(19),
                /* And here the safe direction is TRUE: supports_constraint = true is what STOPS the tool
                   recommending a drop, so an absent value must take the cautious side. */
                reader.IsDBNull(20) || reader.GetBoolean(20),
                reader.IsDBNull(21) ? null : reader.GetString(21),
                reader.IsDBNull(22) ? 0 : reader.GetInt32(22),
                reader.IsDBNull(23) ? null : reader.GetString(23),
                reader.IsDBNull(24) ? null : reader.GetDateTime(24),
                reader.IsDBNull(25) ? null : reader.GetDateTime(25),
                reader.GetDateTime(26),
                reader.IsDBNull(27) ? 0 : (int)reader.GetInt64(27),
                !reader.IsDBNull(28) && reader.GetBoolean(28),
                !reader.IsDBNull(29) && reader.GetBoolean(29)));
        }

        return rows;
    }

    /// <summary>
    /// How many index snapshots exist for this server in the window, and whether any exist at all — the
    /// honest-empty denominator.
    /// <para><c>pg_index_usage_stats</c> is a PERIODIC surface: the collector writes a row per index every
    /// cycle whatever the server is doing, so the presence of any stored sample is proof somebody looked.
    /// That is the opposite of the blocking and deadlock edge tables, where a row exists only because
    /// something went wrong and a data probe would report a healthy server as uncollected (#2508).</para>
    /// <para>It reads the same relation the main read walks and deliberately WITHOUT that read's ordering
    /// or limit, so it can neither report "collected" for rows the read cannot see nor report
    /// "uncollected" for a server whose indexes are simply all in use.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public const string PgIndexUsageProbeSql = """
        SELECT
            (SELECT count(*) FROM pg_index_usage_stats
             WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3) AS rows_in_window,
            (SELECT count(DISTINCT collection_time) FROM pg_index_usage_stats
             WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3) AS snapshots_in_window,
            (SELECT count(*) FROM pg_index_usage_stats WHERE server_id = $1) AS rows_ever
        """;

    public sealed record PgIndexUsageProbe(long RowsInWindow, long SnapshotsInWindow, long RowsEver);

    public static async Task<PgIndexUsageProbe> ProbePgIndexUsageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(PgIndexUsageProbeSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            return new PgIndexUsageProbe(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
        }

        return new PgIndexUsageProbe(0, 0, 0);
    }

    /// <summary>
    /// The whole window's tiles for the page (#7575), over every index the window held and not the listed page: the unscanned count and
    /// the bytes those indexes hold, the invalid count, and whether any index saw a reset. It splices in the same
    /// <see cref="UnscannedConditionSql"/> and <see cref="InvalidConditionSql"/> the page selects, over the same latest and
    /// earliest sets, so the two cannot disagree. An unmeasured size (NULL) adds nothing, as the page's -1 did.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 the disuse sample floor (<see cref="MinimumSamplesForADisuseClaim"/>).</para>
    /// </summary>
    public const string PgIndexUsageTotalsSql = $"""
        {WindowCtesSql}
        SELECT
            count(*) AS index_count,
            count(*) FILTER (WHERE {UnscannedConditionSql}) AS unscanned_count,
            COALESCE(sum(GREATEST(COALESCE(l.index_bytes, 0), 0)) FILTER (WHERE {UnscannedConditionSql}), 0)::bigint AS unscanned_bytes,
            count(*) FILTER (WHERE {InvalidConditionSql}) AS invalid_count,
            COALESCE(bool_or({StatsResetConditionSql}), FALSE) AS reset_seen
        {WindowJoinSql}
        """;

    /// <summary>The whole window's tiles behind <see cref="PgIndexUsageTotalsSql"/>.</summary>
    public sealed record PgIndexUsageTotals(long IndexCount, long UnscannedCount, long UnscannedBytes, long InvalidCount, bool StatsWereResetInWindow);

    public static async Task<PgIndexUsageTotals> GetPgIndexUsageTotalsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(PgIndexUsageTotalsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(MinimumSamplesForADisuseClaim);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            return new PgIndexUsageTotals(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetBoolean(4));
        }

        return new PgIndexUsageTotals(0, 0, 0, 0, false);
    }

    /// <summary>
    /// #12131: an index that is invalid in its database's newest sample AND in an older sample at least half a collection interval before it. <c>CollectedAt</c> is the
    /// newest sample, <c>InvalidSince</c> the oldest invalid sample inside the window, <c>IsReady</c> is read from the newest sample.
    /// </summary>
    public sealed record PgInvalidIndexRow(
        string? DatabaseName, string? SchemaName, string? TableName, string? IndexName, bool IsReady, long IndexBytes, DateTime CollectedAt, DateTime InvalidSince);

    /// <summary>
    /// #12131: the invalid indexes of a server. The invalid rule is <see cref="InvalidConditionSql"/>, the one <c>get_pg_index_usage</c> ranks Critical on (a NULL
    /// <c>is_valid</c> reads as valid), and <c>is_ready</c> reads as ready when NULL, as the row reader does.
    ///
    /// <para><b>Why two samples.</b> A <c>CREATE INDEX CONCURRENTLY</c> that is still running leaves an invalid index until it finishes, and the collector can sample in the
    /// middle of it. One invalid sample cannot tell a build from a failure, so an index counts only when it is invalid in the newest sample of its database and also in
    /// an older sample at least half of <c>$4</c> minutes (half a collection interval) before it. The newest sample is the newest one of the same database, because the collector
    /// samples each database on its own connection, and an index dropped since is absent from that sample and so never counts. Both samples lie inside the window
    /// ($2 start, $3 end), the lookback the analysis gives a latest-value read.</para>
    ///
    /// <para><b>Why half an interval, not a whole one (#12131 review).</b> The scheduler keeps due times on a fixed grid (<c>CollectorCadence.NextDue</c>) but
    /// <c>collection_time</c> is the real start time, so two consecutive samples are often a little under one interval apart. A whole-interval gap then rejects yesterday's
    /// daily sample on some days and the finding would turn on and off while the index stays invalid. Half an interval is still far longer than the build one sample caught,
    /// and the older sample is always an earlier capture, never the newest one's own.</para>
    ///
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 the collection interval in minutes.</para>
    /// </summary>
    public const string InvalidIndexesSql = """
        WITH newest AS (
            SELECT database_name, max(collection_time) AS collection_time
            FROM pg_index_usage_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY database_name
        ),
        invalid AS (
            SELECT l.database_name, l.schema_name, l.table_name, l.index_name, l.collection_time, l.is_ready, l.index_bytes
            FROM pg_index_usage_stats AS l
            WHERE l.server_id = $1
            AND   l.collection_time > $2
            AND   l.collection_time <= $3
            AND   NOT COALESCE(l.is_valid, TRUE)
        )
        SELECT c.database_name, c.schema_name, c.table_name, c.index_name,
               COALESCE(c.is_ready, TRUE) AS is_ready, c.index_bytes, c.collection_time, o.invalid_since
        FROM invalid AS c
        JOIN newest AS n
          ON  n.database_name IS NOT DISTINCT FROM c.database_name
          AND n.collection_time = c.collection_time
        CROSS JOIN LATERAL (
            SELECT min(i.collection_time) AS invalid_since
            FROM invalid AS i
            WHERE i.database_name IS NOT DISTINCT FROM c.database_name
            AND   i.schema_name   IS NOT DISTINCT FROM c.schema_name
            AND   i.table_name    IS NOT DISTINCT FROM c.table_name
            AND   i.index_name    IS NOT DISTINCT FROM c.index_name
            AND   i.collection_time <= c.collection_time - make_interval(mins => $4) / 2
        ) AS o
        WHERE o.invalid_since IS NOT NULL
        ORDER BY c.index_bytes DESC NULLS LAST, c.database_name, c.schema_name, c.table_name, c.index_name
        """;

    public static async Task<List<PgInvalidIndexRow>> GetInvalidIndexesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int intervalMinutes,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgInvalidIndexRow>();
        await using var command = postgres.CreateCommand(InvalidIndexesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(intervalMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgInvalidIndexRow(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetBoolean(4),
                reader.IsDBNull(5) ? -1 : reader.GetInt64(5),
                reader.GetDateTime(6),
                reader.GetDateTime(7)));
        }

        return rows;
    }
}
