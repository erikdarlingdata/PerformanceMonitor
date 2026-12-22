/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads blocking chains from the stored edge list (<c>pg_blocking_edges</c>), assembled into one row per captured chain
/// with its root blocker attributed.
/// </summary>
public static class DarlingPgBlockingReader
{
    public sealed record PgBlockingChainRow(
        DateTime CapturedAt,
        long RootBackendId,
        int RootPid,
        string[] Databases,
        string? RootUsername,
        string? RootApplicationName,
        string? RootState,
        string? RootQuery,
        bool RootIsIdleInTransaction,
        long RootXactDurationMs,
        long RootQueryDurationMs,
        int TotalVictims,
        int DirectVictims,
        int MaxDepth,
        long WorstVictimWaitMs,
        string? WorstVictimQuery,
        /* NULL, not 0 or 1, when the root's own backend id did not resolve (the collector's
           vanished-blocker sentinel). Recurrence is genuinely UNKNOWN there, and "seen once" is a
           different claim from "cannot tell". */
        long? SamplesAsRoot,
        bool QueryTextMayBeTruncated,
        bool ChainMayBeTruncated);

    /// <summary>
    /// One row per (capture, root blocker), with the chain behind it measured and the root's own state attached.
    ///
    /// <para>A root is a backend that blocks something and is not itself blocked in the same capture, which needs the whole edge
    /// set per capture.</para>
    ///
    /// <para>A victim is counted once per root and capture, and its depth is the shortest distance from the root (#12624).
    /// <c>pg_blocking_pids()</c> returns every conflicting waiter ahead in the queue as well as the holder, so the recursion
    /// must not enumerate paths.</para>
    ///
    /// <para>The recursion is depth-capped at 32: a capture can land inside <c>deadlock_timeout</c> (1s by default) and record a
    /// true cycle, and the cap is what ends the recursion there.</para>
    ///
    /// <para><c>samples_as_root</c> is keyed on the synthetic backend id, not the pid, so a succession of different backends that
    /// reused a pid is not merged into one stuck backend.</para>
    ///
    /// <para>Ordered worst-first (widest chain, then deepest, then most recent), so a row limit cannot omit the incident the way a
    /// newest-first order could.</para>
    ///
    /// <para><c>WITH RECURSIVE</c> goes on the first CTE: PostgreSQL scopes <c>RECURSIVE</c> to the whole <c>WITH</c> clause, and a
    /// later recursive CTE fails at runtime with <c>relation "chain" does not exist</c>.</para>
    ///
    /// <para>#2714: a complete SELECT, shared by <see cref="PgBlockingChainsSql"/> (raw severity-ordered top-N) and
    /// <see cref="PgBlockingChainsDedupedByRootSql"/> (the alert variant that dedupes by root before the LIMIT) so there is one
    /// copy of the CTE chain. Embed it by wrapping it in parens as the body of an outer CTE.</para>
    /// </summary>
    private const string PgBlockingChainCandidatesSql = """
        WITH RECURSIVE edges AS (
            SELECT
                collection_time,
                blocked_pid,
                blocking_pid,
                blocking_backend_id,
                blocked_query,
                blocked_query_duration_ms,
                blocking_username,
                blocking_application_name,
                blocking_state,
                blocking_query,
                blocking_is_idle_in_transaction,
                blocking_xact_duration_ms,
                blocking_query_duration_ms,
                database_name,
                query_text_may_be_truncated
            FROM pg_blocking_edges
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        roots AS (
            SELECT DISTINCT
                e.collection_time,
                e.blocking_pid,
                e.blocking_backend_id
            FROM edges AS e
            WHERE NOT EXISTS (
                SELECT 1
                FROM edges AS upstream
                WHERE upstream.collection_time = e.collection_time
                AND   upstream.blocked_pid = e.blocking_pid
            )
        ),
        /* #12624: pg_blocking_pids() names the lock holder AND every conflicting waiter ahead in the queue, so N queued sessions
           hold about N*N/2 edges and 2^N distinct paths. The recursion below never follows paths: it runs on distinct pairs,
           carries no query text, and UNIONs on (capture, root, victim, depth), which bounds it at 32 rows per victim. */
        pairs AS (
            SELECT DISTINCT
                collection_time,
                blocking_pid,
                blocked_pid
            FROM edges
            WHERE blocked_pid IS NOT NULL
        ),
        direct AS (
            SELECT
                r.collection_time,
                r.blocking_pid AS root_pid,
                p.blocked_pid
            FROM roots AS r
            JOIN pairs AS p
              ON  p.collection_time = r.collection_time
              AND p.blocking_pid = r.blocking_pid
        ),
        chain AS (
            SELECT
                collection_time,
                root_pid,
                blocked_pid,
                1 AS depth
            FROM direct

            UNION

            SELECT
                c.collection_time,
                c.root_pid,
                p.blocked_pid,
                c.depth + 1
            FROM chain AS c
            JOIN pairs AS p
              ON  p.collection_time = c.collection_time
              AND p.blocking_pid = c.blocked_pid
            /* The cap also ends the recursion on a cycle hanging off a root (the cycle itself is GetPgBlockingCyclesAsync's). */
            WHERE c.depth < 32
            /* A direct victim is already at its shortest depth. This is what keeps a plain queue, where every waiter is a
               direct victim of the holder, to one pass over the edges. NOT IN, not NOT EXISTS: it runs as a hashed
               subplan whatever the planner estimates, and it estimates one row for these CTEs, which turns an anti-join
               into a nested loop over every (chain row, direct victim) pair. pairs holds no NULL blocked_pid. */
            AND   (c.collection_time, c.root_pid, p.blocked_pid) NOT IN (
                SELECT
                    d.collection_time,
                    d.root_pid,
                    d.blocked_pid
                FROM direct AS d
            )
        ),
        /* One row per victim, at its SHORTEST distance from the root. The longest path through a queue is as long as the queue
           itself, whatever is really blocking it. */
        victims AS (
            SELECT
                collection_time,
                root_pid,
                blocked_pid,
                min(depth) AS depth
            FROM chain
            GROUP BY collection_time, root_pid, blocked_pid
        ),
        /* A blocked backend's own columns are the same on each of its edges, so one edge answers for it. */
        waiters AS (
            SELECT DISTINCT ON (collection_time, blocked_pid)
                collection_time,
                blocked_pid,
                blocked_query,
                blocked_query_duration_ms
            FROM edges
            ORDER BY collection_time, blocked_pid, coalesce(blocked_query_duration_ms, -1) DESC
        ),
        chain_stats AS (
            SELECT
                collection_time,
                root_pid,
                count(DISTINCT blocked_pid)::int AS total_victims,
                count(DISTINCT blocked_pid) FILTER (WHERE depth = 1)::int AS direct_victims,
                max(depth)::int AS max_depth,
                max(coalesce(blocked_query_duration_ms, -1)) AS worst_victim_wait_ms
            FROM victims
            JOIN waiters USING (collection_time, blocked_pid)
            GROUP BY collection_time, root_pid
        ),
        worst_victim AS (
            SELECT DISTINCT ON (collection_time, root_pid)
                collection_time,
                root_pid,
                blocked_query
            FROM victims
            JOIN waiters USING (collection_time, blocked_pid)
            ORDER BY collection_time, root_pid, coalesce(blocked_query_duration_ms, -1) DESC
        ),
        /* Split deliberately in two. DISTINCT ON picks ONE of the root's edges, which is correct only for
           columns that are constant per BACKEND — username, application, state, query, the durations all
           come from the same blocker row whichever edge is chosen. It is NOT correct for the two columns
           the collector computes per EDGE from both sides: database_name is
           coalesce(blocked.datname, blocker.datname) and query_text_may_be_truncated is an OR across both
           queries. Taking those from an arbitrary edge attributes a victim's truncated text, or a victim's
           database, to the root. They are aggregated over all the root's edges instead. */
        root_detail AS (
            SELECT DISTINCT ON (e.collection_time, e.blocking_pid)
                e.collection_time,
                e.blocking_pid,
                e.blocking_backend_id,
                e.blocking_username,
                e.blocking_application_name,
                e.blocking_state,
                e.blocking_query,
                e.blocking_is_idle_in_transaction,
                e.blocking_xact_duration_ms,
                e.blocking_query_duration_ms
            FROM edges AS e
            JOIN roots AS r
              ON  r.collection_time = e.collection_time
              AND r.blocking_pid = e.blocking_pid
            ORDER BY e.collection_time, e.blocking_pid, e.blocked_pid
        ),
        root_edge_agg AS (
            SELECT
                e.collection_time,
                e.blocking_pid,
                array_agg(DISTINCT e.database_name) AS databases,
                bool_or(e.query_text_may_be_truncated) AS query_text_may_be_truncated
            FROM edges AS e
            JOIN roots AS r
              ON  r.collection_time = e.collection_time
              AND r.blocking_pid = e.blocking_pid
            GROUP BY e.collection_time, e.blocking_pid
        ),
        recurrence AS (
            SELECT
                blocking_backend_id,
                count(DISTINCT collection_time) AS samples_as_root
            FROM roots
            /* Exclude the vanished-blocker sentinel. The collector stores
               coalesce(blocker.backend_id, 0), so every root whose own row had already left
               pg_stat_activity lands on id 0 — and grouping those together counts unrelated one-off
               incidents in different captures as repeat appearances of one backend. That is precisely the
               conflation the synthetic backend id exists to prevent, arriving through the fallback instead
               of through pid reuse. Excluded rather than counted, so the final LEFT JOIN yields NULL and
               the read reports recurrence as UNKNOWN rather than inventing a number. */
            WHERE blocking_backend_id <> 0
            GROUP BY blocking_backend_id
        )
        /* Every output column is aliased, including the ones whose name looks obvious. The C# reader is
           positional so it does not care — but an unaliased coalesce() comes back named "coalesce", and
           three of them did, so a psql session debugging this query saw three identical column headings.
           A query this intricate has to be readable in the tool people will actually reach for. */
        SELECT
            d.collection_time                        AS captured_at,
            d.blocking_backend_id                    AS root_backend_id,
            d.blocking_pid                           AS root_pid,
            a.databases                              AS databases,
            d.blocking_username                      AS root_username,
            d.blocking_application_name              AS root_application_name,
            d.blocking_state                         AS root_state,
            d.blocking_query                         AS root_query,
            d.blocking_is_idle_in_transaction        AS root_is_idle_in_transaction,
            coalesce(d.blocking_xact_duration_ms, -1)  AS root_xact_duration_ms,
            coalesce(d.blocking_query_duration_ms, -1) AS root_query_duration_ms,
            s.total_victims                          AS total_victims,
            s.direct_victims                         AS direct_victims,
            s.max_depth                              AS max_depth,
            s.worst_victim_wait_ms                   AS worst_victim_wait_ms,
            v.blocked_query                          AS worst_victim_query,
            c.samples_as_root                        AS samples_as_root,
            a.query_text_may_be_truncated            AS query_text_may_be_truncated,
            /* #5: the depth cap must announce itself. Depth is the shortest distance, so a max_depth of 32 means a
               genuinely 32-level chain that the cap stopped, and total_victims and the worst victim are computed
               over a TRUNCATED chain and read identically to a complete one. Implausible in practice; reported
               anyway, because this collector's premise is that a short answer must never pass for the whole
               picture. */
            (s.max_depth >= 32)                      AS chain_may_be_truncated
        FROM root_detail AS d
        JOIN chain_stats AS s
          ON  s.collection_time = d.collection_time
          AND s.root_pid = d.blocking_pid
        LEFT JOIN worst_victim AS v
          ON  v.collection_time = d.collection_time
          AND v.root_pid = d.blocking_pid
        JOIN root_edge_agg AS a
          ON  a.collection_time = d.collection_time
          AND a.blocking_pid = d.blocking_pid
        LEFT JOIN recurrence AS c
          ON  c.blocking_backend_id = d.blocking_backend_id
        """;

    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 row limit.</para>
    public const string PgBlockingChainsSql = PgBlockingChainCandidatesSql +
        "\nORDER BY s.total_victims DESC, s.max_depth DESC, d.collection_time DESC\nLIMIT $4";

    /// <summary>
    /// #2714: the same candidate rows as <see cref="PgBlockingChainsSql"/>, deduped to one row per distinct root before the row
    /// LIMIT, using the same sentinel-aware identity as <c>DarlingWorker.WorstPgBlockingChainPerRoot</c> (a vanished root's own
    /// pid, since its backend id fell back to sentinel 0, else the real backend id).
    ///
    /// <para>The raw query orders by severity and limits across the window before any caller dedupes, so one persistent severe
    /// blocker sampled on most cycles can fill the whole LIMIT and push a second, less severe root out of the alert. Raising the
    /// LIMIT only narrows that window. Each root keeps its own worst sample (<c>DISTINCT ON</c>, ordered worst-first), which makes
    /// the alert's per-root dedup in C# a safety net.</para>
    ///
    /// <para>A separate query, not a parameter on the raw one: the MCP tool and the Viewer's blocking grid want the repeated
    /// samples across the window.</para>
    /// </summary>
    public const string PgBlockingChainsDedupedByRootSql =
        "WITH candidates AS (\n" +
        PgBlockingChainCandidatesSql +
        "\n),\n" +
        """
        keyed AS (
            SELECT
                candidates.*,
                CASE WHEN root_backend_id = 0
                     THEN 'pid:' || root_pid::text
                     ELSE 'bid:' || root_backend_id::text
                END AS root_key
            FROM candidates
        ),
        deduped AS (
            SELECT DISTINCT ON (root_key) *
            FROM keyed
            ORDER BY root_key, total_victims DESC, max_depth DESC, captured_at DESC
        )
        SELECT
            captured_at,
            root_backend_id,
            root_pid,
            databases,
            root_username,
            root_application_name,
            root_state,
            root_query,
            root_is_idle_in_transaction,
            root_xact_duration_ms,
            root_query_duration_ms,
            total_victims,
            direct_victims,
            max_depth,
            worst_victim_wait_ms,
            worst_victim_query,
            samples_as_root,
            query_text_may_be_truncated,
            chain_may_be_truncated
        FROM deduped
        ORDER BY total_victims DESC, max_depth DESC, captured_at DESC
        LIMIT $4
        """;

    public static Task<List<PgBlockingChainRow>> GetPgBlockingChainsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        RunPgBlockingChainsQueryAsync(
            postgres, PgBlockingChainsSql, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>#2714: dedup-by-root-before-LIMIT variant — see <see cref="PgBlockingChainsDedupedByRootSql"/>
    /// for why this exists as a separate call rather than a flag on <see cref="GetPgBlockingChainsAsync"/>.
    /// </summary>
    public static Task<List<PgBlockingChainRow>> GetPgBlockingChainsDedupedByRootAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        RunPgBlockingChainsQueryAsync(
            postgres, PgBlockingChainsDedupedByRootSql, serverId, startUtc, endUtc, limit, cancellationToken);

    private static async Task<List<PgBlockingChainRow>> RunPgBlockingChainsQueryAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken)
    {
        var rows = new List<PgBlockingChainRow>();
        /* The newest rows are often not analyzed yet, and a join planned for one row runs as a nested loop over every edge, past
           the deadline during a pile-up. SET LOCAL ends with the transaction. */
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var plan = new NpgsqlCommand("SET LOCAL enable_nestloop = off", connection, transaction))
        {
            plan.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            await plan.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var command = new NpgsqlCommand(sql, connection, transaction);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified), not the bare value. Npgsql does not reject Kind=Utc — it infers
           timestamptz, and PostgreSQL then zone-shifts the window against the store's NAIVE timestamp
           columns, so east of UTC the window silently slides off the data. Same convention as every
           other PostgreSQL read (DarlingPgXminReader, and the alert adapter's NaiveUtcNow). */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(MapChainRow(reader));
        }

        return rows;
    }

    /// <summary>
    /// Maps one chain row by ordinal, extracted so a fake reader can test it. SQL text assertions cannot see a projection order
    /// that disagrees with these ordinals: swapping the adjacent <c>string?</c> columns <c>root_username</c> and
    /// <c>root_application_name</c> would pass every text assertion. See also
    /// <c>StoreSchemaProbe_ColumnCount_MatchesTheMapArity</c> and <c>WritesEveryDeclaredPayloadColumn</c>.
    /// </summary>
    internal static PgBlockingChainRow MapChainRow(DbDataReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);

        return new PgBlockingChainRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
            reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
            reader.IsDBNull(3) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            !reader.IsDBNull(8) && reader.GetBoolean(8),
            reader.IsDBNull(9) ? -1 : reader.GetInt64(9),
            reader.IsDBNull(10) ? -1 : reader.GetInt64(10),
            reader.IsDBNull(11) ? 0 : reader.GetInt32(11),
            reader.IsDBNull(12) ? 0 : reader.GetInt32(12),
            reader.IsDBNull(13) ? 0 : reader.GetInt32(13),
            reader.IsDBNull(14) ? -1 : reader.GetInt64(14),
            reader.IsDBNull(15) ? null : reader.GetString(15),
            reader.IsDBNull(16) ? null : reader.GetInt64(16),
            !reader.IsDBNull(17) && reader.GetBoolean(17),
            !reader.IsDBNull(18) && reader.GetBoolean(18));
    }

    public sealed record PgBlockingCycleRow(
        DateTime CapturedAt,
        int ParticipantCount,
        int[] Pids,
        string? DatabaseName,
        string? ApplicationName,
        int BlockedBehindCount,
        int[] BlockedBehindPids);

    /// <summary>
    /// Backends caught in a lock cycle, each reachable from itself through the edge list.
    ///
    /// <para>The chain read cannot report them: it identifies a root by absence (blocks something, is not blocked), and in a
    /// cycle every participant is blocked, so the whole component is dropped and a capture with real blocking returns 0 rows.
    /// PostgreSQL's deadlock detector resolves cycles only after <c>deadlock_timeout</c> (1s by default), so a capture can land
    /// inside it, and the stored edges are then the only evidence.</para>
    ///
    /// <para>Detected from the edges themselves, not as "the collection has no root", which would miss a cycle sharing a
    /// capture with an ordinary chain.</para>
    ///
    /// <para>One row per set of backends that can all reach each other (<see cref="PgBlockingCycleFinder"/>), not per capture,
    /// with names from its own edges. Cycles that share a backend are one row. Newest capture first.</para>
    ///
    /// <para>The distinct pairs of the sessions that can be on a cycle: one that blocks nobody, or waits for nobody, in its
    /// capture cannot. Marked by window functions, not by a join: the newest rows are often not analyzed yet, and a join planned
    /// for one row runs as a nested loop over every pair. $1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public const string PgBlockingCyclePairsSql = """
        WITH pairs AS (
            SELECT DISTINCT
                collection_time,
                blocked_pid,
                blocking_pid
            FROM pg_blocking_edges
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   blocked_pid IS NOT NULL
            AND   blocking_pid IS NOT NULL
        ),
        /* Each pair twice, once under its waiter (side 1) and once under its blocker (side 2). */
        ends AS (
            SELECT
                p.collection_time,
                p.blocked_pid,
                p.blocking_pid,
                s.side,
                CASE s.side WHEN 1 THEN p.blocked_pid ELSE p.blocking_pid END AS pid
            FROM pairs AS p
            CROSS JOIN (VALUES (1), (2)) AS s (side)
        ),
        marked AS (
            SELECT
                collection_time,
                blocked_pid,
                blocking_pid,
                min(side) OVER w AS first_side,
                max(side) OVER w AS last_side
            FROM ends
            WINDOW w AS (PARTITION BY collection_time, pid)
        )
        /* Kept when both its sessions wait and block. */
        SELECT
            collection_time,
            blocked_pid,
            blocking_pid
        FROM marked
        WHERE first_side = 1
        AND   last_side = 2
        GROUP BY collection_time, blocked_pid, blocking_pid
        HAVING count(*) = 2
        ORDER BY collection_time DESC
        """;

    /// <summary>
    /// Every distinct pair of the captures that hold a cycle, leaves included, with the waiter's names. The ranks order the
    /// names as the store's collation does, so the reader picks the same <c>min</c> PostgreSQL would.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 capture times.</para>
    /// </summary>
    public const string PgBlockingCycleCaptureEdgesSql = """
        WITH pairs AS (
            SELECT
                collection_time,
                blocked_pid,
                blocking_pid,
                min(database_name)            AS database_name,
                min(blocked_application_name) AS application_name
            FROM pg_blocking_edges
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   collection_time = ANY($4)
            AND   blocked_pid IS NOT NULL
            GROUP BY collection_time, blocked_pid, blocking_pid
        )
        SELECT
            collection_time,
            blocked_pid,
            blocking_pid,
            database_name,
            application_name,
            dense_rank() OVER (ORDER BY database_name)    AS database_rank,
            dense_rank() OVER (ORDER BY application_name) AS application_rank
        FROM pairs
        ORDER BY collection_time DESC
        """;

    /// <summary>
    /// Both reads arrive newest capture first and are handled one capture at a time, so memory is bounded by the largest capture
    /// and the row limit, never by the window.
    /// </summary>
    public static async Task<List<PgBlockingCycleRow>> GetPgBlockingCyclesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        /* SpecifyKind(Unspecified): see RunPgBlockingChainsQueryAsync. */
        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified);

        var captureTimes = new List<DateTime>();
        await using (var command = postgres.CreateCommand(PgBlockingCyclePairsSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var found = 0;
            await foreach (var capture in ReadCapturesAsync(reader, cancellationToken))
            {
                var sets = PgBlockingCycleFinder.FindSets(capture.Edges).Count;
                if (sets == 0)
                {
                    continue;
                }

                captureTimes.Add(capture.CapturedAt);
                found += sets;
                if (found >= limit)
                {
                    break;
                }
            }
        }

        var rows = new List<PgBlockingCycleRow>();
        if (captureTimes.Count == 0)
        {
            return rows;
        }

        await using (var command = postgres.CreateCommand(PgBlockingCycleCaptureEdgesSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            command.Parameters.AddWithValue(captureTimes.ToArray());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await foreach (var capture in ReadCapturesAsync(reader, cancellationToken))
            {
                PgBlockingCycleFinder.AddRows(rows, capture.CapturedAt, capture.Edges, limit);
                if (rows.Count >= limit)
                {
                    break;
                }
            }
        }

        return rows;
    }

    /// <summary>Groups the rows of a cycle read by capture. The pairs read has no name columns.</summary>
    private static async IAsyncEnumerable<(DateTime CapturedAt, List<PgBlockingCycleFinder.Edge> Edges)> ReadCapturesAsync(
        DbDataReader reader, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var withNames = reader.FieldCount > 3;
        var edges = new List<PgBlockingCycleFinder.Edge>();
        var capturedAt = default(DateTime);
        while (await reader.ReadAsync(cancellationToken))
        {
            var time = reader.GetDateTime(0);
            if (edges.Count > 0 && time != capturedAt)
            {
                yield return (capturedAt, edges);
                edges = new List<PgBlockingCycleFinder.Edge>();
            }

            capturedAt = time;
            var blocked = reader.GetInt32(1);
            int? blocking = reader.IsDBNull(2) ? null : reader.GetInt32(2);
            edges.Add(withNames
                ? new PgBlockingCycleFinder.Edge(
                    blocked, blocking,
                    reader.IsDBNull(3) ? null : reader.GetString(3), reader.GetInt64(5),
                    reader.IsDBNull(4) ? null : reader.GetString(4), reader.GetInt64(6))
                : new PgBlockingCycleFinder.Edge(blocked, blocking));
        }

        if (edges.Count > 0)
        {
            yield return (capturedAt, edges);
        }
    }

    /// <summary>
    /// How many captures in the window recorded any blocking, and how many recorded none.
    /// <para>The denominator matters for a sampled signal: three chains mean something different in 60 captures than in 4, and
    /// the edge table cannot tell an absent capture from one that found nothing. <c>collection_log</c> records a SUCCESS with zero
    /// rows for the latter.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public const string PgBlockingCaptureCountsSql =
        "SELECT count(*) FILTER (WHERE l.rows_collected > 0), count(*), min(l.collection_time), max(l.collection_time) " +
        PgBlockingCaptureLogWhere + " AND l.server_id = $1";

    /// <summary>What counts as a capture in <c>collection_log</c>: a successful <c>pg_blocking</c> pass, which records a SUCCESS with zero rows
    /// when it found no blocking and an ERROR when it failed. The one definition behind the one-server read above, the fleet read below and
    /// the Viewer's fleet total (#7616), so every surface counts exactly what the Blocking tab's denominator counts. The table alias is <c>l</c>.</summary>
    public const string PgBlockingCaptureFilter = "l.collector_name = 'pg_blocking' AND l.status = 'SUCCESS'";

    /// <summary>The captures' rows in <c>collection_log</c> and the window. $2/$3 are the window (naive UTC).</summary>
    private const string PgBlockingCaptureLogWhere =
        "FROM collection_log AS l WHERE " + PgBlockingCaptureFilter + " " +
        "AND l.collection_time > $2 AND l.collection_time <= $3";

    /// <summary>#7616: the same counts for many servers at once, one row per server that has any capture in the window. $1 is the
    /// server ids (int[]), $2/$3 the window.</summary>
    public const string PgBlockingCaptureCountsByServerSql =
        "SELECT l.server_id, count(*) FILTER (WHERE l.rows_collected > 0), count(*), min(l.collection_time), max(l.collection_time) " +
        PgBlockingCaptureLogWhere + " AND l.server_id = ANY($1) GROUP BY l.server_id";

    public sealed record PgBlockingCaptureCounts(
        long CapturesWithBlocking,
        long CapturesTotal,
        DateTime? FirstCaptureAt,
        DateTime? LastCaptureAt);

    public static async Task<PgBlockingCaptureCounts> GetPgBlockingCaptureCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(PgBlockingCaptureCountsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified), not the bare value. Npgsql does not reject Kind=Utc — it infers
           timestamptz, and PostgreSQL then zone-shifts the window against the store's NAIVE timestamp
           columns, so east of UTC the window silently slides off the data. Same convention as every
           other PostgreSQL read (DarlingPgXminReader, and the alert adapter's NaiveUtcNow). */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            return new PgBlockingCaptureCounts(
                reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3));
        }

        return new PgBlockingCaptureCounts(0, 0, null, null);
    }

    /// <summary>#7616: <see cref="GetPgBlockingCaptureCountsAsync"/> for several servers in one read (the fleet card). A server with
    /// no capture in the window has no entry, which a caller must read as "no capture ran", not as zero blocking.</summary>
    public static async Task<Dictionary<int, PgBlockingCaptureCounts>> GetPgBlockingCaptureCountsByServerAsync(
        NpgsqlDataSource postgres, int[] serverIds, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var counts = new Dictionary<int, PgBlockingCaptureCounts>();
        if (serverIds.Length == 0)
        {
            return counts;
        }

        await using var command = postgres.CreateCommand(PgBlockingCaptureCountsByServerSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverIds);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            counts[reader.GetInt32(0)] = new PgBlockingCaptureCounts(
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                reader.IsDBNull(4) ? null : reader.GetDateTime(4));
        }

        return counts;
    }

    /// <summary>#12276: how far behind the asked time a capture may sit and still answer for it. The blocking collector runs about
    /// once a minute (the cadence is tunable), so five minutes is a few missed runs. A capture older than that is no evidence for
    /// the asked time.</summary>
    public static readonly TimeSpan TreeStalenessBar = TimeSpan.FromMinutes(5);

    public const string TreeStatusTree = "tree";
    public const string TreeStatusEmpty = "empty";
    public const string TreeStatusUnavailable = "unavailable";

    /// <summary>The answer of <see cref="GetPgBlockingTreeAsync"/>. <c>CapturedAt</c> is the capture the tree came from, or the
    /// collector run that found nothing, and null when no run sat inside the staleness bar.</summary>
    public sealed record PgBlockingTreeResult(
        string Status, DateTime? CapturedAt, PgBlockingTreeBuilder.PgBlockingTree Tree, bool EdgesPurged = false);

    /// <summary>The newest edge capture at or before $2 and after $3. $1 server_id.</summary>
    public const string TreeLatestEdgeCaptureSql =
        "SELECT max(collection_time) FROM pg_blocking_edges WHERE server_id = $1 AND collection_time <= $2 AND collection_time > $3";

    /// <summary>The newest successful collector run at or before $2 and after $3, with the rows it stored. $1 server_id.</summary>
    public const string TreeLatestRunSql =
        "SELECT l.collection_time, l.rows_collected FROM collection_log AS l WHERE " + PgBlockingCaptureFilter +
        " AND l.server_id = $1 AND l.collection_time <= $2 AND l.collection_time > $3 ORDER BY l.collection_time DESC LIMIT 1";

    /// <summary>The pairs of one capture. $1 server_id, $2 the capture's collection_time.</summary>
    public const string TreeEdgesSql = """
        SELECT blocked_pid, blocked_backend_id, blocked_state, blocked_query, blocked_xact_duration_ms,
               blocked_wait_event_type, blocked_wait_event, blocked_query_duration_ms,
               blocking_pid, blocking_backend_id, blocking_state, blocking_query, blocking_xact_duration_ms,
               blocked_lock_type, blocked_lock_mode, blocked_lock_relation_oid, blocked_lock_relation_name
        FROM pg_blocking_edges
        WHERE server_id = $1 AND collection_time = $2 AND blocked_pid IS NOT NULL AND blocking_pid IS NOT NULL
        """;

    /// <summary>
    /// #12276: the blocking trees of the capture nearest at or before <paramref name="asOfUtc"/>, within <see cref="TreeStalenessBar"/>.
    /// <para><c>tree</c>: the newest edge capture. <c>empty</c>: the collector ran at that time and stored no edge. <c>unavailable</c>:
    /// no edge and no run inside the bar, or a run that stored rows whose edges are gone (retention or a purge), which is not the
    /// same as nobody being blocked (#12309).</para>
    /// </summary>
    public static async Task<PgBlockingTreeResult> GetPgBlockingTreeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, CancellationToken cancellationToken = default)
    {
        var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var floor = asOf - TreeStalenessBar;
        var noTree = new PgBlockingTreeBuilder.PgBlockingTree(Array.Empty<PgBlockingTreeBuilder.PgBlockingTreeNode>(), false);

        DateTime? edgeCapture;
        await using (var command = postgres.CreateCommand(TreeLatestEdgeCaptureSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(asOf);
            command.Parameters.AddWithValue(floor);
            var value = await command.ExecuteScalarAsync(cancellationToken);
            edgeCapture = value is DateTime captured ? captured : null;
        }

        DateTime? runAt = null;
        long runRows = 0;
        await using (var command = postgres.CreateCommand(TreeLatestRunSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(asOf);
            command.Parameters.AddWithValue(floor);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                runAt = reader.GetDateTime(0);
                runRows = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            }
        }

        /* A later run that stored nothing means blocking had cleared by then, whatever an older capture held. */
        if (runAt is { } latestRun && runRows == 0 && (edgeCapture is null || latestRun > edgeCapture))
        {
            return new PgBlockingTreeResult(TreeStatusEmpty, latestRun, noTree);
        }

        if (edgeCapture is not { } captureTime)
        {
            if (runAt is not { } ran)
            {
                return new PgBlockingTreeResult(TreeStatusUnavailable, null, noTree);
            }

            /* The run stored rows, so blocking was seen then and a missing edge is a purge, never an all-clear. */
            return runRows > 0
                ? new PgBlockingTreeResult(TreeStatusUnavailable, ran, noTree, EdgesPurged: true)
                : new PgBlockingTreeResult(TreeStatusEmpty, ran, noTree);
        }

        var edges = new List<PgBlockingTreeBuilder.Edge>();
        await using (var command = postgres.CreateCommand(TreeEdgesSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(captureTime);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                edges.Add(new PgBlockingTreeBuilder.Edge(
                    reader.GetInt32(0), reader.IsDBNull(1) ? 0 : reader.GetInt64(1), reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.IsDBNull(7) ? null : reader.GetInt64(7),
                    reader.GetInt32(8), reader.IsDBNull(9) ? 0 : reader.GetInt64(9), reader.IsDBNull(10) ? null : reader.GetString(10),
                    reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetInt64(12),
                    new PgBlockingTreeBuilder.PgBlockingLock(
                        reader.IsDBNull(13) ? null : reader.GetString(13), reader.IsDBNull(14) ? null : reader.GetString(14),
                        reader.IsDBNull(15) ? null : reader.GetInt64(15), reader.IsDBNull(16) ? null : reader.GetString(16))));
            }
        }

        return new PgBlockingTreeResult(TreeStatusTree, captureTime, PgBlockingTreeBuilder.Build(edges));
    }
}
