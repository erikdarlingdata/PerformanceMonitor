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
    /// <para>The recursion is depth-capped at 32: a cycle in the edge set would run an uncapped recursive CTE out of memory, and a
    /// capture can land inside <c>deadlock_timeout</c> (1s by default) and record a true cycle.</para>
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
                collection_id,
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
                e.collection_id,
                e.collection_time,
                e.blocking_pid,
                e.blocking_backend_id
            FROM edges AS e
            WHERE NOT EXISTS (
                SELECT 1
                FROM edges AS upstream
                WHERE upstream.collection_id = e.collection_id
                AND   upstream.blocked_pid = e.blocking_pid
            )
        ),
        chain AS (
            SELECT
                r.collection_id,
                r.blocking_pid AS root_pid,
                e.blocked_pid,
                e.blocked_query,
                e.blocked_query_duration_ms,
                1 AS depth,
                ARRAY[r.blocking_pid, e.blocked_pid] AS visited
            FROM roots AS r
            JOIN edges AS e
              ON  e.collection_id = r.collection_id
              AND e.blocking_pid = r.blocking_pid

            UNION ALL

            SELECT
                c.collection_id,
                c.root_pid,
                e.blocked_pid,
                e.blocked_query,
                e.blocked_query_duration_ms,
                c.depth + 1,
                c.visited || e.blocked_pid
            FROM chain AS c
            JOIN edges AS e
              ON  e.collection_id = c.collection_id
              AND e.blocking_pid = c.blocked_pid
            WHERE c.depth < 32
            /* Never revisit a backend already on this walk. Without it a cycle hanging off an otherwise
               legitimate root is walked until the depth cap: root A blocks B while B/C/D form a cycle among
               themselves, B is correctly excluded from roots (it IS blocked) but A still qualifies, and the
               walk goes B -> C -> D -> B -> ... to 32. The cap stops the runaway but chain_stats then reports
               max_depth = 32 and a worst victim drawn from repeated revisits of the same three backends,
               which is indistinguishable from a genuine 32-deep chain. With the guard the counts are the
               DISTINCT set, and the cycle itself is reported by PgBlockingCyclesSql instead. */
            AND   e.blocked_pid <> ALL(c.visited)
        ),
        chain_stats AS (
            SELECT
                collection_id,
                root_pid,
                count(DISTINCT blocked_pid)::int AS total_victims,
                count(DISTINCT blocked_pid) FILTER (WHERE depth = 1)::int AS direct_victims,
                max(depth)::int AS max_depth,
                max(coalesce(blocked_query_duration_ms, -1)) AS worst_victim_wait_ms
            FROM chain
            GROUP BY collection_id, root_pid
        ),
        worst_victim AS (
            SELECT DISTINCT ON (collection_id, root_pid)
                collection_id,
                root_pid,
                blocked_query
            FROM chain
            ORDER BY collection_id, root_pid, coalesce(blocked_query_duration_ms, -1) DESC
        ),
        /* Split deliberately in two. DISTINCT ON picks ONE of the root's edges, which is correct only for
           columns that are constant per BACKEND — username, application, state, query, the durations all
           come from the same blocker row whichever edge is chosen. It is NOT correct for the two columns
           the collector computes per EDGE from both sides: database_name is
           coalesce(blocked.datname, blocker.datname) and query_text_may_be_truncated is an OR across both
           queries. Taking those from an arbitrary edge attributes a victim's truncated text, or a victim's
           database, to the root. They are aggregated over all the root's edges instead. */
        root_detail AS (
            SELECT DISTINCT ON (e.collection_id, e.blocking_pid)
                e.collection_id,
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
              ON  r.collection_id = e.collection_id
              AND r.blocking_pid = e.blocking_pid
            ORDER BY e.collection_id, e.blocking_pid, e.blocked_pid
        ),
        root_edge_agg AS (
            SELECT
                e.collection_id,
                e.blocking_pid,
                array_agg(DISTINCT e.database_name) AS databases,
                bool_or(e.query_text_may_be_truncated) AS query_text_may_be_truncated
            FROM edges AS e
            JOIN roots AS r
              ON  r.collection_id = e.collection_id
              AND r.blocking_pid = e.blocking_pid
            GROUP BY e.collection_id, e.blocking_pid
        ),
        recurrence AS (
            SELECT
                blocking_backend_id,
                count(DISTINCT collection_id) AS samples_as_root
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
            /* #5: the depth cap must announce itself. With the revisit guard in place a max_depth of 32 is
               no longer a masked cycle — it means a genuinely 32-level walk that the cap stopped, so
               total_victims and the worst victim are computed over a TRUNCATED walk and read identically to
               a complete one. Implausible in practice; reported anyway, because this collector's premise is
               that a short answer must never pass for the whole picture. */
            (s.max_depth >= 32)                      AS chain_may_be_truncated
        FROM root_detail AS d
        JOIN chain_stats AS s
          ON  s.collection_id = d.collection_id
          AND s.root_pid = d.blocking_pid
        LEFT JOIN worst_victim AS v
          ON  v.collection_id = d.collection_id
          AND v.root_pid = d.blocking_pid
        JOIN root_edge_agg AS a
          ON  a.collection_id = d.collection_id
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
        await using var command = postgres.CreateCommand(sql);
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
    /// <para>Detected by reachability, not "the collection has no root", which would miss a cycle sharing a capture with an
    /// ordinary chain. Recursion stops when a walk returns to its start (<c>at_pid &lt;&gt; start_pid</c>), refuses to enter a
    /// foreign cycle, and is depth-capped.</para>
    ///
    /// <para>One row per cycle, not per capture, with names from the cycle's own edges: grouping on <c>collection_id</c> alone
    /// merges two deadlocks in one sample, and joining edges on <c>collection_id</c> alone aggregates <c>database_name</c> over
    /// unrelated edges. Each walk carries its <c>members</c> array so the component can be canonicalised (sorted, then DISTINCT
    /// collapses the rotations) and scope the join.</para>
    ///
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 row limit.</para>
    /// </summary>
    public const string PgBlockingCyclesSql = """
        WITH RECURSIVE edges AS (
            SELECT
                collection_id,
                collection_time,
                blocked_pid,
                blocking_pid,
                database_name,
                blocked_application_name
            FROM pg_blocking_edges
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        walk AS (
            SELECT
                collection_id,
                blocked_pid AS start_pid,
                blocking_pid AS at_pid,
                1 AS depth,
                ARRAY[blocked_pid] AS members
            FROM edges

            UNION ALL

            SELECT
                w.collection_id,
                w.start_pid,
                e.blocking_pid,
                w.depth + 1,
                w.members || e.blocked_pid
            FROM walk AS w
            JOIN edges AS e
              ON  e.collection_id = w.collection_id
              AND e.blocked_pid = w.at_pid
            WHERE w.depth < 32
            /* Stop the moment the walk closes on where it started — that IS the detection. */
            AND   w.at_pid <> w.start_pid
            /* And never wander into a FOREIGN cycle: without this, a walk that starts outside a cycle and
               reaches one loops inside it to the depth cap, doing 32 rounds of work per starting edge. */
            AND   (e.blocking_pid = w.start_pid OR e.blocking_pid <> ALL(w.members))
        ),
        closed AS (
            /* A walk that returned to its own start. Its `members` array is exactly that cycle's
               participants, which is why the array is carried at all. */
            SELECT collection_id, members
            FROM walk
            WHERE at_pid = start_pid
        ),
        components AS (
            /* Canonicalise: every participant of one cycle produces its own closed walk with the same
               member SET in a rotated order, so sorting collapses them to one row per actual cycle.
               DISTINCT then dedupes the rotations.

               Grouping by the component rather than by the capture is load-bearing: two independent
               deadlocks landing in the same one-minute capture are two findings, and grouping on
               collection_id alone merged their pids into one bogus connected component. */
            SELECT DISTINCT
                collection_id,
                (SELECT array_agg(m ORDER BY m) FROM unnest(members) AS m) AS members
            FROM closed
        ),
        behind AS (
            /* Backends stuck BEHIND the cycle: blocked by a member, transitively, without being a member.
               These were invisible to BOTH reads, which is the one outcome this collector's design forbids.
               chains cannot see them — every cycle member is itself blocked, so no member qualifies as a
               root and no root walk ever reaches their edges. And this query's own walk cannot see them
               either: a walk starting at such an edge extends into the cycle but is barred from closing on
               its own start, so it never lands in `closed`. A real, captured blocking relationship therefore
               appeared nowhere at all. Reported here, attached to the cycle that is causing it, because
               "this deadlock also has nine sessions queued behind it" is the part that decides urgency. */
            SELECT
                c.collection_id,
                c.members,
                e.blocked_pid,
                1 AS depth,
                ARRAY[e.blocked_pid] AS seen
            FROM components AS c
            JOIN edges AS e
              ON  e.collection_id = c.collection_id
              AND e.blocking_pid = ANY(c.members)
            WHERE e.blocked_pid <> ALL(c.members)

            UNION ALL

            SELECT
                b.collection_id,
                b.members,
                e.blocked_pid,
                b.depth + 1,
                b.seen || e.blocked_pid
            FROM behind AS b
            JOIN edges AS e
              ON  e.collection_id = b.collection_id
              AND e.blocking_pid = b.blocked_pid
            WHERE b.depth < 32
            AND   e.blocked_pid <> ALL(b.members)
            AND   e.blocked_pid <> ALL(b.seen)
        ),
        behind_stats AS (
            SELECT
                collection_id,
                members,
                count(DISTINCT blocked_pid)::int AS blocked_behind_count,
                array_agg(DISTINCT blocked_pid) AS blocked_behind_pids
            FROM behind
            GROUP BY collection_id, members
        )
        SELECT
            e.collection_time                        AS captured_at,
            cardinality(c.members)                   AS participant_count,
            c.members                                AS pids,
            min(e.database_name)                     AS database_name,
            min(e.blocked_application_name)          AS application_name,
            coalesce(max(b.blocked_behind_count), 0) AS blocked_behind_count,
            coalesce(max(b.blocked_behind_pids), ARRAY[]::int[]) AS blocked_behind_pids
        FROM components AS c
        LEFT JOIN behind_stats AS b
          ON  b.collection_id = c.collection_id
          AND b.members = c.members
        JOIN edges AS e
          ON  e.collection_id = c.collection_id
          /* Scoped to the cycle's OWN participants. Joining on collection_id alone aggregated
             database_name and application_name over every edge in the capture, so a cycle in one database
             sharing a sample with an ordinary chain in another reported whichever name sorted first —
             pointing the reader at a database the deadlock never touched. */
          AND e.blocked_pid = ANY(c.members)
        GROUP BY e.collection_id, e.collection_time, c.members
        ORDER BY e.collection_time DESC
        LIMIT $4
        """;

    public static async Task<List<PgBlockingCycleRow>> GetPgBlockingCyclesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgBlockingCycleRow>();
        await using var command = postgres.CreateCommand(PgBlockingCyclesSql);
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
            rows.Add(MapCycleRow(reader));
        }

        return rows;
    }

    /// <summary>Maps one cycle row by ORDINAL — same seam, same reason, see <see cref="MapChainRow"/>.</summary>
    internal static PgBlockingCycleRow MapCycleRow(DbDataReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);

        return new PgBlockingCycleRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
            reader.IsDBNull(2) ? Array.Empty<int>() : reader.GetFieldValue<int[]>(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            reader.IsDBNull(6) ? Array.Empty<int>() : reader.GetFieldValue<int[]>(6));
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
