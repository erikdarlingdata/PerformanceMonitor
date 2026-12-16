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
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// One Query Store hint in the newest capture of its database (#6581). <see cref="FirstSeen"/> is the first capture inside the window
/// that shows this hint id on this query: Query Store keeps no set time, so the real one can be up to one collector pass earlier, and a
/// hint set before the window reads as first seen at the window's first capture.
/// </summary>
public sealed record QueryStoreHintFact(
    string DatabaseName,
    long QueryId,
    long HintId,
    string? HintText,
    string? FailureReason,
    long FailureCount,
    string? Source,
    DateTime FirstSeen,
    DateTime LastSeen,
    string? QueryText = null,
    bool QueryTextTruncated = false)
{
    /// <summary>The engine records a failure: a reason, or a count above zero. The view carries no "applied" column, so no failure is not proof the hint took effect.</summary>
    public bool Failing => !string.IsNullOrEmpty(FailureReason) || FailureCount > 0;
}

/// <summary>The newest hint capture of one database inside the window.</summary>
/// <param name="DatabaseName">The database.</param>
/// <param name="NewestCapture">Its newest marker row in the window.</param>
/// <param name="HintCount">Every hint in that capture (counted in SQL over the whole capture, so a hint the read cap cut still counts).</param>
public sealed record QueryStoreHintCapture(string DatabaseName, DateTime NewestCapture, int HintCount);

/// <summary>What <see cref="DarlingQueryStoreHintReader.ReadAsync"/> found.</summary>
/// <param name="Hints">One entry per hint in its database's newest capture, failing ones first, at most <see cref="DarlingQueryStoreHintReader.MaxHints"/>.</param>
/// <param name="Captures">Each database that has a marker row in the window, with its own newest capture and hint count.</param>
/// <param name="TotalHints">Every hint in the newest captures, counted in SQL: more than <see cref="Hints"/> holds when the read was cut.</param>
/// <param name="FailingHints">Every failing hint in the newest captures, counted in SQL.</param>
public sealed record QueryStoreHintRead(
    IReadOnlyList<QueryStoreHintFact> Hints,
    IReadOnlyList<QueryStoreHintCapture> Captures,
    int TotalHints,
    int FailingHints)
{
    /// <summary>The read hit <see cref="DarlingQueryStoreHintReader.MaxHints"/> and left hints out (all of them healthy ones, because failing hints sort first).</summary>
    public bool ReadCapped => TotalHints > Hints.Count;
}

/// <summary>
/// #6581: the Query Store hints in place, from <c>collect.query_store_hints</c> (V217): the collector's per-database marker row plus one
/// row per hint, every pass. A database is judged by its own newest marker row inside the window, so a database whose last capture is
/// older than another's is not judged against the other's. A hint that is not in a captured database's newest capture is cleared and is
/// not listed. Both reads are bounded by <c>server_id</c> and the window on <c>collection_time</c>
/// (<c>idx_query_store_hints_time</c>).
/// </summary>
public static class DarlingQueryStoreHintReader
{
    /// <summary>
    /// The most hints one read holds, across every captured database together (the collector's own cap is 2000 per database per pass, so one
    /// database at its cap fills the whole read). The cut falls on healthy hints only, because <see cref="HintsSql"/> sorts failing ones first,
    /// and the answer counts the whole set in SQL (<see cref="CountsSql"/>) so a cut read says so.
    /// </summary>
    public const int MaxHints = 2000;

    /// <summary>The most characters of a query's text one entry carries.</summary>
    public const int QueryTextChars = 1000;

    /// <summary>Each database's newest marker row in the window. $1 server, $2 start, $3 end, $4 database filter.</summary>
    public static string CapturesSql(DatabaseFilter databases) => $@"
SELECT database_name, MAX(collection_time)
FROM collect.query_store_hints
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND query_hint_id IS NULL{databases.Clause("database_name", 4)}
GROUP BY database_name
ORDER BY database_name";

    /// <summary>
    /// The hints in each database's newest capture. $1 server, $2 start, $3 end, $4 database filter, $5 query_id or NULL. The hints share
    /// the marker row's collection_time (one pass stamps one time), so the join is on equality. First seen (#6876) comes from one grouped pass
    /// over the hint rows (<c>firsts</c>): the earliest row after the hint's last absence.
    /// <para>The last absence (<c>absent</c>, #11471) is found without joining the markers to the hint rows, so the work is linear in the hint rows
    /// of the window: <c>marks</c> numbers each database's markers newest first, <c>presence</c> numbers the markers each hint is present at in
    /// that order, and the first present marker whose number differs from its position names the newest marker the hint missed (a hint present
    /// at every marker misses none). A join of markers to hint rows replays every hint's rows once per marker.</para>
    /// <para>#8909: the read runs under <see cref="NoNestLoopRead"/>. While the window lies past the end of the <c>collection_time</c> histogram (the
    /// table is plain, so its statistics lag by a day or more on a busy store), the planner estimates the window at one row and joins the grouped
    /// steps as nested loops over tens of thousands of rows on each side. With nested loops off it takes the set-based joins on the real counts.</para>
    /// </summary>
    public static string HintsSql(DatabaseFilter databases) => $@"
WITH {Ctes(databases)},
firsts AS (
    SELECT x.database_name, x.query_id, x.query_hint_id, MIN(x.collection_time) AS first_seen
    FROM hints AS x
    LEFT JOIN absent AS a ON a.database_name = x.database_name AND a.query_id = x.query_id AND a.query_hint_id = x.query_hint_id
    WHERE a.last_absent IS NULL OR x.collection_time > a.last_absent
    GROUP BY x.database_name, x.query_id, x.query_hint_id)
SELECT h.database_name, h.query_id, h.query_hint_id, h.query_hint_text, h.last_query_hint_failure_reason, h.query_hint_failure_count,
       h.source_desc, h.collection_time,
       f.first_seen
FROM hints AS h
JOIN newest AS n ON n.database_name = h.database_name AND n.newest_capture = h.collection_time
LEFT JOIN firsts AS f ON f.database_name = h.database_name AND f.query_id = h.query_id AND f.query_hint_id = h.query_hint_id
ORDER BY CASE WHEN {FailingPredicate} THEN 0 ELSE 1 END, h.database_name, h.query_id, h.query_hint_id
LIMIT {MaxHints}";

    /// <summary>The engine records a failure: a reason, or a count above zero (the SQL twin of <see cref="QueryStoreHintFact.Failing"/>).</summary>
    private const string FailingPredicate = "(COALESCE(h.last_query_hint_failure_reason, '') <> '' OR COALESCE(h.query_hint_failure_count, 0) > 0)";

    /// <summary>
    /// How many hints each database's newest capture holds and how many of them fail, over the whole capture (no <see cref="MaxHints"/> cut).
    /// $1 server, $2 database array and $3 newest capture array (parallel, the <see cref="CapturesSql(DatabaseFilter)"/> rows, so the database
    /// filter is already applied), $4 query_id or NULL.
    /// <para>#11774: the hints share the marker row's collection_time (one pass stamps one time), so the rows are matched to each database's
    /// newest capture by equality and <c>= ANY($3)</c> bounds the scan to the capture times themselves. The statement used to find the newest
    /// markers again and then read every row of the window to match them.</para>
    /// </summary>
    public const string CountsSql = @"
SELECT h.database_name, COUNT(*), COUNT(*) FILTER (WHERE " + FailingPredicate + @")
FROM unnest($2::text[], $3::timestamp[]) AS n(database_name, newest_capture)
JOIN collect.query_store_hints AS h ON h.database_name = n.database_name AND h.collection_time = n.newest_capture
WHERE h.server_id = $1 AND h.collection_time = ANY($3::timestamp[]) AND h.query_hint_id IS NOT NULL
AND   ($4::bigint IS NULL OR h.query_id = $4)
GROUP BY h.database_name";

    /// <summary>The window, hints, absence and newest-capture steps of <see cref="HintsSql"/> (the count no longer uses them, #11774).</summary>
    internal static string Ctes(DatabaseFilter databases) => $@"win AS (
    SELECT database_name, collection_time, query_hint_id, query_id, query_hint_text, last_query_hint_failure_reason,
           query_hint_failure_count, source_desc
    FROM collect.query_store_hints
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3{databases.Clause("database_name", 4)}),
hints AS (
    SELECT * FROM win WHERE query_hint_id IS NOT NULL AND ($5::bigint IS NULL OR query_id = $5)),
{AbsentCtes},
newest AS (
    SELECT database_name, MAX(collection_time) AS newest_capture FROM win WHERE query_hint_id IS NULL GROUP BY database_name)";

    /// <summary>
    /// #11471: the steps that define <c>absent</c> (database_name, query_id, query_hint_id, last_absent: the newest marker the hint is not
    /// present at), by rank, with no join of markers to hint rows. <c>marks</c> is each database's distinct marker times,
    /// numbered <c>mr</c> newest first. <c>presence</c> is each hint's distinct times that are marker times, numbered <c>i</c> in the same order.
    /// Present at the markers numbered 1, 2, 4 gives i = 1, 2, 3: the first position where <c>mr</c> differs from <c>i</c> (3) is the newest
    /// marker the hint is missing, so <c>miss_rank</c> is that position, or one past the last present marker when every position matches. The
    /// marker with that number is <c>last_absent</c>; a <c>miss_rank</c> past the last marker has none (the hint is present at every marker).
    /// A hint row at a time with no marker has no position and changes no listed hint (a listed hint has a row at its database's newest marker,
    /// so it has positions). A hint with a NULL query_id has a group of its own and never joins to <c>firsts</c>.
    /// </summary>
    private const string AbsentCtes = @"marks AS MATERIALIZED (
    SELECT database_name, collection_time,
           row_number() OVER (PARTITION BY database_name ORDER BY collection_time DESC) AS mr
    FROM (SELECT DISTINCT database_name, collection_time FROM win WHERE query_hint_id IS NULL) AS s),
presence AS (
    SELECT x.database_name, x.query_id, x.query_hint_id, m.mr,
           row_number() OVER (PARTITION BY x.database_name, x.query_id, x.query_hint_id ORDER BY m.mr) AS i
    FROM (SELECT DISTINCT database_name, query_id, query_hint_id, collection_time FROM hints) AS x
    JOIN marks AS m ON m.database_name = x.database_name AND m.collection_time = x.collection_time),
absent AS (
    SELECT g.database_name, g.query_id, g.query_hint_id, mk.collection_time AS last_absent
    FROM (SELECT database_name, query_id, query_hint_id,
                 COALESCE(MIN(i) FILTER (WHERE mr <> i), MAX(i) + 1) AS miss_rank
          FROM presence
          GROUP BY database_name, query_id, query_hint_id) AS g
    JOIN marks AS mk ON mk.database_name = g.database_name AND mk.mr = g.miss_rank)";

    /// <summary>
    /// Step 1 of the text lookup: the text of each listed query from the newest part of the window. $1 server, $2 the probe's lower bound
    /// (exclusive), $3 end (inclusive), then two parallel arrays (database, query_id). The text dimension first and the newest inline text
    /// second, as the grid resolves it (the same fallback the plan-force pre-check reads); cut to <see cref="QueryTextChars"/> + 1
    /// characters so the caller can tell a cut. A query with no text in either place returns null.
    /// <para>#11774: the inline fallback is one LIMIT 1 probe per query, and it stops in the newest chunk when that chunk has the text. It
    /// reads only the last <see cref="QueryTextProbeWindow"/> of the window: a query with no stored text anywhere (a hint set on a query the
    /// Query Store collector never captured) used to cost one walk of every chunk of the window each, and on a compressed chunk each walk
    /// decompresses the chunk's batches before it can reject a row. The older part of the window is <see cref="QueryTextOlderSql"/>, and only
    /// for the queries this statement found nothing for.</para>
    /// </summary>
    public const string QueryTextProbeSql = @"
SELECT k.database_name, k.query_id, LEFT(COALESCE(
    (SELECT x.query_sql_text FROM query_store_text AS x WHERE x.server_id = $1 AND x.database_name = k.database_name AND x.query_id = k.query_id),
    (SELECT s.query_text FROM query_store_stats AS s
      WHERE s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
      AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
      ORDER BY s.collection_time DESC, s.collection_id DESC LIMIT 1)), 1001)
FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)";

    /// <summary>
    /// Step 2 of the text lookup: the newest inline text of the queries step 1 found nothing for, from the older part of the window. $1 server,
    /// $2 the window start (exclusive), $3 the probe's lower bound (inclusive), then two parallel arrays (database, query_id). One read joins
    /// the missing pairs to the rows, so a chunk is read once whatever the number of missing queries. Every row here is older than every row
    /// step 1 read, so a text step 1 found is always newer than any this returns, and the per-query rule (the newest row with text, ties
    /// broken by collection_id) holds across the two. A query with no inline text in the older part returns no row. The two <c>= ANY</c> filters
    /// repeat the join's targets on the scan itself: chunks are segmented by server_id only, so without them a compressed chunk is decompressed
    /// whole before the join can reject a row (the forced plans read, #11839, went from 1,834 to 123 ms warm with the same filters).
    /// </summary>
    public const string QueryTextOlderSql = @"
SELECT DISTINCT ON (s.database_name, s.query_id) s.database_name, s.query_id, LEFT(s.query_text, 1001)
FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)
JOIN query_store_stats AS s ON s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
 AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
 AND s.database_name = ANY($4::text[]) AND s.query_id = ANY($5::bigint[])
ORDER BY s.database_name, s.query_id, s.collection_time DESC, s.collection_id DESC";

    /// <summary>How much of the end of the window step 1 probes: the newest chunk holds up to a day of rows.</summary>
    public static readonly TimeSpan QueryTextProbeWindow = TimeSpan.FromDays(1);

    /// <summary>Reads the hints of one server in the window <paramref name="start"/> to <paramref name="end"/> (UTC), optionally narrowed to databases and one query.</summary>
    public static async Task<QueryStoreHintRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, long? queryId, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var from = DateTime.SpecifyKind(start, DateTimeKind.Unspecified);
        var to = DateTime.SpecifyKind(end, DateTimeKind.Unspecified);

        var captures = new List<(string Database, DateTime Newest)>();
        await using (var command = postgres.CreateCommand(CapturesSql(databases)))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
            command.Parameters.Add(databases.Parameter());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
                captures.Add((reader.GetString(0), reader.GetDateTime(1)));
        }

        var hints = new List<QueryStoreHintFact>();
        var counts = new Dictionary<string, (int Total, int Failing)>(StringComparer.Ordinal);
        if (captures.Count > 0)
        {
            await using (var countCommand = postgres.CreateCommand(CountsSql))
            {
                countCommand.CommandTimeout = commandTimeoutSeconds;
                countCommand.Parameters.AddWithValue(serverId);
                countCommand.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, captures.Select(c => c.Database).ToArray());
                countCommand.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, captures.Select(c => DateTime.SpecifyKind(c.Newest, DateTimeKind.Unspecified)).ToArray());
                countCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = queryId.HasValue ? queryId.Value : DBNull.Value });
                await using var countReader = await countCommand.ExecuteReaderAsync(cancellationToken);
                while (await countReader.ReadAsync(cancellationToken))
                    counts[countReader.GetString(0)] = (checked((int)countReader.GetInt64(1)), checked((int)countReader.GetInt64(2)));
            }

            /* #8909: the hints list runs in a short read-only transaction with nested loops off, as the forced plan list does. SET LOCAL ends
               with the transaction, which is disposed with this block, so the pooled connection goes back to its own settings. See NoNestLoopRead. */
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await NoNestLoopRead.BeginAsync(connection, commandTimeoutSeconds, cancellationToken);
            await using var command = new NpgsqlCommand(HintsSql(databases), connection, transaction);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
            command.Parameters.Add(databases.Parameter());
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = queryId.HasValue ? queryId.Value : DBNull.Value });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var lastSeen = reader.GetDateTime(7);
                hints.Add(new QueryStoreHintFact(
                    reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4),
                    reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                    reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.IsDBNull(8) ? lastSeen : reader.GetDateTime(8),
                    lastSeen));
            }
        }

        var captureNodes = captures
            .Select(c => new QueryStoreHintCapture(c.Database, c.Newest, counts.TryGetValue(c.Database, out var n) ? n.Total : 0))
            .ToList();
        var ordered = hints
            .OrderBy(h => h.Failing ? 0 : 1).ThenBy(h => h.DatabaseName, StringComparer.Ordinal).ThenBy(h => h.QueryId).ThenBy(h => h.HintId)
            .ToList();
        return new QueryStoreHintRead(ordered, captureNodes, counts.Values.Sum(c => c.Total), counts.Values.Sum(c => c.Failing));
    }

    /// <summary>
    /// Adds the query text to the listed hints (one lookup for the page, not per hint). A query with no stored text keeps null.
    /// </summary>
    public static async Task<IReadOnlyList<QueryStoreHintFact>> WithQueryTextAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<QueryStoreHintFact> listed, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(listed);
        if (listed.Count == 0)
            return listed;

        var keys = listed.Select(h => (h.DatabaseName, h.QueryId)).Distinct().ToList();
        var text = await ReadQueryTextsAsync(postgres, serverId, keys, start, end, commandTimeoutSeconds, cancellationToken);

        return listed
            .Select(h =>
            {
                if (!text.TryGetValue((h.DatabaseName, h.QueryId), out var t) || t is null)
                    return h;
                var cut = t.Length > QueryTextChars;
                return h with { QueryText = cut ? t[..QueryTextChars] : t, QueryTextTruncated = cut };
            })
            .ToList();
    }

    /// <summary>
    /// The text of each key (database, query_id) in the window, null for a key with none. #11774: step 1 probes the newest
    /// <see cref="QueryTextProbeWindow"/> per query. Only when it left a key without text, and the window reaches further back, does step 2
    /// read the rest of the window once for those keys. When step 1 finds every key the stats are not read a second time.
    /// </summary>
    public static async Task<Dictionary<(string Database, long QueryId), string?>> ReadQueryTextsAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<(string Database, long QueryId)> keys, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(keys);
        var from = DateTime.SpecifyKind(start, DateTimeKind.Unspecified);
        var to = DateTime.SpecifyKind(end, DateTimeKind.Unspecified);
        var bound = to - QueryTextProbeWindow > from ? to - QueryTextProbeWindow : from;

        var text = new Dictionary<(string, long), string?>();
        async Task RunAsync(string sql, DateTime lower, DateTime upper, IReadOnlyList<(string Database, long QueryId)> asked)
        {
            await using var command = postgres.CreateCommand(sql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, lower);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, upper);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, asked.Select(k => k.Database).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, asked.Select(k => k.QueryId).ToArray());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
                text[(reader.GetString(0), reader.GetInt64(1))] = reader.IsDBNull(2) ? null : reader.GetString(2);
        }

        await RunAsync(QueryTextProbeSql, bound, to, keys);
        if (bound <= from)
            return text;
        var missing = keys.Where(k => text.GetValueOrDefault(k) is null).Distinct().ToList();
        if (missing.Count > 0)
            await RunAsync(QueryTextOlderSql, from, bound, missing);
        return text;
    }
}
