// Copyright (c) Erik Darling Data. All rights reserved.
// Licensed under the terms in the LICENSE file in the repository root.

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the stored PostgreSQL deadlock reports (#2661), one row per <c>deadlock_hash</c> at its earliest sighting: the log
/// tail is re-read, and the RDS log route can re-offer a window (#3008), so a low <c>times_seen</c> is normal there (#3009).
///
/// <para>Every read normalizes the victim statement and graph (#4005), since older rows hold raw literals. Such a row's
/// <c>deadlock_hash</c> is over the raw graph, which would let a caller test guesses at those literals (#4004), so it is
/// never returned or looked up by: <see cref="PgDeadlockLogParser.ReportIdentity"/> names it and
/// <see cref="PgDeadlockLogParser.RawGraphHashSql"/> tells it apart.</para>
/// </summary>
public static class DarlingPgDeadlockReader
{
    public readonly record struct PgDeadlockRow(
        DateTime OccurredAtUtc,
        int VictimPid,
        int ParticipantCount,
        string DeadlockHash,
        string? LockModes,
        string? Resources,
        string? VictimStatement,
        int TimesSeen,
        /* #7082: the normalized graph the statements come from, for the statement-pair key. Null when the report has no
           stored graph. */
        string? GraphText = null);

    public readonly record struct PgDeadlockDetailRow(
        DateTime OccurredAtUtc,
        int VictimPid,
        int ParticipantCount,
        string? LockModes,
        string? Resources,
        string? GraphText,
        string DeadlockHash);

    /// <summary>
    /// Deadlocks in the window, newest first, one row per report. Windowed on <c>occurred_at</c>, not <c>collection_time</c>
    /// (a report is collected late and repeatedly), falling back to it when NULL, as the analysis exemplars do. <c>$5</c> is the
    /// <see cref="EventWindowFloor"/> for <c>$2</c>, only a lower bound on <c>collection_time</c> so late reports count.
    /// </summary>
    public const string DeadlocksSql = """
        SELECT
            /* The window's own expression, so a row with no occurred_at is stamped (and sorted, and given an
               identity) by its collection time rather than coming back as 0001-01-01. */
            MIN(COALESCE(d.occurred_at, d.collection_time)) AS occurred_at,
            MIN(d.victim_pid)           AS victim_pid,
            MAX(d.participant_count)    AS participant_count,
            d.deadlock_hash,
            MIN(d.lock_modes)           AS lock_modes,
            MIN(d.resources)            AS resources,
            MIN(d.victim_statement)     AS victim_statement,
            /* How many times the collector saw this same report. Never a count of deadlocks: one that
               genuinely recurred carries a DIFFERENT hash each time because the pids differ, and being
               told apart from that is what this is surfaced for. On the pg_read_file route it is a
               property of the overlapping read window; on the consume-once RDS route there is no such
               window, so it is normally 1 and a low value is the ordinary state rather than a partial
               count -- see the class remarks for the two ways it can still exceed 1 there (#3009). */
            COUNT(*)::int               AS times_seen,
            /* Whether the group's hash is over its raw graph, and so must not leave this read (#4005). One
               graph per group, because the hash is over it. PgDeadlockLogParser.RawGraphHashSql, spelled out
               because this is a constant; a test holds the two equal. */
            (upper(left(encode(sha256(convert_to(MIN(d.graph_text), 'UTF8')), 'hex'), 32)) = d.deadlock_hash) AS raw_hash,
            /* The group's graph, for the victim statement the read shows for it: the normalized graph's own
               (PgDeadlockLogParser.VictimStatementOf), as the collector stores it since #4005, and never the stored
               statement normalized alone, which can keep a value the graph withholds. Whatever state the hash is in:
               a group an earlier build's pass rewrote holds a statement normalized alone, under a hash that is no
               longer over a raw graph. The reader normalizes the graph before it uses it. */
            MIN(d.graph_text) AS graph_text
        FROM pg_deadlocks AS d
        WHERE d.server_id = $1
        AND   COALESCE(d.occurred_at, d.collection_time) > $2
        AND   COALESCE(d.occurred_at, d.collection_time) <= $3
        AND   d.collection_time >= $5
        AND   d.deadlock_hash IS NOT NULL
        GROUP BY d.deadlock_hash
        ORDER BY MIN(COALESCE(d.occurred_at, d.collection_time)) DESC
        LIMIT $4
        """;

    /// <summary>How often the deadlock counter of one database rose, and the sample that showed the last rise.</summary>
    public readonly record struct CounterRise(string? Database, long Deadlocks, DateTime LastRiseUtc);

    /// <summary>
    /// The rises of <c>pg_stat_database.deadlocks</c> in the window, by database: $1 server_id, $2 start, $3 end. Both samples of a
    /// rise are in the window, so its deadlocks are too. A falling counter is a reset and counts nothing.
    /// So does a step to another node, where the nodes have different start or <c>stats_reset</c> times.
    /// </summary>
    public const string CounterRisesSql = """
        WITH steps AS (
            SELECT
                s.database_name,
                s.collection_time,
                CASE WHEN NOT 
        """ + PostmasterRestart.OtherNodeDatabaseSql + """
         THEN s.deadlocks - LAG(s.deadlocks) OVER series END AS rise
            FROM pg_database_stats AS s
            WHERE s.server_id = $1
            AND   s.collection_time >= $2
            AND   s.collection_time <= $3
            WINDOW series AS (
                PARTITION BY s.database_name
                ORDER BY s.collection_time
            )
        )
        SELECT
            database_name,
            CAST(SUM(rise) AS bigint) AS deadlocks,
            MAX(collection_time)      AS last_rise
        FROM steps
        WHERE rise > 0
        GROUP BY database_name
        ORDER BY SUM(rise) DESC, database_name
        """;

    /// <summary>The databases whose deadlock counter rose in the window, most deadlocks first.</summary>
    public static async Task<List<CounterRise>> GetCounterRisesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var rises = new List<CounterRise>();
        await using var command = postgres.CreateCommand(CounterRisesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rises.Add(new CounterRise(
                reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetInt64(1),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc)));
        }

        return rises;
    }

    /// <summary>The first and last sample of the deadlock counter in a window, and whether its counts cannot be compared over the window.</summary>
    public readonly record struct CounterCoverage(DateTime? FirstUtc, DateTime? LastUtc, bool Broken);

    /// <summary>What the server's own deadlock counter says about a window that holds no report (#14503).</summary>
    public enum CounterVerdict
    {
        /// <summary>The counter does not settle the window.</summary>
        Unknown,

        /// <summary>The counter covers the window and did not rise.</summary>
        None,

        /// <summary>The counter rose and did not break, so the server had deadlocks.</summary>
        Counted,
    }

    /// <summary>The verdict with the samples and the rises it came from.</summary>
    public sealed record CounterAnswer(CounterVerdict Verdict, CounterCoverage Coverage, IReadOnlyList<CounterRise> Rises)
    {
        /// <summary>The deadlocks the server counted in the window.</summary>
        public long Deadlocks => Rises.Sum(rise => rise.Deadlocks);

        /// <summary>The sample that showed the last rise, or null without one.</summary>
        public DateTime? LastRiseUtc => Rises.Count == 0 ? null : Rises.Max(rise => rise.LastRiseUtc);

        /// <summary>The databases with the most deadlocks and the count of each.</summary>
        public string Databases
        {
            get
            {
                const int Max = 5;
                var named = string.Join(", ", Rises.Take(Max).Select(rise =>
                    string.Create(CultureInfo.InvariantCulture, $"{(rise.Database is { } name ? "database " + name : "shared objects")}: {rise.Deadlocks}")));
                return Rises.Count <= Max ? named : string.Create(CultureInfo.InvariantCulture, $"{named}, and {Rises.Count - Max} more");
            }
        }
    }

    /// <summary>How far the first and the last sample may be from the ends of a window that the counter covers, and how long a report
    /// can take to reach the store.</summary>
    public static readonly TimeSpan CounterSlack = TimeSpan.FromMinutes(10);

    /// <summary>
    /// The samples of the deadlock counter in a window: $1 server_id, $2 start, $3 end. A counter that fell, a missing value, another
    /// <c>stats_reset</c> than the sample before or a step to another node breaks it. So does a database whose samples end before the
    /// newest one, or start later than the first with a count above 0: its deadlocks can be lost.
    /// </summary>
    public const string CounterCoverageSql = "WITH " + PostmasterRestart.NodeChangesCte + $"""
        , steps AS (
            SELECT
                s.database_name,
                s.collection_time,
                LAG(s.collection_time) OVER series IS NULL AND s.deadlocks > 0 AS starts_with_count,
                s.deadlocks IS NULL
                OR (LAG(s.collection_time) OVER series IS NOT NULL
                    AND (coalesce(s.deadlocks < LAG(s.deadlocks) OVER series, false)
                         OR s.stats_reset IS DISTINCT FROM LAG(s.stats_reset) OVER series
                         OR {PostmasterRestart.OtherNodeDatabaseSql})) AS broken
            FROM pg_database_stats AS s
            WHERE s.server_id = $1
            AND   s.collection_time >= $2
            AND   s.collection_time <= $3
            WINDOW series AS (
                PARTITION BY s.database_name
                ORDER BY s.collection_time
            )
        ),
        databases AS (
            SELECT
                MIN(collection_time)       AS first_sample,
                MAX(collection_time)       AS last_sample,
                bool_or(starts_with_count) AS starts_with_count,
                bool_or(broken)            AS broken
            FROM steps
            GROUP BY database_name
        )
        SELECT
            MIN(first_sample) AS first_sample,
            MAX(last_sample)  AS last_sample,
            coalesce(bool_or(broken), false)
            OR coalesce(MIN(last_sample) < MAX(last_sample), false)
            OR coalesce(MAX(first_sample) FILTER (WHERE starts_with_count) > MIN(first_sample), false)
            /* greatest: a window that starts in the future ends before it starts, which tsrange refuses. */
            OR coalesce((SELECT spans FROM node_changes) && tsrange($2, greatest($2, $3)), false) AS broken
        FROM databases
        """;

    /// <summary>What the samples of the deadlock counter cover in the window.</summary>
    public static async Task<CounterCoverage> GetCounterCoverageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CounterCoverageSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new CounterCoverage(
            reader.IsDBNull(0) ? null : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
            reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
            reader.GetBoolean(2));
    }

    /// <summary>
    /// The verdict on a window. A counter that broke settles nothing, not even with a rise: the count can be another node's or miss a part.
    /// Otherwise a rise is a fact however much of the window was sampled, and no rise proves something only when two or more samples reach
    /// from start to end (<see cref="CounterSlack"/>).
    /// </summary>
    public static CounterVerdict Judge(CounterCoverage coverage, IReadOnlyList<CounterRise> rises, DateTime startUtc, DateTime endUtc) =>
        coverage is not { FirstUtc: { } first, LastUtc: { } last, Broken: false } ? CounterVerdict.Unknown
        : rises.Count > 0 ? CounterVerdict.Counted
        : first < last && first - startUtc <= CounterSlack && endUtc - last <= CounterSlack ? CounterVerdict.None
        : CounterVerdict.Unknown;

    /// <summary>What the deadlock counter says about the window. An end in the future counts as now.</summary>
    public static async Task<CounterAnswer> GetCounterAnswerAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        var end = endUtc < now ? endUtc : now;
        /* The coverage comes first: a sample stored between the two reads can then add a rise, never hide one. */
        var coverage = await GetCounterCoverageAsync(postgres, serverId, startUtc, end, cancellationToken);
        var rises = await GetCounterRisesAsync(postgres, serverId, startUtc, end, cancellationToken);
        return new CounterAnswer(Judge(coverage, rises, startUtc, end), coverage, rises);
    }

    /// <summary>
    /// Reports in full, with graph text: one report by identity, or the most recent graphs. <c>$2</c> is a hash, <c>$3</c>/<c>$4</c>
    /// the time and victim pid of a <see cref="PgDeadlockLogParser.ReportIdentity"/> (#4005). A hash finds only a row whose hash
    /// is not over its raw graph, the pair finds any.
    ///
    /// <para><c>DISTINCT ON (deadlock_hash)</c> because the log tail is re-read. Newest-first is an outer query (#4005): the
    /// DISTINCT ON key must lead the inner sort, so a LIMIT there would keep the lowest hashes. The raw-hash test is outer too,
    /// to run once per report.</para>
    /// </summary>
    public const string DeadlockDetailSql = """
        SELECT
            COALESCE(r.occurred_at, r.collection_time) AS occurred_at,
            r.victim_pid,
            r.participant_count,
            r.lock_modes,
            r.resources,
            r.graph_text,
            r.deadlock_hash,
            r.raw_hash
        FROM
        (
            SELECT
                report.*,
                /* PgDeadlockLogParser.RawGraphHashSql, spelled out because this is a constant; a test holds
                   the two equal. */
                (upper(left(encode(sha256(convert_to(report.graph_text, 'UTF8')), 'hex'), 32)) = report.deadlock_hash) AS raw_hash
            FROM
            (
                SELECT DISTINCT ON (d.deadlock_hash)
                    d.occurred_at,
                    d.collection_time,
                    d.victim_pid,
                    d.participant_count,
                    d.lock_modes,
                    d.resources,
                    d.graph_text,
                    d.deadlock_hash
                FROM pg_deadlocks AS d
                WHERE d.server_id = $1
                AND   ($2::text IS NULL OR d.deadlock_hash = $2::text)
                AND   ($3::timestamp IS NULL OR (COALESCE(d.occurred_at, d.collection_time) = $3::timestamp AND d.victim_pid = $4::integer))
                AND   ($6::timestamp IS NULL OR COALESCE(d.occurred_at, d.collection_time) <= $6::timestamp)
                AND   ($7::timestamp IS NULL OR COALESCE(d.occurred_at, d.collection_time) > $7::timestamp)
                AND   ($8::timestamp IS NULL OR d.collection_time >= $8::timestamp)
                AND   d.deadlock_hash IS NOT NULL
                /* The DISTINCT ON key must lead the sort; the earliest sighting of each report is the one
                   closest to when it actually happened. */
                ORDER BY d.deadlock_hash, d.collection_time
            ) AS report
        ) AS r
        WHERE ($2::text IS NULL OR NOT r.raw_hash)
        ORDER BY COALESCE(r.occurred_at, r.collection_time) DESC, r.deadlock_hash
        LIMIT $5
        """;

    public static async Task<List<PgDeadlockRow>> GetDeadlocksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgDeadlockRow>();
        await using var command = postgres.CreateCommand(DeadlocksSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then converts these naive columns at the store session's
           TimeZone, which silently empties the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var occurredAt = reader.IsDBNull(0) ? default : reader.GetDateTime(0);
            var victimPid = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            var rawHash = !reader.IsDBNull(8) && reader.GetBoolean(8);
            var graph = reader.IsDBNull(9) ? null : PgDeadlockLogParser.NormalizeGraph(reader.GetString(9))?.TrimEnd('\n');
            rows.Add(new PgDeadlockRow(
                occurredAt,
                victimPid,
                reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                IdentityOf(reader.GetString(3), rawHash, occurredAt, victimPid),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                /* A group with a stored graph shows the normalized graph's own victim statement (the SQL's graph_text
                   remark), whatever its hash; only a group with no graph falls back to its statement. */
                reader.IsDBNull(9)
                    ? reader.IsDBNull(6) ? null : PgDeadlockLogParser.NormalizeStatement(reader.GetString(6))
                    : PgDeadlockLogParser.VictimStatementOf(
                        graph,
                        reader.IsDBNull(1) ? null : victimPid),
                reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
                graph));
        }

        return rows;
    }

    /// <param name="deadlockHash">An identity a read here returned: a hash, or a
    /// <see cref="PgDeadlockLogParser.ReportIdentity"/>. Null or blank for the most recent reports.</param>
    public static Task<List<PgDeadlockDetailRow>> GetDeadlockDetailAsync(
        NpgsqlDataSource postgres, int serverId, string? deadlockHash, int limit,
        CancellationToken cancellationToken = default) =>
        GetDeadlockDetailAsync(postgres, serverId, deadlockHash, limit, null, null, cancellationToken);

    /// <summary>The same read of only the reports that occurred after <paramref name="occurredAfterUtc"/> (#13761) and at or before
    /// <paramref name="occurredByUtc"/> (#13582). A null bound is open, and a hash ignores both.</summary>
    public static async Task<List<PgDeadlockDetailRow>> GetDeadlockDetailAsync(
        NpgsqlDataSource postgres, int serverId, string? deadlockHash, int limit, DateTime? occurredAfterUtc, DateTime? occurredByUtc,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgDeadlockDetailRow>();
        var byReport = PgDeadlockLogParser.TryParseReportIdentity(deadlockHash, out var reportAt, out var reportPid);
        await using var command = postgres.CreateCommand(DeadlockDetailSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Text,
            byReport || string.IsNullOrWhiteSpace(deadlockHash) ? DBNull.Value : (object)deadlockHash.Trim());
        /* Kind-Unspecified at the bind, per the store's naive-UTC discipline (see GetDeadlocksAsync). */
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp,
            byReport ? DateTime.SpecifyKind(reportAt, DateTimeKind.Unspecified) : (object)DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Integer, byReport ? reportPid : (object)DBNull.Value);
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp,
            occurredByUtc is { } end && string.IsNullOrWhiteSpace(deadlockHash) ? DateTime.SpecifyKind(end, DateTimeKind.Unspecified) : (object)DBNull.Value);
        var start = string.IsNullOrWhiteSpace(deadlockHash) ? occurredAfterUtc : null;
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp,
            start is { } after ? DateTime.SpecifyKind(after, DateTimeKind.Unspecified) : (object)DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp,
            start is { } floor ? EventWindowFloor.For(floor) : (object)DBNull.Value);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            var occurredAt = reader.IsDBNull(0) ? default : reader.GetDateTime(0);
            var victimPid = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            rows.Add(new PgDeadlockDetailRow(
                occurredAt,
                victimPid,
                reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : PgDeadlockLogParser.NormalizeGraph(reader.GetString(5)),
                IdentityOf(reader.GetString(6), !reader.IsDBNull(7) && reader.GetBoolean(7), occurredAt, victimPid)));
        }

        return rows;
    }

    /// <summary>
    /// What a read returns as a report's identity (#4005): its stored hash, unless that hash is over the raw
    /// graph, in which case the <see cref="PgDeadlockLogParser.ReportIdentity"/> the detail read looks it up by.
    /// </summary>
    public static string IdentityOf(string storedHash, bool rawHash, DateTime occurredAt, int victimPid) =>
        rawHash ? PgDeadlockLogParser.ReportIdentity(occurredAt, victimPid) : storedHash;
}
