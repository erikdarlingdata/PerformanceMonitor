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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the stored per-column planner statistics (<c>pg_column_stats</c>, #2543): the latest row per column, ranked by how
/// likely it is to produce a bad estimate.
///
/// <para>Latest per column: these change only when <c>ANALYZE</c> runs, so a window repeats one answer daily.</para>
///
/// <para>Ranked by suspicion, not alphabetically. Heavy skew (<c>top_value_frequency</c> high) is the PostgreSQL analogue of
/// parameter sniffing. Near-zero correlation on a wide column explains an index scan rejected on an indexed column.</para>
///
/// <para><c>NDistinct</c> has a sign: negative is a ratio of the row count, and <c>-1</c> means distinct is about every row, so
/// formatting it as a count prints "-1 distinct values" for a unique key.</para>
///
/// <para>Zero rows has several causes. <c>pg_stats</c> filters on <c>has_column_privilege</c> and row-level security, so a
/// monitoring role without SELECT sees nothing, and a target with no table above the collector's size floor has nothing to
/// read. <see cref="GetCoverageEvidenceAsync"/> reads the evidence and <see cref="PgColumnStatsCoverage.Classify"/> picks the
/// arm, so the WPF panel and the MCP tool agree on what an empty means (#3154).</para>
///
/// <para>Shared by the WPF tab and the MCP surface (#2530).</para>
/// </summary>
public static class DarlingPgColumnStatsReader
{
    /// <param name="NDistinct">NEGATIVE IS A RATIO of row count, not a count. See the type header.</param>
    /// <param name="TopValueFrequency">Share of the table held by the single most common value. The
    /// parameter-sensitivity signal; carries no value itself, by design.</param>
    public sealed record PgColumnStatRow(
        string? DatabaseName,
        string? SchemaName,
        string? TableName,
        string? ColumnName,
        double? NDistinct,
        double? NullFrac,
        int? AvgWidth,
        double? Correlation,
        double? TopValueFrequency,
        int? CommonValueCount,
        DateTime CaptureTime);

    /* DISTINCT ON the column identity ordered by collection_time DESC gives the newest row per column in one
       pass - the standard PostgreSQL idiom, cheaper than a correlated MAX per column on a hypertable.

       The outer ORDER BY re-sorts by suspicion, which the inner one cannot do: DISTINCT ON requires its
       ORDER BY to lead with the distinct key, so picking the newest and ranking by interest are two
       different sorts and need the subquery. Same shape as the readiness and extension readers.

       database_name LEADS the distinct key (#2599). It is not decorative: this collector runs once per
       database, so without it two databases sharing a schema collapse to one row here and the newest
       collection_time silently decides which database the grid is describing.

       NULLS LAST on both ranking keys: a column with no MCV list has no skew to report, and sorting NULL
       first would put the least informative rows at the top of a grid whose whole job is to rank. */
    public const string PgColumnStatsSql = $"""
        WITH {PgCurrentCapture.ColumnStatsCte}
        SELECT database_name, schema_name, table_name, column_name,
               n_distinct, null_frac, avg_width, correlation,
               top_value_frequency, common_value_count, collection_time
        FROM (
            SELECT DISTINCT ON (database_name, schema_name, table_name, column_name)
                   database_name, schema_name, table_name, column_name,
                   n_distinct, null_frac, avg_width, correlation,
                   top_value_frequency, common_value_count, collection_time
            FROM pg_column_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   collection_time > {PgCurrentCapture.CutSql}
            ORDER BY database_name, schema_name, table_name, column_name, collection_time DESC
        ) AS latest
        ORDER BY top_value_frequency DESC NULLS LAST,
                 abs(correlation) ASC NULLS LAST,
                 database_name, schema_name, table_name, column_name
        LIMIT $4
        """;

    /// <summary>
    /// What <c>pg_table_bloat_stats</c> recorded about this server in this window: whether it ran, how many tables clear
    /// <see cref="PgColumnStatsCollector.MinimumRelPages"/>, and how many had every column's <c>pg_stats</c> row readable by the
    /// monitoring login. The three inputs <see cref="PgColumnStatsCoverage.Classify"/> needs.
    /// </summary>
    /// <param name="EvidenceCollectorRan">
    /// Whether <c>pg_table_bloat_stats</c> ran for this server in the evidence window, a run and not a row: a run that stored no
    /// rows establishes that nothing clears the floor, which "never measured here" would not.
    ///
    /// <para>A boolean because nothing reads how many times it ran: on a production-sized store an <c>EXISTS</c> probe took 6 ms
    /// against 152 ms for <c>count(*)</c> (<c>collection_log</c> has no index on (server_id, collector_name)).</para>
    /// </param>
    public readonly record struct PgColumnStatsCoverageEvidence(
        bool EvidenceCollectorRan,
        int CandidateTables,
        int TablesWithVisibleStatistics);

    /* Both counts come from the LATEST measurement of each table in the window, which is why the derived
       table exists at all: pg_table_bloat_stats is hourly and per-database, so a plain aggregate over the
       window would count one table once per hour and report a fleet-sized candidate count for a schema
       holding twelve tables.

       estimate_unavailable is the pg_stats visibility signal, and it is read in its SOUND direction only:
       false cannot happen unless every column of that table had a pg_stats row this login could read, so
       count(... NOT estimate_unavailable) is a floor on visibility rather than an estimate of it. True has
       three other causes (a name-typed column, reltuples < 0, a null page estimate), which is why the arm
       built on zero-visible names the privilege filter as the cause and says what else the reading admits
       instead of asserting a denied grant.

       heap_pages is pg_class.relpages - the same column, on the same catalog, that the collector's own
       WHERE filters on - so the candidate count is the collector's own predicate re-evaluated, not a
       size-based approximation of it. The 1 MB floor pg_table_bloat_stats collects at is a different
       measure (pg_relation_size), so the page filter here is not redundant with it: measured on the fleet,
       1,263 of 1,264 tables past the byte floor also clear the page floor, and the one that does not is a
       table this collector would genuinely skip.

       The run probe is a scalar subquery rather than a join, so a server whose bloat collector ran and
       stored NOTHING still reports its run - a join would drop exactly the row that distinguishes the
       size-floor arm from the no-evidence one. EXISTS rather than count(*) because only the zero test is
       read, and it is 25x cheaper on this store.

       And it counts only runs that SUCCEEDED, which is not a detail: a bloat collector erroring on a
       target still writes a collection_log row, so an unfiltered probe would say "it ran" while the
       collector stored nothing - candidate_tables 0, visible 0 - and the classifier would answer
       BelowSizeFloor, "nothing to fix". That is the exact false-innocence this whole issue closes,
       reintroduced one level down in the EVIDENCE collector's own health. The status set is read from
       EnumeratedCollectorDriver.FreshnessSuccessStatuses rather than retyped, so it is the same bar the
       freshness reads and the self-alert evaluator apply, and a status added there propagates here.

       $1 server_id, $2 window start, $3 window end. */
    /// <summary>
    /// <see cref="EnumeratedCollectorDriver.FreshnessSuccessStatuses"/> as a SQL <c>IN</c> list, built from the shared list so
    /// the bar for valid evidence matches the freshness reads and the self-alert evaluator. Every element is a compile-time
    /// constant, never operator input.
    /// </summary>
    private static readonly string EvidenceStatusList = string.Join(
        ", ",
        EnumeratedCollectorDriver.FreshnessSuccessStatuses.Select(status => "'" + status + "'"));

    public static readonly string CoverageEvidenceSql = @"
WITH " + PgCurrentCapture.TableBloatCte + @"
SELECT
    (
        SELECT EXISTS (
            SELECT 1
            FROM collection_log
            WHERE server_id = $1
            AND   collector_name = 'pg_table_bloat_stats'
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   status IN (" + EvidenceStatusList + @")
        )
    )                                                                   AS evidence_collector_ran,
    count(*) FILTER (WHERE latest.heap_pages >= " + PgColumnStatsCollector.MinimumRelPages + @")::int
                                                                        AS candidate_tables,
    count(*) FILTER (WHERE latest.heap_pages >= " + PgColumnStatsCollector.MinimumRelPages + @"
                     AND   NOT latest.estimate_unavailable)::int        AS visible_tables
FROM (
    SELECT DISTINCT ON (database_name, schema_name, table_name)
           heap_pages, estimate_unavailable
    FROM pg_table_bloat_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   collection_time > " + PgCurrentCapture.CutSql + @"
    ORDER BY database_name, schema_name, table_name, collection_time DESC
) AS latest";

    /// <summary>
    /// The coverage verdict for a <c>pg_column_stats</c> read: which arm produced <paramref name="storedColumnRows"/>, and the
    /// sentence saying so.
    ///
    /// <para>A failed evidence read answers <see cref="PgColumnStatsCoverageArm.Undetermined"/> rather than throwing, as
    /// <c>DarlingRuntimePrecondition</c> does: this explains a result the caller already has.</para>
    ///
    /// <para>There is no window start: the evidence span is <see cref="EvidenceStart"/> to <paramref name="endUtc"/> whatever the
    /// caller read over, and an ignored <c>startUtc</c> parameter would mislead. <see cref="GetCoverageEvidenceAsync"/> takes both
    /// ends and uses both.</para>
    /// </summary>
    /// <param name="endUtc">The instant the caller's read ends at, which anchors the evidence window so an <c>as_of</c> read is
    /// explained by contemporary evidence.</param>
    public static async Task<PgColumnStatsCoverageVerdict> GetCoverageVerdictAsync(
        NpgsqlDataSource postgres, int serverId, DateTime endUtc, int storedColumnRows,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        try
        {
            var evidence = await GetCoverageEvidenceAsync(
                postgres, serverId, EvidenceStart(endUtc), endUtc, cancellationToken);

            return PgColumnStatsCoverage.Classify(
                evidence.EvidenceCollectorRan,
                evidence.CandidateTables,
                evidence.TablesWithVisibleStatistics,
                storedColumnRows);
        }
        catch (Exception)
        {
            return PgColumnStatsCoverage.EvidenceUnreadable(storedColumnRows);
        }
    }

    /// <summary>
    /// The evidence lookback: a fixed span ending where the caller's read ends, independent of the caller's window.
    ///
    /// <para>The read's own window is wrong in both directions. A one-hour panel window straddles zero or one run of the hourly
    /// evidence collector and would report <see cref="PgColumnStatsCoverageArm.Undetermined"/> for a target measured 167 times in
    /// a week, and the MCP tool's 168-hour default cost 242 ms against 41 ms over a day on a diagnostic that runs on every call.</para>
    ///
    /// <para>The question is about current state (can the login read <c>pg_stats</c>, does anything clear the size floor), as in
    /// <c>CollectorRuntimePrecondition</c>. A day gives the distinct-table count a span, bounds the chunks scanned, and is the
    /// subject collector's own cadence.</para>
    ///
    /// <para>Anchored on <paramref name="endUtc"/>, so an <c>as_of</c> read gets contemporary evidence. The span lives on
    /// <see cref="PgColumnStatsCoverage.EvidenceHours"/> so the census label and the query share one figure.</para>
    /// </summary>
    internal static DateTime EvidenceStart(DateTime endUtc) =>
        endUtc.AddHours(-PgColumnStatsCoverage.EvidenceHours);

    /// <summary>The raw evidence, for callers that want the counts rather than the sentence.</summary>
    public static async Task<PgColumnStatsCoverageEvidence> GetCoverageEvidenceAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(CoverageEvidenceSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the bind, for the reason the row read below documents: Kind=Utc
           infers timestamptz and the comparison against these naive columns then resolves at the store
           session's TimeZone, which east of UTC slides the window off the data. An evidence read that
           silently returned nothing would answer Undetermined on a server that has the evidence. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            return new PgColumnStatsCoverageEvidence(false, 0, 0);
        }

        return new PgColumnStatsCoverageEvidence(
            EvidenceCollectorRan: !reader.IsDBNull(0) && reader.GetBoolean(0),
            CandidateTables: reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
            TablesWithVisibleStatistics: reader.IsDBNull(2) ? 0 : reader.GetInt32(2));
    }

    public static async Task<List<PgColumnStatRow>> GetPgColumnStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgColumnStatRow>();
        await using var command = postgres.CreateCommand(PgColumnStatsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, same convention as every other PostgreSQL read here: Npgsql
           does not reject Kind=Utc, it infers timestamptz, and PostgreSQL then resolves the comparison
           against these NAIVE timestamp columns at the store session's TimeZone — so east of UTC the window
           slides off the data and the read returns nothing at all. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgColumnStatRow(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? null : reader.GetString(1),
                TableName: reader.IsDBNull(2) ? null : reader.GetString(2),
                ColumnName: reader.IsDBNull(3) ? null : reader.GetString(3),
                NDistinct: reader.IsDBNull(4) ? null : reader.GetDouble(4),
                NullFrac: reader.IsDBNull(5) ? null : reader.GetDouble(5),
                AvgWidth: reader.IsDBNull(6) ? null : reader.GetInt32(6),
                Correlation: reader.IsDBNull(7) ? null : reader.GetDouble(7),
                TopValueFrequency: reader.IsDBNull(8) ? null : reader.GetDouble(8),
                CommonValueCount: reader.IsDBNull(9) ? null : reader.GetInt32(9),
                CaptureTime: reader.IsDBNull(10)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(10), DateTimeKind.Utc)));
        }

        return rows;
    }
}
