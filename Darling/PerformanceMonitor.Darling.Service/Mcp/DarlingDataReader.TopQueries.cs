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
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/* #12489: the top-queries reads, raw and hourly. */
internal static partial class DarlingDataReader
{
    /* ─────────────────────────── top queries ─────────────────────────── */

    /// <summary>The FROM-clause placeholder <see cref="TopQueriesHourlySql"/> carries — replaced with
    /// <see cref="RollupCoverage.StitchedRelationSql"/>'s answer at call time. Never hardcode
    /// <c>query_stats_interval_hourly</c> or <c>query_stats_hourly</c> in its place; see
    /// <see cref="GetTopQueriesByCpuHourlyAsync"/>.</summary>
    public const string TopQueriesHourlyFromPlaceholder = RollupCoverage.HourlyFromPlaceholder;

    /// <summary>#5329: the placeholder <see cref="TopQueriesHourlySql"/> carries for the three reads/writes sums —
    /// <see cref="TopRankings.HourlyIoSums"/> on <c>query_stats_io_hourly</c>, <see cref="TopRankings.HourlyNoIoSums"/>
    /// (typed NULLs) on the stitched shape, which has no such columns.</summary>
    public const string TopQueriesHourlyIoSumsPlaceholder = "$IOSUMS$";

    /* #5329: HourlyFirstBucketSql, HourlyFirstBucketSingleRelationSql and the probe itself live in Storage
       (RollupCoverage.GetHourlyFirstBucketAsync), so the Viewer's grids run the same per-server probe. */

    /// <summary>The placeholder the hourly reads carry where the materialization-ceiling bound goes. It is replaced
    /// with <see cref="CeilingClause"/> when the ceiling is known and with the empty string when it is not.</summary>
    private const string CeilingPlaceholder = RollupCoverage.HourlyCeilingPlaceholder;

    /// <summary>The ceiling bound: a bucket at or after the relation's materialization ceiling is never read, so
    /// "nothing after the ceiling was read" holds by construction. <paramref name="ordinal"/> is the bound
    /// parameter's position; the value is bound, never computed in SQL.</summary>
    private static string CeilingClause(int ordinal) => RollupCoverage.HourlyCeilingClause(ordinal);

    /// <summary>Awaits a probe task whose result is no longer wanted so its fault is observed, never thrown over
    /// the exception already in flight.</summary>
    private static async Task ObserveAsync(Task task)
    {
        try { await task; }
        catch (Exception) { /* the ranked read's own exception is the one that propagates. */ }
    }

    /// <summary>The materialization ceiling of the relation that serves the END of an hourly window: the
    /// successor when the read is stitched (the successor serves everything from the stitch floor on), otherwise
    /// the one relation the splice names. Null when that relation has no measured ceiling (nothing materialized,
    /// or an unknown coverage).</summary>
    private static DateTime? HourlyEndCeiling(RollupCoverage coverage, string legacy, DateTime startUtc)
        => coverage.HourlyEndCeiling(legacy, startUtc);

    /// <summary>
    /// #10226: the hourly relation a ranked top-queries read names for the splice (<see cref="RollupCoverage.StitchedRelationSql"/>),
    /// the ceiling (<see cref="RollupCoverage.HourlyEndCeiling"/>) and the first-bucket probe
    /// (<see cref="RollupCoverage.GetHourlyFirstBucketAsync"/>): the io hourly on the io route or where it alone serves the window
    /// (<see cref="RollupCoverage.IoServedHourlyFor"/>), else the legacy hourly. Both hold the same buckets and columns.
    /// </summary>
    internal static string TopQueriesHourlyRelation(RollupCoverage coverage, bool io, DateTime startUtc) =>
        io ? TimescaleSupport.QueryStatsIoHourlyView : coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, startUtc);

    /// <summary><see cref="TopQueriesHourlyRelation"/> for the top-procedures read.</summary>
    internal static string TopProceduresHourlyRelation(RollupCoverage coverage, bool io, DateTime startUtc) =>
        io ? TimescaleSupport.ProcedureStatsIoHourlyView : coverage.IoServedHourlyFor(TimescaleSupport.ProcedureStatsHourlyView, startUtc);

    /// <summary>
    /// The top-N groups by CPU over the rows that pass every filter. <paramref name="minMaxDop"/> is the lifetime <c>max_dop</c> floor
    /// (#3541).
    /// <para>A window past raw's floor routes to the hourly rollup (#4231), Daily clamped to Hourly. <paramref name="minMaxDop"/> and
    /// <paramref name="rollUpByHostObject"/> need raw-only columns, so they force raw
    /// (<see cref="TopQueriesReadResult.RawForced"/>).</para>
    /// </summary>
    public static Task<List<TopQueryRow>> GetTopQueriesByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopQueriesByCpuAsync(
            postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), rollUpByHostObject, minMaxDop, ranking, cancellationToken);

    /// <summary>#5245: <see cref="GetTopQueriesByCpuAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,bool,int,TopRanking,CancellationToken)"/>
    /// over a SET of databases (<see cref="DatabaseFilter.All"/> is every database).</summary>
    public static async Task<List<TopQueryRow>> GetTopQueriesByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default)
    {
        var result = await GetTopQueriesByCpuRoutedAsync(
            postgres, serverId, startUtc, endUtc, top, databases, rollUpByHostObject, minMaxDop, ranking, cancellationToken);
        return result.Rows;
    }

    /// <summary>#4231 stage 3: which tier <see cref="GetTopQueriesByCpuRoutedAsync"/> read (Daily is clamped to Hourly), the source of
    /// the tool's <c>tier_used</c>. <paramref name="RawForced"/> is true when age alone would have routed to the rollup but a raw-only
    /// filter kept the read on raw. <paramref name="HourlyFirstBucket"/> is the first rollup bucket this server holds inside the
    /// window (null when none, or on raw).</summary>
    public sealed record TopQueriesReadResult(
        List<TopQueryRow> Rows, RetentionTier Tier, bool RawForced = false, DateTime? HourlyFirstBucket = null, DateTime? HourlyCeiling = null,
        string? RetentionNotice = null,
        /* #5329: the hourly rows came from query_stats_io_hourly, so they carry logical reads, physical reads and
           logical writes (the stitched rollups carry none of them). */
        bool IoRoute = false,
        /* #5329: true only when the reads ranking itself sent the read to raw, because the io rollup was absent, empty or
           reached no further back than raw. A raw read forced by parallel_only / min_dop / host_object grouping leaves it
           false: those filters are the reason, and the io rollup was never consulted. */
        bool ReadsForcedRaw = false)
    {
        /// <summary>#9164: true when the raw-tier page was served by the hourly host rollup plus the raw edges, false when the raw statement
        /// served it (no whole hours, a hole in the rollup, or a store below V287). Internal: a test reads it, and neither the MCP tool nor
        /// the web mirror carries it in a reply.</summary>
        internal bool ServedByHostHourly { get; init; }
    }

    /// <summary>
    /// <see cref="GetTopQueriesByCpuAsync"/>'s routed form (#4231), exposing the tier it read so a caller can disclose it. Daily is
    /// clamped to Hourly. <paramref name="rollUpByHostObject"/> and <paramref name="minMaxDop"/> are raw-only and keep the read on raw.
    /// </summary>
    public static Task<TopQueriesReadResult> GetTopQueriesByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopQueriesByCpuRoutedAsync(
            postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), rollUpByHostObject, minMaxDop, ranking, cancellationToken);

    /// <summary>
    /// #5245: <see cref="GetTopQueriesByCpuRoutedAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,bool,int,TopRanking,CancellationToken)"/>
    /// over a set of databases. The list predicate (as in <see cref="DatabaseFilter.Clause"/>) is in every statement of every tier,
    /// including each <see cref="TopFill"/> refill round, so a refill never pulls a row from an unchosen database.
    /// <para>#13200: <paramref name="byQuery"/> gives one row per database and query hash on the raw tier, the grain the hourly tier has.</para>
    /// <para>#13236: <paramref name="keys"/> keeps the ranking pass to those pairs of database and query hash. It takes no part in the choice of the tier.</para>
    /// </summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    public static async Task<TopQueriesReadResult> GetTopQueriesByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default,
        QueryTagFilter? tags = null, DateTime? nowUtc = null, bool byQuery = false, TopKeyFilter? keys = null)
    {
    #pragma warning restore CA1068
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
        var tier = RetentionTierRouter.Resolve(
            DateTime.UtcNow, startUtc, rollups.QueryGrainHourly, dailyAvailable: false,
            coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));
        if (tier == RetentionTier.Daily)
        {
            tier = RetentionTier.Hourly;
        }

        var rawForced = false;
        if (tier == RetentionTier.Hourly && (minMaxDop > 0 || rollUpByHostObject))
        {
            tier = RetentionTier.Raw;
            rawForced = true;
        }

        /* #5329: the stitched rollups keep no per-query logical reads (#5226), but collect.query_stats_io_hourly keeps
           them beside every column the interval sibling has. When its floor reaches the window's start, EVERY ranking
           reads it (one route; the shared columns equal the interval sibling's, and the rows carry reads, physical
           reads and writes). Otherwise a reads ranking is a raw-only ask like the parallelism filter: raw when raw
           reaches the start, else whichever of raw and a partial io reaches further back, each with its own notice.
           Any other ranking keeps today's stitched route untouched. A store without io, or with it empty, answers
           a null floor, which never covers. */
        var ioRoute = false;
        var readsForcedRaw = false;
        if (tier == RetentionTier.Hourly)
        {
            switch (ChooseQueriesHourlyRoute(rollups, coverage, ranking, startUtc))
            {
                case HourlyRoute.Io:
                    ioRoute = true;
                    break;
                case HourlyRoute.Raw:
                    tier = RetentionTier.Raw;
                    rawForced = true;
                    readsForcedRaw = true;
                    break;
            }
        }

        /* #5226: a reads ranking that reads raw is partial on a window past what raw keeps, and the answer
           says so with the raw route's retention notice, the one the composed panels carry (BuildRetentionNotice,
           judged by the store's measured raw floor). Null when raw reaches the window's start, on a store with no
           rollups, for every other ranking, and (#5329) when the rows come from the io rollup, whose own partial
           window is disclosed by the hourly effective_start and HourlyWindowEdges.Note instead. */
        var retentionNotice = ranking != TopRanking.Reads || ioRoute
            ? null
            : ComposeStoreAvailability.BuildRetentionNotice("query_stats", ComposeRoute.Raw, startUtc, DateTime.UtcNow, rollups, coverage);

        Debug.Assert(!(tier == RetentionTier.Hourly && (minMaxDop > 0 || rollUpByHostObject)));
        if (tier == RetentionTier.Hourly)
        {
            var ceiling = HourlyEndCeiling(coverage, TopQueriesHourlyRelation(coverage, ioRoute, startUtc), startUtc);
            var (hourlyRows, firstBucket) = await GetTopQueriesByCpuHourlyAsync(postgres, coverage, serverId, startUtc, endUtc, top, databases, ceiling, ranking, ioRoute, tags, keys, cancellationToken);
            firstBucket = await CountedFirstBucketAsync(postgres, coverage, ioRoute ? TimescaleSupport.QueryStatsIoHourlyView : TimescaleSupport.QueryStatsHourlyView, ioRoute, serverId, startUtc, endUtc, firstBucket, ceiling, cancellationToken);
            return new TopQueriesReadResult(hourlyRows, RetentionTier.Hourly, HourlyFirstBucket: firstBucket, HourlyCeiling: ceiling, IoRoute: ioRoute);
        }

        /* The two detail timestamps are stored on the monitored server's own clock; they are converted to naive
           UTC per row through the server's clock, as every other server-local column on the MCP surface is. */
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        /* #2235: same parameters, same columns, different GROUP BY — see TopQueriesByHostObjectSql. */
        /* #5984: the query tag filter sits in the ranking pass (and, rolled up, in the wide pass), ahead of the cap. */
        var rawSql = QueryTagReadJoin.Apply(TopKeyFilter.Mark(
            TopRankings.Apply(rollUpByHostObject ? TopQueriesByHostObjectSql : byQuery ? TopQueriesByQuerySql : TopQueriesSql, ranking, hourly: false), keys, TopKeyFilter.Anchor.QueryRank), serverId, tags);
        /* #9164: a window with whole hours the hourly host rollup holds ranks them from the rollup and reads raw only for the edges.
           The answer is the raw answer, row for row; a hole in the rollup (or a store below V287) reads the raw statement below. */
        var hostMid = PlanTopQueriesHostHourlyMid(startUtc, endUtc, nowUtc ?? DateTime.UtcNow);
        if (hostMid is not null)
        {
            var hostHourlySql = QueryTagReadJoin.Apply(TopKeyFilter.Mark(
                TopRankings.ApplyHostHourly(rollUpByHostObject ? TopQueriesByHostObjectHostHourlySql : byQuery ? TopQueriesByQueryHostHourlySql : TopQueriesHostHourlySql, ranking), keys, TopKeyFilter.Anchor.QueryRank), serverId, tags);
            var routedRows = await TryReadTopQueriesHostHourlyAsync(
                postgres, hostMid, hostHourlySql, serverId, startUtc, endUtc, top, databases, minMaxDop, clock, keys, cancellationToken);
            if (routedRows is not null)
            {
                return new TopQueriesReadResult(routedRows, RetentionTier.Raw, rawForced, RetentionNotice: retentionNotice, ReadsForcedRaw: readsForcedRaw) { ServedByHostHourly = true };
            }
        }

        /* #5313: the WAITFOR trim can leave the page short; TopFill asks again with a larger candidate limit ($7)
           while more candidates exist, under its bound. */
        var rows = await TopFill.RunAsync(top, async candidates =>
        {
        await using var command = postgres.CreateCommand(rawSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        BindTopQueriesParameters(command, serverId, startUtc, endUtc, top, databases, minMaxDop, candidates);
        keys?.Bind(command);
        return await ReadTopQueryPageAsync(command, clock, cancellationToken);
        });

        return new TopQueriesReadResult(rows, RetentionTier.Raw, rawForced, RetentionNotice: retentionNotice, ReadsForcedRaw: readsForcedRaw);
    }

    /// <summary>
    /// #5329: <see cref="TopRankings.ChooseHourlyRoute"/> over what the store measured. The io floor counts only when
    /// <paramref name="rollups"/> says the relation exists, and an empty one answers a null floor, which never covers.
    /// </summary>
    public static HourlyRoute ChooseQueriesHourlyRoute(RollupAvailability rollups, RollupCoverage coverage, TopRanking ranking, DateTime startUtc)
    {
        var ioFloor = rollups.Has(TimescaleSupport.QueryStatsIoHourlyView)
            ? coverage.FloorOf(TimescaleSupport.QueryStatsIoHourlyView)
            : null;
        var rawOldest = RollupCoverage.RawTableFor(TimescaleSupport.QueryStatsHourlyView) is string rawTable
            ? coverage.RawOldestOf(rawTable)
            : null;
        return TopRankings.ChooseHourlyRoute(ranking, startUtc, ioFloor, rawOldest);
    }

    /// <summary>
    /// #5329: <see cref="ChooseQueriesHourlyRoute"/>'s procedure_stats twin, over <c>procedure_stats_io_hourly</c>'s floor and
    /// <c>procedure_stats</c>'s oldest row.
    /// </summary>
    public static HourlyRoute ChooseProceduresHourlyRoute(RollupAvailability rollups, RollupCoverage coverage, TopRanking ranking, DateTime startUtc)
    {
        var ioFloor = rollups.Has(TimescaleSupport.ProcedureStatsIoHourlyView)
            ? coverage.FloorOf(TimescaleSupport.ProcedureStatsIoHourlyView)
            : null;
        var rawOldest = RollupCoverage.RawTableFor(TimescaleSupport.ProcedureStatsHourlyView) is string rawTable
            ? coverage.RawOldestOf(rawTable)
            : null;
        return TopRankings.ChooseHourlyRoute(ranking, startUtc, ioFloor, rawOldest);
    }

    /// <summary>Binds the eight parameters the raw top-queries statements share: $1 to $3 the window, $4 the page size, $5 the databases,
    /// $6 the parallelism floor, $7 the candidate limit and $8 the databases left out (#7725).</summary>
    private static void BindTopQueriesParameters(
        NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases, int minMaxDop, int candidates)
    {
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, top);
        AddDatabases(command, databases);
        AddInt(command, minMaxDop);
        AddInt(command, candidates);
        /* #7725: $8, the databases this ranking leaves out (NULL = none), in the ranking pass of both raw statements. */
        command.Parameters.Add(databases.ExcludeParameter());
    }

    /// <summary>Runs a top-queries statement (raw or host-hourly: the same columns) and reads its page and its candidate count.</summary>
    private static async Task<(List<TopQueryRow> Page, int CandidateCount)> ReadTopQueryPageAsync(NpgsqlCommand command, ServerClock clock, CancellationToken cancellationToken)
    {
        var page = new List<TopQueryRow>();
        var candidateCount = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* #5313: the count rides on a row of its own too; page_ord (44) is NULL on that one, so it is not a page row. */
            candidateCount = reader.IsDBNull(45) ? 0 : Convert.ToInt32(reader.GetValue(45), CultureInfo.InvariantCulture);
            if (reader.IsDBNull(44))
            {
                continue;
            }

            page.Add(new TopQueryRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),   /* host_object_name (#2012 stage 2) */
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? "" : reader.GetString(4),
                reader.IsDBNull(5) ? "" : reader.GetString(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                reader.IsDBNull(14) ? 0 : Convert.ToInt32(reader.GetValue(14)),
                reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15)),
                reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
                reader.IsDBNull(20) ? "" : reader.GetString(20),
                reader.IsDBNull(21) ? 0 : reader.GetInt64(21),
                reader.IsDBNull(22) ? 1 : reader.GetInt64(22),
                ReadTopQueryDetail(reader, 23, clock)));
        }

        return (page, candidateCount);
    }

    /// <summary>#13865: the start an hourly read names. <paramref name="firstBucket"/> is looked up inside the range, so a quiet start
    /// reads like missing history: when the rollup holds buckets from before the range, the read counts from the range's first hour
    /// edge. A failed lookup keeps <paramref name="firstBucket"/>. <paramref name="alone"/>: the rows came from <paramref name="hourlyView"/> only.</summary>
    private static async Task<DateTime?> CountedFirstBucketAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, string hourlyView, bool alone, int serverId, DateTime startUtc, DateTime endUtc,
        DateTime? firstBucket, DateTime? ceiling, CancellationToken cancellationToken)
    {
        if (!RawWindowFloor.IsTruncated(firstBucket, startUtc))
        {
            return firstBucket;
        }

        try
        {
            return await coverage.HourlyReachesBackAsync(postgres, hourlyView, serverId, startUtc, McpCommandDeadlines.ReadSeconds, cancellationToken, alone)
                ? HourlyWindowEdges.ServedSpan(startUtc, null, endUtc, ceiling).Start
                : firstBucket;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return firstBucket;
        }
    }

    /// <summary>The detail columns of <see cref="TopQueriesSql"/> / <see cref="TopQueriesByHostObjectSql"/>, 21
    /// consecutive fields from <paramref name="first"/>: two timestamps (converted to naive UTC through
    /// <paramref name="clock"/>), sixteen integer extremes, CLR time, the
    /// plan generation and the peak CPU rate.</summary>
    private static TopQueryDetail ReadTopQueryDetail(NpgsqlDataReader reader, int first, ServerClock clock)
    {
        DateTime? Time(int i) => DarlingServerClockReader.ToUtc(clock, reader, first + i);
        long? Long(int i) => reader.IsDBNull(first + i) ? null : Convert.ToInt64(reader.GetValue(first + i), CultureInfo.InvariantCulture);
        return new TopQueryDetail(
            Time(0), Time(1),
            Long(2), Long(3), Long(4), Long(5), Long(6), Long(7), Long(8), Long(9),
            Long(10), Long(11), Long(12), Long(13), Long(14), Long(15), Long(16), Long(17),
            Long(18), Long(19),
            reader.IsDBNull(first + 20) ? null : reader.GetDouble(first + 20));
    }

    /// <summary>
    /// The hourly-rollup arm of <see cref="GetTopQueriesByCpuRoutedAsync"/> (#4231). The FROM clause comes only from
    /// <see cref="RollupCoverage.StitchedRelationSql"/>, and the first-bucket probe runs concurrently over it. Rows carry
    /// <c>host_object_name = null</c>, and columns the rollup lacks are zero here and null on the MCP payload.
    /// </summary>
    private static async Task<(List<TopQueryRow> Rows, DateTime? FirstBucket)> GetTopQueriesByCpuHourlyAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc,
        int top, DatabaseFilter databases, DateTime? ceiling, TopRanking ranking, bool io, QueryTagFilter? tags, TopKeyFilter? keys, CancellationToken cancellationToken)
    {
        /* #5329: the io route names collect.query_stats_io_hourly itself — one relation, no successor, no stitch — and
           selects the three sums; every other read splices the stitched relation as before and projects typed NULLs.
           #10226: a read that is not on the io route names the io hourly too where the interval hourly alone serves the window and the io
           hourly reaches as far back into it (TopQueriesHourlyRelation); its columns stay the stitched shape's. */
        var relation = TopQueriesHourlyRelation(coverage, io, startUtc);
        /* #10226: the io route can start before the io hourly's floor (it is taken where the io hourly reaches further back than raw), and the
           stitch below that floor reads the frozen interval hourly, which has no I/O sums. The io route reads the io hourly alone and discloses
           its first bucket. */
        var fromClause = io
            ? $"collect.{relation} AS f"
            : coverage.StitchedRelationSql(relation, "f", startUtc, RollupCoverage.StitchTier.Hourly);
        var sql = TopRankings.Apply(TopQueriesHourlySql, ranking, hourly: true, io: io, floatSums: true)
            .Replace(TopQueriesHourlyFromPlaceholder, fromClause, StringComparison.Ordinal)
            .Replace(TopQueriesHourlyIoSumsPlaceholder, io ? TopRankings.HourlyIoFloatSums : TopRankings.HourlyNoIoSums, StringComparison.Ordinal)
            .Replace(CeilingPlaceholder, ceiling is null ? "" : CeilingClause(8), StringComparison.Ordinal);
        sql = QueryTagReadJoin.Apply(TopKeyFilter.Mark(sql, keys, TopKeyFilter.Anchor.QueryRank), serverId, tags);

        var firstBucketTask = coverage.GetHourlyFirstBucketAsync(
            postgres, relation,
            serverId, startUtc, endUtc, ceiling, McpCommandDeadlines.ReadSeconds, cancellationToken, alone: io);
        List<TopQueryRow> rows;
        try
        {
        /* #5313: the WAITFOR trim can leave the page short; TopFill asks again with a larger $6 while more
           candidates exist, under its bound. $6 is the candidate limit, $7 the databases left out (#7725), $8 the ceiling when there is one. */
        rows = await TopFill.RunAsync(top, async candidates =>
        {
            var page = new List<TopQueryRow>();
            var candidateCount = 0;
            /* #10111: the planner over-counts the rows through the Gather on a wide window and keeps a serial plan, so the read runs in a
               short transaction at a lower parallel_tuple_cost (never lower than the store's own, and work_mem is left alone). One per
               round, on the connection the read uses, ended after the reader closes. */
            await using var parallelScope = await CollectionHealthRollupSupport.OpenParallelTupleCostReadAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
            await using var command = parallelScope.CreateCommand(sql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddWindow(command, serverId, startUtc, endUtc);
            AddInt(command, top);
            AddDatabases(command, databases);
            AddInt(command, candidates);
            /* #7725: $7, the databases this ranking leaves out (NULL = none); the ceiling, when there is one, is $8. */
            command.Parameters.Add(databases.ExcludeParameter());
            if (ceiling is not null)
            {
                AddTimestamp(command, ceiling.Value);
            }

            keys?.Bind(command);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                /* #5329: the page is database, hash, executions, cpu, elapsed, handle, text (0-6), the three io sums (7-9),
                   page_ord (10), then the candidate count (11). */
                candidateCount = reader.IsDBNull(11) ? 0 : Convert.ToInt32(reader.GetValue(11), CultureInfo.InvariantCulture);
                if (reader.IsDBNull(10))
                {
                    continue;
                }

                page.Add(new TopQueryRow(
                    reader.IsDBNull(0) ? "" : reader.GetString(0),
                    reader.IsDBNull(1) ? "" : reader.GetString(1),
                    HostObjectName: null,   /* the rollup has no host_object_name column. */
                    QueryPlanHash: "",
                    SqlHandle: reader.IsDBNull(5) ? "" : reader.GetString(5),
                    PlanHandle: "",
                    TotalExecutions: reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                    TotalCpuUs: reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                    TotalElapsedUs: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                    /* zero on the stitched shape (typed NULLs), the sums on the io route (#5329). */
                    TotalLogicalReads: reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                    TotalLogicalWrites: reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                    TotalPhysicalReads: reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                    TotalRows: 0, TotalSpills: 0,
                    MinDop: 0, MaxDop: 0,
                    MinCpuUs: 0, MaxCpuUs: 0, MinElapsedUs: 0, MaxElapsedUs: 0,
                    /* null = no raw row still holds this hash's text; the raw tier keeps "" for the same case. */
                    QueryText: reader.IsDBNull(6) ? null : reader.GetString(6),
                    DistinctTexts: 0,
                    DistinctQueryHashes: 1));
            }

            return (page, candidateCount);
        });
        }
        catch
        {
            await ObserveAsync(firstBucketTask);
            throw;
        }

        return (rows, await firstBucketTask);
    }
}
