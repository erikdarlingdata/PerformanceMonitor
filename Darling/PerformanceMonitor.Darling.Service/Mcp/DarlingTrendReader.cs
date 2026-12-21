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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side reads for the windowed-trend MCP tools (<see cref="DarlingMcpTrendTools"/>), over the same series the viewer's
/// chart partials read, so the MCP host never references the WPF project. Each read is STORED, keyed by <c>server_id</c>, windowed on
/// naive-UTC <c>collection_time</c>, bound <c>Kind=Unspecified</c> (a <c>Kind=Utc</c> DateTime maps to timestamptz and throws since Npgsql 6.0).
/// <para>
/// Result shapes mirror Lite's trend tools field-for-field (<see cref="DarlingDataReader"/>). RAW-tier SQL is byte-identical to the
/// viewer's read. Hourly-tier SQL is the Storage builder's text (<see cref="DurationTrendRouting"/>, #2353, #3541, #3666), aliased.
/// SQL strings are public so tests pin the dialect without a live Postgres.
/// </para>
/// </summary>
internal static class DarlingTrendReader
{
    /* ─────────────────────────── result records ─────────────────────────── */

    /// <summary>One memory-trend point: the four MB metrics per collection (Lite's <c>MemoryTrendPoint</c> minus its <c>TotalGrantedMb</c>
    /// overlay, which memory_stats never fills). The tool joins that per point from <see cref="MemoryGrantTrendPoint"/>, null with a note
    /// naming get_memory_grants where no snapshot aligns (#3529, #3548, <see cref="DarlingMcpTrendTools.GetMemoryTrend"/>).</summary>
    public sealed record MemoryTrendPoint(
        DateTime CollectionTime, double TotalServerMemoryMb, double TargetServerMemoryMb,
        double BufferPoolMb, double PlanCacheMb);

    /// <summary>One memory-grant-trend point: total granted workspace memory summed across every resource pool at one grants collection
    /// (#3548), the series <see cref="DarlingMcpTrendTools.GetMemoryTrend"/> joins onto the memory trend. Its collection_times are the
    /// grants collector's OWN stamps, seconds off the memory series', so the join is nearest-match.</summary>
    public sealed record MemoryGrantTrendPoint(DateTime CollectionTime, double TotalGrantedMb);

    /// <summary>
    /// One query-duration / execution-count trend point, shared by the three Performance-Trends siblings.
    /// <para><c>ExecutionCount</c> is a COUNT (#8073), the numerator of <c>ExecutionsPerSecond</c>, so summing it over a window gives the
    /// executions that ran. On plan-cache trends it sums RATED collections only (null when none). The rate is the one to chart.</para>
    /// </summary>
    public sealed record QueryDurationTrendPoint(
        DateTime CollectionTime, double? Value, long? ExecutionCount, double? ExecutionsPerSecond)
    {
        /// <summary>
        /// Whether this point carries a rate (#3541 A12). False when no denominator exists: the first differenced collection, a collection
        /// in the same second as its predecessor, or a plan-cache restart collection with no measurable interval (#3540, #3653). On a
        /// bucketed point (#3897), false only when EVERY collection in the bucket was one of those.
        /// </summary>
        public bool HasRate => Value.HasValue;

        /// <summary>The bucket's worst single collection's elapsed ms per second (#3897) — its busiest hour on the
        /// hourly tier, where the rollup holds no finer grain. Null on a Query Store point, which is not a bucket,
        /// and on an unrated one.</summary>
        public double? PeakElapsedMsPerSecond { get; init; }

        /// <summary>#11545: set only on a one-procedure trend point: the bucket's worker time over its executions (ms), matched to the
        /// point by the bucket's instant (<see cref="GetProcedureAvgCpuAsync"/>). Null where nothing executed in the bucket, never 0.
        /// Every other trend leaves it unset and never writes the key.</summary>
        public double? AvgCpuMs { get; init; }

        /// <summary>The first collection inside the point (#3897): what <c>effective_start</c> reports, because a
        /// bucketed point is stamped at its bucket's start and that is not a collection the store held. Null on
        /// an unbucketed point, whose own time is its collection.</summary>
        public DateTime? FirstCollectionTime { get; init; }

        /// <summary>How many collections in the point had no knowable rate and were left out of its rates
        /// (#3897): at most one on an unbucketed point (the point itself), any number in a bucket.</summary>
        public long UnratedCollections { get; init; }

        /// <summary>#8575: set only on a Query Store point whose interval was still OPEN when it was last captured: the seconds
        /// its totals cover (the newest snapshot that stored one of its rows, less the interval's start), shorter than the interval's
        /// length. The rates are over this, not over the whole interval, and are null when it is under
        /// <see cref="DarlingMcpTrendTools.PartialIntervalMinSeconds"/>. Null on a closed interval, a rollup point and every plan-cache point.</summary>
        public double? PartialCoveredSeconds { get; init; }

        /// <summary>#11187: set only on a raw Query Store point: the stored end of its interval (naive UTC, as <see cref="CollectionTime"/>
        /// is the start), so the span is read, not guessed from the gap to the next point. Null where the point stored no end, on a
        /// rollup point and on every plan-cache point. Lite's twin is <c>QueryTrendPoint.IntervalEnd</c>.</summary>
        public DateTime? IntervalEnd { get; init; }
    }

    /// <summary>One point of a single query's history (Lite's <c>QueryStatsHistoryRow</c>): interval deltas, DOP spread and plan hash,
    /// summed over the collections of one bucket (#8063), <see cref="CollectionTime"/> the bucket's start. Time metrics are microseconds
    /// (the tool converts to ms, as Lite does). <see cref="FirstCollectionTime"/> is the earliest collection in the bucket, and
    /// <see cref="CollectionCount"/> how many it holds, null on the hourly tier, whose rollup does not count them.</summary>
    public sealed record QueryHistoryPoint(
        DateTime CollectionTime, long DeltaExecutions, long DeltaCpuUs, long DeltaElapsedUs,
        long DeltaLogicalReads, long DeltaLogicalWrites, long DeltaPhysicalReads, long DeltaRows,
        long DeltaSpills, int? MinDop, int? MaxDop, string? QueryPlanHash, int? PlanCount = null,
        DateTime? FirstCollectionTime = null, int? CollectionCount = null);

    /// <summary>
    /// Which tier answered a query-history read (#2353). <c>raw</c> is <c>query_stats</c>. <c>hourly</c> is the aggregate, which keeps
    /// only executions, CPU and elapsed (other columns NULL, since zero is a claim). <see cref="EffectiveStartUtc"/> is LATER than
    /// requested when the aggregate does not reach back that far.
    /// </summary>
    public sealed record QueryHistoryResult(
        List<QueryHistoryPoint> Points, string Source, DateTime EffectiveStartUtc, bool Truncated,
        bool StartOlderThanTier = false, int? TierKeepsDays = null);

    /// <summary>
    /// #11325: the host object of one query_hash, read like <see cref="DarlingDataReader.TopQueriesByHostObjectSql"/> from raw
    /// <c>query_stats</c>. No row when raw does not hold the window or the hash is ad-hoc (NULL host). Several host objects: newest wins.
    /// The rollup's distinct-hash count is not read: no index bounds it and it cost seconds per get_query_trend call.
    /// </summary>
    internal const string HostObjectSql = $"""
        SELECT host_object_name
        FROM query_stats
        WHERE server_id = $1
        AND   query_hash = $3
        AND   database_name = $2
        AND   collection_time > $4
        AND   collection_time <= $5
        AND   host_object_name IS NOT NULL
        AND   {TimescaleSupport.IntervalHonestSourceFilter}
        ORDER BY collection_time DESC, host_object_name
        LIMIT 1
        """;

    /// <summary>
    /// #11325: not wrapped in a try/catch. It is an index read, and a swallowed error would hide a broken read behind an
    /// answer that just lacks the host_object keys.
    /// </summary>
    public static async Task<string?> GetHostObjectAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, string queryHash, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HostObjectSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, databaseName);
        DarlingMcpReadParameters.AddText(command, queryHash);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0) ? reader.GetString(0) : null;
    }

    /// <summary>
    /// The aggregate twin of <see cref="QueryHistorySql"/> over the hourly continuous aggregate (#2353), with the same reader ordinals so
    /// one mapper serves both. Columns the rollup lacks are typed NULLs, since zero would read as "none observed".
    /// <para>One point per bucket (#7608, #8063): measures are summed per <c>$6</c>-minute bucket, and a stitched relation
    /// (<see cref="RollupCoverage.StitchedRelationSql"/>) splits at one boundary so no hour counts twice.</para>
    /// </summary>
    public static readonly string QueryHistoryHourlySql = QueryHistoryHourlySqlFor(TimescaleSupport.QueryStatsHourlyView);

    /// <summary>
    /// <see cref="QueryHistoryHourlySql"/> over <paramref name="hourlyRelation"/>, the legacy view or its interval-honest successor
    /// (#3653), resolved by <see cref="RollupCoverage.HourlyRelationFor"/>.
    /// </summary>
    public static string QueryHistoryHourlySqlFor(string hourlyRelation) =>
        DurationTrendRouting.BuildQueryHistoryHourlySql(hourlyRelation);

    /* ─────────────────────────── memory trend ─────────────────────────── */

    /// <summary>The memory trend (the viewer's <c>MemoryTrendSql</c>): four MB metrics per collection, CAST to double precision.
    /// $1 server_id, $2/$3 window (naive UTC).</summary>
    public const string MemoryTrendSql = """
        SELECT
            collection_time,
            CAST(total_server_memory_mb AS double precision) AS total_server_memory_mb,
            CAST(target_server_memory_mb AS double precision) AS target_server_memory_mb,
            CAST(buffer_pool_mb AS double precision) AS buffer_pool_mb,
            CAST(plan_cache_mb AS double precision) AS plan_cache_mb
        FROM v_memory_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time
        """;

    public static async Task<List<MemoryTrendPoint>> GetMemoryTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<MemoryTrendPoint>();
        await using var command = postgres.CreateCommand(MemoryTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new MemoryTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4)));
        }

        return items;
    }

    /// <summary>
    /// Total granted MB per grants collection, joined onto the memory series by get_memory_trend (#3548). It is
    /// <see cref="TrendBucketSql.MemoryGrantPerCollectionSql"/> (#4349), unbucketed because <see cref="MemoryGrantTrendBucketedSql"/> does
    /// the bucketing. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string MemoryGrantTrendSql = $"""
        {TrendBucketSql.MemoryGrantPerCollectionSql}
        ORDER BY collection_time
        """;

    public static async Task<List<MemoryGrantTrendPoint>> GetMemoryGrantTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<MemoryGrantTrendPoint>();
        await using var command = postgres.CreateCommand(MemoryGrantTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new MemoryGrantTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1)));
        }

        return items;
    }

    /// <summary>
    /// The memory trend BUCKETED (#3960): levels averaged (never summed), stamped at bucket start. $1 server_id, $2/$3 window (naive UTC),
    /// $4 bucket minutes.
    /// </summary>
    public const string MemoryTrendBucketedSql = $"""
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(COALESCE(total_server_memory_mb, 0)) AS total_server_memory_mb,
            AVG(COALESCE(target_server_memory_mb, 0)) AS target_server_memory_mb,
            AVG(COALESCE(buffer_pool_mb, 0)) AS buffer_pool_mb,
            AVG(COALESCE(plan_cache_mb, 0)) AS plan_cache_mb
        FROM (
        {MemoryTrendSql}
        ) AS samples
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="MemoryTrendBucketedSql"/>.</summary>
    public static async Task<List<MemoryBucketPoint>> GetMemoryBucketsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var items = new List<MemoryBucketPoint>();
        await using var command = postgres.CreateCommand(MemoryTrendBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new MemoryBucketPoint(
                reader.GetDateTime(0),
                Number(reader, 1),
                Number(reader, 2),
                Number(reader, 3),
                Number(reader, 4)));
        }

        return items;
    }

    /// <summary>The memory-grant series in the same buckets (#3960), so get_memory_trend joins on the shared bucket.
    /// $1 server_id, $2/$3 window (naive UTC), $4 bucket minutes.</summary>
    public const string MemoryGrantTrendBucketedSql = $"""
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(total_granted_mb) AS avg_granted_mb,
            MAX(total_granted_mb) AS peak_granted_mb
        FROM (
        {MemoryGrantTrendSql}
        ) AS grants
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="MemoryGrantTrendBucketedSql"/>.</summary>
    public static async Task<List<GrantBucketPoint>> GetGrantBucketsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var items = new List<GrantBucketPoint>();
        await using var command = postgres.CreateCommand(MemoryGrantTrendBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new GrantBucketPoint(reader.GetDateTime(0), Number(reader, 1), Number(reader, 2)));
        }

        return items;
    }

    /// <summary>A numeric column as a double, 0 for NULL — the memory reads' long-standing reading of a missing level.</summary>
    private static double Number(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? 0 : Convert.ToDouble(reader.GetValue(ordinal), System.Globalization.CultureInfo.InvariantCulture);

    /* ─────────────────────────── perfmon trend ─────────────────────────── */

    /// <summary>
    /// One counter's value and per-interval delta trend: per collection, SUM the counter's instances object by object. An object with a
    /// <c>_Total</c> instance (Databases, Locks) contributes that row alone, else the sum of its instances. A counter name two objects
    /// share keeps both objects' rows (#7416). The outer SUMs CAST back to bigint for GetInt64. $1 server_id, $2 counter_name,
    /// $3/$4 window (naive UTC).
    /// <para>The interval is MAX, not SUM: it is the same sweep gap repeated per instance, so summing multiplies the denominator by the
    /// instance count. MAX also ignores a 0 from a first-seen instance.</para>
    /// <para>The type column (V132) is a type only where every summed row agrees (<c>MIN(min_type) = MAX(max_type)</c>), else NULL, so a
    /// mixed family is not classified by whichever id sorts first. The type expression and <c>NOT is_artifact</c> arms (#4476) match
    /// Lite's batched and bucketed reads.</para>
    /// <para>#4476: <c>lag</c>/<c>lead</c> of <c>cntr_value</c> per instance feed <see cref="WaitStatisticsArtifact.ArtifactPredicateSql"/>,
    /// which flags an isolated single-sample artifact before summing. Artifact rows leave the value SUMs (<c>FILTER (WHERE NOT
    /// is_artifact)</c>) but not the MAX interval or the type rule. <c>artifacts</c>, appended LAST, counts them for
    /// <see cref="PerfmonTrendBucketedSql"/>.</para>
    /// <para>A <c>static readonly string</c> because the artifact predicate is built at runtime.</para>
    /// </summary>
    public static readonly string PerfmonTrendSql = BuildPerfmonTrendSql();

    private static string BuildPerfmonTrendSql()
    {
        var isArtifact = "COALESCE((" + WaitStatisticsArtifact.ArtifactPredicateSql(
            "cntr_type", "object_name", "prev_value", "cntr_value", "next_value") + "), false)";
        /* #5562 L4b: the suffix test as LIKE, not right(object_name, 16) = '...'. On a compressed perfmon_stats chunk the right()
           call is a plain Filter, so the first arm (which returns nothing for any counter outside the Wait Statistics object)
           decompressed and materialized every row of the counter in the window and threw them all away: 12.5 s for 30 days of
           Batch Requests/sec on a large store. LIKE runs inside the columnar scan's Vectorized Filter. Same rows: the suffix has no
           wildcard character, and NULL still lands in the second arm only. The shared WaitStatisticsArtifact text (Lite and the
           Viewer) is left as it is. */
        var isWaitStatistics = $"object_name IS NOT NULL AND object_name LIKE '%{WaitStatisticsArtifact.ObjectNameSuffix}'";
        return $$"""
            SELECT
                collection_time,
                CAST(SUM(cntr_value) AS bigint) AS cntr_value,
                CAST(SUM(delta_cntr_value) AS bigint) AS delta_cntr_value,
                CAST(MAX(sample_interval_seconds) AS bigint) AS sample_interval_seconds,
                CASE WHEN MIN(min_type) = MAX(max_type) THEN MAX(max_type) END AS cntr_type,
                SUM(artifacts) AS artifacts
            FROM (
                SELECT
                    collection_time,
                    object_name,
                    CASE WHEN bool_or(instance_name = '_Total')
                         THEN SUM(cntr_value) FILTER (WHERE NOT is_artifact AND instance_name = '_Total')
                         ELSE SUM(cntr_value) FILTER (WHERE NOT is_artifact) END AS cntr_value,
                    CASE WHEN bool_or(instance_name = '_Total')
                         THEN SUM(delta_cntr_value) FILTER (WHERE NOT is_artifact AND instance_name = '_Total')
                         ELSE SUM(delta_cntr_value) FILTER (WHERE NOT is_artifact) END AS delta_cntr_value,
                    MAX(sample_interval_seconds) AS sample_interval_seconds,
                    MIN(cntr_type) AS min_type,
                    MAX(cntr_type) AS max_type,
                    COUNT(*) FILTER (WHERE is_artifact) AS artifacts
                FROM (
                    SELECT
                        collection_time,
                        object_name,
                        cntr_value,
                        delta_cntr_value,
                        sample_interval_seconds,
                        cntr_type,
                        instance_name,
                        {{isArtifact}} AS is_artifact
                    FROM (
                        SELECT
                            collection_time,
                            object_name,
                            instance_name,
                            cntr_value,
                            delta_cntr_value,
                            sample_interval_seconds,
                            cntr_type,
                            lag(cntr_value) OVER w AS prev_value,
                            lead(cntr_value) OVER w AS next_value
                        FROM v_perfmon_stats
                        WHERE server_id = $1
                        AND   counter_name = $2
                        AND   collection_time > $3
                        AND   collection_time <= $4
                        AND   {{isWaitStatistics}}
                        WINDOW w AS (PARTITION BY object_name, instance_name ORDER BY collection_time)

                        UNION ALL

                        SELECT
                            collection_time,
                            object_name,
                            instance_name,
                            cntr_value,
                            delta_cntr_value,
                            sample_interval_seconds,
                            cntr_type,
                            NULL AS prev_value,
                            NULL AS next_value
                        FROM v_perfmon_stats
                        WHERE server_id = $1
                        AND   counter_name = $2
                        AND   collection_time > $3
                        AND   collection_time <= $4
                        AND   NOT ({{isWaitStatistics}})
                    ) AS raw
                ) AS flagged
                GROUP BY collection_time, object_name
            ) AS objects
            GROUP BY collection_time
            ORDER BY collection_time
            """;
    }

    /// <summary>
    /// A perfmon counter BUCKETED (#3960): <see cref="PerfmonTrendSql"/>'s per-collection sums in <c>$5</c>-minute buckets with the average,
    /// largest and last value, and deltas summed per interval class (rated, unknowable 0, unrecorded NULL) with the rated seconds. Which
    /// one a point publishes depends on the counter's kind (<see cref="TrendPayloads.PerfmonTrend"/>). The rate's peak is the busiest
    /// single rated collection. $1 server_id, $2 counter_name, $3/$4 window (naive UTC), $5 bucket minutes.
    /// <para>#4476: <c>artifacts_set_aside</c>, appended LAST, SUMs the inner <c>artifacts</c>. <see cref="GetPerfmonBucketsAsync"/> tells a
    /// bucket that set aside every row from "nothing collected".</para>
    /// <para>A <c>static readonly string</c>, built after <see cref="PerfmonTrendSql"/> in field-initializer order.</para>
    /// </summary>
    public static readonly string PerfmonTrendBucketedSql = $$"""
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $3) AS bucket_start,
            AVG(cntr_value) AS avg_value,
            MAX(cntr_value) AS max_value,
            (array_agg(cntr_value ORDER BY collection_time DESC))[1] AS last_value,
            SUM(delta_cntr_value) FILTER (WHERE sample_interval_seconds > 0) AS rated_delta,
            SUM(sample_interval_seconds) FILTER (WHERE sample_interval_seconds > 0) AS rated_seconds,
            COUNT(*) FILTER (WHERE sample_interval_seconds = 0) AS unknowable_collections,
            SUM(delta_cntr_value) FILTER (WHERE sample_interval_seconds = 0) AS unknowable_delta,
            SUM(delta_cntr_value) FILTER (WHERE sample_interval_seconds IS NULL) AS unrecorded_delta,
            MAX(CAST(delta_cntr_value AS double precision) / NULLIF(sample_interval_seconds, 0)) AS peak_per_second,
            CASE WHEN MIN(cntr_type) = MAX(cntr_type) THEN MAX(cntr_type) END AS cntr_type,
            SUM(artifacts) AS artifacts_set_aside
        FROM (
        {{PerfmonTrendSql}}
        ) AS collections
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="PerfmonTrendBucketedSql"/>. A bucket whose instance rows were all set aside as artifacts (NULL summed value,
    /// positive <c>artifacts_set_aside</c>, #4476) is dropped from <see cref="PerfmonBucketsResult.Points"/> and not published as a
    /// fabricated 0, but its count still rides into <see cref="PerfmonBucketsResult.ArtifactsSetAside"/>.</summary>
    public static async Task<PerfmonBucketsResult> GetPerfmonBucketsAsync(
        NpgsqlDataSource postgres, int serverId, string counterName, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var items = new List<PerfmonBucketPoint>();
        long artifactsSetAsideTotal = 0;
        await using var command = postgres.CreateCommand(PerfmonTrendBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, counterName);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var artifactsSetAside = reader.IsDBNull(11) ? 0 : Convert.ToInt64(reader.GetValue(11));
            artifactsSetAsideTotal += artifactsSetAside;
            if (reader.IsDBNull(1) && artifactsSetAside > 0)
            {
                /* Every row in this bucket was set aside: no genuine reading survived to average, so this
                   is not a bucket with nothing collected — skip it rather than manufacture a 0. Its count
                   is already folded into artifactsSetAsideTotal above. */
                continue;
            }

            items.Add(new PerfmonBucketPoint(
                reader.GetDateTime(0),
                Number(reader, 1),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? null : Convert.ToInt64(reader.GetValue(4)),
                reader.IsDBNull(5) ? null : Convert.ToInt64(reader.GetValue(5)),
                reader.IsDBNull(6) ? 0 : Convert.ToInt64(reader.GetValue(6)),
                reader.IsDBNull(7) ? null : Convert.ToInt64(reader.GetValue(7)),
                reader.IsDBNull(8) ? null : Convert.ToInt64(reader.GetValue(8)),
                reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9)),
                reader.IsDBNull(10) ? null : reader.GetInt32(10),
                artifactsSetAside));
        }

        return new PerfmonBucketsResult(items, artifactsSetAsideTotal);
    }

    /// <summary>Return shape of <see cref="GetPerfmonBucketsAsync"/> (#4476): the published points plus the TOTAL artifacts set aside over
    /// the window. It is separate because a bucket whose rows were all artifacts is dropped from <paramref name="Points"/>, so summing
    /// <see cref="PerfmonBucketPoint.ArtifactsSetAside"/> from the points would lose that bucket's count.</summary>
    public sealed record PerfmonBucketsResult(List<PerfmonBucketPoint> Points, long ArtifactsSetAside);

    /// <summary>
    /// The distinct counter names collected over the window, ordered by name, for the get_perfmon_trend "not_collected" hint (Lite's
    /// <c>GetDistinctPerfmonCountersAsync</c> / the viewer's <c>DistinctPerfmonCountersSql</c>). $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string DistinctPerfmonCountersSql = """
        SELECT DISTINCT counter_name, lower(counter_name) AS name_key
        FROM v_perfmon_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY lower(counter_name), counter_name
        """;

    public static async Task<List<string>> GetDistinctPerfmonCountersAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<string>();
        await using var command = postgres.CreateCommand(DistinctPerfmonCountersSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        return items;
    }

    /* ─────────────────────────── file I/O latency trend ─────────────────────────── */

    /// <summary>
    /// The file I/O series ranking (#3897): <see cref="FileIoSeriesSql"/> and <see cref="FileIoTrendSql"/> share this ordering (#5425). A
    /// series is a (database, file type) pair, or each file when <c>$4</c> holds exactly one database (#5244). Ranked by summed stall
    /// (read + write ms), not operations, because the read finds where storage is SLOW. Operations then names break ties. Only rows that
    /// did work rank. $1 server_id, $2/$3 window (naive UTC), $4 databases (one text[], NULL = all).
    /// </summary>
    private const string FileIoRankedCte = """
        per_file AS (
            /* #11777: one row per file first, so the grouping hashes and the series level below counts files without sorting
               the window, which a COUNT(DISTINCT file_name) over the raw rows needs. */
            SELECT
                database_name,
                file_type,
                file_name,
                SUM(delta_stall_read_ms + delta_stall_write_ms) AS stall_ms,
                SUM(delta_reads + delta_writes) AS ops
            FROM v_file_io_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   (delta_reads > 0 OR delta_writes > 0)
            /* #3540: a restart row's delta is not knowable, and the trend below drops it — so it must not rank a
               series either, or a restart's garbage delta could chart a series ahead of the ones that worked. */
            AND   sample_interval_seconds IS DISTINCT FROM 0
            GROUP BY database_name, file_type, file_name
        ),
        ranked AS (
            SELECT
                database_name,
                file_type,
                CASE WHEN cardinality($4::text[]) = 1 THEN file_name END AS file_name,
                COUNT(file_name) AS files,
                CAST(SUM(stall_ms) AS bigint) AS stall_ms,
                CAST(SUM(ops) AS bigint) AS ops,
                ROW_NUMBER() OVER (
                    ORDER BY SUM(stall_ms) DESC,
                             SUM(ops) DESC,
                             database_name,
                             file_type,
                             CASE WHEN cardinality($4::text[]) = 1 THEN file_name END
                ) AS series_rank
            FROM per_file
            GROUP BY database_name, file_type, CASE WHEN cardinality($4::text[]) = 1 THEN file_name END
        )
        """;

    /// <summary>
    /// The first of get_file_io_trend's two reads (#3897): every active series in rank order, whose count picks the bucket width.
    /// $1 server_id, $2/$3 window (naive UTC), $4 databases (NULL = all).
    /// </summary>
    public const string FileIoSeriesSql = $"""
        WITH {FileIoRankedCte}
        SELECT database_name, file_type, file_name, files, stall_ms, ops, series_rank
        FROM ranked
        ORDER BY series_rank
        """;

    /// <summary>
    /// The second read (#3897): every ranked series bucketed. The top <c>$5</c> keep their own line, the rest fold into ONE "(other)" line.
    /// <para>The fold happens per COLLECTION, before bucketing, so "(other)" is one pooled file whose peak is the pooled latency at its
    /// worst collection.</para>
    /// <para>Latency is a ratio of sums (bucket stall over bucket operations), NULL when the bucket did no reads or writes, since
    /// <c>ELSE 0</c> would publish 0.00 ms. The peak is the worst single collection's ratio.</para>
    /// <para>Rows with stored <c>sample_interval_seconds</c> 0 (a restart, #3540) are dropped, <c>IS DISTINCT FROM 0</c> keeps pre-V127
    /// NULLs. Points are stamped at bucket start, the first at window start. $1 server_id, $2/$3 window (naive UTC), $4 databases
    /// (NULL = all), $5 ranked series kept, $6 bucket minutes.</para>
    /// <para>The raw rows join a small ranking once (#5425, #11777): <c>series</c> totals with one hash aggregate and <c>keyed</c> is
    /// materialized. Stale statistics make the planner pick a nested loop, so the read runs under
    /// <see cref="FileIoTrendJoinSettingSql"/>, which leaves a hash join. <c>TrendStaleStatsLiveTests</c> runs it in that state.</para>
    /// </summary>
    public const string FileIoTrendSql = $"""
        WITH series AS (
            /* #11777: the totals are grouped here, not put on every raw row as window sums, which sort the whole window. */
            SELECT
                database_name,
                file_type,
                CASE WHEN cardinality($4::text[]) = 1 THEN file_name END AS file_name,
                SUM(delta_stall_read_ms + delta_stall_write_ms) FILTER (WHERE delta_reads > 0 OR delta_writes > 0) AS stall_ms,
                SUM(delta_reads + delta_writes) FILTER (WHERE delta_reads > 0 OR delta_writes > 0) AS ops
            FROM v_file_io_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   sample_interval_seconds IS DISTINCT FROM 0
            GROUP BY database_name, file_type, CASE WHEN cardinality($4::text[]) = 1 THEN file_name END
            HAVING COUNT(*) FILTER (WHERE delta_reads > 0 OR delta_writes > 0) > 0
        ),
        ranked_series AS (
            SELECT
                database_name,
                file_type,
                file_name,
                DENSE_RANK() OVER (
                    ORDER BY stall_ms DESC,
                             ops DESC,
                             database_name,
                             file_type,
                             file_name
                ) AS series_rank
            FROM series
        ),
        keyed AS (
            /* grp 1..$5 is a charted series, 0 is the "(other)" fold. A row with no database or no file type has no name to
               chart: its series keeps its place in the ranking above and is left out here. */
            SELECT
                database_name,
                file_type,
                file_name,
                CASE WHEN series_rank <= $5 THEN series_rank ELSE 0 END AS grp
            FROM ranked_series
            WHERE database_name IS NOT NULL
            AND   file_type IS NOT NULL
        ),
        per_collection_grp AS (
            /* The fold happens here, per COLLECTION and before bucketing, on a two-column key (collection_time, grp) so the
               hash aggregate stays narrow. The two arms are the two grains of file_name: it is part of the series only when $4
               holds exactly one database. One join with the name test inside it lets the planner turn the constant side into a
               filter on the ranking, estimate one row and scan the window once per series. */
            SELECT
                collection_time,
                grp,
                SUM(reads) AS reads,
                SUM(writes) AS writes,
                SUM(stall_read_ms) AS stall_read_ms,
                SUM(stall_write_ms) AS stall_write_ms
            FROM (
                SELECT
                    b.collection_time,
                    k.grp,
                    b.delta_reads AS reads,
                    b.delta_writes AS writes,
                    CAST(b.delta_stall_read_ms AS double precision) AS stall_read_ms,
                    CAST(b.delta_stall_write_ms AS double precision) AS stall_write_ms
                FROM v_file_io_stats AS b
                JOIN keyed AS k
                  ON  k.database_name = b.database_name
                  AND k.file_type = b.file_type
                WHERE cardinality($4::text[]) IS DISTINCT FROM 1
                AND   b.server_id = $1
                AND   b.collection_time > $2
                AND   b.collection_time <= $3
                AND   ($4::text[] IS NULL OR b.database_name = ANY($4))
                AND   b.sample_interval_seconds IS DISTINCT FROM 0
                UNION ALL
                SELECT
                    b.collection_time,
                    k.grp,
                    b.delta_reads,
                    b.delta_writes,
                    CAST(b.delta_stall_read_ms AS double precision),
                    CAST(b.delta_stall_write_ms AS double precision)
                FROM v_file_io_stats AS b
                JOIN keyed AS k
                  ON  k.database_name = b.database_name
                  AND k.file_type = b.file_type
                  AND COALESCE('v' || k.file_name, 'n') = COALESCE('v' || b.file_name, 'n')
                WHERE cardinality($4::text[]) = 1
                AND   b.server_id = $1
                AND   b.collection_time > $2
                AND   b.collection_time <= $3
                AND   b.database_name = ANY($4)
                AND   b.sample_interval_seconds IS DISTINCT FROM 0
            ) AS u
            GROUP BY collection_time, grp
        ),
        per_collection AS (
            SELECT
                g.collection_time,
                COALESCE(k.database_name, '(other)') AS database_name,
                COALESCE(k.file_type, '(other)') AS file_type,
                CASE
                    WHEN g.grp > 0 THEN k.file_name
                    WHEN cardinality($4::text[]) = 1 THEN '(other)'
                    ELSE NULL
                END AS file_name,
                g.reads,
                g.writes,
                g.stall_read_ms,
                g.stall_write_ms
            FROM per_collection_grp AS g
            LEFT JOIN keyed AS k
              ON  k.grp = g.grp
              AND g.grp > 0
        )
        SELECT
            GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            database_name,
            file_type,
            file_name,
            CAST(SUM(reads) AS bigint) AS reads,
            CAST(SUM(writes) AS bigint) AS writes,
            SUM(stall_read_ms) AS stall_read_ms,
            SUM(stall_write_ms) AS stall_write_ms,
            SUM(stall_read_ms) / NULLIF(CAST(SUM(reads) AS double precision), 0) AS avg_read_latency_ms,
            SUM(stall_write_ms) / NULLIF(CAST(SUM(writes) AS double precision), 0) AS avg_write_latency_ms,
            MAX(stall_read_ms / NULLIF(CAST(reads AS double precision), 0)) AS peak_read_latency_ms,
            MAX(stall_write_ms / NULLIF(CAST(writes AS double precision), 0)) AS peak_write_latency_ms
        FROM per_collection
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2, 3, 4
        """;

    /// <summary>Runs <see cref="FileIoSeriesSql"/>: the window's active series, in rank order.</summary>
    public static async Task<List<FileIoSeries>> GetFileIoSeriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        var items = new List<FileIoSeries>();
        await using var command = postgres.CreateCommand(FileIoSeriesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        command.Parameters.Add(databases.Parameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new FileIoSeries(
                reader.GetString(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetInt64(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.GetInt64(6)));
        }

        return items;
    }

    /// <summary>
    /// #5425, #11777: the setting <see cref="FileIoTrendSql"/> runs under. Both joins are equalities over one scan, so a hash join is right
    /// at every size and only stale statistics pick a nested loop. SET LOCAL ends with the transaction, so the pooled connection inherits nothing.
    /// </summary>
    internal const string FileIoTrendJoinSettingSql = "SET LOCAL enable_nestloop = off";

    /// <summary>Runs <see cref="FileIoTrendSql"/>: the top <paramref name="chartedSeries"/> series and the
    /// "(other)" fold, bucketed at <paramref name="bucketMinutes"/>.</summary>
    public static async Task<List<FileIoPoint>> GetFileIoTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        int chartedSeries, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var items = new List<FileIoPoint>();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var setting = new NpgsqlCommand(FileIoTrendJoinSettingSql, connection, transaction))
        {
            setting.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await setting.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var command = new NpgsqlCommand(FileIoTrendSql, connection, transaction);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddInt(command, chartedSeries);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new FileIoPoint(
                reader.GetDateTime(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetDouble(6),
                reader.IsDBNull(7) ? 0 : reader.GetDouble(7),
                reader.IsDBNull(8) ? null : reader.GetDouble(8),
                reader.IsDBNull(9) ? null : reader.GetDouble(9),
                reader.IsDBNull(10) ? null : reader.GetDouble(10),
                reader.IsDBNull(11) ? null : reader.GetDouble(11)));
        }

        return items;
    }

    /* ─────────────────────────── query duration trend ─────────────────────────── */

    /// <summary>
    /// The query-stats duration trend (#3897, #3653): <see cref="DurationTrendRouting.BuildBucketedRawTrendSql"/> over <c>query_stats</c>,
    /// by alias. Per collection, the summed <c>delta_elapsed_time</c> (to ms) and <c>delta_execution_count</c> over the STORED
    /// <c>sample_interval_seconds</c>, then every collection counted in its bucket. The per-collection CTE is the viewer's
    /// <c>QueryDurationTrendSql</c> text, so the tool's buckets and the chart's points come from the same collections. It reads the base
    /// table because it projects no text (a <c>query_text</c> or <c>query_plan_xml</c> read goes through <c>v_query_stats</c> for the
    /// #1767 payload dimensions). Summed bigints come back numeric, so the reads Convert tolerantly. $1 server_id, $2/$3 window
    /// (naive UTC), $4 the guarded <c>text[]</c> database set (#5244, <see cref="DatabaseFilter.All"/> too, so the statement never
    /// changes with the selection), $5 bucket minutes.
    /// <para>Why an alias (#3653): the denominator is the stored interval, read three-state: MAX over the collection's rows, 0 to NULL (a
    /// restart collection is UNRATED), NULL to the LAG. A private LAG-only copy divided a restart collection into a confident 0.00 ms/sec.
    /// DarlingMcpTrendToolsTests pins the alias and the absence of the LAG-only text. A static readonly because the Storage side is a
    /// builder.</para>
    /// <para>An unrated collection has null rates and is KEPT (#3541 A12, #3540 A8). Three rows have no denominator: the first collection
    /// of a stretch with no recorded interval, a restart collection (stored interval 0), and two collections in one second. The CASE has
    /// no ELSE, since <c>ELSE 0</c> (#3642) would publish that unknowable as a measured 0.0. It is KEPT because the collection happened,
    /// <c>effective_start</c> is its instant, and a one-collection window is "no rate yet", not an empty series. Such a collection is
    /// left out of its bucket's rates, and a bucket with nothing else is the unrated point (#3897). The hourly twin has no such row, since
    /// its denominator is the bucket width.</para>
    /// </summary>
    public static readonly string QueryDurationTrendFilteredSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("query_stats", withDatabaseFilter: true);

    /* ───────────── the tier ladder and the hourly-tier SQL: aliases of DurationTrendRouting (#3653) ─────────────

       Everything in this block used to be DEFINED here. #3666 moved the definitions to Storage
       (DurationTrendRouting) because the desktop viewer's Performance Trends tab needed the identical
       decision and the identical hourly text and cannot reference this assembly (the #1661 / #2530
       arrangement: the viewer reads the store beside the service, never through it). That PR pinned this
       file's copies EQUAL to the Storage members in ViewerTrendRoutingPortTests rather than editing this
       file, which belonged to other lanes that night. Equality is a pin; it fails only after the two have
       drifted. #3684 made each member an ALIAS — a const bound to the Storage const, a static
       readonly bound to the Storage builder's output, an expression-bodied delegation for the pure
       functions — so there is one definition and nothing to drift. The names stay: DarlingMcpTrendTools,
       DarlingQueryTrendTieringTests and DarlingMcpTrendToolsTests read them by these names, the payload
       vocabulary they document (source / effective_start / window_truncated) is this reader's contract, and the
       reasoning for each — the wall-clock age rule, the bucket-width denominator, the ninety-minute slack —
       lives ONCE, on the Storage member each alias names. The SQL aliases are static readonly rather
       than const because the Storage side is a builder (one text with and one without the viewer's $4
       database filter), and a const cannot be initialized from a call; no consumer needed the const-ness
       (the tests read the values, and the reads pass them as command text). The two RAW-tier consts —
       QueryDurationTrendFilteredSql above and ProcedureDurationTrendFilteredSql below — joined the block last, once #3695
       had built the raw read in Storage and pinned the builder line-equal to the hand-kept procedure text:
       the query alias changed the tool's answer on one row class (see its remarks), the procedure alias
       changed nothing but where the text lives. */

    /// <summary>
    /// The seconds in one hourly-rollup bucket, the SQL literal the hourly trends divide by (#3653). DarlingMcpTrendToolsTests pins it
    /// equal to <see cref="TimescaleSupport.HourlyBucket"/>.
    /// </summary>
    public const string HourlyBucketSecondsSql = DurationTrendRouting.HourlyBucketSecondsSql;

    /// <summary>
    /// The hourly-tier twin of <see cref="QueryDurationTrendFilteredSql"/> (#3541 A2) over <c>query_stats_hourly</c>, for windows whose
    /// oldest point raw does not hold (<see cref="DurationTrendRouting.BuildBucketedHourlyTrendSql"/>, #3897). The denominator is the
    /// bucket width, a partly covered hour reads LOW, and the series trails the clock by up to three hours
    /// (<see cref="DurationTrendRouting.BuildHourlyTrendSql"/>). The payload STATES that trade (<c>aggregate_note</c>). The routed read
    /// builds this text from the route's resolved relation, and this constant is the builder over the legacy view, which every store has.
    /// $1 server_id, $2/$3 window (naive UTC), $4 bucket minutes (a whole number of hours).
    /// </summary>
    public static readonly string QueryDurationTrendHourlySql =
        DurationTrendRouting.BuildBucketedHourlyTrendSql(TimescaleSupport.QueryStatsHourlyView);

    /// <summary>
    /// The hourly-tier twin of <see cref="ProcedureDurationTrendFilteredSql"/> (#3541 A2, #3897) over <c>procedure_stats_hourly</c>.
    /// $1 server_id, $2/$3 window (naive UTC), $4 bucket minutes.
    /// </summary>
    public static readonly string ProcedureDurationTrendHourlySql =
        DurationTrendRouting.BuildBucketedHourlyTrendSql(TimescaleSupport.ProcedureStatsHourlyView, coverIdleHours: true);

    /// <summary>
    /// Which tier one unkeyed duration trend read serves from, and the evidence behind it (#3541 A2): the get_query_trend routing
    /// (<see cref="QueryHistoryResult"/>, #2353) for reads with no query key.
    /// <para><see cref="RawTable"/> and <see cref="HourlyView"/> are the pair read at each tier, and <see cref="Relation"/> is the one
    /// <see cref="Tier"/> picked. <see cref="HourlyView"/> is RESOLVED for this window (#3653): the interval-honest successor where it
    /// reaches as far back as the legacy (<see cref="RollupCoverage.HourlyRelationFor"/>), else the legacy. The TIER was decided over the
    /// legacy pair's coverage. <see cref="HourlyAvailable"/> and <see cref="Coverage"/> let the empty branch say why the tier holds
    /// nothing.</para>
    /// <para><see cref="RawRetentionApplies"/> is whether THIS grain's raw table can have had rows dropped, per grain and not per store
    /// (#1665, #1680). A grain with no rollup (plain PostgreSQL, a failed probe, #1664's partial build) has its purge paused and its rows
    /// intact, so "quiet, widen the window" is honest there. Where true, the empty branch must consider that rows were DROPPED.</para>
    /// <para>It is rollup EXISTENCE, not the gate's armed state (<c>RetentionHoldReading.Armed</c>), so it is an UPPER BOUND on "can have
    /// been dropped". Where raw's oldest row is MEASURED (<see cref="Coverage"/>) the measurement decides. Reading the gate's job state
    /// would cost a catalog round trip per empty answer.</para>
    /// <para><see cref="ResolvedAtUtc"/> is the wall clock the age decision was measured against, so the tool never names the clock itself
    /// (AsOfWindowAnchorTests pins that). Retention's clock is not the anchor (<see cref="ShouldUseRawTier"/>).</para>
    /// </summary>
    public sealed record DurationTrendRoute(
        RetentionTier Tier, string RawTable, string HourlyView, bool HourlyAvailable, TierCoverage Coverage,
        bool RawRetentionApplies, DateTime ResolvedAtUtc, string? HourlyFromClause = null,
        string? ProbeHourlyView = null, string? ProbeIoHourlyView = null)
    {
        /// <summary>The payload's <c>source</c> word: <c>raw</c> or <c>hourly</c>, get_query_trend's vocabulary
        /// — <see cref="DurationTrendRouting.SourceWord"/>, the one spelling the viewer's chart title also
        /// leads with (#3653), so a user reading the chart and an agent reading the payload get one word.</summary>
        public string Source => DurationTrendRouting.SourceWord(Tier);

        /// <summary>
        /// The hourly FROM-clause item for the bucketed and keyed builders (#3653 A6): the <see cref="RollupCoverage.StitchedRelationSql"/>
        /// output, <c>collect.&lt;HourlyView&gt;</c> aliased h when there is no successor, else the stitched UNION ALL past the successor's
        /// floor. Null on a test-only route.
        /// </summary>
        public string HourlyFromClauseOrDefault => HourlyFromClause ?? $"collect.{HourlyView} AS h";

        /// <summary>
        /// The NAME <see cref="HasAnySampleOnRouteAsync"/> probes (#3653 A6): the successor when the stitch applies (it exists and its floor
        /// is at or before the window's end, since the frozen legacy empties over time and would answer "never sampled" on a live store),
        /// else <see cref="HourlyView"/>. Null on a route built without resolving the stitch.
        /// </summary>
        public string ProbeHourlyViewOrDefault => ProbeHourlyView ?? HourlyView;

        /// <summary>The relation the read actually walks.</summary>
        public string Relation => Tier == RetentionTier.Raw ? RawTable : HourlyView;

        /// <summary>
        /// Whether the raw table is measured to hold rows at or before <paramref name="windowStartUtc"/>. Null when raw's oldest row was not
        /// measured (no rollups, probe failed, or empty table), so the caller falls back to the retention span, which #1759 warns is wrong
        /// on a held-purge store.
        /// </summary>
        public bool? RawReaches(DateTime windowStartUtc) =>
            Coverage.RawOldestUtc is DateTime oldest ? oldest <= windowStartUtc : null;
    }

    /// <summary>
    /// One routed duration-trend answer: the points, the route, and what they cover, in the <see cref="QueryHistoryResult"/> shape so all
    /// four tiered reads describe themselves with <c>source</c>, <c>effective_start</c> and <c>window_truncated</c> (the wire spelling of
    /// <c>Truncated</c>, #3653 item 17, since two facts are spelled <c>truncated</c>).
    /// </summary>
    public sealed record DurationTrendResult(
        List<QueryDurationTrendPoint> Points, DurationTrendRoute Route, DateTime EffectiveStartUtc, bool Truncated,
        bool StartOlderThanTier = false, int? TierKeepsDays = null);

    /// <summary>
    /// Resolves the route for the query-stats duration trend by <see cref="ResolveTier"/>. <paramref name="nowUtc"/> is the WALL CLOCK,
    /// never the window's end (<see cref="ShouldUseRawTier"/>), and defaults to the real clock. A test passes a fixed instant to pin the
    /// boundary.
    /// </summary>
    public static DurationTrendRoute ResolveQueryDurationTrendRoute(
        DateTime startUtc, RollupAvailability rollups, RollupCoverage coverage, DateTime? nowUtc = null,
        DateTime? windowEndUtc = null)
        => ResolveDurationTrendRoute(
            "query_stats", TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView,
            rollups.QueryGrainHourly, startUtc, nowUtc ?? DateTime.UtcNow, rollups, coverage, windowEndUtc);

    /// <summary>The procedure-stats twin of <see cref="ResolveQueryDurationTrendRoute"/>.</summary>
    public static DurationTrendRoute ResolveProcedureDurationTrendRoute(
        DateTime startUtc, RollupAvailability rollups, RollupCoverage coverage, DateTime? nowUtc = null,
        DateTime? windowEndUtc = null)
        => ResolveDurationTrendRoute(
            "procedure_stats", TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView,
            rollups.ProcedureGrainHourly, startUtc, nowUtc ?? DateTime.UtcNow, rollups, coverage, windowEndUtc);

    private static DurationTrendRoute ResolveDurationTrendRoute(
        string rawTable, string hourlyView, string dailyView, bool hourlyAvailable,
        DateTime startUtc, DateTime nowUtc, RollupAvailability rollups, RollupCoverage coverage,
        DateTime? windowEndUtc = null)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        var tierCoverage = coverage.For(hourlyView, dailyView);

        /* #3653 A6, decision 4: the probe NAME is the successor when the stitch applies for THIS window — the
           successor exists (a non-null floor implies existence: an absent or never-materialized successor
           answers a null floor, see RollupCoverage.FloorOf) AND its floor is at or before the window's end.
           windowEndUtc is OPTIONAL: a caller that has not resolved a window end (every pre-#3653-A6 caller)
           leaves ProbeHourlyView null, so ProbeHourlyViewOrDefault falls back to the legacy — today's
           behaviour, unchanged. */
        var successor = TimescaleSupport.SuccessorOf(hourlyView);

        /* #10226: the io hourly holds the interval hourly's buckets and columns, so where the interval hourly alone serves the window and the io
           view reaches as far back into it, the io hourly is the relation the read walks, the one the probe names and the one whose floor decides
           whether the stitch applies. The tier is still decided over the legacy pair below, so the answer's tier, floor and notice are the interval
           hourly's. */
        var served = coverage.IoServedHourlyFor(hourlyView, startUtc);
        var ioServes = !string.Equals(served, hourlyView, StringComparison.Ordinal);
        var probed = ioServes ? served : successor;
        var successorFloor = probed is null ? null : coverage.FloorOf(probed);
        var probeHourlyView = windowEndUtc is DateTime end && successorFloor is DateTime floor && floor <= end
            ? probed
            : null;

        /* #10226: the interval hourly is frozen behind the io hourly, so a server first seen after the freeze holds rows in the io hourly only. Where the
           coverage has the interval hourly's io hourly with a measured floor, and the probe does not name it already, the "has any sample" fallback reads
           the io hourly too. That holds when the interval hourly never filled (the probe then names the legacy hourly). The fallback asks whether the
           server was ever sampled, not whether it was sampled in the window, so an io floor after the window's end still answers it. */
        var probeIoHourlyView = windowEndUtc is not null && successor is not null && TimescaleSupport.IoSuccessorOf(successor) is string probeIo
            && coverage.Has(probeIo) && coverage.FloorOf(probeIo) is DateTime
            && !string.Equals(probeHourlyView, probeIo, StringComparison.Ordinal)
            ? probeIo
            : null;

        return new DurationTrendRoute(
            ResolveTier(startUtc, nowUtc, hourlyAvailable, tierCoverage),
            /* Tier over the legacy pair's coverage; relation by the supply rule (#3653, Q12) — see the record. */
            rawTable, ioServes ? served : coverage.HourlyRelationNameFor(hourlyView, startUtc), hourlyAvailable, tierCoverage,
            /* Grain-scoped, not rollups != None — see the record's remarks: the arming gate is per table. */
            RawRetentionApplies: hourlyAvailable,
            ResolvedAtUtc: nowUtc,
            /* #3653 A6: the FROM-clause item for the bucketed/keyed builders — decision 1 keeps HourlyView a
               bare name for probes/logs, and this is StitchedRelationSql's splice-ready answer for the same
               window the tier above was decided over. */
            HourlyFromClause: coverage.StitchedRelationSql(served, "h", startUtc, RollupCoverage.StitchTier.Hourly),
            ProbeHourlyView: probeHourlyView,
            ProbeIoHourlyView: probeIoHourlyView);
    }

    /// <summary>
    /// Runs the query-stats duration trend down <paramref name="route"/> (#3541 A2): raw where raw can serve, else the hourly twin,
    /// bucketed at <paramref name="bucketMinutes"/> (#3897, whole hours on the hourly tier, enforced by the tool).
    /// <see cref="DescribeCoverage"/> describes what was served.
    /// </summary>
    public static Task<DurationTrendResult> GetQueryDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DurationTrendRoute route,
        int bucketMinutes, CancellationToken cancellationToken = default)
        => GetQueryDurationTrendAsync(
            postgres, serverId, startUtc, endUtc, route, bucketMinutes, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5244). The predicate is in the raw and the hourly statement, so either tier reads only the
    /// chosen databases. <see cref="DatabaseFilter.All"/> binds SQL NULL and reads every database.
    /// </summary>
    public static Task<DurationTrendResult> GetQueryDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DurationTrendRoute route,
        int bucketMinutes, DatabaseFilter databases, CancellationToken cancellationToken = default)
        => ReadRoutedDurationTrendAsync(
            QueryDurationTrendFilteredSql, postgres, serverId, startUtc, endUtc, route, bucketMinutes, databases, cancellationToken);

    /* --------------------- procedure + Query Store duration trends (#2484) --------------------- */

    /// <summary>
    /// The procedure-stats duration trend (#3897, #3653): <see cref="DurationTrendRouting.BuildBucketedRawTrendSql"/> over
    /// <c>procedure_stats</c>, by alias, with the viewer's <c>ProcedureDurationTrendSql</c> per-collection CTE.
    /// <para>It is not a duplicate of the query-stats trend: <c>query_stats</c> smears a procedure's work across its statements, and this
    /// charges the whole call to the procedure. Together they answer "did ad-hoc SQL regress, or did a procedure?".</para>
    /// <para>#3540 (V128): the interval is the collection's STORED one, MAX over its rows, because a plan first seen in a steady pass
    /// carries 0 beside its siblings' real interval. <c>NULLIF</c> turns an all-0 MAX (a restart) into NULL so the point is UNRATED, not
    /// 0.00 ms/sec (#3541 A12, see <see cref="QueryDurationTrendFilteredSql"/>). NULL (pre-V128) falls back to the LAG. No
    /// <c>ELSE 0</c>.</para>
    /// <para>The database filter (#5244): $4 is the guarded <c>text[]</c> and $5 the bucket minutes. The tool passes
    /// <see cref="DatabaseFilter.All"/> too, so the statement never changes with the selection. $1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public static readonly string ProcedureDurationTrendFilteredSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("procedure_stats", withDatabaseFilter: true);

    /// <summary>
    /// #6303: <see cref="ProcedureDurationTrendFilteredSql"/> for ONE procedure: $4 the database set, $5 the name the Top Procedures grid
    /// shows (<see cref="DurationTrendRouting.ProcedureFullNameMatchSql"/>), $6 bucket minutes. The filter sits inside the aggregates, so
    /// a collection where it ran nothing stays in the bucket with zero work over its real seconds.
    /// </summary>
    public static readonly string ProcedureDurationTrendOneProcedureSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("procedure_stats", withDatabaseFilter: true, withProcedureFilter: true);

    /// <summary>
    /// #8570: <see cref="ProcedureDurationTrendOneProcedureSql"/> for a store with <see cref="ProcedureStatsNameIndex"/>, same parameters
    /// and rows. The collections and their interval come from the per-collection totals, joined to the procedure's own rows read by name
    /// through the index.
    /// </summary>
    public static readonly string ProcedureDurationTrendOneProcedureByNameSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("procedure_stats", withDatabaseFilter: true, withProcedureFilter: true, procedureRowsByName: true);

    /// <summary>
    /// The Query Store duration trend, the viewer's <c>QueryStoreDurationTrendSql</c> verbatim apart from the database filter, INCLUDING
    /// the #1841 tier-2 interval placement and its legacy arm. Copied, not simplified, so the browser and the desktop viewer never
    /// disagree about the same hour. $1 server_id, $2/$3 window (naive UTC).
    /// <para>Arm 1 dedups each runtime interval to its final cumulative snapshot and places it at <c>interval_start_time_utc</c>, the hour
    /// the work RAN, because Query Store re-fetches an open interval's running totals every cycle and charging each fetch to its
    /// collection time triple-counts. Arm 2 keeps rows collected before that fix un-deduped, since they have no interval start. The arms
    /// split on <c>interval_start_time_utc IS NULL</c>. The first placed interval carries NULL rates, not 0 (see
    /// <see cref="QueryDurationTrendFilteredSql"/>, #3541 A12).</para>
    /// <para>The rate is over the interval's own length (#4765): an interval that stored its end is rated over end minus start, because
    /// Query Store stores no row for an interval with no executions, so the gap since the previous STORED interval read too low after a
    /// quiet one. A row with no stored end keeps that gap and its first point stays unrated (#3540). Pinned identical to the viewer's
    /// twin, the table twin and the rollup route.</para>
    /// <para>#2736: this is the FALLBACK. The rank-over-raw costs the whole slab regardless of the window and exceeds the mcp role's
    /// statement_timeout on a large store, so a store with a materialized <c>query_store_stats_corrected_hourly</c> routes through
    /// <see cref="QueryStoreDurationTrendRollupFilteredSql"/>. Its +/-slab stays untouched, see <see cref="QueryStoreTrendRouting"/>.</para>
    /// <para>The database filter (#5244): $4 is the guarded <c>text[]</c> (<see cref="DatabaseFilter.Parameter"/>) inside the dedup's
    /// WHERE, so the ranking sees only the chosen databases' rows.</para>
    /// </summary>
    public static readonly string QueryStoreDurationTrendFilteredSql = BuildQueryStoreDurationTrendSql(withDatabaseFilter: true);

    private static string BuildQueryStoreDurationTrendSql(bool withDatabaseFilter)
    {
        var armOneFilter = withDatabaseFilter
            ? "\n                AND   ($4::text[] IS NULL OR database_name = ANY($4))"
            : "";
        var armTwoFilter = withDatabaseFilter
            ? "\n            AND   ($4::text[] IS NULL OR database_name = ANY($4))"
            : "";

        return $"""
        WITH placed AS
        (
            /* Arm 1 (#1841 tier 2) - rows carrying the interval identity. Dedup to the interval's FINAL
               cumulative snapshot, then place it at interval_start_time_utc: the hour the work ran, not
               the cycle that last fetched it. */
            SELECT
                interval_start_time_utc AS point_time,
                interval_end_time_utc,
                execution_count,
                avg_duration_us,
                snapshot_time
            FROM
            (
                SELECT
                    interval_start_time_utc,
                    interval_end_time_utc,
                    execution_count,
                    avg_duration_us,
                    collection_time AS snapshot_time,
                    ROW_NUMBER() OVER
                    (
                        PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                        ORDER BY collection_time DESC, execution_count DESC
                    ) AS rn
                FROM query_store_stats
                WHERE server_id = $1
                /* Windowed on the column this arm PLACES its points at (#1892). Filtering on
                   collection_time here put a point outside the range the caller asked for, and dropped
                   the range's final interval because its closing fetch had not happened yet. */
                AND   interval_start_time_utc >= $2
                AND   interval_start_time_utc < $3
                /* Chunk-exclusion bounds only. */
                AND   collection_time >= $2 - interval '1 day'
                AND   collection_time <= $3 + interval '30 days'
                AND   interval_start_time_utc IS NOT NULL{armOneFilter}
            ) AS identified
            WHERE rn = 1

            UNION ALL

            /* Arm 2 - rows collected before tier 2. No interval start exists and none can be
               reconstructed, so these keep the pre-tier-2 treatment byte for byte. The end is stated
               NULL: a row placed at its collection time is not measured from an interval start, so it
               keeps the gap to the previous point below (#4765). */
            SELECT
                collection_time AS point_time,
                CAST(NULL AS timestamp) AS interval_end_time_utc,
                execution_count,
                avg_duration_us,
                CAST(NULL AS timestamp) AS snapshot_time
            FROM query_store_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time < $3
            AND   interval_start_time_utc IS NULL{armTwoFilter}
        ),
        raw AS
        (
            SELECT
                point_time,
                SUM(execution_count * avg_duration_us / 1000.0) AS total_duration_ms,
                SUM(execution_count) AS total_executions,
                /* #11187: the interval's stored end, NULL for a point whose rows stored none (arm 2, or collected before the column). The latest end when databases sharing the start differ in interval length (#11192). */
                MAX(interval_end_time_utc) AS interval_end,
                /* #4765: the interval's OWN length, its stored end less its start. Query Store stores no row
                   for an interval with no executions, so the gap to the previous stored point is the
                   interval's length PLUS every quiet interval before it. Only a point whose rows stored no
                   end (collected before the column) keeps that gap, as sample_interval_seconds does (#3540). */
                COALESCE(
                    extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))),
                    extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time))))
                ) AS interval_seconds,
                /* #8575: an interval whose end is still in the future is OPEN: it has run only until the newest snapshot that
                   stored one of its rows, so that is the time its totals cover. NULL for a closed interval, whose own
                   length stays the denominator. */
                CASE WHEN date_trunc('second', MAX(interval_end_time_utc)) > date_trunc('second', timezone('UTC', now()))
                     THEN extract(epoch FROM (date_trunc('second', MAX(snapshot_time)) - date_trunc('second', point_time)))
                END AS open_covered_seconds
            FROM placed
            GROUP BY point_time
        ),
        rated AS
        (
            /* #8575: an open interval is partial when its covered time is under its whole length. It is then rated over that
               covered time, and left unrated (NULL, so no rate below) when that is under 60 seconds: a rate over a few seconds is
               noise. A closed interval has no covered time and keeps its own interval_seconds. */
            SELECT
                point_time,
                total_duration_ms,
                total_executions,
                interval_end,
                CASE WHEN open_covered_seconds < interval_seconds
                     THEN CASE WHEN open_covered_seconds >= 60 THEN open_covered_seconds END
                     ELSE interval_seconds
                END AS interval_seconds,
                CASE WHEN open_covered_seconds < interval_seconds THEN open_covered_seconds END AS covered_seconds
            FROM raw
        )
        SELECT
            point_time AS collection_time,
            CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS duration_ms_per_second,
            CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second,
            /* #8073: the interval's stored executions, a count the store holds whether or not the interval's length is knowable. */
            CAST(total_executions AS bigint) AS execution_count,
            /* #8575: the seconds an OPEN interval's rates cover, null on a closed one. */
            covered_seconds,
            /* #11187: the interval's stored end, so a consumer need not guess the span from the gap to the next point. */
            interval_end
        FROM rated
        ORDER BY point_time
        """;
    }

    /// <summary>
    /// The rollup-routed Query Store duration trend (#2736): the materialized window from <c>query_store_stats_corrected_hourly</c>, the
    /// unmaterialized tail from the raw arms with tail-tight bounds. Built by <see cref="QueryStoreTrendRouting.BuildRollupTrendSql"/>,
    /// the SAME builder as the viewer's twin. Chosen only when <see cref="QueryStoreTrendRouting.ResolveAsync"/> proved the rollup present
    /// and materialized, else <see cref="QueryStoreDurationTrendFilteredSql"/> runs. $1 server_id, $2/$3 window, $4 raw boundary (all
    /// naive UTC), $5 (#5244) the guarded <c>text[]</c> on the rollup arm and both raw arms.
    /// </summary>
    public static readonly string QueryStoreDurationTrendRollupFilteredSql =
        QueryStoreTrendRouting.BuildRollupTrendSql(withDatabaseFilter: true);

    /// <summary>Runs the procedure-stats duration trend down <paramref name="route"/> (#3541 A2) — the
    /// procedure twin of <see cref="GetQueryDurationTrendAsync"/>.</summary>
    public static Task<DurationTrendResult> GetProcedureDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DurationTrendRoute route,
        int bucketMinutes, CancellationToken cancellationToken = default)
        => GetProcedureDurationTrendAsync(
            postgres, serverId, startUtc, endUtc, route, bucketMinutes, DatabaseFilter.All, cancellationToken);

    /// <summary>The procedure-stats twin of the database-set overload of <see cref="GetQueryDurationTrendAsync(NpgsqlDataSource, int, DateTime, DateTime, DurationTrendRoute, int, DatabaseFilter, CancellationToken)"/> (#5244).</summary>
    public static Task<DurationTrendResult> GetProcedureDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DurationTrendRoute route,
        int bucketMinutes, DatabaseFilter databases, CancellationToken cancellationToken = default)
        => ReadRoutedDurationTrendAsync(
            ProcedureDurationTrendFilteredSql, postgres, serverId, startUtc, endUtc, route, bucketMinutes, databases, cancellationToken);

    /// <summary>
    /// #6303: the procedure-stats duration trend of ONE procedure (<paramref name="procedureFullName"/>, the grid's <c>full_name</c>) in
    /// the chosen database(s), down <paramref name="route"/> (raw or the hourly rollup, which groups by schema and object). #8570: on the
    /// raw tier the text follows the store: with <see cref="ProcedureStatsNameIndex"/> the rows are read by name
    /// (<see cref="ProcedureDurationTrendOneProcedureByNameSql"/>), else <see cref="ProcedureDurationTrendOneProcedureSql"/>. Both return
    /// the same rows.
    /// </summary>
    public static async Task<DurationTrendResult> GetProcedureDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DurationTrendRoute route,
        int bucketMinutes, DatabaseFilter databases, string procedureFullName, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(route);
        var rawSql = route.Tier == RetentionTier.Raw
            ? await OneProcedureRawSqlAsync(postgres, cancellationToken)
            : ProcedureDurationTrendOneProcedureSql;
        return await ReadRoutedDurationTrendAsync(
            rawSql, postgres, serverId, startUtc, endUtc, route, bucketMinutes, databases, cancellationToken, procedureFullName);
    }

    /// <summary>
    /// The raw-tier text of the one-procedure trend for the store behind <paramref name="postgres"/>: the by-name text with
    /// <see cref="ProcedureStatsNameIndex"/>, else <see cref="ProcedureDurationTrendOneProcedureSql"/>, because without the index the
    /// by-name predicate sends the planner down the time index, one heap fetch per stored row of the server.
    /// </summary>
    public static async ValueTask<string> OneProcedureRawSqlAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken) =>
        await ProcedureStatsNameIndex.IsPresentAsync(postgres, cancellationToken)
            ? ProcedureDurationTrendOneProcedureByNameSql
            : ProcedureDurationTrendOneProcedureSql;

    /// <summary>
    /// #6303: the average CPU per execution (ms) of ONE procedure per bucket of the one-procedure
    /// <see cref="GetProcedureDurationTrendAsync(NpgsqlDataSource, int, DateTime, DateTime, DurationTrendRoute, int, DatabaseFilter, string, CancellationToken)"/>,
    /// keyed by the bucket start's instant (#11545), the value of <see cref="QueryDurationTrendPoint.CollectionTime"/>. A bucket with no
    /// executions is absent, never 0.
    /// </summary>
    public static async Task<Dictionary<DateTime, double>> GetProcedureAvgCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DurationTrendRoute route,
        int bucketMinutes, DatabaseFilter databases, string procedureFullName, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(route);
        await using var command = postgres.CreateCommand(
            DurationTrendRouting.BuildProcedureAvgCpuSql(route.Tier != RetentionTier.Raw, route.HourlyFromClauseOrDefault));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddText(command, procedureFullName);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        var byBucket = new Dictionary<DateTime, double>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(1))
            {
                byBucket[reader.GetDateTime(0)] = Convert.ToDouble(reader.GetValue(1));
            }
        }

        return byBucket;
    }

    /// <summary>The shared body of the two routed reads, so the query and procedure trends cannot drift in routing or coverage.</summary>
    private static async Task<DurationTrendResult> ReadRoutedDurationTrendAsync(
        string rawSql, NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        DurationTrendRoute route, int bucketMinutes, DatabaseFilter databases, CancellationToken cancellationToken,
        string? procedureFullName = null)
    {
        ArgumentNullException.ThrowIfNull(route);

        /* The hourly text is BUILT from the route's resolved relation (#3653, Q12) rather than taken from the
           QueryDurationTrendHourlySql / ProcedureDurationTrendHourlySql constants: those are the builder over
           the LEGACY view, and the route may have resolved the interval-honest successor. Same builder, same
           shape — the constants stay as the pinned legacy text and as what a store without the successors
           still runs.
           #3653 A6: the builder's {hourlyView} slot is a FROM-clause site, not a name — decision 1 splices
           route.HourlyFromClauseOrDefault (StitchedRelationSql's answer, "collect.<HourlyView> AS h" with no
           successor, byte-identical to the pre-stitch text) rather than the bare route.HourlyView, which stays
           reserved for probes and logs. */
        await using var command = postgres.CreateCommand(
            route.Tier == RetentionTier.Raw
                ? rawSql
                : DurationTrendRouting.BuildBucketedHourlyTrendSql(
                    route.HourlyFromClauseOrDefault, withDatabaseFilter: true,
                    /* #5449: the procedure rollups hold no row for an hour in which no procedure worked. */
                    coverIdleHours: route.RawTable == "procedure_stats",
                    withProcedureFilter: procedureFullName is not null,
                    /* #11226: the plan-cache trend sums its whole hours from the per-collection summary where it covers them. */
                    fromSummary: route.RawTable == "query_stats"));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        /* #5244: $4 the database set (SQL NULL for every database), then $5 the bucket width, on both tiers. */
        command.Parameters.Add(databases.Parameter());
        /* #6303: one procedure adds $5, its name, before the width ($6). */
        if (procedureFullName is not null)
        {
            DarlingMcpReadParameters.AddText(command, procedureFullName);
        }

        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        var points = await ReadBucketedDurationPointsAsync(command, cancellationToken);

        /* effective_start is the first COLLECTION the store held (#2353), not the first bucket's start (#3897):
           a bucket is stamped at its boundary, which can sit before the window's first collection. */
        /* #7416 item 21: the aged-out reason only when the start is older than what the answering tier keeps. */
        var (effectiveStart, truncated, startOlderThanTier) = DurationTrendRouting.DescribeCoverage(
            points.Count > 0 ? points[0].FirstCollectionTime : null, startUtc,
            DurationTrendRouting.TierFloorUtc(route.Tier, route.RawRetentionApplies, route.ResolvedAtUtc));
        return new DurationTrendResult(
            points, route, effectiveStart, truncated, startOlderThanTier,
            DurationTrendRouting.TierKeepsDays(route.Tier, route.RawRetentionApplies));
    }

    /// <summary>
    /// Reads the bucketed duration shape both routed tiers project (#3897): bucket start, two time-weighted rates (NULL when nothing in
    /// the bucket was rated, kept as an unrated point, #3541 A12), the worst single collection's rate, the first collection, how many
    /// collections were left out of the rates, and (#8073) the executions behind the rate, read by name because the raw tier projects a
    /// <c>collection_count</c> the hourly tier does not.
    /// </summary>
    private static async Task<List<QueryDurationTrendPoint>> ReadBucketedDurationPointsAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var items = new List<QueryDurationTrendPoint>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var executionCount = reader.GetOrdinal("execution_count");
        while (await reader.ReadAsync(cancellationToken))
        {
            var executionsPerSecond = reader.IsDBNull(2) ? (double?)null : Convert.ToDouble(reader.GetValue(2));
            items.Add(new QueryDurationTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(executionCount) ? null : Convert.ToInt64(reader.GetValue(executionCount)),
                executionsPerSecond)
            {
                PeakElapsedMsPerSecond = reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3)),
                FirstCollectionTime = reader.GetDateTime(4),
                UnratedCollections = reader.IsDBNull(5) ? 0 : Convert.ToInt64(reader.GetValue(5)),
            });
        }

        return items;
    }

    /// <summary>
    /// Runs <see cref="QueryStoreDurationTrendFilteredSql"/> — the raw-only route, kept for callers that have not
    /// resolved a route (and for stores without the corrected rollup, where it IS the route).
    /// </summary>
    public static Task<List<QueryDurationTrendPoint>> GetQueryStoreDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => GetQueryStoreDurationTrendAsync(
            postgres, serverId, startUtc, endUtc, QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly, cancellationToken);

    /// <summary>
    /// Runs the Query Store duration trend down the resolved <paramref name="route"/> (#2736): rollup SQL when the
    /// route uses the rollup, the raw read otherwise.
    /// </summary>
    public static Task<List<QueryDurationTrendPoint>> GetQueryStoreDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        QueryStoreTrendRouting.QueryStoreTrendRoute route, CancellationToken cancellationToken = default)
        => GetQueryStoreDurationTrendAsync(
            postgres, serverId, startUtc, endUtc, route, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5244). <see cref="DatabaseFilter.All"/> binds SQL NULL and reads every database.
    /// </summary>
    public static async Task<List<QueryDurationTrendPoint>> GetQueryStoreDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        QueryStoreTrendRouting.QueryStoreTrendRoute route, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        if (!route.UseRollup)
        {
            await using var rawCommand = postgres.CreateCommand(QueryStoreDurationTrendFilteredSql);
            rawCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddWindow(rawCommand, serverId, startUtc, endUtc);
            rawCommand.Parameters.Add(databases.Parameter());
            return await ReadDurationPointsAsync(rawCommand, cancellationToken);
        }

        await using var command = postgres.CreateCommand(QueryStoreDurationTrendRollupFilteredSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddTimestamp(command, route.RawStartUtc);
        command.Parameters.Add(databases.Parameter());
        return await ReadDurationPointsAsync(command, cancellationToken);
    }

    /// <summary>
    /// Reads a bound Query Store duration-trend command into points: time, per-second value, per-second execution
    /// rate and (#8073) the interval's stored executions. Summed bigint deltas come back as numeric, so values Convert tolerantly.
    /// </summary>
    private static async Task<List<QueryDurationTrendPoint>> ReadDurationPointsAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var items = new List<QueryDurationTrendPoint>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* NULL stays NULL (#3541 A12): no rate for the window's first collection, or for a collection whose
               stored interval was unknowable (a restart pass, #3540 V128) — either way the point is kept as
               UNRATED rather than dropped or coerced to the fabricated quiet the SQL stopped producing. The
               count is the interval's own and is there either way. */
            var executionsPerSecond = reader.IsDBNull(2) ? (double?)null : Convert.ToDouble(reader.GetValue(2));
            items.Add(new QueryDurationTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3)),
                executionsPerSecond)
            {
                /* An unbucketed point is its own single interval: no peak finer than itself to report, and at
                   most one unrated collection — itself. */
                UnratedCollections = reader.IsDBNull(1) ? 1 : 0,
                /* #8575: the open interval's covered seconds, the statement's last column; null on a closed one. */
                PartialCoveredSeconds = reader.FieldCount > 4 && !reader.IsDBNull(4) ? Convert.ToDouble(reader.GetValue(4)) : null,
                /* #11187: the interval's stored end, the statement's last column; null where the point stored none and on a rollup point. */
                IntervalEnd = reader.FieldCount > 5 && !reader.IsDBNull(5) ? reader.GetDateTime(5) : null,
            });
        }

        return items;
    }

    /* ─────────────────────────── single-query history trend ─────────────────────────── */

    /// <summary>
    /// One query's raw-tier history in time buckets, oldest first, for get_query_trend (#7608, #8063). Reads the base
    /// <c>query_stats</c> table because it projects no text. $1 server_id, $2 database_name, $3 query_hash, $4/$5 window (naive UTC),
    /// $6 bucket minutes.
    /// <para>One <c>query_hash</c> can run under several <c>sql_handle</c>s or plans and the collector writes one row per handle per
    /// collection, so rows are grouped by <c>date_bin</c> bucket (<see cref="TrendBuckets.OriginSql"/>, the first clamped to the window's
    /// start) and the deltas summed. The DOP pair, <c>query_plan_hash</c> and <c>plan_count</c> come only from rows that ran
    /// (<c>delta_execution_count &gt; 0</c>), so a stale plan's lifetime DOP does not ride along. The hash is NULL when the rows
    /// disagree or one has none.</para>
    /// </summary>
    public const string QueryHistorySql = $"""
        SELECT
            bucket_start AS collection_time,
            CAST(SUM(delta_execution_count) AS bigint) AS delta_execution_count,
            CAST(SUM(delta_worker_time) AS bigint) AS delta_worker_time,
            CAST(SUM(delta_elapsed_time) AS bigint) AS delta_elapsed_time,
            CAST(SUM(delta_logical_reads) AS bigint) AS delta_logical_reads,
            CAST(SUM(delta_logical_writes) AS bigint) AS delta_logical_writes,
            CAST(SUM(delta_physical_reads) AS bigint) AS delta_physical_reads,
            CAST(SUM(delta_rows) AS bigint) AS delta_rows,
            CAST(SUM(delta_spills) AS bigint) AS delta_spills,
            MIN(min_dop) FILTER (WHERE delta_execution_count > 0) AS min_dop,
            MAX(max_dop) FILTER (WHERE delta_execution_count > 0) AS max_dop,
            CASE WHEN MIN(query_plan_hash) FILTER (WHERE ran) = MAX(query_plan_hash) FILTER (WHERE ran)
                  AND COUNT(query_plan_hash) FILTER (WHERE ran) = COUNT(*) FILTER (WHERE ran)
                 THEN MIN(query_plan_hash) FILTER (WHERE ran) END AS query_plan_hash,
            CAST(COUNT(DISTINCT query_plan_hash) FILTER (WHERE ran) AS int) AS plan_count,
            MIN(collection_time) AS first_collection_time,
            CAST(COUNT(DISTINCT collection_time) AS int) AS collection_count
        FROM
        (
            SELECT
                q.*,
                COALESCE(q.delta_execution_count, 0) > 0
                OR NOT bool_or(COALESCE(q.delta_execution_count, 0) > 0) OVER (PARTITION BY q.bucket_start) AS ran
            FROM
            (
                SELECT
                    qs.*,
                    GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', qs.collection_time, {TrendBuckets.OriginSql}), $4) AS bucket_start
                FROM query_stats AS qs
                WHERE qs.server_id = $1
                AND   qs.database_name = $2
                AND   qs.query_hash = $3
                AND   qs.collection_time > $4
                AND   qs.collection_time <= $5
            ) AS q
        ) AS b
        GROUP BY bucket_start
        ORDER BY bucket_start
        """;

    /* The tier ladder — aliases of DurationTrendRouting since #3653; see the block comment above
       HourlyBucketSecondsSql for why they are aliases and why the names stay. Each member's reasoning (the
       wall-clock age rule and why it is NOT the window's end; the availability and coverage rungs and why
       the rule only ever moves DOWN on a positive measurement; the ninety-minute slack and what it absorbs)
       is on the Storage member it names. What is MCP-specific stays here in one sentence each. */

    /// <summary>
    /// Alias of <see cref="DurationTrendRouting.RawTierMargin"/> (#2353, #3653), so DarlingQueryTrendTieringTests pins the boundary.
    /// </summary>
    public static readonly TimeSpan RawTierMargin = DurationTrendRouting.RawTierMargin;

    /// <summary>
    /// Whether the raw table can serve a window, by the age of its OLDEST point from the WALL CLOCK (#2353, #3653).
    /// <paramref name="nowUtc"/> is never the window's end or an <c>as_of</c> anchor, since retention drops chunks by elapsed time
    /// (<see cref="DurationTrendRoute.ResolvedAtUtc"/>).
    /// </summary>
    public static bool ShouldUseRawTier(DateTime startUtc, DateTime nowUtc) =>
        DurationTrendRouting.ShouldUseRawTier(startUtc, nowUtc);

    /// <summary>
    /// The one tier decision every tiered trend read makes (#3541 A2, #3653): the age rule, degraded to what the store HAS (#1664) then
    /// MATERIALIZED (#1759). No daily tier: <see cref="PerformanceMonitor.Common.McpHelpers.MaxHoursBack"/> sits far inside
    /// <see cref="TimescaleSupport.HourlyRetentionSpan"/>. Pure.
    /// </summary>
    public static RetentionTier ResolveTier(DateTime startUtc, DateTime nowUtc, bool hourlyAvailable, TierCoverage coverage) =>
        DurationTrendRouting.ResolveTier(startUtc, nowUtc, hourlyAvailable, coverage);

    /// <summary><see cref="ResolveTier(DateTime, DateTime, bool, TierCoverage)"/> at the WALL CLOCK, the "now" the rollup's lag is measured against
    /// (never the window's end, see <see cref="ShouldUseRawTier"/>). For a tool that is anchored by <c>as_of</c> and so must not name the clock itself (#7609).</summary>
    public static RetentionTier ResolveTierAtWallClock(DateTime startUtc, bool hourlyAvailable, TierCoverage coverage) =>
        ResolveTier(startUtc, DateTime.UtcNow, hourlyAvailable, coverage);

    /// <summary>
    /// Alias of <see cref="DurationTrendRouting.TruncationSlack"/> (#3653). Lite's twin (<c>McpQueryTools.TruncationSlack</c>)
    /// carries the same ninety minutes, pinned on each side because neither SKU references the other's assembly.
    /// </summary>
    public static readonly TimeSpan TruncationSlack = DurationTrendRouting.TruncationSlack;

    /// <summary>
    /// What a series covers (#2353, #3653): the first served point, or the start when nothing came back. <c>Truncated</c>
    /// only on a non-empty series whose head is more than <see cref="TruncationSlack"/> after the start.
    /// </summary>
    public static (DateTime EffectiveStartUtc, bool Truncated) DescribeCoverage(DateTime? firstPointUtc, DateTime startUtc) =>
        DurationTrendRouting.DescribeCoverage(firstPointUtc, startUtc);

    /// <summary>
    /// Reads a query's history from the tier that can serve the window (#2353).
    /// <para>Tier is by the age of the window's oldest point, not its width, because retention drops chunks by wall-clock age and the raw
    /// tier of a ROLLED table is dropped at <see cref="TimescaleSupport.RawRetentionSpan"/>. A window past the raw horizon is served at
    /// the hourly width throughout, since a bucket width that changes partway is worse than a coarse consistent one. #8801: hours past
    /// <paramref name="hourlyCeilingUtc"/>, the rollup's measured end, are summed from raw rows into the same buckets.</para>
    /// <para><paramref name="nowUtc"/> exists so a test can pin the boundary. It is NOT defaulted to <paramref name="endUtc"/>, since a
    /// historical window would be measured against its own end and look recent.</para>
    /// <para><paramref name="hourlyAvailable"/> and <paramref name="coverage"/> are the store's measured shape (see
    /// <see cref="ResolveTier"/>). <paramref name="hourlyRelation"/> (#3653) comes from <see cref="RollupCoverage.HourlyRelationFor"/>,
    /// defaulting to the legacy relation every store has.</para>
    /// </summary>
    public static async Task<QueryHistoryResult> GetQueryHistoryAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, string queryHash, DateTime startUtc, DateTime endUtc,
        DateTime? nowUtc = null, bool hourlyAvailable = true, TierCoverage coverage = default, string? hourlyRelation = null,
        int bucketMinutes = 1, DateTime? hourlyCeilingUtc = null, CancellationToken cancellationToken = default)
    {
        var tier = ResolveTier(startUtc, nowUtc ?? DateTime.UtcNow, hourlyAvailable, coverage);

        /* #8801: the rollup holds no hour past its measured end (RollupCoverage.HourlyEndCeiling), so the hourly tier reads
           the rest of the window from the raw rows and sums both into the same buckets. A caller that measured no end reads
           the rollup alone: no measured end is no bound on the rollup, so raw adds nothing. */
        var hourlySource = hourlyRelation ?? TimescaleSupport.QueryStatsHourlyView;
        DateTime? rawTailFromUtc = tier != RetentionTier.Raw && hourlyCeilingUtc is { } ceiling && ceiling <= endUtc
            ? (ceiling > startUtc ? ceiling : startUtc)
            : null;

        /* #3653 (Q12): the caller that probed the store passes the hourly relation it resolved
           (RollupCoverage.HourlyRelationFor — the interval-honest successor where it reaches as far as the
           legacy for this window); a caller that has not probed reads the legacy, which every store has.
           #8063: both tiers gather their rows into buckets of bucketMinutes; the tool resolves the width (TrendBuckets.Resolve,
           raised to the rollup's hour on the hourly tier), and the default of one minute leaves each collection, or each
           rollup hour, its own point. */
        var items = tier == RetentionTier.Raw
            ? await ReadQueryHistoryAsync(postgres, QueryHistorySql, serverId, databaseName, queryHash, startUtc, endUtc, bucketMinutes, null, bitmapPlan: true, cancellationToken)
            : rawTailFromUtc is null
                ? await ReadQueryHistoryAsync(postgres, QueryHistoryHourlySqlFor(hourlySource), serverId, databaseName, queryHash, startUtc, endUtc, bucketMinutes, null, bitmapPlan: false, cancellationToken)
                : await ReadQueryHistoryAsync(postgres, DurationTrendRouting.BuildQueryHistoryHourlyWithRawTailSql(hourlySource), serverId, databaseName, queryHash, startUtc, endUtc, bucketMinutes, rawTailFromUtc, bitmapPlan: false, cancellationToken);

        /* #7416 item 21: the aged-out reason only when the start is older than what the answering tier keeps. The coverage
           begins at the first collection the store held (#8063), not at the first bucket's stamp, which is clamped to the
           window's start. */
        var (effectiveStart, truncated, startOlderThanTier) = DurationTrendRouting.DescribeCoverage(
            items.Count > 0 ? items[0].FirstCollectionTime ?? items[0].CollectionTime : null, startUtc,
            DurationTrendRouting.TierFloorUtc(tier, hourlyAvailable, nowUtc ?? DateTime.UtcNow));

        return new QueryHistoryResult(
            items,
            DurationTrendRouting.SourceWord(tier),
            effectiveStart,
            truncated,
            startOlderThanTier,
            DurationTrendRouting.TierKeepsDays(tier, hourlyAvailable));
    }

    /* #10008: the raw read of one query_hash runs with the plain index scan off, so each uncompressed chunk reads through a
       Bitmap Heap Scan on idx_query_stats_server_hash_time. The planner estimates a few dozen rows a chunk for one hash where
       a busy statement keeps many plan cache rows in every collection, so it costs an Index Scan cheapest and fetches the
       heap one random page a row. A collection writes all of a server's rows together, so one hash's rows lie a page or so
       apart all over the chunk. The bitmap plan reads the same pages in block order, with read-ahead, for the
       same rows. SET LOCAL lasts to the end of the transaction, and that transaction holds this one SELECT, so no other
       statement on the pooled connection inherits it. A compressed chunk keeps its seek on the compressed table's segmentby
       index (as a bitmap scan of that index). The setting turns index-only scans off too, and the read has none to lose:
       it reads columns the index does not hold. */
    internal const string QueryHistoryRawScanSettingSql = "SET LOCAL enable_indexscan = off";

    /// <summary>
    /// #10008: <c>EXPLAIN (FORMAT JSON)</c> of the raw-tier history read as <see cref="GetQueryHistoryAsync"/> runs it, for the
    /// live plan pin. <paramref name="bitmapPlan"/> false explains it without <see cref="QueryHistoryRawScanSettingSql"/>.
    /// </summary>
    internal static async Task<string> ExplainRawQueryHistoryAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, string queryHash,
        DateTime startUtc, DateTime endUtc, int bucketMinutes, bool bitmapPlan = true, CancellationToken cancellationToken = default)
    {
        var plan = string.Empty;
        await RunQueryHistoryCommandAsync(
            postgres, "EXPLAIN (FORMAT JSON) " + QueryHistorySql, serverId, databaseName, queryHash, startUtc, endUtc, bucketMinutes, null, bitmapPlan,
            async (reader, ct) =>
            {
                while (await reader.ReadAsync(ct))
                {
                    plan += reader.GetString(0);
                }
            },
            cancellationToken);
        return plan;
    }

    /// <summary>
    /// #10008: the history read with the plan choice explicit, so the live oracle reads the same text with and
    /// without <see cref="QueryHistoryRawScanSettingSql"/>.
    /// </summary>
    internal static async Task<List<QueryHistoryPoint>> ReadQueryHistoryAsync(
        NpgsqlDataSource postgres, string sql, int serverId, string databaseName, string queryHash,
        DateTime startUtc, DateTime endUtc, int bucketMinutes, DateTime? rawTailFromUtc, bool bitmapPlan, CancellationToken cancellationToken)
    {
        var items = new List<QueryHistoryPoint>();
        await RunQueryHistoryCommandAsync(
            postgres, sql, serverId, databaseName, queryHash, startUtc, endUtc, bucketMinutes, rawTailFromUtc, bitmapPlan,
            (reader, ct) => MapQueryHistoryAsync(reader, items, ct),
            cancellationToken);
        return items;
    }

    private static async Task RunQueryHistoryCommandAsync(
        NpgsqlDataSource postgres, string sql, int serverId, string databaseName, string queryHash,
        DateTime startUtc, DateTime endUtc, int bucketMinutes, DateTime? rawTailFromUtc, bool bitmapPlan,
        Func<NpgsqlDataReader, CancellationToken, Task> read, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = bitmapPlan ? await connection.BeginTransactionAsync(cancellationToken) : null;
        if (transaction is not null)
        {
            await using var setting = new NpgsqlCommand(QueryHistoryRawScanSettingSql, connection, transaction);
            setting.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await setting.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var command = new NpgsqlCommand(sql, connection, transaction);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, databaseName);
        DarlingMcpReadParameters.AddText(command, queryHash);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        if (rawTailFromUtc is { } rawTailFrom)
        {
            DarlingMcpReadParameters.AddTimestamp(command, rawTailFrom);
        }

        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            await read(reader, cancellationToken);
        }

        if (transaction is not null)
        {
            await transaction.CommitAsync(cancellationToken);
        }
    }

    private static async Task MapQueryHistoryAsync(NpgsqlDataReader reader, List<QueryHistoryPoint> items, CancellationToken cancellationToken)
    {
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new QueryHistoryPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? null : Convert.ToInt32(reader.GetValue(9)),
                reader.IsDBNull(10) ? null : Convert.ToInt32(reader.GetValue(10)),
                reader.IsDBNull(11) ? null : reader.GetString(11),
                reader.IsDBNull(12) ? null : Convert.ToInt32(reader.GetValue(12)),
                reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                reader.IsDBNull(14) ? null : Convert.ToInt32(reader.GetValue(14))));
        }
    }

    /* ─────────── "which nothing is this?" probes for the three windowed trends ─────────── */

    /// <summary>
    /// Whether this server has EVER recorded a memory sample, ignoring any window, so an empty trend can tell a quiet
    /// window from a server never collected. Reads <c>v_memory_stats</c>, the same source as <see cref="MemoryTrendSql"/>.
    /// </summary>
    public const string HasAnyMemoryStatSql = """
        SELECT 1
        FROM v_memory_stats
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>Whether this server has EVER recorded a file I/O sample. Reads <c>v_file_io_stats</c>, the
    /// same source <see cref="FileIoLatencyTrendSql"/> reads. See <see cref="HasAnyMemoryStatSql"/>.</summary>
    public const string HasAnyFileIoStatSql = """
        SELECT 1
        FROM v_file_io_stats
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>
    /// Whether this server has EVER recorded a query-stats sample. Reads the BASE <c>query_stats</c> table like
    /// <see cref="QueryDurationTrendFilteredSql"/>, since probing a different relation than the read walks reports the wrong branch.
    /// </summary>
    public const string HasAnyQueryStatSql = """
        SELECT 1
        FROM query_stats
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>Whether this server has EVER recorded a stored-procedure sample. Reads the BASE
    /// <c>procedure_stats</c> table for the same reason the query-stats probe above does — it is what
    /// <see cref="ProcedureDurationTrendFilteredSql"/> reads. See <see cref="HasAnyMemoryStatSql"/>.</summary>
    public const string HasAnyProcedureStatSql = """
        SELECT 1
        FROM procedure_stats
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>
    /// Whether this server has EVER recorded a Query Store sample, from the BASE <c>query_store_stats</c> table
    /// <see cref="QueryStoreDurationTrendFilteredSql"/> walks. Zero rows can mean Query Store is OFF everywhere, not "no slow queries".
    /// </summary>
    public const string HasAnyQueryStoreStatSql = """
        SELECT 1
        FROM query_store_stats
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyMemoryStatSql"/>.</summary>
    public static Task<bool> HasAnyMemoryStatAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => HasAnySampleAsync(postgres, HasAnyMemoryStatSql, serverId, cancellationToken);

    /// <summary>Runs <see cref="HasAnyFileIoStatSql"/>.</summary>
    public static Task<bool> HasAnyFileIoStatAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => HasAnySampleAsync(postgres, HasAnyFileIoStatSql, serverId, cancellationToken);

    /// <summary>Runs <see cref="HasAnyQueryStatSql"/>.</summary>
    public static Task<bool> HasAnyQueryStatAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => HasAnySampleAsync(postgres, HasAnyQueryStatSql, serverId, cancellationToken);

    /// <summary>Runs <see cref="HasAnyProcedureStatSql"/>.</summary>
    public static Task<bool> HasAnyProcedureStatAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => HasAnySampleAsync(postgres, HasAnyProcedureStatSql, serverId, cancellationToken);

    /// <summary>Runs <see cref="HasAnyQueryStoreStatSql"/>.</summary>
    public static Task<bool> HasAnyQueryStoreStatAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => HasAnySampleAsync(postgres, HasAnyQueryStoreStatSql, serverId, cancellationToken);

    /// <summary>
    /// Whether this server has EVER been sampled as far as a ROUTED duration trend can tell (#3541 A2): the raw probe, OR a row in the
    /// reachable hourly rollup, since a server disabled a week ago has no raw rows left but weeks of hourly history. Probed only when the
    /// route says the rollup exists, because the view is parse-time-resolved.
    /// <para>#3653 A6: the name probed is <see cref="DurationTrendRoute.ProbeHourlyViewOrDefault"/>, since the frozen legacy alone would
    /// eventually say "never sampled" on a store still written past the successor's floor.</para>
    /// </summary>
    public static async Task<bool> HasAnySampleOnRouteAsync(
        NpgsqlDataSource postgres, Task<bool> rawProbe, DurationTrendRoute route, int serverId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rawProbe);
        ArgumentNullException.ThrowIfNull(route);

        if (await rawProbe)
        {
            return true;
        }

        if (!route.HourlyAvailable)
        {
            return false;
        }

        if (await HasAnySampleAsync(
                postgres, $"SELECT 1 FROM {route.ProbeHourlyViewOrDefault} WHERE server_id = $1 LIMIT 1", serverId, cancellationToken))
        {
            return true;
        }

        /* #10226: a server first seen after the interval hourly's freeze holds rows in its io hourly only (DurationTrendRoute.ProbeIoHourlyView). */
        return route.ProbeIoHourlyView is string io
            && await HasAnySampleAsync(postgres, $"SELECT 1 FROM {io} WHERE server_id = $1 LIMIT 1", serverId, cancellationToken);
    }

    /// <summary>
    /// The baseline discontinuities inside a trend's window (#3653 A5), oldest first, for the <c>discontinuities[]</c> block of every
    /// trend tool in <see cref="DarlingMcpTrendTools"/> (and <c>get_wait_trend</c>), through <see cref="BaselineDiscontinuityReader.ReadAsync"/>
    /// like the viewer's charts. The window matches the tool's points: a restart in a quiet hour is a fact about the window.
    /// </summary>
    public static Task<IReadOnlyList<PerformanceMonitor.Collectors.BaselineDiscontinuity>> GetBaselineDiscontinuitiesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => BaselineDiscontinuityReader.ReadAsync(postgres, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>All the probes share one shape: a scalar that is null when no row qualifies.</summary>
    private static async Task<bool> HasAnySampleAsync(
        NpgsqlDataSource postgres, string sql, int serverId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }
}
