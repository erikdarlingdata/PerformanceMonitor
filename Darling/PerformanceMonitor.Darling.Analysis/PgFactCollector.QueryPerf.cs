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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    /* #2705: max_dop on v_query_stats is sys.dm_exec_query_stats' lifetime-max for the plan's time in
       cache (QueryStatExtremes.cs's doctrine — same semantics as max/min_cpu_ms), so a plan compiled
       before 'max degree of parallelism' was lowered keeps reporting the old higher DOP until it is
       evicted or recompiled. get_top_queries_by_cpu's tool description has always carried this caveat
       for a human reader; this fact collector had no equivalent guard and fed the raw lifetime value
       into a QUERY_HIGH_DOP finding at full confidence. current_maxdop applies the same provable-tell
       reasoning QueryStatExtremes uses for CPU/elapsed: a max_dop reading that EXCEEDS what the
       server's current maxdop setting can produce right now is impossible under today's configuration,
       so it provably predates whatever change set that configuration and must not be counted. A
       current_maxdop of 0 (unlimited) or unknown (no server_config row yet) makes no configuration
       impossible, so the count is unchanged in both of those cases. The setting is the newest capture at
       or before $3, the analysis window's end, so a pass over an earlier window is held to the setting
       that window had. */
    public static string QueryStatsSql => QueryStatsStatement(hostHourly: false);

    /// <summary>#11356: <see cref="QueryStatsSql"/> with the whole hours <c>[$4, $5)</c> read from <c>query_stats_host_hourly</c> and every other row of the window read from raw. Same five columns.
    /// Not in <see cref="AllSql"/>: that list holds the statements the ungated pins run against the V4 views, and this one reads the rollup table.</summary>
    internal static string QueryStatsHostHourlySql => QueryStatsStatement(hostHourly: true);

    /* #11356: the rows the query stats read sums, one per snapshot row on raw, one per (hour, key) from the rollup. The rollup applies the
       interval filter (sample_interval_seconds IS DISTINCT FROM 0) when it builds, so raw carries the same filter and a whole hour read from
       either side gives the same sums. The read no longer filters on delta_execution_count > 0: those rows hold a sliver of CPU and spills, and
       BAD_ACTOR already counts them. A key with no interval-honest row has no rollup row worth reading (raw_rows is 0). */
    private static string QueryStatsUnits(bool hostHourly, string spillFilterRaw = "", string spillFilterRollup = "") => hostHourly
        ? $@"SELECT v.database_name, v.query_hash, CAST(v.delta_spills AS bigint) AS spills, CAST(v.max_dop AS bigint) AS max_dop,
           CAST(v.delta_execution_count AS bigint) AS executions, CAST(v.delta_worker_time AS bigint) AS cpu_time_us
    FROM v_query_stats AS v
    WHERE v.server_id = $1
    AND   v.collection_time >= $2
    AND   v.collection_time <= $3
    AND   v.sample_interval_seconds IS DISTINCT FROM 0
    AND   (v.collection_time < $4::timestamp OR v.collection_time >= $5::timestamp){spillFilterRaw}
    UNION ALL
    SELECT h.database_name, h.query_hash, h.total_spills, h.max_dop, h.total_executions, h.total_cpu_us
    FROM collect.query_stats_host_hourly AS h
    WHERE h.server_id = $1
    AND   h.bucket >= $4::timestamp
    AND   h.bucket < $5::timestamp
    AND   h.raw_rows > 0{spillFilterRollup}"
        : $@"SELECT v.database_name, v.query_hash, CAST(v.delta_spills AS bigint) AS spills, CAST(v.max_dop AS bigint) AS max_dop,
           CAST(v.delta_execution_count AS bigint) AS executions, CAST(v.delta_worker_time AS bigint) AS cpu_time_us
    FROM v_query_stats AS v
    WHERE v.server_id = $1
    AND   v.collection_time >= $2
    AND   v.collection_time <= $3
    AND   v.sample_interval_seconds IS DISTINCT FROM 0{spillFilterRaw}";

    /// <summary>
    /// #11356: the current max degree of parallelism the high-DOP test is held to, $1 server, $2 the window's end. The hourly rollup keeps one
    /// <c>max_dop</c> per hour, and a test against that maximum differs from the per-row test only when the setting is above the floor: below
    /// it no reading passes either test, and an unlimited or unknown setting caps nothing. A read for a server whose setting is above the floor
    /// stays on raw.
    /// </summary>
    internal const string CurrentMaxDopSql = @"
SELECT value_in_use
FROM server_config
WHERE server_id = $1
AND   configuration_name = 'max degree of parallelism'
AND   capture_time <= $2
ORDER BY capture_time DESC
LIMIT 1";

    private static string QueryStatsStatement(bool hostHourly) => FormattableString.Invariant($@"
WITH current_maxdop AS
(
    SELECT value_in_use
    FROM server_config
    WHERE server_id = $1
    AND   configuration_name = 'max degree of parallelism'
    AND   capture_time <= $3
    ORDER BY capture_time DESC
    LIMIT 1
)
/* #11344: one row per query, then the counts. The COUNT(DISTINCT ...) form sorted every snapshot row on its key (a spill to disk on a
   busy store) after joining each row to current_maxdop. The group key is the one the DISTINCT counts used, so the counts are the same.
   #5633: DISTINCT (database, query_hash), like spilling_queries. This count drives the QUERY_HIGH_DOP threshold (5/20) and its
   N-queries text, and v_query_stats holds one row per query per snapshot, so one high-DOP query seen in 20 collections scored at full
   severity as 20 queries. A NULL hash collapses to one per database, as for spilling_queries. The concatenated key is kept: a
   database name that contains '/' makes a two-column key count differently. bool_or ignores a NULL test, as the CASE did, and the
   current setting is read once as a scalar, with the same rule as QueryHighDopSignature.HighDopQueriesCountSql (a missing row and 0
   make no claim). */
SELECT
    SUM(g.spills) AS total_spills,
    COUNT(*) FILTER (WHERE g.high_dop) AS high_dop_queries,
    COUNT(*) FILTER (WHERE g.spilled) AS spilling_queries,
    SUM(g.executions) AS total_executions,
    SUM(g.cpu_time_us) AS total_cpu_time_us
FROM
(
    SELECT
        SUM(v.spills) AS spills,
        bool_or(v.max_dop > {FactThresholds.QueryHighDop.DopFloor}
                AND ((SELECT value_in_use FROM current_maxdop) IS NULL
                     OR (SELECT value_in_use FROM current_maxdop) = {FactThresholds.QueryHighDop.MaxDopUnlimited}
                     OR v.max_dop <= (SELECT value_in_use FROM current_maxdop))) AS high_dop,
        bool_or(v.spills > 0) AS spilled,
        SUM(v.executions) AS executions,
        SUM(v.cpu_time_us) AS cpu_time_us
    FROM
    (
    {QueryStatsUnits(hostHourly)}
    ) AS v
    GROUP BY COALESCE(v.database_name, '') || '/' || COALESCE(v.query_hash, '')
) AS g");

    /// <summary>
    /// #11344: the planner setting of the query stats and bad actor reads, the same lower-only <c>parallel_tuple_cost</c> the plan regression daily read applies
    /// (<see cref="PlanRegressionDailyReadSettingsSql"/>). Each read groups millions of snapshot rows into one row per query, and at the default 0.1
    /// the planner prices the Gather of the workers' partial groups above the serial aggregate it saves and plans one serial scan. It is a
    /// transaction-local <c>set_config</c>, so the read runs in the same transaction and the setting ends with it.
    /// </summary>
    internal const string FactReadParallelSettingsSql = PlanRegressionDailyReadSettingsSql;

    /// <summary>#6640: the queries behind QUERY_SPILLS, most spilled pages first. Same window, same interval filter and same
    /// (database, query_hash) identity as the aggregate above, so the names are exactly the queries its spilling_query_count counts.
    /// Run only when the aggregate found spills, and capped at the ranked-list cap.</summary>
    internal static readonly string QuerySpillsRankedSql = QuerySpillsRankedStatement(hostHourly: false);

    /// <summary>#11356: <see cref="QuerySpillsRankedSql"/> with the whole hours <c>[$4, $5)</c> read from <c>query_stats_host_hourly</c>. Not in <see cref="AllSql"/>, for the reason <see cref="QueryStatsHostHourlySql"/> gives.</summary>
    internal static readonly string QuerySpillsRankedHostHourlySql = QuerySpillsRankedStatement(hostHourly: true);

    private static string QuerySpillsRankedStatement(bool hostHourly) => $@"
SELECT
    v.database_name,
    v.query_hash,
    SUM(v.spills) AS spills
FROM
(
    {QueryStatsUnits(hostHourly, "\n    AND   v.delta_spills > 0", "\n    AND   h.total_spills > 0")}
) AS v
GROUP BY v.database_name, v.query_hash
ORDER BY spills DESC, v.database_name, v.query_hash
LIMIT " + FactRanked.MaxObjects + ";";

    /// <summary>
    /// #11406: the first row of raw <c>query_stats</c> in a span of the window. Raw query and procedure stats keep days, wait stats weeks, so a long
    /// window reads only the retained days and the wait coverage cannot say so. One minimum, bounded to the span: chunk exclusion drops every chunk
    /// outside it, and the planner reads the first matching row off the time index instead of scanning the span. Bound to <c>$1</c> server,
    /// <c>$2</c> span start and <c>$3</c> span end (inclusive). Not in <c>AllSql</c>, which is one query per family method; it reads the same base tables.
    /// </summary>
    public const string QueryStatsFirstRowSql = @"
SELECT MIN(collection_time)
FROM query_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3";

    /// <summary>#11406: <see cref="QueryStatsFirstRowSql"/> for raw <c>procedure_stats</c>.</summary>
    public const string ProcedureStatsFirstRowSql = @"
SELECT MIN(collection_time)
FROM procedure_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3";

    /// <summary>
    /// #11406: a family stamps <see cref="AnalysisContext.RawFirstRows"/> under its own name at the start of its own read, on its own connection and
    /// the transaction that carries the route, after the route is chosen. Families of one table choose their routes apart (one reads the rollup for the
    /// middle of the window, another raw alone), so the stamp is per family. The stamp is the first instant the family's read covers:
    /// where it takes a rollup middle, the earlier of the first raw row in the leading raw edge <c>[window start, middle start)</c> and the middle's
    /// start, so a family that reads the window from the rollup from its first hour is not a clip. Where it reads raw alone, the first raw row of
    /// the window. A window with no raw row and no middle claims nothing. The read runs under a savepoint, so a fault in it is undone and the
    /// family's own read still runs in the snapshot: a failed stamp withholds a claim and nothing else (record: false).
    /// </summary>
    private async Task StampRawFirstRowAsync(
        NpgsqlConnection connection, NpgsqlTransaction snapshot, AnalysisContext context, string family, string firstRowSql, DateTime? midStart)
    {
        if (context.PeriodDurationMs <= 0) return;

        /* The edge ends before the middle starts. Timestamps keep microseconds, so one microsecond back makes the inclusive bound exclusive. */
        var windowStart = AsNaive(context.TimeRangeStart);
        var spanEnd = midStart is { } mid ? mid.AddTicks(-10) : AsNaive(context.TimeRangeEnd);

        /* #11777: the families of one raw table ask for the same first row, so the first to ask sends one probe from the window start to the
           window end and the others await its answer. The first row at or before a span's end is the probe's row when it is that early, and
           none otherwise, so every span reads the answer it would have read itself. */
        var probeKey = $"{firstRowSql}|{windowStart.Ticks}" + (Lab11777.Has("noshare") ? "|" + family : "");
        TaskCompletionSource<DateTime?>? send = null;
        Task<DateTime?>? shared = null;
        if (spanEnd >= windowStart)
        {
            send = new TaskCompletionSource<DateTime?>(TaskCreationOptions.RunContinuationsAsynchronously);
            while (!context.RawFirstRowProbes.TryAdd(probeKey, send.Task))
            {
                if (context.RawFirstRowProbes.TryGetValue(probeKey, out shared))
                {
                    send = null;
                    break;
                }
            }
        }

        const string savepoint = "SAVEPOINT raw_first_row";
        var answered = false;
        try
        {
            if (send is not null)
                await ExecuteInSnapshotAsync(connection, snapshot, savepoint, context);

            try
            {
                DateTime? first = null;
                if (spanEnd >= windowStart)
                {
                    DateTime? probed;
                    if (send is not null)
                    {
                        await using var cmd = new NpgsqlCommand(firstRowSql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds };
                        cmd.Parameters.AddWithValue(context.ServerId);
                        cmd.Parameters.AddWithValue(windowStart);
                        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                        context.NoteRawFirstRowProbeSent();
                        probed = await cmd.ExecuteScalarAsync(context.CancellationToken) as DateTime?;
                        send.SetResult(probed);
                        answered = true;
                    }
                    else
                    {
                        probed = await shared!;
                    }

                    first = probed is { } row && row <= spanEnd ? row : null;
                }

                var stamp = (first, midStart) switch
                {
                    ({ } edge, { } start) => edge < start ? edge : start,
                    ({ } edge, null) => edge,
                    (null, { } start) => start,
                    _ => (DateTime?)null
                };
                if (stamp is { } when)
                {
                    context.RawFirstRows[family] = when;
                }
            }
            catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
            {
                /* record: false: the family's own read reports its own failures, and this one only withholds a claim. */
                ReportCollectionFailure(ex, context, record: false);
                if (send is not null)
                    await ExecuteInSnapshotAsync(connection, snapshot, "ROLLBACK TO SAVEPOINT raw_first_row", context);
            }
        }
        finally
        {
            if (send is not null && !answered)
                WithdrawRawFirstRowProbe(context, probeKey, send);
        }
    }

    /// <summary>#11777: a probe that did not answer leaves the shared table, so a later family asks again, and the families awaiting it withhold their claim too.</summary>
    private static void WithdrawRawFirstRowProbe(AnalysisContext context, string probeKey, TaskCompletionSource<DateTime?> send)
    {
        context.RawFirstRowProbes.TryRemove(new KeyValuePair<string, Task<DateTime?>>(probeKey, send.Task));
        if (context.CancellationToken.IsCancellationRequested)
            send.TrySetCanceled(context.CancellationToken);
        else
            send.TrySetException(new InvalidOperationException("The first-row probe of a sibling family did not answer."));
        _ = send.Task.Exception; /* observed here: a fault no family awaits is not an unobserved task exception */
    }

    /// <summary>
    /// Collects query-level aggregate facts from query_stats.
    /// Focuses on spills (memory grant misestimates) and high-parallelism queries.
    /// </summary>
    private async Task CollectQueryStatsFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* #11344: the setting and the read share one transaction, because set_config(..., true) lasts only to its end. */
            long totalSpills, highDopQueries, spillingQueries, totalExecutions, totalCpuTimeUs;
            /* #11356: repeatable read, so the rollup's coverage check and the statement see one snapshot. */
            (DateTime MidStart, DateTime MidEnd)? statsMid;
            await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, context.CancellationToken))
            {
                await using (var settings = new NpgsqlCommand(FactReadParallelSettingsSql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds })
                {
                    await settings.ExecuteNonQueryAsync(context.CancellationToken);
                }

                /* #11356: whole hours the host hourly rollup holds are read from it. A server whose max DOP setting is above the high-DOP floor
                   stays on raw, because the rollup's per-hour maximum can pass a reading the per-row test against that setting would not. */
                var queryStatsFamily = CollectionFailure.FamilyOf(nameof(CollectQueryStatsFactsAsync));
                var maxDopCheckStart = System.Diagnostics.Stopwatch.GetTimestamp();
                if (await MaxDopCapsAboveFloorAsync(connection, transaction, context))
                {
                    statsMid = null;
                    NoteRoute(context, queryStatsFamily, "totals", ReadRoute.Raw, ReadRoute.MaxDopAboveFloor, maxDopCheckStart);
                }
                else
                {
                    statsMid = await UsableHostHourlyMidAsync(connection, transaction, context, queryStatsFamily, "totals");
                }

                /* #11406: the stamp is read here, on this snapshot, for the span this read takes from raw. */
                await StampRawFirstRowAsync(connection, transaction, context, RawDataClips.QueryStatsFamily, QueryStatsFirstRowSql, statsMid?.MidStart);

                using var cmd = new NpgsqlCommand(statsMid is null ? QueryStatsSql : QueryStatsHostHourlySql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                if (statsMid is { } statsSpan)
                {
                    AddMidParameters(cmd, statsSpan);
                }

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                if (!await reader.ReadAsync(context.CancellationToken)) return;

                totalSpills = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
                highDopQueries = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
                spillingQueries = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
                totalExecutions = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
                totalCpuTimeUs = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
                await reader.CloseAsync();
                await transaction.CommitAsync(context.CancellationToken);
            }

            /* #6640: name the spilling queries, most spilled pages first. A second small read on the same connection,
               only when the aggregate found spills. The aggregate's figures above are unchanged. */
            var spillRanked = new List<RankedObject>();
            if (totalSpills > 0)
            {
                /* Its own try, as in Lite: a throw here loses the names and nothing else (record: false, the facts below are whole). */
                try
                {
                    /* #11356: the ranking reads the same whole hours from the rollup, under its own coverage check on its own snapshot. */
                    await using var rankTransaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, context.CancellationToken);
                    var rankMid = await UsableHostHourlyMidAsync(connection, rankTransaction, context, CollectionFailure.FamilyOf(nameof(CollectQueryStatsFactsAsync)), "spill ranking");
                    using var rankCmd = new NpgsqlCommand(rankMid is null ? QuerySpillsRankedSql : QuerySpillsRankedHostHourlySql, connection, rankTransaction) { CommandTimeout = FactCommandTimeoutSeconds };
                    rankCmd.Parameters.AddWithValue(context.ServerId);
                    rankCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                    rankCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                    if (rankMid is { } rankSpan)
                    {
                        AddMidParameters(rankCmd, rankSpan);
                    }

                    using var rankReader = await rankCmd.ExecuteReaderAsync(context.CancellationToken);
                    while (await rankReader.ReadAsync(context.CancellationToken))
                    {
                        var db = rankReader.IsDBNull(0) ? null : rankReader.GetString(0);
                        var hash = rankReader.IsDBNull(1) ? null : rankReader.GetString(1);
                        var pages = rankReader.IsDBNull(2) ? 0.0 : Convert.ToDouble(rankReader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture);
                        spillRanked.Add(new RankedObject(FactRanked.QueryName(db, hash), string.IsNullOrEmpty(db) ? null : db, pages));
                    }

                    await rankReader.CloseAsync();
                    await rankTransaction.CommitAsync(context.CancellationToken);
                }
                catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
                {
                    spillRanked.Clear();
                    ReportCollectionFailure(ex, context, record: false);
                }
            }

            if (totalSpills > 0)
            {
                /* #7884: the period and coverage stamps the wait facts carry, so the scorer grades pages per OBSERVED hour
                   (FactScorer.ObservedHours) and the same spill rate reads the same at every hours_back. */
                var spillMetadata = new Dictionary<string, double>
                {
                    ["total_spills"] = totalSpills,
                    /* #5633: DISTINCT queries (database + query_hash) with a spill, not snapshot rows. */
                    ["spilling_query_count"] = spillingQueries,
                    ["total_executions"] = totalExecutions,
                    ["period_duration_ms"] = context.PeriodDurationMs
                };
                /* #11406: the hours the raw query stats cover, not the wait series' coverage: the raw table keeps fewer days. */
                RawDataClips.AddCoverageFraction(spillMetadata, context, RawDataClips.QueryStatsFamily);

                facts.Add(new Fact
                {
                    Source = "queries",
                    Key = "QUERY_SPILLS",
                    Value = totalSpills,
                    ServerId = context.ServerId,
                    ObjectName = spillRanked.Count > 0 ? spillRanked[0].ObjectName : null,
                    Ranked = spillRanked,
                    Metadata = spillMetadata
                });
            }

            if (highDopQueries > 0)
            {
                facts.Add(new Fact
                {
                    Source = "queries",
                    Key = "QUERY_HIGH_DOP",
                    Value = highDopQueries,
                    ServerId = context.ServerId,
                    Metadata = new Dictionary<string, double>
                    {
                        ["high_dop_query_count"] = highDopQueries,
                        ["total_cpu_time_us"] = totalCpuTimeUs,
                        ["total_executions"] = totalExecutions
                    }
                });
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    public static string ParameterSensitivitySql => @"
WITH newest AS
(
    -- creation_time is the MONITORED SERVER's local wall clock -- QueryStatsCollector ships the
    -- dm_exec_query_stats value verbatim -- while the window bound is naive UTC off DateTime.UtcNow.
    -- The compiled-before-the-window test has to compare a single frame, so the reader converts each plan's
    -- creation_time to UTC through the server's ServerClock (#4821): the zone where the newest snapshot
    -- reports one, its fixed offset otherwise. One offset for every plan put a plan compiled before the
    -- zone's last daylight saving change an hour off, and a wide min/max worker-time spread stops being
    -- evidence of parameter sensitivity when plan age is off. This CTE is that newest snapshot's zone id
    -- and offset from the SAME server_properties row, handed back on every row. The SQL keeps the newest
    -- offset only as a rough filter an hour wider than the window bound; the reader applies the exact test
    -- and the cap. svr below is exactly one row even when server_properties has not
    -- been collected yet (an on-load collector, so an absent offset is the state every server passes
    -- through on its first cycle -- refusing the read there would pre-empt the two answers that outrank
    -- any window): offset 0 and no zone, which is UTC.
    SELECT sp.utc_offset_minutes, sp.time_zone_id
    FROM server_properties AS sp
    WHERE sp.server_id = $1
    AND   sp.utc_offset_minutes IS NOT NULL
    ORDER BY sp.collection_time DESC
    LIMIT 1
),
svr AS
(
    SELECT
        COALESCE((SELECT utc_offset_minutes FROM newest), 0) AS offset_minutes,
        (SELECT time_zone_id FROM newest) AS time_zone_id
),
latest AS
(
    -- #9492: each plan's newest row by an aggregate, not by numbering every row of the window. ROW_NUMBER over
    -- the window sorted each chunk's rows, held every chunk's sort until the merge ended, and so cost memory in
    -- step with the window; max over an array whose leading elements are the row's time and id keeps one array
    -- per plan. Arrays compare element by element, so the largest array is the newest row, and on two rows at
    -- the newest time the larger collection_id (the pair is unique, so a NULL field after it never decides the
    -- winner and comes back NULL). Every field is a bigint or a timestamp, which rides as epoch microseconds
    -- and is read back exactly: the column is timestamp without time zone, which holds microseconds.
    SELECT
        database_name,
        query_hash,
        query_plan_hash,
        max(ARRAY[
            (extract(epoch FROM collection_time) * 1000000)::bigint,
            collection_id,
            execution_count,
            (extract(epoch FROM creation_time) * 1000000)::bigint,
            min_worker_time,
            max_worker_time,
            min_grant_kb,
            max_grant_kb,
            min_spills,
            max_spills
        ]) AS w
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   delta_execution_count > 0
    GROUP BY database_name, query_hash, query_plan_hash
),
newest_rows AS
(
    SELECT
        database_name,
        query_hash,
        query_plan_hash,
        w[3] AS execution_count,
        timestamp 'epoch' + w[4] * interval '1 microsecond' AS creation_time,
        w[5] AS min_worker_time,
        w[6] AS max_worker_time,
        w[7] AS min_grant_kb,
        w[8] AS max_grant_kb,
        w[9] AS min_spills,
        w[10] AS max_spills
    FROM latest
)
SELECT
    min_worker_time,
    max_worker_time,
    max_worker_time::DOUBLE PRECISION / NULLIF(min_worker_time, 0) AS worker_ratio,
    max_grant_kb::DOUBLE PRECISION / NULLIF(min_grant_kb, 0) AS grant_ratio,
    CASE WHEN max_spills > 0 AND min_spills = 0 THEN 1 ELSE 0 END AS spill_divergence,
    creation_time AS creation_time_local,
    svr.offset_minutes,
    svr.time_zone_id,
    database_name,
    query_hash,
    query_plan_hash
FROM newest_rows, svr
WHERE TRUE
" + ParameterSensitivitySignature.PredicateSql("creation_time - make_interval(mins => svr.offset_minutes) <= $2 + interval '1 hour'") + @"
ORDER BY worker_ratio DESC, database_name, query_hash, query_plan_hash";

    /// <summary>
    /// #8570: the two parallel-plan costs at zero for the rest of the transaction that runs <see cref="ParameterSensitivitySql"/>
    /// (the Viewer's Query Store keys read sets the same two, #8549).
    /// </summary>
    public const string ParameterSensitivityParallelCostsSql = "SET LOCAL parallel_setup_cost TO 0; SET LOCAL parallel_tuple_cost TO 0";

    /// <summary>
    /// Detects parameter-sensitive cached plans: a single query_plan_hash whose
    /// per-execution worker time varies wildly — one plan serving very different
    /// parameter values. Emits one aggregate PARAMETER_SENSITIVITY fact.
    /// Note min_*/max_* are cumulative over the plan's cached lifetime, so the
    /// finding means "this plan, active now, has a history of widely varying cost".
    /// </summary>
    private async Task CollectParameterSensitivityFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* #8570: the statement decompresses and aggregates every query_stats row of the server's window, and the planner's
               default parallel costs keep it serial. On a 168-hour field read, zero setup and tuple costs gave a Gather with 2
               workers and took the warm read to under half its serial time, the same rows. The transaction holds this one
               statement, so the two costs return to the session's own values when it ends (a role or database setting still
               holds for every other read). */
            await using var transaction = await connection.BeginTransactionAsync(context.CancellationToken);
            await using (var set = new NpgsqlCommand(ParameterSensitivityParallelCostsSql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds })
                await set.ExecuteNonQueryAsync(context.CancellationToken);

            /* #11406: this family reads raw alone, so its first covered instant is the first raw row of the window, whatever route the query family took. */
            await StampRawFirstRowAsync(connection, transaction, context, RawDataClips.ParameterSensitivityFamily, QueryStatsFirstRowSql, null);

            using var cmd = new NpgsqlCommand(ParameterSensitivitySql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

            var windowStart = AsNaive(context.TimeRangeStart);
            ServerClock? clock = null;
            var offenderCount = 0;
            var worstRatio = 0.0;
            var worstMinWorker = 0L;
            var worstMaxWorker = 0L;
            var worstGrantRatio = 0.0;
            var worstSpillDivergence = 0;
            /* #6640: the kept offenders, worst first, at most FactRanked.MaxObjects. The name is database/query_hash/
               query_plan_hash: the plan hash is in the name because Figures holds numbers only, and one query with
               two plans is two offenders. */
            var ranked = new List<RankedObject>();

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                /* #4821: the compiled-before-the-window test on each plan's own converted creation time. Every
                   row carries the same newest-snapshot zone and offset, so the clock is built once. */
                clock ??= ServerLocalTimes.ClockFrom(
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.IsDBNull(6) ? null : reader.GetInt32(6));
                if (!ServerLocalTimes.CreatedByWindowStart(clock, reader.IsDBNull(5) ? null : reader.GetDateTime(5), windowStart))
                    continue;

                // Rows arrive ordered by worker_ratio DESC — the first row kept is the worst offender.
                if (offenderCount == 0)
                {
                    worstMinWorker = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
                    worstMaxWorker = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
                    worstRatio = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2));
                    worstGrantRatio = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
                    worstSpillDivergence = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4));
                }
                if (ranked.Count < FactRanked.MaxObjects)
                {
                    /* Ordinals 8-10 are the last three columns of ParameterSensitivitySql's SELECT list (database_name, query_hash,
                       query_plan_hash), re-read against it for #6641. FactsNameQueriesLiveTests runs them where DARLING_TEST_PG is set. */
                    var db = reader.IsDBNull(8) ? null : reader.GetString(8);
                    var hash = reader.IsDBNull(9) ? null : reader.GetString(9);
                    var planHash = reader.IsDBNull(10) ? string.Empty : reader.GetString(10);
                    ranked.Add(new RankedObject(
                        FactRanked.QueryName(db, hash, planHash),
                        string.IsNullOrEmpty(db) ? null : db,
                        reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2)),
                        new Dictionary<string, double>
                        {
                            ["min_worker_us"] = reader.IsDBNull(0) ? 0.0 : ToInt64(reader.GetValue(0)),
                            ["max_worker_us"] = reader.IsDBNull(1) ? 0.0 : ToInt64(reader.GetValue(1)),
                            ["grant_ratio"] = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3)),
                            ["spill_divergence"] = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
                        }));
                }
                offenderCount++;
                if (offenderCount >= FactThresholds.ParameterSensitivity.OffenderCap)
                    break;
            }

            if (offenderCount == 0) return;

            facts.Add(new Fact
            {
                Source = "queries",
                Key = "PARAMETER_SENSITIVITY",
                Value = worstRatio,
                ServerId = context.ServerId,
                ObjectName = ranked[0].ObjectName,
                Ranked = ranked,
                Metadata = new Dictionary<string, double>
                {
                    ["offender_count"] = offenderCount,
                    ["worst_ratio"] = worstRatio,
                    ["worst_min_worker_us"] = worstMinWorker,
                    ["worst_max_worker_us"] = worstMaxWorker,
                    ["worst_grant_ratio"] = worstGrantRatio,
                    ["grant_divergence"] = worstGrantRatio >= FactThresholds.ParameterSensitivity.GrantDivergenceRatio ? 1 : 0,
                    ["spill_divergence"] = worstSpillDivergence
                }
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The PLAN_REGRESSION comparison window, in days — how far back a query's "best known" plan
    /// may have been observed. One definition with the builder's (<see cref="PlanRegressionDaily.WindowDays"/>): a window
    /// that outgrew the days the builder fills would leave every read short of built days and on the full scan.</summary>
    internal const int PlanRegressionWindowDays = PlanRegressionDaily.WindowDays;

    /// <summary>
    /// How far BELOW the comparison window the chunk-exclusion bound sits (#2387). `last_execution_time`
    /// is the monitored server's clock and `collection_time` is the store's; a monitored server running
    /// ahead can report an execution time later than the collection that carried it. A day absorbs any
    /// plausible drift while still excluding all but ~15 days of a store that may hold months. One definition with the
    /// builder's (<see cref="PlanRegressionDaily.PlanRegressionSkewMarginDays"/>), which closes a day by the same margin.
    /// </summary>
    internal const int PlanRegressionSkewMarginDays = PlanRegressionDaily.PlanRegressionSkewMarginDays;

    /* plan_agg is keyed by (plan_id, query_plan_hash) in every variant of the read, with replica_role and the query: one row per plan_id and hash,
       each with its own executions and cost, and no pick of a hash for a plan_id. One plan_id can carry two hashes: Query Store renumbers its ids
       from the start after a clear, a restore or a drop and recreate of a same-named database, so rows of two generations share a (database,
       query_id, plan_id), and a plan can change its content under its id. Each hash is then its own plan in the compare, costed on its own
       executions, where a plan_id's rows summed under one hash would blend a cheap plan and an expensive one into a single cost. plan_dedup sums
       the rows that share a hash, and the latest_plan and best_plan lookups return a plan_id from the plan_agg rows of the hash they name,
       preferring one that no other hash group of the query holds. A NULL hash is a group of its own in plan_agg (GROUP BY puts NULLs together)
       and plan_dedup leaves it out, so it can neither be the newest nor the cheapest plan of a query. The final SELECT ends with the two hashes
       the compare named (latest_hash, best_hash), which the plan input check reads against each stored plan's own hash. The raw and interval
       table reads aggregate their interval rows in one level, and the
       daily read aggregates its built days and live rows in one level. The interval table read runs with enable_sort and
       enable_incremental_sort off (PlanRegressionTableReadSettingsSql says why); the raw and daily reads keep the server's settings. */
    public const string PlanRegressionSql = PlanRegressionRawPrefix + PlanRegressionSuffix;

    /// <summary>
    /// The raw read's head (#3953 split it off, byte-identical): the interval dedup over the server's raw Query Store
    /// slice, then <c>plan_agg</c> over it. <see cref="PlanRegressionSuffix"/> is shared with
    /// <see cref="PlanRegressionTableSql"/>, so the two reads cannot drift above <c>plan_agg</c>.
    /// </summary>
    private const string PlanRegressionRawPrefix = PlanRegressionRawHead + PlanRegressionRawTail;

    /// <summary><see cref="PlanRegressionRawPrefix"/> up to the end of the snapshot filter, where a read that ends at an instant adds its bound.</summary>
    private const string PlanRegressionRawHead = @"
WITH deduped AS
(
    -- Collapse incremental re-collections of the same open runtime-stats interval:
    -- keep only the latest collection_time row per logical interval.
    --
    -- #1850: replica_role is part of the interval's identity, not a passenger.
    -- sys.query_store_runtime_stats is keyed by (plan_id, interval, execution_type, replica_group), and
    -- on a SQL Server 2022+ AG with Query Store for secondary replicas enabled the primary holds ONE
    -- shared Query Store carrying every replica's rows. Two rows differing only in replica_role are
    -- distinct legitimate work, so a grouping key without it does not de-duplicate — it DISCARDS one
    -- replica's row when the group collapses. That is an under-count, which is strictly worse than the
    -- double-count this CTE exists to fix: a double-count is visible in the number, a dropped row is
    -- silent. Same reasoning, same key as the read side (#1845).
    -- execution_type_desc is correctly absent: the WHERE pins it to 'Regular', so it is constant here.
    --
    -- #2827: GROUP BY + ordered array_agg, not ROW_NUMBER() ... WHERE rn = 1. Both keep the same row --
    -- first by (collection_time DESC, execution_count DESC) within the partition key -- and the rewrite
    -- returns a byte-identical result set (md5 over the full ordered output) on six servers, one of them
    -- empty. What differs is the PLAN each form admits: the window function forces one global sort of the
    -- server's whole Query Store slice on all eight keys, spilling ~548MB; the GROUP BY lets the planner
    -- hash-aggregate at the interval grain and sort only within each small group. Measured in isolation
    -- on the busiest server, 23.4s -> 9.6s; end to end it is faster on every server measured and, for
    -- something running against a deadline, far less variable (38.9-40.9s against 33.6-83.9s).
    -- DISTINCT ON needs the same global sort and measured WORSE (49.8s). Raising work_mem is not the
    -- answer either -- 512MB took it from 25.6s to 59.3s. Do not revert to any of those.
    --
    -- ASSUMPTION, written down because PostgreSQL does not contract it: the eight aggregates below each
    -- sort their own group, so taking [1] from each is only coherent if they all resolve a TIE -- two rows
    -- equal on BOTH collection_time and execution_count -- to the same physical row. PostgreSQL shares one
    -- sort across aggregates carrying an identical ORDER BY, so in practice they do; that is implementation
    -- behaviour, not a documented guarantee, and a drifted ORDER BY on any one of them would break it. The
    -- window form this replaces could not blend at all, because it picks one physical row.
    --
    -- Safe here on two counts. A tie is the #1907 flushed/in-memory pair sharing a collection_time, and the
    -- collector has COMBINED those slices before storing since #1907, so newly collected rows cannot tie.
    -- And measured on the busiest server's 14-day slice, grouping by (dedup key, collection_time,
    -- execution_count) yields ZERO groups holding more than one row. Removing the assumption outright by
    -- aggregating the composite row once was tried and is far worse -- 26.4s -> 91.2s, slower than the
    -- window form -- so this risk is accepted deliberately rather than missed.
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role,
        runtime_stats_interval_id,
        first_execution_time,
        (array_agg(query_plan_hash ORDER BY collection_time DESC, execution_count DESC))[1] AS query_plan_hash,
        -- #10262: the statement's hash, the same pick, for the compare key below.
        (array_agg(query_hash ORDER BY collection_time DESC, execution_count DESC))[1] AS query_hash,
        (array_agg(execution_count ORDER BY collection_time DESC, execution_count DESC))[1] AS execution_count,
        (array_agg(avg_cpu_time_us ORDER BY collection_time DESC, execution_count DESC))[1] AS avg_cpu_time_us,
        (array_agg(avg_duration_us ORDER BY collection_time DESC, execution_count DESC))[1] AS avg_duration_us,
        -- #5631: rows per call, for the output check; the same pick as the aggregates around it.
        (array_agg(avg_rowcount ORDER BY collection_time DESC, execution_count DESC))[1] AS avg_rowcount,
        (array_agg(last_execution_time ORDER BY collection_time DESC, execution_count DESC))[1] AS last_execution_time,
        (array_agg(is_forced_plan ORDER BY collection_time DESC, execution_count DESC))[1] AS is_forced_plan,
        (array_agg(force_failure_count ORDER BY collection_time DESC, execution_count DESC))[1] AS force_failure_count
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc = 'Regular'
    AND   last_execution_time >= $2
    -- #2387: the SEMANTIC window is last_execution_time above; this is a REDUNDANT bound on the
    -- partitioning column so TimescaleDB can exclude chunks. Without it this reads the server's whole
    -- history every analysis cycle, decompressing whatever is compressed, per server -- cost scaling with
    -- STORE SIZE rather than with the configured window, which is why no VM size fixes it. Redundant to
    -- the ANSWER because a row cannot be collected before the execution it reports, so
    -- last_execution_time >= X already implies collection_time >= X. $3 carries a skew margin below X
    -- because last_execution_time comes from the MONITORED server's clock and collection_time from the
    -- store's: a monitored server running fast would otherwise have its newest rows excluded here, which
    -- would be a silent under-count and a worse bug than the one this fixes. Do not delete as dead
    -- weight -- it is doing all the pruning.
    AND   collection_time >= $3
";

    private const string PlanRegressionRawTail = @"    GROUP BY database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time
),
plan_agg AS
(
    -- Execution-weighted per-exec cost per plan_id and plan hash, per replica. Keeping replica_role in the grain all
    -- the way down is what makes the wider dedup key an improvement rather than a blend: were it dropped
    -- here, both replicas' rows would survive the dedup and then be summed into one number, and primary
    -- and secondary workload would be indistinguishable in the output.
    -- The hash is in the grain too (#10260, the block comment above PlanRegressionSql says why): a plan_id that carries two hashes is two
    -- rows, each summed over its own intervals, and a NULL hash is a row of its own.
    -- query_hash is in the grain (#10262): a query_id renumbered after a Query Store clear holds two statements, each its own query.
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role,
        query_plan_hash,
        query_hash,
        -- #8570: every sum in double precision, as the daily read takes them (PlanRegressionDailySql's plan_agg says why).
        SUM(execution_count::DOUBLE PRECISION) AS execs,
        SUM(avg_cpu_time_us::DOUBLE PRECISION * execution_count) / NULLIF(SUM(execution_count::DOUBLE PRECISION), 0) AS cpu_per_exec,
        SUM(avg_duration_us::DOUBLE PRECISION * execution_count) / NULLIF(SUM(execution_count::DOUBLE PRECISION), 0) AS dur_per_exec,
        -- #5631: rows returned per call, execution-weighted over the same intervals as cpu_per_exec. NULL when any
        -- interval has no avg_rowcount, so a missing count can never read as a small one.
        CASE WHEN COUNT(*) = COUNT(avg_rowcount)
             THEN SUM(avg_rowcount::DOUBLE PRECISION * execution_count) / NULLIF(SUM(execution_count::DOUBLE PRECISION), 0)
        END AS rows_per_exec,
        MAX(last_execution_time) AS last_exec,
        bool_or(is_forced_plan) AS is_forced_plan,
        MAX(force_failure_count) AS force_failure_count
    FROM deduped
    GROUP BY database_name, query_id, plan_id, replica_role, query_plan_hash, query_hash
),
";

    /// <summary>
    /// PLAN_REGRESSION over the latest-snapshot interval table (#3953): <see cref="PlanRegressionSql"/> with its
    /// <c>deduped</c> CTE deleted and <c>plan_agg</c> reading <c>query_store_interval_latest</c>. Everything from
    /// <c>plan_dedup</c> down is the shared <see cref="PlanRegressionSuffix"/>. Over the same snapshots it returns the
    /// raw read's result exactly; where the table holds intervals raw has purged, it reaches the full 14-day window
    /// the fact always described. Chosen per server and pass by <see cref="QueryStoreIntervalLatest.ReadsTableAsync"/>.
    /// </summary>
    public const string PlanRegressionTableSql = PlanRegressionTablePrefix + PlanRegressionSuffix;

    private const string PlanRegressionTablePrefix = PlanRegressionTableHead + PlanRegressionTableTail;

    /// <summary><see cref="PlanRegressionTablePrefix"/> up to the end of the snapshot filter, where a read that ends at an instant adds its bound.</summary>
    private const string PlanRegressionTableHead = PlanRegressionTableWith + PlanRegressionTablePlanAggSelect + PlanRegressionTableFrom + PlanRegressionTableWhere;

    private const string PlanRegressionTableWith = @"
WITH ";

    /// <summary>The table read's <c>plan_agg</c> down to its select list, which the anchored form (<see cref="PlanRegressionTableAsOfSql"/>) shares.</summary>
    private const string PlanRegressionTablePlanAggSelect = @"plan_agg AS
(
    -- #3953: the table twin. query_store_interval_latest already holds each interval's latest snapshot -- the
    -- raw twin's deduped CTE, maintained as raw is written -- so this aggregates it directly. $2/$3 are the raw
    -- read's own bounds, kept so both reads are the same function of the same snapshots: per interval the raw read
    -- keeps the snapshot maximal in (collection_time, execution_count) among those passing them, snapshots are
    -- cumulative, so if any passes the maximal one does, and the maximal one is the table's row. $4 bounds the
    -- table's partitioning column (first_execution_time) for chunk exclusion, bare for #2387's reason; it is
    -- implied by last_execution_time >= $2, because one Query Store interval spans at most a day.
    -- Execution-weighted per-exec cost per plan_id and plan hash, per replica. Keeping replica_role in the grain all
    -- the way down is what makes the wider dedup key an improvement rather than a blend: were it dropped
    -- here, both replicas' rows would survive the dedup and then be summed into one number, and primary
    -- and secondary workload would be indistinguishable in the output.
    --
    -- The hash is in the grain too (#10260), as the raw twin's plan_agg has it, so the two reads agree: a plan_id that carries two hashes
    -- is two rows, each summed over its own intervals, and a NULL hash is a row of its own. The collector runs this read
    -- with enable_sort and enable_incremental_sort off (PlanRegressionTableReadSettingsSql): the planner estimates the (plan key, hash) groups
    -- far above the real count, costs the hash aggregate as spilling, and takes a sorted path (Merge Append, Incremental Sort and a
    -- GroupAggregate) whose ordered plan_agg turns the two candidate lookups into merge joins; with both sorts off it hashes.
    -- query_hash is in the grain (#10262), as the raw twin's plan_agg has it.
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role,
        query_plan_hash,
        query_hash,
        -- #8570: every sum in double precision, as the daily read takes them (PlanRegressionDailySql's plan_agg says why).
        SUM(execution_count::DOUBLE PRECISION) AS execs,
        SUM(avg_cpu_time_us::DOUBLE PRECISION * execution_count) / NULLIF(SUM(execution_count::DOUBLE PRECISION), 0) AS cpu_per_exec,
        SUM(avg_duration_us::DOUBLE PRECISION * execution_count) / NULLIF(SUM(execution_count::DOUBLE PRECISION), 0) AS dur_per_exec,
        -- #5631: rows returned per call, execution-weighted over the same intervals as cpu_per_exec. NULL when any
        -- interval has no avg_rowcount, so a missing count can never read as a small one.
        CASE WHEN COUNT(*) = COUNT(avg_rowcount)
             THEN SUM(avg_rowcount::DOUBLE PRECISION * execution_count) / NULLIF(SUM(execution_count::DOUBLE PRECISION), 0)
        END AS rows_per_exec,
        MAX(last_execution_time) AS last_exec,
        bool_or(is_forced_plan) AS is_forced_plan,
        MAX(force_failure_count) AS force_failure_count
";

    private const string PlanRegressionTableFrom = @"    FROM query_store_interval_latest
";

    private const string PlanRegressionTableWhere = @"    WHERE server_id = $1
    AND   last_execution_time >= $2
    AND   collection_time >= $3
    AND   first_execution_time >= $4
";

    private const string PlanRegressionTableTail = @"    GROUP BY database_name, query_id, plan_id, replica_role, query_plan_hash, query_hash
),
";

    /// <summary>
    /// <see cref="PlanRegressionSql"/> for a pass anchored at an instant (<c>AnalysisContext.AsOfUtc</c>). $4 is the window's end:
    /// no snapshot stored after it is read, so each interval answers with the newest snapshot the store held at that instant.
    /// </summary>
    internal const string PlanRegressionAsOfSql = PlanRegressionRawHead + @"    AND   collection_time <= $4
" + PlanRegressionRawTail + PlanRegressionSuffix;

    /// <summary>
    /// The columns the anchored interval table reads take from the late set (#11347): what <c>plan_agg</c> and the daily live half read, and the
    /// two columns the daily live half filters on.
    /// </summary>
    private static readonly string[] s_planRegressionLateColumns =
    [
        "database_name", "query_id", "plan_id", "replica_role", "query_plan_hash", "query_hash", "execution_count", "avg_cpu_time_us",
        "avg_duration_us", "avg_rowcount", "last_execution_time", "is_forced_plan", "force_failure_count", "first_execution_time"
    ];

    /// <summary>
    /// <see cref="PlanRegressionTableSql"/> for a pass anchored at an instant. $5 is the window's end. The table holds one snapshot
    /// of each interval, the newest, so a row stored after the window's end is read as raw's newest snapshot of that interval at or before
    /// the end (#11347, <see cref="QueryStoreAsOfSplit"/>), and the rows stored at or before it stand as they are.
    /// </summary>
    internal static readonly string PlanRegressionTableAsOfSql = PlanRegressionTableWith
        + QueryStoreAsOfSplit.LateCte("v_query_store_stats", "query_store_interval_latest", s_planRegressionLateColumns, false,
            "$1", "$5", "last_execution_time >= $2 AND first_execution_time >= $4",
            "s.execution_type_desc = 'Regular' AND s.last_execution_time >= $2 AND s.collection_time >= $3")
        + ",\n" + PlanRegressionTablePlanAggSelect
        + "    FROM\n    (\n        SELECT " + string.Join(", ", s_planRegressionLateColumns) + "\n        FROM query_store_interval_latest\n"
        + PlanRegressionTableWhere + "        AND   collection_time <= $5\n"
        + "        UNION ALL\n        SELECT " + string.Join(", ", s_planRegressionLateColumns) + "\n        FROM late\n    ) AS q\n"
        + PlanRegressionTableTail + PlanRegressionSuffix;

    /// <summary>The caveat read's first half (#11347): whether raw holds a snapshot in the margin before the window's end ($1 server, $2 end).</summary>
    internal static readonly string PlanRegressionRawReachesTheEndSql = "SELECT " + QueryStoreAsOfSplit.ReachesTheEnd("v_query_store_stats", "$1", "$2");

    /// <summary>The caveat read's second half (#11347): whether the table holds a row stored after the window's end that the late set carries ($1 server, $2 window start, $3 end, $4 first-execution bound).</summary>
    internal static readonly string PlanRegressionLateRowsSql = QueryStoreAsOfSplit.LateRowsExist(
        "query_store_interval_latest", "$1", "$3", "last_execution_time >= $2 AND first_execution_time >= $4");

    /// <summary>The live half's late rows (#11347): $2 and $5 are the daily read's window start and collection bound, $4 its live floor, and <paramref name="end"/> the window's end.</summary>
    private static string DailyLateCte(string end) => QueryStoreAsOfSplit.LateCte(
        "v_query_store_stats", "query_store_interval_latest", s_planRegressionLateColumns, false,
        "$1::integer", end, "last_execution_time >= $2::timestamp AND first_execution_time >= $4::timestamp",
        "s.execution_type_desc = 'Regular' AND s.last_execution_time >= $2::timestamp AND s.collection_time >= $5::timestamp");

    /// <summary>The daily read's live half, anchored (#11347): the table rows stored at or before the end, and the late rows.</summary>
    private static string DailyLiveFromAsOf(string end) =>
        "        FROM\n        (\n            SELECT " + string.Join(", ", s_planRegressionLateColumns.Select(c => "l." + c)) + "\n            FROM query_store_interval_latest AS l\n"
        + PlanRegressionDailyLiveWhere + "            AND   l.collection_time <= " + end + "::timestamp\n"
        + "            UNION ALL\n            SELECT " + string.Join(", ", s_planRegressionLateColumns) + "\n            FROM late\n        ) AS l\n        WHERE TRUE\n";

    /// <summary>
    /// <see cref="PlanRegressionDailySql"/> for a pass anchored at an instant. $7 is the window's end, the bound of the interval
    /// table half; the caller hands $3 only the days that were whole by that instant.
    /// </summary>
    internal static readonly string PlanRegressionDailyAsOfSql = PlanRegressionDailyStatementSplit + DailyLateCte("$7::timestamp") + ",\n"
        + PlanRegressionDailyPlanAggTop + "$3" + PlanRegressionDailyDaysEnd + PlanRegressionDailyLiveSelect + DailyLiveFromAsOf("$7")
        + PlanRegressionDailyTail + PlanRegressionSuffix;

    /// <summary>
    /// <see cref="PlanRegressionDailyBlocksSql"/> for a pass anchored at an instant (#9225). The window's end is $9: $7 and $8 are the day and
    /// block lists, which the anchored read of whole days does not carry.
    /// </summary>
    internal static readonly string PlanRegressionDailyBlocksAsOfSql = PlanRegressionDailyStatementSplit + DailyLateCte("$9::timestamp") + ",\n"
        + PlanRegressionDailyPlanAggTop + "$7" + PlanRegressionDailyDaysEnd + PlanRegressionBlockHalf + PlanRegressionDailyLiveSelect + DailyLiveFromAsOf("$9")
        + PlanRegressionDailyTail + PlanRegressionSuffix;

    /// <summary>
    /// PLAN_REGRESSION over per-day totals for the closed days and the interval table for the rest (#5448):
    /// <see cref="PlanRegressionTableSql"/> with its <c>plan_agg</c> replaced by the sum of two reads, so everything from
    /// <c>plan_dedup</c> down is the shared <see cref="PlanRegressionSuffix"/> and cannot drift. $1 server_id, $2 M, $3 the
    /// built days (<see cref="PlanRegressionDaily.BuiltDaysSql"/>, date[]), $4 the live floor and $5 M - 1 day, both
    /// timestamps (see <see cref="PlanRegressionLiveFloor"/>), $6 each built day's watermark (timestamp[], aligned with $3; the
    /// next midnight for a whole day, #5812).
    ///
    /// <para><b>The window edge moves in whole days.</b> This read's edge is M, the start of the day the exact edge falls
    /// in, for both halves; the exact-bound read it replaces cut mid-day. It is the same function of the same snapshots
    /// whenever the edge is day-aligned (the parity tests pin that), and differs by less than a day otherwise, which is
    /// why the drill-down reads the same M (<c>AnalysisContext.PlanRegressionWindowStart</c>). A built day was built from
    /// <c>last_execution_time</c> in the day, <c>first_execution_time</c> and <c>collection_time</c> a day below it, so the
    /// two routes differ only for a snapshot collected more than a day before its interval's last execution.</para>
    ///
    /// <para><b>One snapshot for both.</b> The built days and this read are two statements, and the trigger can mark a
    /// day late, and the builder can rebuild one, between them. The fact therefore runs both in one REPEATABLE READ READ
    /// ONLY transaction: they see the same built set and the same totals, so a day is read from the totals only if the
    /// totals the read sees are the ones that made it valid. The live floor stays a bound parameter ($4, worked out from
    /// the built days the first statement returned), so the planner knows it and a hypertable drops the old chunks while
    /// it plans, as the numbers in #5448 were measured. A late row that lands after the snapshot is not in it, and the
    /// next builder pass rebuilds the day.</para>
    /// </summary>
    internal const string PlanRegressionDailySql = PlanRegressionDailyPrefix + PlanRegressionSuffix;

    /// <summary>
    /// <see cref="PlanRegressionDailySql"/> reading whole valid blocks for the days they cover (#9225), and the daily rows for the others.
    /// Everything else is the same statement, so the rows and their order are the same. $7 the days no block covers (date[]), $8 the block
    /// starts (date[]). The read takes it only when <see cref="PlanRegressionBlock.ReadValidBlocksAsync"/> found a block it may use.
    /// </summary>
    internal const string PlanRegressionDailyBlocksSql = PlanRegressionDailyBlocksHead + PlanRegressionDailyTail + PlanRegressionSuffix;

    private const string PlanRegressionDailyPrefix = PlanRegressionDailyHead + PlanRegressionDailyTail;

    /// <summary><see cref="PlanRegressionDailyPrefix"/> up to the end of the interval table half's snapshot filter, where a read that ends at an instant adds its bound.</summary>
    private const string PlanRegressionDailyHead = PlanRegressionDailyHeadTop + "$3" + PlanRegressionDailyDaysEnd + PlanRegressionDailyLiveHalf;

    /// <summary>
    /// #9225: <see cref="PlanRegressionDailyHead"/> for the read that takes whole valid blocks (<see cref="PlanRegressionBlock"/>): the daily half
    /// reads only the days no block covers ($7, date[]) and the block half reads the blocks ($8, date[]). $3 stays every built day, which the
    /// live half's watermark lookup needs. Used only when at least one block is valid, so a store without the block table never plans it.
    /// </summary>
    private const string PlanRegressionDailyBlocksHead = PlanRegressionDailyHeadTop + "$7" + PlanRegressionDailyDaysEnd + PlanRegressionBlockHalf + PlanRegressionDailyLiveHalf;

    /// <summary>The start of <c>plan_agg</c> up to the daily half's day list, which is the one place the block read differs.</summary>
    private const string PlanRegressionDailyHeadTop = PlanRegressionDailyStatementSplit + PlanRegressionDailyPlanAggTop;

    /// <summary>The daily read's <c>statement_split</c> CTE, up to the comma that precedes <c>plan_agg</c>. The anchored forms put the late rows' CTEs after it.</summary>
    private const string PlanRegressionDailyStatementSplit = @"
WITH statement_split AS
(
    -- #10262: whether the read keys by statement. Not while any built day it takes ($3) still awaits its rebuild with the statement hash
    -- (rehash_due, set by V330 on the days built before the store held the column): those days' rows hold every statement of a query_id under
    -- one NULL hash, so until the builder reaches them the read leaves the hash out of its grain and answers as it did before V330, from the
    -- built days, with no day read live because of the rung. Read in the same snapshot as $3.
    SELECT NOT EXISTS
    (
        SELECT 1
        FROM plan_regression_daily_built AS h
        WHERE h.server_id = $1::integer
        AND   h.day = ANY($3::date[])
        AND   h.rehash_due
    ) AS split
),
";

    private const string PlanRegressionDailyPlanAggTop = @"plan_agg AS
(
    -- #5448: built days from collect.plan_regression_daily (summed totals, so days recombine exactly), every other row
    -- from the interval table with the daily builder's own aggregate, taken in double precision (#8570). A row is in
    -- exactly one half by its day (last_execution_time::date): a day not built is all live, and a built day keeps only its
    -- rows at or above its watermark ($6) live (#5812: an open day is built partially; a whole day's watermark is its next
    -- midnight).
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role,
        -- The hash is in the grain (#10260), as the raw twin's plan_agg has it. Each row below is one plan_id and hash per built day, block or
        -- live group, so a plan_id that carries two hashes has a row per hash and each hash sums only its own rows.
        query_plan_hash,
        -- query_hash is in the grain (#10262), as the raw twin's plan_agg has it, once statement_split allows it. A day or block built before the
        -- store held the column and left unmarked by V330 carries a NULL query_hash, a key of its own.
        CASE WHEN ss.split THEN query_hash END AS query_hash,
        SUM(execs) AS execs,
        SUM(cpu_us_sum) / NULLIF(SUM(execs), 0) AS cpu_per_exec,
        SUM(dur_us_sum) / NULLIF(SUM(execs), 0) AS dur_per_exec,
        -- #5631: rows per call. A day with no rowcount_sum (an interval had none, or the day awaits its rebuild after the
        -- column was added) makes the whole plan's figure NULL, the same rule the other two reads apply.
        CASE WHEN COUNT(*) = COUNT(rowcount_sum)
             THEN SUM(rowcount_sum) / NULLIF(SUM(execs), 0)
        END AS rows_per_exec,
        MAX(last_exec) AS last_exec,
        bool_or(is_forced_plan) AS is_forced_plan,
        MAX(force_failure_count) AS force_failure_count
    FROM
    (
        -- #8570: both halves hand plan_agg their sums in double precision. A numeric sum keeps a large state for every
        -- group, and over a busy server's plans those states outgrow the hash limit at PlanRegressionWorkMemSql and spill
        -- to disk, in plan_agg and in the live half's own GROUP BY. Every sum ends as a double: the totals are divided into
        -- per-call figures, and the suffix only compares the call count with 25 and multiplies it by a per-call double. A
        -- call count is a whole number far below 2^53, so its double sum is exact.
        SELECT
            d.database_name, d.query_id, d.plan_id, d.replica_role, d.query_plan_hash, d.query_hash,
            d.execs::DOUBLE PRECISION AS execs, d.cpu_us_sum::DOUBLE PRECISION AS cpu_us_sum,
            d.dur_us_sum::DOUBLE PRECISION AS dur_us_sum, d.rowcount_sum::DOUBLE PRECISION AS rowcount_sum,
            d.last_exec, d.is_forced_plan, d.force_failure_count
        FROM plan_regression_daily AS d
        WHERE d.server_id = $1::integer
        AND   d.day = ANY(";

    private const string PlanRegressionDailyDaysEnd = @"::date[])
";

    /// <summary>
    /// The block half (#9225). $8 the block starts (date[]). A block row is the sum of 4 whole built days at the grain <c>plan_agg</c> groups by, so
    /// it stands where those days' daily rows stood, and is handed over in double precision as they are. Its rows figure is NULL when any of its
    /// days has none, as <c>plan_agg</c> makes it across days.
    /// </summary>
    private const string PlanRegressionBlockHalf = @"
        UNION ALL

        SELECT
            b.database_name, b.query_id, b.plan_id, b.replica_role, b.query_plan_hash, b.query_hash,
            b.execs::DOUBLE PRECISION AS execs, b.cpu_us_sum::DOUBLE PRECISION AS cpu_us_sum,
            b.dur_us_sum::DOUBLE PRECISION AS dur_us_sum, b.rowcount_sum::DOUBLE PRECISION AS rowcount_sum,
            b.last_exec, b.is_forced_plan, b.force_failure_count
        FROM plan_regression_block AS b
        WHERE b.server_id = $1::integer
        AND   b.block_start = ANY($8::date[])
";

    /// <summary>The interval table half of <c>plan_agg</c>, up to the end of its snapshot filter, where a read that ends at an instant adds its bound.</summary>
    private const string PlanRegressionDailyLiveHalf = PlanRegressionDailyLiveSelect + PlanRegressionDailyLiveFrom + PlanRegressionDailyLiveWhere;

    private const string PlanRegressionDailyLiveSelect = @"
        UNION ALL

        SELECT
            l.database_name, l.query_id, l.plan_id, l.replica_role, l.query_plan_hash, l.query_hash,
            SUM(l.execution_count::DOUBLE PRECISION),
            SUM(l.avg_cpu_time_us::DOUBLE PRECISION * l.execution_count),
            SUM(l.avg_duration_us::DOUBLE PRECISION * l.execution_count),
            CASE WHEN COUNT(*) = COUNT(l.avg_rowcount) THEN COALESCE(SUM(l.avg_rowcount::DOUBLE PRECISION * l.execution_count), 0) END, -- #5631: COALESCE as in BuildDaySql, so a group whose execution counts are all NULL is 0 rows, not NULL.
            MAX(l.last_execution_time),
            bool_or(l.is_forced_plan),
            MAX(l.force_failure_count)
";

    private const string PlanRegressionDailyLiveFrom = @"        FROM query_store_interval_latest AS l
";

    private const string PlanRegressionDailyLiveWhere = @"        WHERE l.server_id = $1::integer
        AND   l.last_execution_time >= $2::timestamp
        AND   l.collection_time >= $5::timestamp
        AND   l.first_execution_time >= $4::timestamp
";

    private const string PlanRegressionDailyTail = @"        -- #5812: a row is in the totals when its day is built and its first execution is below that day's watermark
        -- (an open day is built partially; a whole day's watermark is its next midnight), so the live half is the rest.
        -- A scalar lookup ($6 is aligned with $3; a day not built finds no watermark and keeps every row), so the test
        -- stays a filter on the scan, as #5448's <> ALL($3) was, and adds no join whose strategy rests on an array estimate.
        AND   l.first_execution_time >= COALESCE(($6::timestamp[])[array_position($3::date[], l.last_execution_time::date)], '-infinity'::timestamp)
        GROUP BY l.database_name, l.query_id, l.plan_id, l.replica_role, l.query_plan_hash, l.query_hash
    ) AS u
    CROSS JOIN statement_split AS ss
    GROUP BY database_name, query_id, plan_id, replica_role, query_plan_hash, CASE WHEN ss.split THEN query_hash END
),
";

    /// <summary>
    /// The work memory for every PLAN_REGRESSION read (#5812, bound 2): the daily read's snapshot transaction and the short
    /// transaction each exact-bound read (table or raw) runs in (M2). Set with <c>SET LOCAL</c> so it ends with that
    /// transaction and touches no other statement on the pooled connection. The daily read groups every built day's totals
    /// plus the live rows by plan, with every sum in double precision (#8570). It was measured at 64MB on two plants of
    /// 123,600 plans and 15 built days, with no temp writes on either. Where each plan ran on about three of the days (about
    /// 408,000 rows, the shape of a busy production server), the hash aggregates for <c>plan_agg</c>, <c>plan_dedup</c> and
    /// the live half peaked at about 41MB, 33MB and 9MB; where every plan ran every day (about 1,980,000 rows), at about
    /// 33MB, 29MB and 29MB. At the default 4MB the planner sorts them and the sorts go to disk as external merges, and at
    /// 32MB the every-day plant still spills a sort, so 64MB is the bound, and it holds every hash under work_mem itself.
    /// Numeric sums would need about 133MB for the same <c>plan_agg</c> and spill at this bound. A hash or sort takes memory
    /// only as it grows, so a small server's read uses what it needs (<c>PlanRegressionDailyNoSpillRig</c> measures every
    /// bound on one plant). The figure is per node, not per read: the daily read has six sort or hash nodes, so one read may
    /// take up to 6 x 64MB, doubled for a hash through <c>hash_mem_multiplier</c> (768MB at its default of 2), though the
    /// plants' largest node peaked near 41MB. Across the fleet, scheduled reads run inside each server's sweep, so the
    /// ceiling is that times <c>MaxConcurrentSweeps</c> (4 by default, at most 16), and on-demand <c>analyze_server</c> and
    /// <c>get_analysis_facts</c> reads that miss the candidate cache run outside the sweep gate and add to it; size
    /// <c>MaxConcurrentSweeps</c> against the store's memory before raising this bound.
    /// </summary>
    internal const string PlanRegressionWorkMemSql = "SET LOCAL work_mem = '64MB'";

    /// <summary>
    /// The planner settings of the interval table read (<see cref="PlanRegressionTableSql"/> and its anchored twin), set with
    /// <c>SET LOCAL</c> in the short exact-bound transaction that read runs in, right after <see cref="PlanRegressionWorkMemSql"/>, so they
    /// end with it; the daily read, the raw read and the built-days and blocks reads keep the server's settings. The planner estimates the
    /// (plan key, hash) groups of the table at the product of the per-column distinct counts over the whole table, and the server filter
    /// does not narrow that product, so on a store with a large table the estimate is far above the real group count and the planner costs
    /// both hash levels of <c>plan_agg</c> as spilling. It takes a sorted path instead: a Merge Append over the (server_id, database_name,
    /// query_id, ...) indexes, an Incremental Sort of every interval row and two GroupAggregates. That sorted <c>plan_agg</c> has a known
    /// output order, and the two candidate lookups (latest plan, best plan) become merge joins over it inside a 100-loop nested loop.
    /// With <c>enable_incremental_sort</c> off alone the planner takes a full Sort, which is slower still, so both sorts are switched off:
    /// <c>plan_agg</c> then hashes at both levels over the bitmap scans and the lookups are hash joins. The transaction ends right after
    /// the read, so nothing else runs under these settings.
    /// </summary>
    internal const string PlanRegressionTableReadSettingsSql = "SET LOCAL enable_sort = off; SET LOCAL enable_incremental_sort = off";

    /// <summary>
    /// The planner setting of the daily read (<see cref="PlanRegressionDailySql"/> and its block and as-of forms), set with a transaction-local
    /// <c>set_config</c> in the snapshot transaction it runs in, so it ends with it. Lower-only: a store already tuned at or under 0.02 keeps its own value. <c>plan_agg</c> groups the built days' rows and the live rows by (plan_id, hash), about
    /// two million rows into more than a hundred thousand groups. The planner costs a Gather of the workers' partial groups (its estimate of the
    /// groups, times the workers, times <c>parallel_tuple_cost</c>) above what a serial hash aggregate saves over the cheap per-row sums, and at the
    /// default 0.1 it plans the serial aggregate over a single scan. At 0.02 it plans the parallel scan with a partial aggregate in each worker. On
    /// a plant of 123,600 plans over 15 built days the read took about 1,450 ms at the default and about 980 ms at 0.02. With no parallel workers
    /// (<c>max_parallel_workers_per_gather</c> 0) the setting changes nothing.
    /// </summary>
    internal const string PlanRegressionDailyReadSettingsSql =
        "SELECT set_config('parallel_tuple_cost', '0.02', true) WHERE current_setting('parallel_tuple_cost')::float8 > 0.02";

    /// <summary>
    /// M: the start of the day the comparison window's exact edge (<paramref name="rawWindowStart"/>) falls in (#5448).
    /// </summary>
    internal static DateTime PlanRegressionWindowFloor(DateTime rawWindowStart) =>
        DateTime.SpecifyKind(rawWindowStart.Date, DateTimeKind.Unspecified);

    /// <summary>
    /// The live read's <c>first_execution_time</c> floor (#5448): one day below the first day, from
    /// <paramref name="windowFloor"/> on, that is NOT built. A live row's day is that day or later, and one Query Store
    /// interval spans at most a day, so its first execution is at or above the floor. With every day from the window's
    /// start built up to some last one, the floor sits one day below the day after it, so a read still sees whatever
    /// comes after the built days (a skewed server's future-dated rows).
    ///
    /// <para>This is the whole-day case of <see cref="PlanRegressionLiveFloorWithWatermarks"/> (#5812): every day in
    /// <paramref name="builtDays"/> is taken as built whole, with no watermark. The read itself calls the watermark form,
    /// because a built day can be partial; only tests call this one.</para>
    /// </summary>
    internal static DateTime PlanRegressionLiveFloor(DateTime windowFloor, IReadOnlyCollection<DateOnly> builtDays) =>
        PlanRegressionLiveFloorWithWatermarks(windowFloor, builtDays.Select(d => new PlanRegressionDaily.BuiltDay(d, null)).ToList());

    /// <summary>
    /// The live floor with partial days (#5812): the lower of one day below the first day from <paramref name="windowFloor"/>
    /// on that is not built, and the lowest watermark of a built day before it that is partial. The builder builds through
    /// tomorrow, so on a store that is current the first unbuilt day is the day after tomorrow and the floor is today's
    /// watermark: the live half reads the last two or three hours of first executions, not the open days.
    /// </summary>
    internal static DateTime PlanRegressionLiveFloorWithWatermarks(
        DateTime windowFloor, IReadOnlyCollection<PlanRegressionDaily.BuiltDay> builtDays, TimeSpan? unbuiltReach = null)
    {
        var through = new Dictionary<DateOnly, DateTime>();
        foreach (var b in builtDays)
        {
            through[b.Day] = b.ThroughOrDayEnd;
        }

        var cursor = DateOnly.FromDateTime(windowFloor);
        var floor = DateTime.MaxValue;
        while (through.TryGetValue(cursor, out var t))
        {
            if (t < cursor.AddDays(1).ToDateTime(TimeOnly.MinValue) && t < floor)
            {
                floor = t;
            }

            cursor = cursor.AddDays(1);
        }

        /* #9225: how far below the first unbuilt day a live row's first execution can sit. A day (the longest an interval spans) unless the
           caller resolved the server's longest interval length, which is shorter on a server that keeps hourly intervals. */
        var unbuilt = cursor.ToDateTime(TimeOnly.MinValue) - (unbuiltReach ?? QueryStoreIntervalWide.IntervalSpanMargin);
        return DateTime.SpecifyKind(unbuilt < floor ? unbuilt : floor, DateTimeKind.Unspecified);
    }

    /// <summary>
    /// The live floor the daily read binds (#9225). The floor is one interval length below the first unbuilt day, where it was a whole day.
    /// A live row's last execution is at or after that day's midnight and its first execution is at most one interval earlier
    /// (<see cref="QueryStoreIntervalWide.ResolveLongestIntervalSpanAsync"/>). A whole day below read the floor day's entire partition and
    /// threw away every row of it but the few that cross midnight (no index finds those), which is most of what a read anchored a few
    /// hours back read. The server's interval length is looked up only when the unbuilt day sets the floor: a partial built day's
    /// watermark that is already lower sets it exactly, and a server whose length cannot be trusted keeps the whole day.
    ///
    /// <para>#11408: the walk over the built days starts at the later of the window floor's day and the day of the server's oldest
    /// row in the latest table. The latest table keeps 15 days, so on a long window the window floor is older than every row it holds,
    /// the days from there to the oldest row are unbuilt and empty, and a walk that started at the window floor would stop on the first of
    /// them and bind a floor below every row of every latest partition. A row's first execution is at or after its server's oldest first
    /// execution, so no row sits below the day the walk starts at. The bound floor is at or below the first execution of every latest row whose
    /// last-execution day is not a built day, which is what keeps the read's rows the same. With no row for the server the walk starts at the
    /// window floor.</para>
    /// </summary>
    internal static async Task<DateTime> ResolvePlanRegressionLiveFloorAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime windowFloor,
        IReadOnlyCollection<PlanRegressionDaily.BuiltDay> builtDays, DateTime end, DateTime utcNow, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var oldestRow = await ReadOldestLatestRowTimeAsync(connection, transaction, serverId, commandTimeoutSeconds, cancellationToken);
        var walkStart = oldestRow is { } oldest && oldest.Date > windowFloor.Date
            ? DateTime.SpecifyKind(oldest.Date, DateTimeKind.Unspecified)
            : windowFloor;
        var wholeDay = PlanRegressionLiveFloorWithWatermarks(walkStart, builtDays);
        var days = builtDays.Select(b => b.Day).ToHashSet();
        var cursor = DateOnly.FromDateTime(walkStart);
        while (days.Contains(cursor))
        {
            cursor = cursor.AddDays(1);
        }

        var firstUnbuilt = cursor.ToDateTime(TimeOnly.MinValue);
        if (wholeDay < firstUnbuilt.AddDays(-1))
        {
            return wholeDay;
        }

        /* The trust test lists the server's databases from the wide table, which keeps WideHorizonDays. A day at or below that horizon
           (counting the day the floor reaches into) may have databases only the 15-day latest table still holds, so the test cannot
           vouch for them: the whole day stays. */
        if (firstUnbuilt - QueryStoreIntervalWide.IntervalSpanMargin < utcNow.AddDays(-QueryStoreIntervalPartitions.WideHorizonDays))
        {
            return wholeDay;
        }

        var reach = await QueryStoreIntervalWide.ResolveLongestIntervalSpanAsync(
            connection, transaction, serverId, firstUnbuilt, end, commandTimeoutSeconds, cancellationToken);
        return PlanRegressionLiveFloorWithWatermarks(walkStart, builtDays, reach);
    }

    /// <summary>#11408: the oldest <c>first_execution_time</c> the server holds in the latest interval table, or null when it holds no row.
    /// One ordered probe of the <c>(server_id, first_execution_time)</c> index: a limit over the partitions' index scans, not a scan of the table.</summary>
    internal const string OldestLatestRowSql =
        "SELECT first_execution_time FROM collect.query_store_interval_latest WHERE server_id = $1 ORDER BY first_execution_time LIMIT 1";

    private static async Task<DateTime?> ReadOldestLatestRowTimeAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(OldestLatestRowSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime time ? time : null;
    }

    /// <summary>Test seam (#5448): runs between the PLAN_REGRESSION built-days read and the daily read, so a test can change the
    /// store from another connection at exactly the point a snapshot has to hold. Null in production.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<System.Threading.CancellationToken, System.Threading.Tasks.Task>?> TestOnlyAfterBuiltDaysRead = new();

    /// <summary>Test seam (#10200): runs on the connection and transaction the PLAN_REGRESSION read executes in, just before it, with the
    /// command it is about to execute, so a test sees the planner settings and the plan the collector itself gets. Null in production.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<NpgsqlConnection, NpgsqlTransaction?, NpgsqlCommand, System.Threading.Tasks.Task>?> TestOnlyBeforeRegressionRead = new();

    /// <summary>Test seam (#9225): receives the live floor the daily read binds, so a test asserts the value the collector sends and not
    /// a count taken through <c>pg_stat_statements</c>. Null in production.</summary>
    internal static readonly System.Threading.AsyncLocal<Action<DateTime>?> TestOnlyLiveFloorBound = new();

    /// <summary>Test seam (#9225): receives the block starts the daily read takes and the built days it still reads from the daily
    /// rows, so a test counts the daily rows the read asks for. Not called when no built day is read. Null in production.</summary>
    internal static readonly System.Threading.AsyncLocal<Action<IReadOnlyList<DateOnly>, IReadOnlyList<DateOnly>>?> TestOnlyBlockPlan = new();

    /// <summary>Everything from <c>plan_dedup</c> down, shared by both PLAN_REGRESSION reads.</summary>
    private const string PlanRegressionSuffix = @"plan_dedup AS
(
    -- Collapse plan_ids that share a query_plan_hash (a recompile can produce an
    -- identical plan under a new plan_id); keep only plans with enough executions.
    -- #10262: per statement (query_hash) too. Query Store numbers its query ids from 1 again after a clear, a restore or a drop and
    -- recreate of a same-named database, so one query_id can hold two statements in the window, and their plans are never two plans of
    -- one query. A NULL query_hash is a key of its own (GROUP BY puts NULLs together, and every join below is NULL-safe on it), so rows
    -- with no statement hash are still compared, with each other only.
    SELECT
        database_name,
        query_id,
        query_hash,
        replica_role,
        query_plan_hash,
        SUM(execs) AS execs,
        SUM(cpu_per_exec * execs) / NULLIF(SUM(execs), 0) AS cpu_per_exec,
        SUM(dur_per_exec * execs) / NULLIF(SUM(execs), 0) AS dur_per_exec,
        -- #5631: NULL when any plan_id of the hash group has no rows figure.
        CASE WHEN COUNT(*) = COUNT(rows_per_exec)
             THEN SUM(rows_per_exec * execs) / NULLIF(SUM(execs), 0)
        END AS rows_per_exec,
        MAX(last_exec) AS last_exec,
        bool_or(is_forced_plan) AS is_forced_plan,
        MAX(force_failure_count) AS force_failure_count
    FROM plan_agg
    -- #10260: a NULL hash is not a plan to compare. A NULL group that ran 25 times could otherwise be the newest or the cheapest of the
    -- query, and the compare below needs two different hashes, so it would leave the query with no candidate.
    WHERE query_plan_hash IS NOT NULL
    /*SEC*/
    GROUP BY database_name, query_id, query_hash, replica_role, query_plan_hash
    HAVING SUM(execs) >= 25
),
ranked AS
(
    -- Rank WITHIN a replica: a regression means this replica's current plan is worse than the best plan
    -- this replica has run, never a cross-replica comparison of two different workloads. And within a statement (#10262).
    -- A tie breaks on the hash, as the evidence read's does, so both apps pick the same plan from the same rows.
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY database_name, query_id, query_hash, replica_role ORDER BY last_exec DESC NULLS LAST, query_plan_hash DESC) AS recency,
        ROW_NUMBER() OVER (PARTITION BY database_name, query_id, query_hash, replica_role ORDER BY cpu_per_exec ASC, query_plan_hash) AS cheapness
    FROM plan_dedup
),
compared AS
(
    -- Latest active plan vs the best-performing plan for the same query on the same replica.
    -- IS NOT DISTINCT FROM, never =: replica_role is NULL on every standalone server, every non-AG
    -- server and everything below SQL Server 2022, and NULL = NULL is UNKNOWN — an equi-join here would
    -- match nothing and silently disable plan-regression detection for the overwhelming majority of
    -- installs. The NULL-safe operator groups those rows the same way the PARTITION BYs above do.
    SELECT
        l.query_id,
        l.cpu_per_exec AS latest_cpu,
        l.dur_per_exec AS latest_dur,
        l.is_forced_plan AS latest_is_forced,
        l.force_failure_count AS force_failure_count,
        b.cpu_per_exec AS best_cpu,
        b.dur_per_exec AS best_dur,
        -- #5631: rows per call of the two plans, for the output check.
        l.rows_per_exec AS latest_rows,
        b.rows_per_exec AS best_rows,
        -- #2138: CPU is the PRIMARY signal — duration alone is confounded by blocking, IO waits, and
        -- machine contention that no plan choice caused, so it must not fire a plan-regression verdict
        -- by itself. A CPU regression scores at its own ratio; a duration-dominant one fires only when
        -- EXTREME (>= 4x) AND corroborated by at least mild CPU worsening (>= 1.25x), scored at half
        -- the duration ratio so it competes honestly with CPU-detected rows. NULL when neither path
        -- fires — the >= 2 gate below drops it.
        CASE
            WHEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 2
                THEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0)
            WHEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) >= 4
             AND l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 1.25
                THEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) / 2
        END AS regression_factor,
        -- The resource-expenditure half of the importance gate (#2138): total CPU the LATEST plan burned
        -- over the window. The exec-count floor above only counts; this weighs.
        l.execs * l.cpu_per_exec AS latest_total_cpu_us,
        -- #7417: the CPU the regression lost in the window, the ranking key and a floor (PlanRegressionRanking): the
        -- per-execution difference times the latest plan's executions. A factor alone ranked a 455 us statement over a
        -- 1.2 s one. NULL cpu figures give NULL, which the floor drops.
        " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuExpressionSql + @" AS lost_cpu_us,
        l.database_name,
        -- #3953: when the best plan last ran, so the advice can state its age. The window reaches a full 14 days
        -- on both SKUs, so a best plan can be two weeks old.
        b.last_exec AS best_last_exec,
        -- #5630: the two plans to compare are picked below, for the surviving candidates only (#8570). The two hash
        -- groups and the replica carry the key for that pick.
        l.replica_role,
        l.query_plan_hash AS latest_hash,
        b.query_plan_hash AS best_hash,
        l.query_hash
    FROM ranked AS l
    JOIN ranked AS b
      ON  b.database_name = l.database_name
      AND b.query_id = l.query_id
      AND b.query_hash IS NOT DISTINCT FROM l.query_hash
      AND b.replica_role IS NOT DISTINCT FROM l.replica_role
      AND b.cheapness = 1
    WHERE l.recency = 1
    AND   l.query_plan_hash <> b.query_plan_hash
),
candidates AS
(
    SELECT *
    FROM compared
    WHERE regression_factor >= 2
    -- 10 CPU-seconds across the window: a NOISE floor, not an importance ranking — it exists to exclude
    -- near-zero-cost queries whose ratios are all sampling jitter. Magnitude ranking is the ORDER BY below (#7417).
    AND   latest_total_cpu_us >= 10000000
    -- #7417: and a CPU-path regression must have LOST that much of it (PlanRegressionRanking). A duration-path row keeps the
    -- bar above: it got slower through waits more than CPU, so its CPU loss is small by construction.
    AND   " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuFloorSql + @"
    -- #6548: SQL Server own housekeeping statements (change tracking cleanup and the like) are not application code and
    -- cannot be fixed by anyone monitoring. Left out BEFORE the LIMIT below, so they cannot use up its rows or lead the fact.
    AND   NOT EXISTS (SELECT 1 FROM query_store_text AS x
                      WHERE x.server_id = $1
                        AND x.database_name = compared.database_name
                        AND x.query_id = compared.query_id
                        AND (lower(x.query_sql_text) ~ '" + PerformanceMonitor.Common.InternalStatements.LowerTextPattern + @"'
                          -- #6665: or the monitor's own statement (its collector-side drop never fires on Darling)
                          OR " + PerformanceMonitor.Darling.Storage.QueryStoreSelfStatement.SelfOfStoredText + @"))
    -- #5630: 100, not 20. The caller drops the queries whose two plans were compiled for different inputs
    -- (PlanInputComparison) and keeps the worst 20 of what is left, so the cut moved after that check.
    -- #7417: by the CPU the regression lost, the factor second. The first row leads the card and its force statement.
    -- #9353: then the row's own key, so rows that tie on both keys come out in one order and the same 100 stay (Lite's statement ends
    -- the same way). One row per (database, query, statement hash, replica). A NULL query_hash sorts last, as a NULL replica_role (every
    -- standalone server) does.
    ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", database_name, query_id, query_hash NULLS LAST, replica_role NULLS LAST
    LIMIT 100
),
cand_plans AS
(
    -- #10260: the plan_agg rows of the candidates' queries only, each with the number of hash groups its plan_id appears in within its
    -- (database, query, replica). A plan_id that carries two hashes names the same id on both sides of a compare, and the input check
    -- reads one stored plan per id, so the two lookups below prefer a plan_id that no other hash group holds. COUNT of the hash column
    -- counts the groups that have a hash: a NULL group is not a plan to compare, so it does not make its plan_id shared. The count is over
    -- every statement of the query_id (#10262): the stored plan is one per plan_id, and a renumbered plan_id can stand for both statements.
    SELECT a.database_name, a.query_id, a.query_hash, a.replica_role, a.plan_id, a.query_plan_hash, a.execs, a.last_exec,
           COUNT(a.query_plan_hash) OVER (PARTITION BY a.database_name, a.query_id, a.replica_role, a.plan_id) AS plan_hashes
    FROM plan_agg AS a
    WHERE EXISTS (SELECT 1 FROM candidates AS c
                  WHERE c.database_name = a.database_name
                    AND c.query_id = a.query_id
                    AND c.replica_role IS NOT DISTINCT FROM a.replica_role)
),
latest_plan AS MATERIALIZED
(
    -- #5630: one plan_id per hash group, so the caller can read the two plans' compiled parameter values. A plan_id that no other
    -- hash group holds comes first (#10260), then the group's newest-run plan stands for the latest group and its most-executed plan
    -- for the best group; ties break on plan_id so the pick is the same on every read. #8570: picked here, from the plan_agg rows
    -- of the 100 candidates at most, and not by an ordered array_agg inside plan_dedup, which would sort and run a per-group
    -- tuplesort for every hash group of the window to keep 100. A candidate is one row per (database, query, statement hash, replica), so one
    -- DISTINCT ON row per candidate is its plan_id. A NULL last_exec is the oldest (NULLS LAST on the DESC order), as in Lite's reads.
    -- MATERIALIZED, here and in best_plan: each is referenced once, so it would otherwise run as a subquery on the inner side of
    -- the join to the candidates, which the planner estimates at one row, and so once per candidate, each run joining every candidate
    -- to its plans. Materialized, it runs once.
    SELECT DISTINCT ON (c.database_name, c.query_id, c.query_hash, c.replica_role)
        c.database_name, c.query_id, c.query_hash, c.replica_role, a.plan_id
    FROM candidates AS c
    JOIN cand_plans AS a
      ON  a.database_name = c.database_name
      AND a.query_id = c.query_id
      AND a.query_hash IS NOT DISTINCT FROM c.query_hash
      AND a.replica_role IS NOT DISTINCT FROM c.replica_role
      AND a.query_plan_hash = c.latest_hash
    ORDER BY c.database_name, c.query_id, c.query_hash, c.replica_role, (a.plan_hashes > 1), a.last_exec DESC NULLS LAST, a.plan_id DESC
),
best_plan AS MATERIALIZED
(
    SELECT DISTINCT ON (c.database_name, c.query_id, c.query_hash, c.replica_role)
        c.database_name, c.query_id, c.query_hash, c.replica_role, a.plan_id
    FROM candidates AS c
    JOIN cand_plans AS a
      ON  a.database_name = c.database_name
      AND a.query_id = c.query_id
      AND a.query_hash IS NOT DISTINCT FROM c.query_hash
      AND a.replica_role IS NOT DISTINCT FROM c.replica_role
      AND a.query_plan_hash = c.best_hash
    ORDER BY c.database_name, c.query_id, c.query_hash, c.replica_role, (a.plan_hashes > 1), a.execs DESC, a.plan_id DESC
)
SELECT
    c.query_id,
    c.latest_cpu,
    c.latest_dur,
    c.latest_is_forced,
    c.force_failure_count,
    c.best_cpu,
    c.best_dur,
    c.regression_factor,
    -- #3902: appended, so the ordinals above are untouched. With query_id it names each offender for the
    -- regressed-queries drill-down (AnalysisContext.PlanRegressionOffenders).
    c.database_name,
    -- #3953: appended for the same reason.
    c.best_last_exec,
    -- #5630: appended for the same reason. The two plans to compare, then the statement text (the table is keyed
    -- on (server, database, query_id), so it cannot fan a row out).
    lp.plan_id AS latest_plan_id,
    bp.plan_id AS best_plan_id,
    x.query_sql_text,
    -- #5631: appended for the same reason. Rows per call of the newer and the cheaper plan; NULL when unknown.
    c.latest_rows,
    c.best_rows,
    -- #10260: appended for the same reason. The two hash groups the compare named, which the input check reads each plan's own hash against.
    c.latest_hash,
    c.best_hash,
    -- #10262: appended for the same reason. The row's statement, which keys the input check's exclusion and the offender.
    c.query_hash
FROM candidates AS c
LEFT JOIN latest_plan AS lp
  ON  lp.database_name = c.database_name
  AND lp.query_id = c.query_id
  AND lp.query_hash IS NOT DISTINCT FROM c.query_hash
  AND lp.replica_role IS NOT DISTINCT FROM c.replica_role
LEFT JOIN best_plan AS bp
  ON  bp.database_name = c.database_name
  AND bp.query_id = c.query_id
  AND bp.query_hash IS NOT DISTINCT FROM c.query_hash
  AND bp.replica_role IS NOT DISTINCT FROM c.replica_role
LEFT JOIN query_store_text AS x
  ON  x.server_id = $1
  AND x.database_name = c.database_name
  AND x.query_id = c.query_id
  -- #10262: the text row is per query_id, so after a renumbering it holds the newer statement. When its hash is known and is not the row's
  -- statement hash, the row carries no text (the input check counts it unverified, as a missing text).
  AND (x.query_hash IS NULL OR c.query_hash IS NULL OR x.query_hash = c.query_hash)
-- #9353: the candidates' tail again, so the rows leave in the order the 100 were cut by.
ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", c.database_name, c.query_id, c.query_hash NULLS LAST, c.replica_role NULLS LAST";

    /// <summary>
    /// #11347: the caveat of an anchored read of an interval table. <paramref name="reachSql"/> ($1 server, $2 end) says whether raw holds a
    /// snapshot in the margin before the end, and <paramref name="lateSql"/> ($1 server, $2 window start, $3 end, and $4 when
    /// <paramref name="firstBound"/> is set) whether the table holds a row stored after the end that the read counts. Raw that does not
    /// reach the end leaves every such row standing, so the caveat is recorded when both hold; the second read runs only then.
    ///
    /// <para>Best effort, like the failure read beside it: the candidates are already read, so a timeout or a transient error here
    /// logs and records no caveat, and the fact stands. A shutdown's abandonment is not swallowed.</para>
    /// </summary>
    private async Task RecordLateSnapshotCaveatAsync(
        NpgsqlConnection connection, AnalysisContext context, string reachSql, string lateSql, DateTime windowStart, DateTime? firstBound, string read)
    {
        try
        {
            var end = AsNaive(context.TimeRangeEnd);
            bool reaches;
            await using (var reach = new NpgsqlCommand(reachSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                reach.Parameters.AddWithValue(context.ServerId);
                reach.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
                reaches = (bool)(await reach.ExecuteScalarAsync(context.CancellationToken))!;
            }

            if (reaches)
                return;

            await using var late = new NpgsqlCommand(lateSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            late.Parameters.AddWithValue(context.ServerId);
            late.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, windowStart);
            late.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
            if (firstBound is { } bound)
                late.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, bound);

            if ((bool)(await late.ExecuteScalarAsync(context.CancellationToken))!)
            {
                context.RecordCollectionCaveat(
                    CollectionFailure.FamilyOf(nameof(CollectPlanRegressionFactsAsync)), read,
                    "Some intervals were counted from a snapshot stored after the window's end, because raw Query Store history no longer reaches the end.");
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogWarning(ex, "[PgFactCollector] The late-snapshot caveat read for {Read} failed for server {ServerId}: the fact stands and a caveat says the check did not finish", read, context.ServerId);
            // #11347: a failed check is otherwise indistinguishable from "nothing to caveat". Fixed text, never the exception's.
            context.RecordCollectionCaveat(
                CollectionFailure.FamilyOf(nameof(CollectPlanRegressionFactsAsync)), read,
                "Whether some intervals were counted from a snapshot stored after the window's end could not be checked.");
        }
    }

    /// <summary>
    /// Detects plan regressions: a query whose currently-active plan has per-execution
    /// cost >= 2x the best plan that query is known to perform well with. Emits one
    /// aggregate PLAN_REGRESSION fact. Sourced from Query Store (v_query_store_stats);
    /// no fact when Query Store is not enabled on the monitored databases.
    /// Windows on last_execution_time (the 14-day comparison window) because a plan regression is about
    /// when the query last RAN, not when we happened to collect it. It ALSO carries a redundant
    /// collection_time bound so TimescaleDB can exclude chunks — see the note in the SQL (#2387).
    /// </summary>
    private async Task CollectPlanRegressionFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        /* #3902: cleared first, so a read that fails below leaves "not known" for the drill-down rather
           than a list some earlier pass stamped on a reused context. */
        context.PlanRegressionOffenders = null;
        context.PlanRegressionFailures = null;
        context.PlanRegressionReadsIntervalTable = null;
        context.PlanRegressionWindowStart = null;

        /* #5824: how long this read took, stamped in the finally whatever the outcome, so the scheduled pass's analysis_pass
           row in collection_log can say what the store's most expensive analysis read cost on this pass. */
        context.PlanRegressionReadMs = null;
        var readStarted = System.Diagnostics.Stopwatch.GetTimestamp();

        /* #5448: the built-days read and the daily read share this transaction (see PlanRegressionDailySql). */
        NpgsqlTransaction? snapshot = null;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* #5812 (bound 2, M2): every PLAN_REGRESSION read runs read-only with PlanRegressionWorkMemSql, set here only,
               on whichever transaction holds it (the daily read's snapshot or the exact-bound read's own). */
            async Task BoundTheReadAsync()
            {
                await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds })
                {
                    await readOnly.ExecuteNonQueryAsync(context.CancellationToken);
                }

                await using (var workMem = new NpgsqlCommand(PlanRegressionWorkMemSql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds })
                {
                    await workMem.ExecuteNonQueryAsync(context.CancellationToken);
                }
            }

            /* #2387: the chunk-exclusion bound, one CLOCK-SKEW MARGIN below the comparison window. Bound as
               its own parameter rather than written as "$2 - INTERVAL '1 day'" so the planner compares
               against a bare parameter, which is the form runtime chunk exclusion handles most reliably. */
            var collectionBound = AsNaive(
                context.TimeRangeStart.AddDays(-(PlanRegressionWindowDays + PlanRegressionSkewMarginDays)));

            /* #3953: the latest-snapshot interval table where its coverage holds everything this read would read,
               raw otherwise. Decided once here and recorded, so the drill-down reads the same source. */
            var readsTable = await QueryStoreIntervalLatest.ReadsTableAsync(
                connection, context.ServerId, collectionBound, FactCommandTimeoutSeconds, _logger, context.CancellationToken);
            context.PlanRegressionReadsIntervalTable = readsTable;

            /* #5448: the closed days that are fully built, only when the table is the source. Any failure is an empty
               set: the read below then runs PlanRegressionTableSql on its exact bounds, as it did before the daily
               totals existed. That failure is logged in the helper and is NOT a collection caveat: the exact read is
               whole, so nothing is missing, and if it fails too its own catch records it, once. A cancelled pass is
               not swallowed. */
            var rawWindowStart = AsNaive(context.TimeRangeStart.AddDays(-PlanRegressionWindowDays));
            var windowFloor = PlanRegressionWindowFloor(rawWindowStart);
            var builtDays = new List<PlanRegressionDaily.BuiltDay>();
            /* A pass anchored at an instant reads nothing stored after its window's end: its statements carry that bound,
               and it takes day totals only for the days that were whole by then. */
            var anchored = context.AsOfUtc is not null;
            TimeSpan? lateFloorMargin = null;
            if (readsTable)
            {
                /* One REPEATABLE READ READ ONLY transaction for the built-days read and the daily read: both see the same
                   built set and the same totals, and the live floor below stays a bound parameter. */
                snapshot = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, context.CancellationToken);
                await BoundTheReadAsync();

                if (anchored)
                {
                    /* #11408: the edge margin, measured once, in this snapshot and before the built-days read (a failed built-days read
                       aborts the transaction). It cuts the whole days below and floors the late set's table half further down. */
                    lateFloorMargin = await QueryStoreAsOfSplit.MeasureLateFloorMarginAsync(
                        connection, context.ServerId, AsNaive(context.TimeRangeEnd), DateTime.UtcNow, FactCommandTimeoutSeconds, context.CancellationToken);
                }

                builtDays = await QueryStoreIntervalLatest.ReadBuiltDaysAsync(
                    connection, snapshot, context.ServerId, windowFloor, FactCommandTimeoutSeconds, _logger,
                    ex => AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken), context.CancellationToken);
                if (lateFloorMargin is { } measuredMargin)
                {
                    /* A day's totals are built from the newest snapshot of each of its intervals. A day that closed by the
                       window's end less the measured margin has every one of those snapshots stored before the end, because the
                       late set holds every interval that began after the end less that margin, so the totals are what the store
                       held at the end; a later day is read from the interval table, under the bound. A server whose interval length
                       cannot be trusted measures PlanRegressionDaily.AsOfWholeMargin, which holds for a full-day Query Store interval,
                       whose late snapshot can land on a day that closed a day before the end (#11416, the argument is on
                       QueryStoreRegressionBaseline.ChooseRecentAsOf). */
                    var wholeBy = AsNaive(context.TimeRangeEnd) - QueryStoreRegressionBaseline.WholeMarginFor(measuredMargin);
                    builtDays = builtDays.Where(b => b.ThroughOrDayEnd <= wholeBy).ToList();
                }

                if (builtDays.Count == 0)
                {
                    /* No built day, or the read failed (which leaves this transaction aborted): the exact-bound read runs
                       outside it, in the short transaction below. */
                    await snapshot.DisposeAsync();
                    snapshot = null;
                }
                else
                {
                    await using (var dailySettings = new NpgsqlCommand(PlanRegressionDailyReadSettingsSql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds })
                    {
                        await dailySettings.ExecuteNonQueryAsync(context.CancellationToken);
                    }

                    if (TestOnlyAfterBuiltDaysRead.Value is { } afterBuiltDays)
                    {
                        await afterBuiltDays(context.CancellationToken);
                    }
                }
            }

            /* #9225: the whole valid blocks, in the same snapshot, and the built days no block covers. A store without the
               block table, or with no block valid yet, answers none and the statement is the daily one as before. */
            var blockStarts = new List<DateOnly>();
            var leftoverDays = new List<DateOnly>();
            if (snapshot is not null && builtDays.Count > 0)
            {
                var validBlocks = await PlanRegressionBlock.ReadValidBlocksAsync(
                    connection, snapshot, context.ServerId, windowFloor, FactCommandTimeoutSeconds, _logger,
                    ex => AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken), context.CancellationToken);
                (blockStarts, leftoverDays) = PlanRegressionBlock.Select(builtDays, validBlocks);
            }

            var readsBlocks = blockStarts.Count > 0;
            if (snapshot is not null && builtDays.Count > 0)
            {
                TestOnlyBlockPlan.Value?.Invoke(blockStarts, leftoverDays);
            }

            var readsDays = builtDays.Count > 0;
            /* #11347: the daily read's live floor, set below when the pass reads days. The caveat's second read binds it, as the late set does. */
            var liveFloor = default(DateTime);
            if (snapshot is null)
            {
                /* #5812 (M2): the exact-bound reads (the table read while no day is built or after a failed built-days read,
                   and the raw read of a server without coverage) take the same work memory as the daily read, in a short
                   transaction of their own. They group the whole 14-day window by plan, and at the default work_mem that
                   grouping went to disk. SET LOCAL ends with this transaction, which is disposed right after the read, so
                   the plan reads below and the next user of the pooled connection keep the server's own value. */
                snapshot = await connection.BeginTransactionAsync(context.CancellationToken);
                await BoundTheReadAsync();

                /* The interval table read (no built day) also takes PlanRegressionTableReadSettingsSql. Only the stored-text key test and the
                   read itself run in this transaction, which is disposed right after the read, so the settings need no reset. */
                if (readsTable)
                {
                    await using var tableSettings = new NpgsqlCommand(PlanRegressionTableReadSettingsSql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds };
                    await tableSettings.ExecuteNonQueryAsync(context.CancellationToken);
                }
            }

            /* #7730: the key table's test in place of the marker-only text test once its backfill has run, so the old statements the
               monitor sent before #7463 are left out here too. Asked in the read's own transaction, before the read. */
            var regressionSql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(
                connection, snapshot, FactCommandTimeoutSeconds,
                readsDays ? (readsBlocks ? (anchored ? PlanRegressionDailyBlocksAsOfSql : PlanRegressionDailyBlocksSql)
                    : anchored ? PlanRegressionDailyAsOfSql : PlanRegressionDailySql)
                : anchored ? (readsTable ? PlanRegressionTableAsOfSql : PlanRegressionAsOfSql)
                : readsTable ? PlanRegressionTableSql : PlanRegressionSql, context.CancellationToken);
            if (anchored && readsTable)
            {
                /* #11358: the late set's table half starts at the measured edge margin below the end, not at the live floor: the margin
                   measured above (#11408), the one the whole days were cut by. A fault in the measurement is this read's own (the catch below). */
                regressionSql = QueryStoreAsOfSplit.WithLateFloorMargin(regressionSql, lateFloorMargin!.Value);
            }

            using var cmd = new NpgsqlCommand(regressionSql, connection, snapshot)
            { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            if (readsDays)
            {
                /* $2 M, $3 the built days, $4 the live floor, $5 M - 1 day (the collection bound, bare for #2387). */
                cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, windowFloor);
                cmd.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Date,
                    Value = builtDays.Select(b => b.Day).ToArray()
                });
                /* #9225: one interval length below the first unbuilt day, not a day, where the server's interval length can be trusted. */
                liveFloor = await ResolvePlanRegressionLiveFloorAsync(
                    connection, snapshot, context.ServerId, windowFloor, builtDays, AsNaive(context.TimeRangeEnd), DateTime.UtcNow, FactCommandTimeoutSeconds, context.CancellationToken);
                TestOnlyLiveFloorBound.Value?.Invoke(liveFloor);
                cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, liveFloor);
                cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, windowFloor.AddDays(-1));
                cmd.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp,
                    Value = builtDays.Select(b => b.ThroughOrDayEnd).ToArray()
                });
                if (readsBlocks)
                {
                    /* #9225: $7 the days no block covers, $8 the block starts. */
                    cmd.Parameters.Add(new NpgsqlParameter
                    {
                        NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Date,
                        Value = leftoverDays.ToArray()
                    });
                    cmd.Parameters.Add(new NpgsqlParameter
                    {
                        NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Date,
                        Value = blockStarts.ToArray()
                    });
                }

                if (anchored)
                {
                    /* The window's end: the bound of the anchored statement's interval table half ($7, or $9 after the block lists). */
                    cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, AsNaive(context.TimeRangeEnd));
                }
            }
            else
            {
                cmd.Parameters.AddWithValue(rawWindowStart);
                cmd.Parameters.AddWithValue(collectionBound);
                if (readsTable)
                {
                    /* $4, the table's partitioning column: the same value, bare, for the same reason. */
                    cmd.Parameters.AddWithValue(collectionBound);
                }

                if (anchored)
                {
                    /* The window's end, the last parameter of the two anchored statements ($4 raw, $5 table). */
                    cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                }
            }

            /* #5558: Query Store on a secondary copy is the primary's content, and rows from the days this node was
               primary stay in the window, so the read skips those databases. The marker sits in the suffix all three
               variants share, so they cannot drift; bound after every other parameter. */
            PgSecondaryReplicaScope.Apply(cmd, context, "PLAN_REGRESSION", "database_name", "AND");

            /* #5630: read the candidates first (the worst 100 by factor), then judge them, because judging reads plans
               and a second command cannot run while this reader is open. */
            /* #5812: a current MCP or viewer call reuses the candidates of a read of the same shape younger than the reuse
               window (PlanRegressionCandidateCache.RefreshAfter). The scheduled pass always reads and refills the entry, so it
               stays as fresh as before. Everything below the read (the input check, the cut, the fact) still runs every time. */
            var readStartedUtc = DateTime.UtcNow;
            /* The daily read's leading five parameters stand for the window and the built days; $6, the watermarks, goes in
               last so a moved watermark is reported as one. An exact-bound read's shape carries its exact window start
               (rawWindowStart), so a call with a different window length never takes another pass's read (L3). */
            var shape = context.ReusePlanRegressionCandidates || context.RefreshPlanRegressionCandidates
                ? PlanRegressionCandidateCache.ShapeOf(
                    cmd, readsDays ? 5 : readsTable ? 4 : 3, windowFloor, builtDays.Select(b => b.Day).ToList(),
                    exactWindowStart: readsDays ? null : rawWindowStart, watermarkParameter: readsDays ? 5 : null)
                : null;
            var decision = PlanRegressionCandidateCache.ReuseDecision.NoEntry;
            var reused = shape is null || context.RefreshPlanRegressionCandidates
                ? null
                : PlanRegressionCache.TryGet(StoreIdentity, context.ServerId, shape, context.TimeRangeEnd, readStartedUtc, out decision);
            if (shape is not null && context.RefreshPlanRegressionCandidates)
            {
                _logger?.LogDebug("PLAN_REGRESSION candidates for server {ServerId}: the scheduled pass reads live and refills the cache", context.ServerId);
            }
            else if (shape is not null)
            {
                _logger?.LogDebug("PLAN_REGRESSION candidates for server {ServerId}: {Decision} ({Outcome})",
                    context.ServerId, decision, reused is null ? "read live" : "reused");
            }

            var candidates = reused is null ? new List<PlanRegressionCandidate>() : new List<PlanRegressionCandidate>(reused);
            if (reused is null)
            {
                if (TestOnlyBeforeRegressionRead.Value is { } beforeRead)
                {
                    await beforeRead(connection, snapshot, cmd);
                }

                using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
                {
                    while (await reader.ReadAsync(context.CancellationToken))
                    {
                        candidates.Add(new PlanRegressionCandidate(
                            DatabaseName: reader.GetString(8),
                            QueryId: ToInt64(reader.GetValue(0)),
                            LatestCpu: reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1)),
                            LatestIsForced: !reader.IsDBNull(3) && Convert.ToBoolean(reader.GetValue(3)),
                            ForceFailures: reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4)),
                            BestCpu: reader.IsDBNull(5) ? 0.0 : Convert.ToDouble(reader.GetValue(5)),
                            Factor: reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7)),
                            BestLastExec: reader.IsDBNull(9) ? null : Convert.ToDateTime(reader.GetValue(9)),
                            LatestPlanId: reader.IsDBNull(10) ? null : ToInt64(reader.GetValue(10)),
                            BestPlanId: reader.IsDBNull(11) ? null : ToInt64(reader.GetValue(11)),
                            StatementText: reader.IsDBNull(12) ? null : reader.GetString(12),
                            LatestRows: reader.IsDBNull(13) ? null : Convert.ToDouble(reader.GetValue(13)),
                            BestRows: reader.IsDBNull(14) ? null : Convert.ToDouble(reader.GetValue(14)),
                            LatestHash: reader.IsDBNull(15) ? null : reader.GetString(15),
                            BestHash: reader.IsDBNull(16) ? null : reader.GetString(16),
                            QueryHash: reader.IsDBNull(17) ? null : reader.GetString(17)));
                    }
                }

                if (shape is not null && PlanRegressionCandidateCache.IsCurrent(context.TimeRangeEnd, readStartedUtc))
                {
                    PlanRegressionCache.Store(StoreIdentity, context.ServerId, shape, readStartedUtc, candidates);
                }
            }

            /* The snapshot has done its job: the plan reads below are ordinary statements, so one that fails cannot abort it. */
            if (snapshot is not null)
            {
                await snapshot.DisposeAsync();
                snapshot = null;
            }

            /* #11347: an anchored read of the interval table counts a row stored after the window's end as raw's newest snapshot of its
               interval at or before the end, and where raw no longer reaches the end it counts the stored row itself (see
               QueryStoreAsOfSplit). Only that last case is a caveat: two small reads, the second only when raw does not reach. */
            if (anchored && readsTable)
            {
                await RecordLateSnapshotCaveatAsync(
                    connection, context, PlanRegressionRawReachesTheEndSql, PlanRegressionLateRowsSql,
                    readsDays ? windowFloor : rawWindowStart, readsDays ? liveFloor : collectionBound, nameof(CollectPlanRegressionFactsAsync));
            }

            /* #6267: the queries whose timeouts or errors rose. The cost read above counts Regular runs only, so a plan that
               regresses into timeouts or errors is found here, from the wide table's non-Regular rows (the partial index's
               predicate). A failed read costs the failure half only: the cost half below still reports, and the failure is
               recorded as a collection caveat. */
            var failures = new List<PlanRegressionFailureRule.Failure>();
            try
            {
                failures = await ReadPlanRegressionFailuresAsync(connection, context, rawWindowStart, collectionBound);
            }
            catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
            {
                ReportCollectionFailure(ex, context);
            }

            /* #5630: drop the queries whose two plans were not compiled for the same inputs, keep the worst 20 of the
               rest. Everything that reads the list downstream (the offenders, the regressed-queries drill-down, the
               force-plan targets built from it) sees only the kept queries. The drill-down names a query by
               (database, query_id) and not by replica, so a query one replica's row excludes is out for every replica
               (an excluded query must not reach a force): a query is judged whole, every replica row of it, the first
               time its key comes up, so the exclusion is known before any row of it is kept and the cut to 20 counts
               only rows that stay. #10262: the key holds the statement (query_hash) too, as the offender and the
               drill-down's statement filter do, so a verdict on one statement of a renumbered query_id leaves the
               other statement's rows to be judged on their own. A query one of whose candidates has a NULL hash is
               keyed by (database, query_id) alone and judged whole: the drill-down cannot tell its statements apart
               (a NULL-hash offender keeps every row of the query in the drill-down's statement filter), so a verdict on
               any statement of it covers every statement of it. */
            var wholeQueries = candidates.Where(c => c.QueryHash is null).Select(c => (c.DatabaseName, c.QueryId)).ToHashSet();
            var kept = new List<PlanRegressionCandidate>();
            var excludedKeys = new HashSet<PlanRegressionOffender>();
            var judgedKeys = new HashSet<PlanRegressionOffender>();
            var judgements = new Dictionary<int, PlanInputJudgement>();
            var planReads = new PlanReadFailures();
            /* Two replica rows of one query can be two candidates over the same two plans: one read and one comparison, as Lite's. */
            var planOutcomes = new Dictionary<(string Database, long Latest, long Best, string? LatestHash, string? BestHash), PlanInputOutcome>();
            for (var i = 0; i < candidates.Count; i++)
            {
                if (kept.Count >= PlanRegressionMaxOffenders)
                    break;

                var candidate = candidates[i];
                var queryKey = new PlanRegressionOffender(candidate.DatabaseName, candidate.QueryId,
                    wholeQueries.Contains((candidate.DatabaseName, candidate.QueryId)) ? null : candidate.QueryHash);
                if (judgedKeys.Add(queryKey))
                {
                    for (var j = i; j < candidates.Count; j++)
                    {
                        if (candidates[j].DatabaseName != queryKey.DatabaseName || candidates[j].QueryId != queryKey.QueryId
                            || (queryKey.QueryHash is not null && !string.Equals(candidates[j].QueryHash, queryKey.QueryHash, StringComparison.Ordinal)))
                            continue;

                        var verdict = await JudgePlanRegressionInputsAsync(connection, context, candidates[j], planReads, planOutcomes);
                        if (verdict.Exclude)
                        {
                            excludedKeys.Add(queryKey);
                            break;
                        }

                        judgements[j] = verdict;
                    }
                }

                if (excludedKeys.Contains(queryKey))
                    continue;

                kept.Add(candidate with { Unverified = judgements[i].Unverified, InputBasis = judgements[i].Basis });
            }

            var offenderCount = kept.Count;
            var unverified = kept.Count(k => k.Unverified);
            var worstFactor = 0.0;
            var worstQueryId = 0L;
            var worstLatestCpu = 0.0;
            var worstBestCpu = 0.0;
            var worstDimension = 1;
            var worstLatestForced = 0;
            var worstForceFailures = 0L;
            var worstInputBasis = 0;
            DateTime? worstBestLastExec = null;
            var offenders = new List<PlanRegressionOffender>();

            for (var i = 0; i < kept.Count; i++)
            {
                var row = kept[i];
                // Rows arrive ordered by the CPU the regression lost (#7417), the factor second — the first row is the worst offender.
                if (i == 0)
                {
                    worstQueryId = row.QueryId;
                    worstLatestForced = row.LatestIsForced ? 1 : 0;
                    worstForceFailures = row.ForceFailures;
                    worstFactor = row.Factor;
                    worstLatestCpu = row.LatestCpu;
                    worstBestCpu = row.BestCpu;
                    worstBestLastExec = row.BestLastExec;
                    worstInputBasis = row.InputBasis;
                    // Which CASE branch fired, not which raw ratio is larger (review catch on #2138):
                    // CPU has PRECEDENCE in the scoring, so a row with cpu 2.5x and duration 10x is a
                    // CPU-detected regression at 2.5 — comparing magnitudes would mislabel it duration.
                    var cpuRatio = row.BestCpu > 0 ? row.LatestCpu / row.BestCpu : 0.0;
                    worstDimension = cpuRatio >= 2 ? 1 : 2; // 1 = cpu, 2 = duration
                }

                /* #3902: both keys are join keys of the comparison above, so neither is ever NULL here. Two
                   replicas of one query are two rows and one offender. #10262: two statements of one query are two. */
                var offender = new PlanRegressionOffender(row.DatabaseName, row.QueryId, row.QueryHash);
                if (!offenders.Contains(offender))
                    offenders.Add(offender);
            }

            context.PlanRegressionOffenders = offenders;
            context.PlanRegressionFailures = failures;

            /* #5448: M is recorded only now, after the read has succeeded. A read that threw leaves "not known" (null), as the
               AnalysisContext doc says, so the drill-down does not start at an edge no fact read from. */
            context.PlanRegressionWindowStart = readsDays ? windowFloor : null;

            /* #5630: plan reads that failed are one event for the pass, not one per candidate. The fact already carries
               them (the kept candidates are counted unverified), so the family is recorded as not read only when there is
               no fact to carry them. Only the exception's type is logged: a plan holds customer values. */
            if (planReads.FirstFailure is Exception planReadFailure)
            {
                if (offenderCount == 0)
                {
                    context.RecordCollectionFailure(
                        CollectionFailure.FamilyOf(nameof(CollectPlanRegressionFactsAsync)), nameof(CollectPlanRegressionFactsAsync),
                        ClassifyOutcome(planReadFailure), planReadFailure);
                }

                _logger?.LogWarning(
                    "[PgFactCollector] The PLAN_REGRESSION input check could not read the plans of {FailedReads} candidate(s) on server {ServerId} ({ExceptionType}); they are kept unverified",
                    planReads.Count, context.ServerId, planReadFailure.GetType().Name);
            }

            if (offenderCount == 0 && failures.Count == 0) return;

            var fact = new Fact
            {
                Source = "queries",
                Key = "PLAN_REGRESSION",
                Value = worstFactor,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["offender_count"] = offenderCount,
                    ["latest_is_forced"] = worstLatestForced,
                    ["force_failure_count"] = worstForceFailures,
                    /* #3953: 1 when this pass read the latest-snapshot interval table, 0 for the raw slice. */
                    ["plan_regression_source"] = readsTable ? 1 : 0,
                    /* #5630: queries left out as a change of input (the statement recompiles on every call, the newer
                       plan's cost followed a 10x bigger output, or the two plans were compiled for different values over
                       unchanged statistics, #5631), and kept queries that could not be checked (a plan or the
                       statement text is missing, or was withheld by the statement filter). */
                    ["cross_input_excluded_count"] = excludedKeys.Count,
                    ["inputs_unverified_count"] = unverified,
                    /* #5631: how the worst kept offender's two plans were compared: 1 compiled for the same parameter
                       values, 2 compiled for different values after a statistics update, 0 not checked. */
                    ["worst_input_basis"] = worstInputBasis,
                }
            };

            /* The cost figures exist only when a plan's cost regressed: a fact raised by failures alone carries none, so the
               advice reads their absence as "no cost regression" and not as a zero factor (#6267). */
            if (offenderCount > 0)
            {
                /* #7417: the LEAD offender's factor (the one that lost the most CPU), the figure the advice pairs with the
                   lead's own per-execution costs below. Another kept row can have a larger factor. */
                fact.Metadata["lead_regression_factor"] = worstFactor;
                fact.Metadata["worst_query_id"] = worstQueryId;
                fact.Metadata["latest_cpu_per_exec_us"] = worstLatestCpu;
                fact.Metadata["best_cpu_per_exec_us"] = worstBestCpu;
                fact.Metadata["regressed_dimension"] = worstDimension;
            }

            /* #6267: the failure figures, and the larger of the two values. */
            fact.Value = Math.Max(worstFactor, PlanRegressionFailureRule.AddMetadata(fact.Metadata, failures));

            /* #3953: the worst offender's best plan's age at the window's end, in days. Absent only if the read
               returned no timestamp, which a plan with executions in the window cannot do. */
            if (worstBestLastExec is DateTime bestLastExec)
            {
                fact.Metadata["best_plan_age_days"] = Math.Max(0.0, (context.TimeRangeEnd - bestLastExec).TotalDays);
            }

            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
        finally
        {
            /* After the reader and the connection's other locals are gone; a rollback, nothing here wrote. */
            if (snapshot is not null)
            {
                await snapshot.DisposeAsync();
            }

            context.PlanRegressionReadMs = (long)System.Diagnostics.Stopwatch.GetElapsedTime(readStarted).TotalMilliseconds;
        }
    }

    /// <summary>How many offenders the PLAN_REGRESSION fact reports: the worst of what the input check leaves (#5630).</summary>
    internal const int PlanRegressionMaxOffenders = 20;

    /// <summary>One row of the PLAN_REGRESSION read, with the keys to the two plans and the statement text (#5630).</summary>
    internal sealed record PlanRegressionCandidate(
        string DatabaseName,
        long QueryId,
        double LatestCpu,
        bool LatestIsForced,
        long ForceFailures,
        double BestCpu,
        double Factor,
        DateTime? BestLastExec,
        long? LatestPlanId,
        long? BestPlanId,
        string? StatementText,
        double? LatestRows,
        double? BestRows,
        bool Unverified = false,
        int InputBasis = 0,
        string? LatestHash = null,
        string? BestHash = null,
        string? QueryHash = null);

    /// <summary>The plan reads of one PLAN_REGRESSION pass that failed: how many, and the first exception (#5630).</summary>
    private sealed class PlanReadFailures
    {
        public int Count { get; private set; }

        public Exception? FirstFailure { get; private set; }

        public void Add(Exception ex)
        {
            Count++;
            FirstFailure ??= ex;
        }
    }

    /// <summary>What the input check decided about one candidate: leave it out, or keep it (checked or not).</summary>
    private readonly record struct PlanInputJudgement(PlanInputOutcome Outcome, bool Unverified)
    {
        public bool Exclude => PlanInputComparison.IsDrop(Outcome);

        public int Basis => PlanInputComparison.InputBasis(Outcome);
    }

    /// <summary>
    /// The stored plan XML for two plan_ids of one database (#5630): the plan map reaches the plan dimension, which holds
    /// text or gzip bytes. A plan the map or the dimension does not hold is absent from the result. The fourth column is the map's
    /// <c>plan_hash</c> (#10260), the hash the map last stored for the plan_id, which the input check reads when the plan text carries none.
    /// $1 server_id, $2 database_name, $3 plan_ids.
    /// </summary>
    internal static readonly string PlanRegressionPlansSql = $@"
SELECT m.plan_id, c.query_plan_xml, c.query_plan_gz, m.plan_hash
FROM collect.query_store_plan_map AS m{PayloadDimensions.RoutedPlanContentLateral("s", "m.digest")}
WHERE m.server_id = $1
AND   m.database_name = $2
AND   m.plan_id = ANY($3)";

    /// <summary>
    /// Decides whether one PLAN_REGRESSION candidate is a real plan regression or only a change of input (#5630, #5631).
    /// The shared rule (<see cref="PlanInputComparison"/>) judges in order: a statement with OPTION (RECOMPILE) is out; a
    /// newer plan that returns 10x the rows per call or more, with the regression gone per row, is out (its cost followed its
    /// output); neither of those reads a plan. Otherwise the two stored plans are read, and a pair compiled for different
    /// parameter values over unchanged statistics is out, while the same values, or different values after a statistics
    /// update, are kept. Anything that cannot be checked (a plan or the statement text is missing, unreadable or withheld, or
    /// the read failed) keeps the candidate, as before, and counts as unverified. A pair of plans already judged in this pass
    /// (<paramref name="planOutcomes"/>) is not read again. Only the outcome leaves
    /// <see cref="PlanInputComparison"/>: no value is logged or stored.
    /// </summary>
    private async Task<PlanInputJudgement> JudgePlanRegressionInputsAsync(
        NpgsqlConnection connection, AnalysisContext context, PlanRegressionCandidate candidate, PlanReadFailures planReads,
        Dictionary<(string Database, long Latest, long Best, string? LatestHash, string? BestHash), PlanInputOutcome> planOutcomes)
    {
        var text = candidate.StatementText;
        var textUnknown = string.IsNullOrWhiteSpace(text) || WithheldStatementMarker.IsMarker(text);

        /* The statement and the rows per call decide the first two drops, so no plan is read for them. */
        var early = PlanInputComparison.JudgeBeforePlans(text, candidate.Factor, candidate.LatestRows, candidate.BestRows);
        if (PlanInputComparison.IsDrop(early))
            return new PlanInputJudgement(early, Unverified: false);

        if (candidate.LatestPlanId is not long latestId || candidate.BestPlanId is not long bestId)
            return new PlanInputJudgement(PlanInputOutcome.KeepUnverified, Unverified: true);

        /* #10260: one plan_id on both sides names one stored plan (the map holds one per id), so the two sides cannot be told apart and the
           pair is not compared; reading the same plan twice would answer "same inputs" for a pair the check never saw. */
        if (latestId == bestId)
            return new PlanInputJudgement(PlanInputOutcome.KeepUnverified, Unverified: true);

        /* The hashes are in the key: the same two plan_ids under another hash pair are another comparison. Case-folded, as the compare below is. */
        var pairKey = (candidate.DatabaseName, latestId, bestId, candidate.LatestHash?.ToUpperInvariant(), candidate.BestHash?.ToUpperInvariant());
        if (planOutcomes.TryGetValue(pairKey, out var cachedOutcome))
            return JudgementFor(cachedOutcome);

        string? latestXml = null;
        string? bestXml = null;
        string? latestMapHash = null;
        string? bestMapHash = null;
        try
        {
            using var cmd = new NpgsqlCommand(PlanRegressionPlansSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(candidate.DatabaseName);
            cmd.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint,
                Value = new[] { latestId, bestId }
            });
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var planId = ToInt64(reader.GetValue(0));
                var xml = PayloadDimensions.ResolveContent(
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : (byte[])reader.GetValue(2));
                var mapHash = reader.IsDBNull(3) ? null : reader.GetString(3);
                if (planId == latestId)
                {
                    latestXml = xml;
                    latestMapHash = mapHash;
                }

                if (planId == bestId)
                {
                    bestXml = xml;
                    bestMapHash = mapHash;
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* The check could not run, so the candidate stays, as it did before the check existed. The caller records the
               failure once for the pass (#2826), so a broken connection is one event, not one per candidate. */
            if (planReads.Count == 0)
                ReportCollectionFailure(ex, context, nameof(CollectPlanRegressionFactsAsync), record: false);
            planReads.Add(ex);
            planOutcomes[pairKey] = PlanInputOutcome.KeepUnverified;
            return new PlanInputJudgement(PlanInputOutcome.KeepUnverified, Unverified: true);
        }

        /* #10260: a side whose stored plan is known to carry another hash than the one the compare named is not that plan: the id was reused,
           or the map moved on. The pair is kept unverified, never dropped on a plan it did not compare. */
        var outcome = PlanInputComparison.IsComparedPlan(latestXml, latestMapHash, candidate.LatestHash)
            && PlanInputComparison.IsComparedPlan(bestXml, bestMapHash, candidate.BestHash)
            ? PlanInputComparison.JudgePlans(latestXml, bestXml)
            : PlanInputOutcome.KeepUnverified;
        planOutcomes[pairKey] = outcome;
        return JudgementFor(outcome);

        PlanInputJudgement JudgementFor(PlanInputOutcome planOutcome) =>
            PlanInputComparison.IsDrop(planOutcome)
                ? new PlanInputJudgement(planOutcome, Unverified: false)
                /* A kept pair is unverified when the plans could not be compared, or when the statement text was missing or
                   withheld (the OPTION (RECOMPILE) check could not run). */
                : new PlanInputJudgement(planOutcome, Unverified: planOutcome == PlanInputOutcome.KeepUnverified || textUnknown);
    }

    /* #11344: one row per procedure, then the counts. COUNT(DISTINCT object_name) sorted every snapshot row on object_name within each
       chunk. COUNT(g.object_name) counts the groups with a name, as COUNT(DISTINCT) did: a NULL name makes a group of its own that adds to
       the sums and not to the count.
       #11356: the sums take every row with a measured interval, with or without a completed execution (those rows hold none of the
       procedures' CPU on the field store, and BAD_ACTOR counts them). The interval filter is the population procedure_stats_io_hourly
       and the hour ledger hold, so this read and the hourly-plus-edges read below (ProcedureStatsHourlyEdgesSql) return the same
       figures. A restart row (interval 0) carries no delta, so the sums do not move, and a procedure seen only in restart rows is no
       longer one of distinct_procs. */
    public const string ProcedureStatsSql = @"
SELECT
    COUNT(g.object_name) AS distinct_procs,
    SUM(g.executions) AS total_executions,
    SUM(g.cpu_time_us) AS total_cpu_time_us,
    SUM(g.elapsed_time_us) AS total_elapsed_time_us,
    SUM(g.logical_reads) AS total_logical_reads
FROM
(
    SELECT
        object_name,
        SUM(delta_execution_count) AS executions,
        SUM(delta_worker_time) AS cpu_time_us,
        SUM(delta_elapsed_time) AS elapsed_time_us,
        SUM(delta_logical_reads) AS logical_reads
    FROM procedure_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   sample_interval_seconds IS DISTINCT FROM 0
    GROUP BY object_name
) AS g";

    /// <summary>
    /// Collects procedure stats: top procedure by delta CPU time in the period.
    /// </summary>
    private async Task CollectProcedureStatsFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* #11356: one snapshot for the count guard and the read it vouches for. The middle whole hours come from
               procedure_stats_io_hourly when the guard proves it holds every raw row of them, and the rest reads raw. */
            await using var snapshot = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, context.CancellationToken);
            var start = AsNaive(context.TimeRangeStart);
            var end = AsNaive(context.TimeRangeEnd);
            var mid = await PlanProcedureStatsMidAsync(connection, snapshot, context.ServerId, start, end, context);

            /* #11406: the stamp is read here, on this snapshot, for the span this read takes from raw. */
            await StampRawFirstRowAsync(connection, snapshot, context, RawDataClips.ProcedureStatsFamily, ProcedureStatsFirstRowSql, mid?.Start);

            using var cmd = mid is not null
                ? new NpgsqlCommand(ProcedureStatsHourlyEdgesSql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds }
                : new NpgsqlCommand(ProcedureStatsSql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(start);
            cmd.Parameters.AddWithValue(end);
            if (mid is { } hours)
            {
                cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, hours.Start);
                cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, hours.End);
            }

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var distinctProcs = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            var totalExecs = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var totalCpuUs = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var totalElapsedUs = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
            var totalReads = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));

            if (totalExecs == 0) return;

            facts.Add(new Fact
            {
                Source = "queries",
                Key = "PROCEDURE_STATS",
                Value = totalCpuUs,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["distinct_procedures"] = distinctProcs,
                    ["total_executions"] = totalExecs,
                    ["total_cpu_time_us"] = totalCpuUs,
                    ["total_elapsed_time_us"] = totalElapsedUs,
                    ["total_logical_reads"] = totalReads,
                    ["avg_cpu_per_exec_us"] = totalExecs > 0 ? (double)totalCpuUs / totalExecs : 0
                }
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    public static string PlanAdvisorySql => $@"
/* #8570: the dimension is read only for the rows the fetch may return. query_stats holds one row per query per
   snapshot, so a four-hour window carries tens of thousands of rows and as many distinct plan digests, and a probe
   of the plan content's key per row or per digest is that many random reads of a table of tens of millions of
   rows on a cold cache (30,000 probes and 25 s of a 26 s read). The rank orders each plan's rows without the
   dimension; the probes then walk the plans' costliest rows in cost order and stop at the tenth that has a plan.
   A row has a plan when its own column is set or its digest's stamp routes to a content row that carries text or gzip
   bytes (#2069, #11516: one stamp lookup and one partition probe, or the legacy dimension row of a NULL-routed
   stamp), and a digest with no such row where its stamp routes it has none. Each plan is represented by its
   costliest row that has a plan, so a plan whose costliest row has none is ranked again over all its rows (misses,
   demoted). */
WITH grp AS
(
    /* #9495: the rows of the window are grouped before they are ranked. Every step below reads only a row's plan key,
       its query_plan_xml and query_plan_digest, and its cost, so rows that share those three are interchangeable
       except for cost, and only the costliest of them can matter. A seven-day window holds every snapshot row of the
       server, and ranking them all spilled to disk; the groups are a few percent as many. A NULL cost sorts first
       under DESC, so a group that holds any NULL-cost row takes that NULL, as the row would have ranked.
       #11356: the group key is narrow. The plan text (up to 2 KB inline in a legacy row) in the key made the planner
       reject a hash aggregate on a week of rows and sort every chunk's rows instead (3.7 s warm, over the 3 s of the
       family's deadline). md5 of the text stands for it: rows with the same text have the same md5, and a row with no
       text has none (md5 of NULL is NULL, so 'has a text' is 'has an md5'). seen is the group's first snapshot, so the
       text of a winner can be read back by one lookup of that snapshot instead of a scan of the window. */
    SELECT
        f.database_name,
        f.query_hash,
        COALESCE(f.query_plan_hash, f.plan_handle) AS plan_key,
        md5(f.query_plan_xml) AS xml_md5,
        f.query_plan_digest,
        min(f.collection_time) AS seen,
        CASE WHEN bool_or(f.delta_worker_time IS NULL) THEN NULL ELSE max(f.delta_worker_time) END AS delta_worker_time
    /* #8570: the group reads the table's own thin columns and the plan's digest, not the plan. A plan under the 2 KB
       TOAST limit sits inline in the dimension row, so a join to the dimension here would carry every snapshot row
       with its whole plan (on 67,200 rows of 1.4 KB plans, 26 MB and 21 MB written to disk against 4.5 MB). */
    FROM query_stats AS f
    WHERE f.server_id = $1
    AND   f.collection_time >= $2
    AND   f.collection_time <= $3
    AND   (f.query_plan_xml IS NOT NULL OR f.query_plan_digest IS NOT NULL)
    /* #8570: the own column stays in this filter. 'query_plan_digest IS NOT NULL' alone implies the partial index
       ix_query_stats_digest_floor (collection_time only, rows with a digest), and the planner takes it over
       idx_query_stats_time (server_id, collection_time): it walks the window's rows of every server and fetches
       each one's heap page to test server_id (25,400 pages on a store of 18 servers, against 5,600 through the
       server index, for one server's 86,000-row window). */
    GROUP BY f.database_name, f.query_hash, COALESCE(f.query_plan_hash, f.plan_handle), md5(f.query_plan_xml), f.query_plan_digest
),
cand AS MATERIALIZED
(
    SELECT
        g.database_name,
        g.query_hash,
        g.plan_key,
        g.xml_md5,
        g.query_plan_digest,
        g.seen,
        g.delta_worker_time,
        /* #7886: one row per plan. query_stats holds one row per query per snapshot, and every snapshot row of a
           cached plan resolves to the same plan XML. Without this rank the hottest plan fills all ten slots and is
           parsed once per snapshot, so PLAN_WARNING's warning_count and critical_count multiply by its snapshot
           count and the two facts cover one to three plans instead of ten. The plan's costliest row with a plan
           stands for it, and the limit counts distinct plans. A plan is a statement's plan in one database:
           query_plan_hash is a shape hash that two statements with one shape share, as does one statement in two
           databases, and a hashless row's plan_handle is shared by every statement in its batch, so database_name
           and query_hash stay in the key. plan_id numbers the key so the steps below can match on it: the key's
           columns can be NULL, and an equality join on them would not match a NULL to a NULL. */
        DENSE_RANK() OVER (ORDER BY g.database_name, g.query_hash, g.plan_key) AS plan_id,
        ROW_NUMBER() OVER (PARTITION BY g.database_name, g.query_hash, g.plan_key ORDER BY g.delta_worker_time DESC) AS plan_rank
    FROM grp AS g
),
hits AS MATERIALIZED
(
    /* Each plan's costliest row, in cost order, probed one at a time until ten have a plan. The sorted, fenced
       subquery feeds the lateral lookup row by row, so the limit stops the probes at the tenth hit. The LIMIT 1
       keeps each probe an index lookup: without it the planner may hash the whole dimension. */
    SELECT t.plan_id, t.database_name, t.query_hash, t.plan_key, t.xml_md5, t.query_plan_digest, t.seen, t.delta_worker_time
    FROM
    (
        SELECT c.plan_id, c.database_name, c.query_hash, c.plan_key, c.xml_md5, c.query_plan_digest, c.seen, c.delta_worker_time
        FROM cand AS c
        WHERE c.plan_rank = 1
        ORDER BY c.delta_worker_time DESC
        OFFSET 0
    ) AS t
    LEFT JOIN LATERAL
    (
        SELECT 1 AS found
        FROM (SELECT t.query_plan_digest AS digest) AS k{PayloadDimensions.RoutedPlanContentLateral("s", "k.digest", "e")}
        WHERE t.xml_md5 IS NULL
        AND   (e.query_plan_xml IS NOT NULL OR e.query_plan_gz IS NOT NULL)
        LIMIT 1
    ) AS has_plan ON true
    WHERE t.xml_md5 IS NOT NULL OR has_plan.found IS NOT NULL
    ORDER BY t.delta_worker_time DESC
    LIMIT 10
),
misses AS MATERIALIZED
(
    /* The plans that are not hits and may still place: every one when there are fewer than ten hits, else those
       whose costliest row costs at least the tenth hit or has no cost. Such a plan may still place through a cheaper
       row that has a plan, or through a costliest row tied with the tenth hit that the walk did not reach. A plan
       whose costliest row costs less cannot place: none of its rows costs more. A NULL cost sorts first, so the
       tenth hit's cost is the hits' lowest that is not NULL (min skips NULLs), and a plan whose costliest row has no
       cost was probed before it. When the tenth hit has no cost either, a missed plan can at best tie it, and the
       per-row order breaks that tie arbitrarily too: none qualifies, so rows with no cost, however many, are not
       probed again. */
    SELECT c.plan_id
    FROM cand AS c
    CROSS JOIN (SELECT count(*) AS hit_count, min(h.delta_worker_time) AS floor_cost FROM hits AS h) AS w
    WHERE c.plan_rank = 1
    AND   c.plan_id NOT IN (SELECT h.plan_id FROM hits AS h)
    AND   (w.hit_count < 10
           OR (w.floor_cost IS NOT NULL AND (c.delta_worker_time IS NULL OR c.delta_worker_time >= w.floor_cost)))
),
demoted AS
(
    /* Each missed plan's costliest row that has a plan, over all its rows. */
    SELECT DISTINCT ON (c.plan_id) c.database_name, c.query_hash, c.plan_key, c.xml_md5, c.query_plan_digest, c.seen, c.delta_worker_time
    FROM
    (
        SELECT c.plan_id, c.database_name, c.query_hash, c.plan_key, c.xml_md5, c.query_plan_digest, c.seen, c.delta_worker_time
        FROM cand AS c
        WHERE c.plan_id IN (SELECT m.plan_id FROM misses AS m)
        OFFSET 0
    ) AS c
    LEFT JOIN LATERAL
    (
        SELECT 1 AS found
        FROM (SELECT c.query_plan_digest AS digest) AS k{PayloadDimensions.RoutedPlanContentLateral("s", "k.digest", "e")}
        WHERE c.xml_md5 IS NULL
        AND   (e.query_plan_xml IS NOT NULL OR e.query_plan_gz IS NOT NULL)
        LIMIT 1
    ) AS has_plan ON true
    WHERE c.xml_md5 IS NOT NULL OR has_plan.found IS NOT NULL
    ORDER BY c.plan_id, c.delta_worker_time DESC
)
SELECT COALESCE(x.query_plan_xml, w.query_plan_xml) AS query_plan_xml, w.query_plan_gz
FROM
(
    SELECT u.database_name, u.query_hash, u.plan_key, u.xml_md5, u.query_plan_digest, u.seen, u.delta_worker_time
    FROM
    (
        SELECT h.database_name, h.query_hash, h.plan_key, h.xml_md5, h.query_plan_digest, h.seen, h.delta_worker_time FROM hits AS h
        UNION ALL
        SELECT m.database_name, m.query_hash, m.plan_key, m.xml_md5, m.query_plan_digest, m.seen, m.delta_worker_time FROM demoted AS m
    ) AS u
    ORDER BY u.delta_worker_time DESC
    LIMIT 10
) AS r
/* #11356: a winner whose rows carry their own plan text (a legacy row) reads it back here, from its group's first
   snapshot: the group key held the text's md5, not the text. The lookup names the whole key, so it finds a row of the
   group, and every row of a group has the same text. */
LEFT JOIN LATERAL
(
    SELECT qs.query_plan_xml
    FROM query_stats AS qs
    WHERE r.xml_md5 IS NOT NULL
    AND   qs.server_id = $1
    AND   qs.collection_time = r.seen
    AND   qs.database_name IS NOT DISTINCT FROM r.database_name
    AND   qs.query_hash IS NOT DISTINCT FROM r.query_hash
    AND   COALESCE(qs.query_plan_hash, qs.plan_handle) IS NOT DISTINCT FROM r.plan_key
    AND   qs.query_plan_digest IS NOT DISTINCT FROM r.query_plan_digest
    AND   md5(qs.query_plan_xml) = r.xml_md5
    LIMIT 1
) AS x ON true
/* #2069: a plan in gzip bytes (query_plan_gz) has the text column NULL, so the projection carries BOTH forms and
   the C# side resolves text-else-gz (PayloadDimensions.ResolveContent). The ten winners' content is read here, by
   their digest, after the limit. */
{PayloadDimensions.RoutedPlanContentLateral("s", "r.query_plan_digest", "w")}
ORDER BY r.delta_worker_time DESC";

    /// <summary>
    /// #11356: the two parallel-plan costs at zero for the rest of the transaction that runs <see cref="PlanAdvisorySql"/>, the
    /// pair <see cref="ParameterSensitivityParallelCostsSql"/> sets for the read over the same rows. They help the statement only
    /// since its group no longer carries the plan text: a hash aggregate of the narrow keys takes workers (one per chunk's partial,
    /// 1.07 s serial against 0.66 s with two workers on 1.2 million rows), where the text-keyed group stayed sorted and serial.
    /// </summary>
    public const string PlanAdvisoryParallelCostsSql = ParameterSensitivityParallelCostsSql;

    /// <summary>
    /// #11356: sorts off for the rest of the transaction that runs <see cref="PlanAdvisorySql"/>. On a store whose plans are all
    /// digests the planner estimates far more groups than the window holds and so sorts every compressed chunk to feed a
    /// GroupAggregate. With sorts off it hashes each chunk (a partial aggregate) and finishes with one hash aggregate that stays
    /// inside the stock hash memory limit. The statement's window, DISTINCT ON and LIMIT sorts have no other path and still run.
    /// A larger work_mem gives the same plan with more memory per backend, so it is not used. Set for this statement only, never
    /// for <see cref="ParameterSensitivityParallelCostsSql"/>.
    /// </summary>
    public const string PlanAdvisorySortOffSql = "SET LOCAL enable_sort TO off;";

    /// <summary>
    /// WS4: plan-XML advisories. Parses the already-collected query plans of the top queries by
    /// cost with the shared ShowPlanParser/PlanAnalyzer and emits two advise-only facts —
    /// MISSING_INDEX (Value = distinct suggested indexes) and PLAN_WARNING (Value = actionable
    /// warnings). The specifics ride in the finding drill-down (DrillDownCollector); Fact.Metadata
    /// is numeric only. Mirrors the Lite/Dashboard fact collectors against query_stats.query_plan_xml.
    /// </summary>
    private async Task CollectPlanAdvisoryFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var planXmls = new List<string>();

            /* PG port: Lite scopes the connection in a block to release its DuckDB read lock
               before the CPU-only parse; the scoping is kept so the connection closes before
               the parse, even though PG holds no lock. */
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken))
            {
                /* #11406: this family reads raw alone, so its first covered instant is the first raw row of the window. The transaction carries the stamp's savepoint. */
                await using var transaction = await connection.BeginTransactionAsync(context.CancellationToken);

                /* #11356: the statement groups every raw query_stats row of the window on narrow keys (no plan text), which the
                   planner hashes per chunk. Under its default parallel costs it ran that on one backend; the same two costs at
                   zero, for this transaction only, let it give the partial aggregates workers (the parameter sensitivity read,
                   over the same rows, has used them since #8570). The settings change the plan and not the rows
                   (PlanAdvisoryParallelPlanLiveTests). */
                await using (var set = new NpgsqlCommand(PlanAdvisoryParallelCostsSql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds })
                    await set.ExecuteNonQueryAsync(context.CancellationToken);

                await StampRawFirstRowAsync(connection, transaction, context, RawDataClips.PlanAdvisoryFamily, QueryStatsFirstRowSql, null);

                /* #11356: sorts off, set after the stamp so the stamp's first-row read keeps its own plan. It stops the planner
                   sorting every compressed chunk to feed a GroupAggregate it over-estimates (PlanAdvisorySortOffSql). */
                await using (var sortOff = new NpgsqlCommand(PlanAdvisorySortOffSql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds })
                    await sortOff.ExecuteNonQueryAsync(context.CancellationToken);

                using var command = new NpgsqlCommand(PlanAdvisorySql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds };
                command.Parameters.AddWithValue(context.ServerId);
                command.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                command.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

                using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    var planXml = PayloadDimensions.ResolveContent(
                        reader.IsDBNull(0) ? null : reader.GetString(0),
                        reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
                    if (!string.IsNullOrEmpty(planXml))
                        planXmls.Add(planXml);
                }
            }

            /* #8570: the plan-advisory drill-down of this pass renders its indexes and warnings from these rows instead of
               reading the window a second time. */
            context.PlanAdvisoryPlanXmls = planXmls;

            // Connection released above; parse off the store (CPU-only, no DB).
            if (planXmls.Count == 0)
                return;

            var summary = PlanAdvisoryAggregator.SummarizeCancellable(planXmls, _analyzerConfig, context.CancellationToken);

            if (summary.MissingIndexCount > 0)
            {
                facts.Add(new Fact
                {
                    Source = "queries",
                    Key = "MISSING_INDEX",
                    Value = summary.MissingIndexCount,
                    ServerId = context.ServerId,
                    Metadata = new Dictionary<string, double>
                    {
                        ["index_count"] = summary.MissingIndexCount,
                        ["max_impact"] = summary.MaxImpact
                    }
                });
            }

            if (summary.WarningCount > 0)
            {
                facts.Add(new Fact
                {
                    Source = "queries",
                    Key = "PLAN_WARNING",
                    Value = summary.WarningCount,
                    ServerId = context.ServerId,
                    Metadata = new Dictionary<string, double>
                    {
                        ["warning_count"] = summary.WarningCount,
                        ["critical_count"] = summary.CriticalCount
                    }
                });
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            // query_stats / plan parse may be unavailable — skip, the advisory is best-effort.
            // An abandonment is NOT swallowed here (#2443).
            ReportCollectionFailure(ex, context);
        }
    }

}
