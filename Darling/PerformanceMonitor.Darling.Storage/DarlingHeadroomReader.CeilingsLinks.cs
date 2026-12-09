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
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One finding the store holds for a listed ceilings query consumer (#10533): its source, the database and Query Store query id
/// it names (null where the source has none), its newest sighting in the window, and the hours_back a tool ending at the window's end
/// reads it with: the whole hours back to that sighting and one more.</summary>
public sealed record CeilingConsumerLink(string Source, string DatabaseName, long? QueryId, DateTime SeenUtc, int HoursBack);

public static partial class DarlingHeadroomReader
{
    /// <summary>A Query Store force of a plan of the consumer's statement (collect.query_store_forced_plans).</summary>
    public const string ForcedPlanLinkSource = "forced_plan";

    /// <summary>An automatic tuning recommendation for the consumer's statement (collect.plan_correction).</summary>
    public const string PlanCorrectionLinkSource = "plan_correction";

    /// <summary>The consumer spilled to tempdb, by the rule QUERY_SPILLS counts a spilling query by: a row that ran
    /// (delta_execution_count above 0) and spilled (delta_spills above 0).</summary>
    public const string SpillLinkSource = "spill";

    /// <summary>
    /// #10536: the change class <c>record_perfcast_applied_change</c> takes for acting on a link of <paramref name="source"/>, so a link
    /// says which class to record, and the ceilings section ranks a consumer by its links' classes. A forced plan and an automatic tuning
    /// recommendation (FORCE_LAST_GOOD_PLAN) are plan forces. A spill's direct fix is a memory grant hint or a rewrite, a query change. Any
    /// other source has no class and never ranks a consumer.
    /// </summary>
    public static string? ChangeClassOfLinkSource(string source) => source switch
    {
        ForcedPlanLinkSource => AppliedChangeRules.ClassPlanForce,
        PlanCorrectionLinkSource => AppliedChangeRules.ClassPlanForce,
        SpillLinkSource => AppliedChangeRules.ClassQueryChange,
        _ => null,
    };

    /// <summary>
    /// The findings of the query hashes in $2 inside [$3, $4). Forced plans and automatic tuning recommendations are keyed by
    /// (database, query_id), so each reaches a hash through collect.query_store_text, whose query_hash the Query Store collector fills in
    /// the same CONVERT(varchar(64), ..., 1) form query_stats keys its query_hash by. A text row whose hash is NULL is not filled yet and
    /// names no consumer. Spills read collect.query_stats by its own query_hash. One row per source, database and query id, newest
    /// sighting first: forced plans and plan corrections each give one link per query id, since their tools take one, and spills one per
    /// database. A plan correction row without a recommendation name is a database state row get_plan_corrections does not list, so it
    /// links nothing. A row without a database names no tool argument and is left out.
    /// </summary>
    internal const string CeilingsLinksSql = @"
SELECT t.query_hash, 'forced_plan' AS source, f.database_name, f.query_id, max(f.collection_time) AS seen
FROM collect.query_store_forced_plans AS f
JOIN collect.query_store_text AS t
  ON  t.server_id = f.server_id
  AND t.database_name = f.database_name
  AND t.query_id = f.query_id
WHERE f.server_id = $1
AND   f.collection_time >= $3
AND   f.collection_time < $4
AND   t.query_hash = ANY($2::text[])
GROUP BY t.query_hash, f.database_name, f.query_id
UNION ALL
SELECT t.query_hash, 'plan_correction', p.database_name, p.query_id, max(p.collection_time)
FROM collect.plan_correction AS p
JOIN collect.query_store_text AS t
  ON  t.server_id = p.server_id
  AND t.database_name = p.database_name
  AND t.query_id = p.query_id
WHERE p.server_id = $1
AND   p.collection_time >= $3
AND   p.collection_time < $4
AND   p.recommendation_name IS NOT NULL
AND   t.query_hash = ANY($2::text[])
GROUP BY t.query_hash, p.database_name, p.query_id
UNION ALL
SELECT s.query_hash, 'spill', s.database_name, NULL::bigint, max(s.collection_time)
FROM collect.query_stats AS s
WHERE s.server_id = $1
AND   s.collection_time >= $3
AND   s.collection_time < $4
AND   s.query_hash = ANY($2::text[])
AND   s.database_name IS NOT NULL
AND   s.delta_execution_count > 0
AND   s.delta_spills > 0
GROUP BY s.query_hash, s.database_name
ORDER BY 1, 5 DESC, 2, 3, 4";

    /// <summary>
    /// Reads the findings the store holds for <paramref name="queryHashes"/> on one server inside [<paramref name="start"/>,
    /// <paramref name="end"/>), in one statement with the hashes as an array parameter. Each listed hash maps to its links, newest sighting
    /// first, and a hash with none maps to an empty list.
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, IReadOnlyList<CeilingConsumerLink>>> ReadCeilingsLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> queryHashes,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queryHashes);
        var hashes = queryHashes.Where(h => !string.IsNullOrEmpty(h)).Distinct(StringComparer.Ordinal).ToArray();
        var links = hashes.ToDictionary(h => h, _ => new List<CeilingConsumerLink>(), StringComparer.Ordinal);
        if (hashes.Length > 0)
        {
            await using var command = postgres.CreateCommand(CeilingsLinksSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, hashes);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!links.TryGetValue(reader.GetString(0), out var list))
                {
                    continue;
                }

                var seen = DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc);
                /* Whole hours past the gap and one more, so a window that leaves its start out still holds the sighting. */
                var hoursBack = (int)Math.Floor((DateTime.SpecifyKind(end, DateTimeKind.Utc) - seen).TotalHours) + 1;
                list.Add(new CeilingConsumerLink(
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    seen,
                    hoursBack));
            }
        }

        return links.ToDictionary(p => p.Key, p => (IReadOnlyList<CeilingConsumerLink>)p.Value, StringComparer.Ordinal);
    }

    /// <summary>
    /// The oldest instant the spill source reaches on this store when that is after <paramref name="start"/>, else null (#10533). Spills read
    /// raw <c>collect.query_stats</c> only, and no rollup keeps <c>delta_spills</c>. The reach is decided the way the Custom Views retention
    /// notice decides a raw route's (<see cref="ComposeStoreAvailability.BuildRetentionNotice"/>): a store with no rollups (plain PostgreSQL)
    /// never drops raw by age, so it reaches the whole lookback. On a store with rollups the oldest raw row the coverage probe measured decides,
    /// and where it measured none, the raw tier's retention (<see cref="TimescaleSupport.RawRetentionSpan"/>) back from <paramref name="nowUtc"/>,
    /// since retention drops rows by age. It is never older than the oldest window start get_query_trend still serves from raw
    /// (<see cref="DurationTrendRouting.ShouldUseRawTier"/>), since its hourly tier carries no spills.
    /// </summary>
    public static async Task<DateTime?> ReadSpillReachFloorAsync(
        NpgsqlDataSource postgres, DateTime start, DateTime nowUtc,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>>? rollupsOf = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var (rollups, coverage) = rollupsOf is null
            ? await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken)
            : await rollupsOf(postgres, cancellationToken);
        return SpillReachFloor(rollups, coverage, start, nowUtc);
    }

    /// <summary>The decision <see cref="ReadSpillReachFloorAsync"/> reads its inputs for.</summary>
    internal static DateTime? SpillReachFloor(RollupAvailability rollups, RollupCoverage coverage, DateTime start, DateTime nowUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        /* #8549: wait_stats_daily is a plain view on a store without TimescaleDB, so those two flags alone do not make a tiered store. */
        if ((rollups with { WaitStatsDaily = false, WaitStatsHourly = false }) == RollupAvailability.None)
        {
            return null;
        }

        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc);
        var floor = coverage.RawOldestOf("query_stats") is { } oldest
            ? DateTime.SpecifyKind(oldest, DateTimeKind.Utc)
            : now - TimescaleSupport.RawRetentionSpan;

        /* A spill link calls get_query_trend, which serves a window from raw only when its start passes ShouldUseRawTier (the hourly tier
           carries no spills), so the reach is also that boundary, one hour inside it for the link's whole hours back. Raw rows a paused purge
           kept past it are no reach either. */
        var trendRawFloor = now - TimescaleSupport.RawRetentionSpan + DurationTrendRouting.RawTierMargin + TimeSpan.FromHours(1);
        if (trendRawFloor > floor)
        {
            floor = trendRawFloor;
        }

        return floor > DateTime.SpecifyKind(start, DateTimeKind.Utc) ? floor : null;
    }
}
