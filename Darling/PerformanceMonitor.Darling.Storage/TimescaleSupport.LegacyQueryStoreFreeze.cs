/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The legacy Query Store hourly rollup (<see cref="QueryStoreStatsHourlyView"/>) stops refreshing once the corrected
/// pair has taken over everything the router can ask of it (#10227).
///
/// <para><b>Why it freezes at all.</b> <see cref="QueryStoreStatsHourlyView"/> and
/// <see cref="QueryStoreStatsCorrectedHourlyView"/> group the same raw table by the same keys, so once the router
/// reads the corrected view for every window, the legacy view's hourly refresh materializes the same rows a second
/// time and nothing reads them.</para>
///
/// <para><b>The freeze point is a per-store fact, not a build constant.</b> The corrected pair starts empty on a store
/// that predates it and deepens from deploy, so the legacy view keeps refreshing until two things hold: the corrected
/// hourly reaches the hourly tier's horizon (<see cref="SuccessorCoversHourlyTier"/>, the same hand-over milestone the
/// interval-honest successors use), and the legacy DAILY can no longer win a read. The second holds when the legacy
/// daily is empty or the corrected daily reaches at least as far back as it does. It is needed because the legacy daily is
/// hierarchical from the legacy hourly: a frozen hourly parent leaves the daily with no new day, and the router
/// reads the legacy daily whenever it reaches further back than the corrected daily
/// (<see cref="TierCoverage.ReachesFurtherBack"/>), one relation for the whole window. A window deeper than the corrected
/// daily would then lose every day after the freeze, which is a read regression the stitched read the dailies still
/// need (one relation per window today) would have to cover first. Until that read exists the legacy hourly keeps
/// refreshing on a store whose legacy daily is deeper.</para>
///
/// <para><b>What the freeze changes, and where.</b> The refresh policy is detached through the same call the
/// <see cref="FrozenRollupAggregates"/> use (<see cref="RemoveFrozenRollupRefreshPolicySql"/>), by the ensure sweep on
/// every start and by the hourly Periodic pass. The legacy view leaves the raw purge's coverage
/// (<see cref="CoverageWithoutFrozenLegacyQueryStoreHourly"/>, read by <c>MeasureRetentionCoverageAsync</c>), the
/// materialization-hole repair walk and the raw purge's hole gate (<see cref="WithoutFrozenLegacyQueryStoreHourly"/>),
/// and the collection-history audit, each from the same read of the store (<see cref="ReadLegacyQueryStoreHourlyFrozenAsync"/>)
/// so no consumer drops it before the policy is gone and none keeps waiting on it after. Dropped later than the freeze, the
/// frozen view's oldest bucket ages out under its own retention and an empty coverage slot holds the raw purge for
/// good, which is the failure <see cref="SupersededHourlyRollups"/> documents.</para>
///
/// <para><b>Unchanged.</b> The registrations (<see cref="HourlyAggregates"/>, <see cref="RawTierCoverage"/>, the audit's
/// probed set) stay as the build declares them: a store that has not reached the freeze point is exactly what it was.
/// The view keeps its place on the refresh phase grid and its own retention and compression.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>
    /// Does the legacy Query Store hourly freeze for a store whose corrected hourly starts at
    /// <paramref name="correctedHourlyOldest"/>, corrected daily at <paramref name="correctedDailyOldest"/> and legacy
    /// daily at <paramref name="legacyDailyOldest"/> (each <c>null</c> for an empty view), at <paramref name="utcNow"/>?
    /// Pure, so the tests walk it across time. The first half is the hand-over milestone
    /// (<see cref="SuccessorCoversHourlyTier"/>: the corrected hourly reaches <see cref="HourlyRetentionSpan"/> back). The
    /// second is the router's own comparison for the daily tier (<see cref="TierCoverage.ReachesFurtherBack"/>): the legacy
    /// daily wins a read only when its floor is STRICTLY earlier than the corrected daily's, so equal floors, or an empty
    /// legacy daily, leave no read for it.
    /// </summary>
    public static bool LegacyQueryStoreHourlyFreezes(
        DateTime? correctedHourlyOldest, DateTime? correctedDailyOldest, DateTime? legacyDailyOldest, DateTime utcNow)
        => SuccessorCoversHourlyTier(correctedHourlyOldest, utcNow)
            && (legacyDailyOldest is not DateTime legacyDaily
                || (correctedDailyOldest is DateTime correctedDaily && correctedDaily <= legacyDaily));

    /// <summary>Does every relation of the legacy and corrected Query Store pairs exist? Read first, so the floor reads
    /// below never name a relation a store has not built (the corrected pair is created after the legacy hourly in the same
    /// ensure sweep).</summary>
    internal static readonly string LegacyQueryStorePairExistsSql =
        $"SELECT to_regclass('collect.{QueryStoreStatsHourlyView}') IS NOT NULL"
        + $" AND to_regclass('collect.{QueryStoreStatsDailyView}') IS NOT NULL"
        + $" AND to_regclass('collect.{QueryStoreStatsCorrectedHourlyView}') IS NOT NULL"
        + $" AND to_regclass('collect.{QueryStoreStatsCorrectedDailyView}') IS NOT NULL";

    /// <summary>The refresh policy jobs attached to the legacy hourly, so the freeze logs once and not on every pass.</summary>
    internal static readonly string LegacyQueryStoreHourlyRefreshJobCountSql = $@"
SELECT count(*)
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
AND   ca.view_schema = 'collect'
AND   ca.view_name = '{QueryStoreStatsHourlyView}'";

    /// <summary>Is <paramref name="view"/> (bare or <c>collect.</c>-qualified) the legacy Query Store hourly?</summary>
    internal static bool IsLegacyQueryStoreHourly(string? view)
    {
        if (string.IsNullOrEmpty(view))
        {
            return false;
        }

        var dot = view.LastIndexOf('.');
        return string.Equals(dot >= 0 ? view[(dot + 1)..] : view, QueryStoreStatsHourlyView, StringComparison.Ordinal);
    }

    /// <summary>
    /// Has this store reached the freeze point (<see cref="LegacyQueryStoreHourlyFreezes"/>)? Reads the three floors
    /// the verdict needs, each the same <c>min(bucket)</c> the superseded-rollup coverage line reads
    /// (<see cref="BaselineCoverageOldestSql"/>). <c>false</c> when the store has no TimescaleDB, lacks any of the four
    /// views, or a read fails: an answer that cannot be measured leaves the legacy hourly refreshing and waited on, which is
    /// what it did before the freeze existed.
    /// </summary>
    public static async Task<bool> ReadLegacyQueryStoreHourlyFrozenAsync(
        NpgsqlConnection connection, DateTime utcNow, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        try
        {
            if (!await DetectAsync(connection, cancellationToken))
            {
                return false;
            }

            using (var exists = new NpgsqlCommand(LegacyQueryStorePairExistsSql, connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return false;
                }
            }

            var correctedHourly = await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedHourlyView, cancellationToken);
            if (!SuccessorCoversHourlyTier(correctedHourly, utcNow))
            {
                /* The milestone is the cheap half and decides most passes on its own. */
                return false;
            }

            var correctedDaily = await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken);
            var legacyDaily = await ReadOldestBucketAsync(connection, QueryStoreStatsDailyView, cancellationToken);
            return LegacyQueryStoreHourlyFreezes(correctedHourly, correctedDaily, legacyDaily, utcNow);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    private static async Task<DateTime?> ReadOldestBucketAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var probe = new NpgsqlCommand(BaselineCoverageOldestSql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
        return await probe.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>
    /// Detaches the legacy Query Store hourly's refresh policy when the store has reached the freeze point
    /// (<see cref="ReadLegacyQueryStoreHourlyFrozenAsync"/>), through <see cref="RemoveFrozenRollupRefreshPolicySql"/> (<c>if_exists</c>,
    /// so a store that has already lost it changes nothing). Returns whether the store is at the freeze point, so the ensure
    /// sweep knows not to attach a policy. A detach that fails is logged and still answers <c>true</c>: the store is at the
    /// freeze point, and a later pass retries the detach. Logs once, on the pass that finds a policy to detach.
    /// </summary>
    public static async Task<bool> FreezeLegacyQueryStoreHourlyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        if (!await ReadLegacyQueryStoreHourlyFrozenAsync(connection, utcNow, cancellationToken))
        {
            return false;
        }

        try
        {
            long attached;
            using (var jobs = new NpgsqlCommand(LegacyQueryStoreHourlyRefreshJobCountSql, connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                attached = Convert.ToInt64(await jobs.ExecuteScalarAsync(cancellationToken) ?? 0L, CultureInfo.InvariantCulture);
            }

            if (attached > 0)
            {
                using var detach = new NpgsqlCommand(RemoveFrozenRollupRefreshPolicySql(QueryStoreStatsHourlyView), connection) { CommandTimeout = SetupTimeoutSeconds };
                await detach.ExecuteNonQueryAsync(cancellationToken);

                logger?.LogInformation(
                    "Legacy Query Store hourly {Legacy} frozen (#10227): {Corrected} reaches the hourly tier's horizon and no read can prefer the legacy daily, so its refresh policy is detached. The raw purge, the hole repair and the collection-history audit stop waiting on it.",
                    QueryStoreStatsHourlyView, QueryStoreStatsCorrectedHourlyView);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not detach the refresh policy of the legacy Query Store hourly {Legacy}. A later pass retries it and until then it keeps refreshing: {Message}",
                QueryStoreStatsHourlyView, ex.Message);
        }

        return true;
    }

    /// <summary>The coverage consumers of a raw relation without the legacy Query Store hourly, for a store at the freeze point.</summary>
    internal static IReadOnlyList<string> CoverageWithoutFrozenLegacyQueryStoreHourly(IReadOnlyList<string> coverageRelations)
        => coverageRelations.Where(c => !IsLegacyQueryStoreHourly(c)).ToArray();

    /// <summary>The hole-scan targets without the legacy Query Store hourly, for a store at the freeze point.</summary>
    internal static IReadOnlyList<MaterializationHoleTarget> WithoutFrozenLegacyQueryStoreHourly(IReadOnlyList<MaterializationHoleTarget> targets)
        => targets.Where(t => !IsLegacyQueryStoreHourly(t.View)).ToArray();
}
