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
/// What a read of the store says about the legacy Query Store hourly's freeze (#10227). A read that cannot be answered is its own
/// answer, <see cref="Unknown"/>, and every consumer of the verdict reads it as "change nothing": it neither attaches nor detaches
/// the refresh policy and it takes no step on a guess.
/// </summary>
public enum LegacyQueryStoreFreeze
{
    /// <summary>The store is short of the freeze point: the corrected hourly does not reach the hourly tier's horizon yet, the
    /// corrected daily copy is not whole before the first detach, or the store has no corrected pair to take over. The legacy hourly
    /// keeps its refresh policy and every consumer waits on it.</summary>
    NotReached = 0,

    /// <summary>The corrected hourly reaches the hourly tier's horizon. The legacy hourly's refresh policy is detached and the
    /// raw purge, the hole walk and the audit no longer wait on it.</summary>
    Frozen = 1,

    /// <summary>The store could not be measured (a failed or timed-out read). No policy changes and no consumer acts on the
    /// verdict, with the safe side chosen per consumer: the raw purge keeps waiting on the legacy hourly (it holds for the pass,
    /// where a guess could drop raw rows the legacy hourly still needs), and the hole walk and the audit leave it alone (a
    /// guess would refresh a frozen rollup, or alarm on one).</summary>
    Unknown = 2,
}

/// <summary>
/// The legacy Query Store hourly rollup (<see cref="QueryStoreStatsHourlyView"/>) stops refreshing once the corrected
/// hourly has taken over the whole hourly tier (#10227).
///
/// <para><b>Why it freezes at all.</b> <see cref="QueryStoreStatsHourlyView"/> and
/// <see cref="QueryStoreStatsCorrectedHourlyView"/> group the same raw table by the same keys, so once the router
/// reads the corrected view for every hourly-tier window, the legacy view's hourly refresh materializes the same rows a
/// second time and nothing reads them.</para>
///
/// <para><b>The freeze point is a per-store fact, not a build constant.</b> The corrected pair starts empty on a store
/// that predates it and deepens from deploy, so the legacy view keeps refreshing until the corrected hourly reaches the
/// hourly tier's horizon (<see cref="SuccessorCoversHourlyTier"/>, the same hand-over milestone the interval-honest
/// successors use). From then on every window the hourly tier takes starts inside the corrected hourly, so the router
/// never reads the legacy hourly.</para>
///
/// <para><b>The freeze waits for the corrected daily copy.</b> The legacy daily is hierarchical from the legacy hourly, so a frozen
/// parent leaves it with no new day, and the router reads the legacy daily alone for a window that starts before the corrected
/// daily's first day. So the first detach waits until the legacy daily's older days are copied into the corrected daily
/// (<see cref="TimescaleSupport.CopyLegacyQueryStoreDailyAsync"/>, whose marker says when the copy is whole). From then on the corrected
/// daily reaches as far back as the legacy daily and the router reads it alone for every window. A store whose policy is detached
/// stays <see cref="LegacyQueryStoreFreeze.Frozen"/> while the marker is done or the milestone holds, so neither a milestone that
/// slips nor a lost marker re-attaches the policy; a marker that cannot be read is <see cref="LegacyQueryStoreFreeze.Unknown"/>.</para>
///
/// <para><b>What the freeze changes, and where.</b> The refresh policy is detached through the same call the
/// <see cref="FrozenRollupAggregates"/> use (<see cref="RemoveFrozenRollupRefreshPolicySql"/>), by the ensure sweep on
/// every start and by the hourly Periodic pass. The legacy view leaves the raw purge's coverage
/// (<see cref="CoverageWithoutFrozenLegacyQueryStoreHourly"/>, read by <c>MeasureRetentionCoverageAsync</c>), the
/// materialization-hole repair walk and the raw purge's hole gate (<see cref="WithoutFrozenLegacyQueryStoreHourly"/>),
/// and the collection-history audit, each from the same read of the store (<see cref="ReadLegacyQueryStoreHourlyFreezeAsync"/>)
/// so no consumer drops it before the policy is gone and none keeps waiting on it after. Dropped later than the freeze, the
/// frozen view's oldest bucket ages out under its own retention and an empty coverage slot holds the raw purge for good,
/// which is the failure <see cref="SupersededHourlyRollups"/> documents.</para>
///
/// <para><b>A read that fails changes nothing</b> (<see cref="LegacyQueryStoreFreeze.Unknown"/>). The ensure sweep attaches the
/// policy only on <see cref="LegacyQueryStoreFreeze.NotReached"/>, so one failed read on a frozen store does not attach it
/// again.</para>
///
/// <para><b>Unchanged.</b> The registrations (<see cref="HourlyAggregates"/>, <see cref="RawTierCoverage"/>, the audit's
/// probed set) stay as the build declares them: a store that has not reached the freeze point is exactly what it was.
/// The view keeps its place on the refresh phase grid and its own retention and compression.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>
    /// Does the legacy Query Store hourly freeze for a store whose corrected hourly starts at
    /// <paramref name="correctedHourlyOldest"/> (<c>null</c> for an empty view) at <paramref name="utcNow"/>? It is the
    /// hand-over milestone alone (<see cref="SuccessorCoversHourlyTier"/>: the corrected hourly reaches
    /// <see cref="HourlyRetentionSpan"/> back). Pure, so the tests walk it across time.
    /// </summary>
    public static bool LegacyQueryStoreHourlyFreezes(DateTime? correctedHourlyOldest, DateTime utcNow)
        => SuccessorCoversHourlyTier(correctedHourlyOldest, utcNow);

    /// <summary>Does every relation of the legacy and corrected Query Store pairs exist? Read before the latch and the floor, so the floor read
    /// below never names a relation a store has not built (the corrected pair is created after the legacy hourly in the same
    /// ensure sweep), and the daily stitch has both of its sides.</summary>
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
    /// Has this store reached the freeze point (<see cref="LegacyQueryStoreHourlyFreezes"/>)? The milestone is the corrected hourly's
    /// oldest bucket (<see cref="ReadCorrectedHourlyOldestBucketAsync"/>, the answer <c>min(bucket)</c> over the view gives, read from
    /// the oldest chunk), and it is read only in the two states where it decides the verdict. Before the first detach the store is
    /// <see cref="LegacyQueryStoreFreeze.NotReached"/> while the corrected daily copy is not whole, with no milestone read, and once the
    /// copy's marker is done it is <see cref="LegacyQueryStoreFreeze.Frozen"/> at the milestone. Once the legacy hourly's policy is
    /// detached it stays <see cref="LegacyQueryStoreFreeze.Frozen"/> while the marker is done (read before the four views are checked,
    /// so a sweep rebuilding one of them does not re-attach the policy, and with no milestone read). Short of a whole copy the freeze
    /// latch is read next: a detached policy with no latch was never frozen and is <see cref="LegacyQueryStoreFreeze.NotReached"/>
    /// with no milestone read, and with the latch the store is <see cref="LegacyQueryStoreFreeze.Frozen"/> while the milestone holds
    /// and <see cref="LegacyQueryStoreFreeze.Unknown"/> once it has slipped.
    /// <see cref="LegacyQueryStoreFreeze.NotReached"/> when the store has no TimescaleDB or lacks any of the four views (nothing
    /// to freeze, or nothing to stitch to). <see cref="LegacyQueryStoreFreeze.Unknown"/> when a read fails: an answer that cannot
    /// be measured is not an answer, and no consumer acts on it. A cancelled read throws.
    /// </summary>
    public static async Task<LegacyQueryStoreFreeze> ReadLegacyQueryStoreHourlyFreezeAsync(
        NpgsqlConnection connection, DateTime utcNow, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        try
        {
            if (!await DetectAsync(connection, cancellationToken))
            {
                return LegacyQueryStoreFreeze.NotReached;
            }

            /* The freeze is latched, and the latch is read before the pair: a detached policy with a whole copy is Frozen even while an
               ensure sweep is rebuilding one of the four views, so the sweep never re-attaches the policy for the moment a view is
               missing. */
            var detached = await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) == false;
            var marker = await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken);
            var copyDone = marker?.IsDone == true;
            if (detached && copyDone)
            {
                return LegacyQueryStoreFreeze.Frozen;
            }

            using (var exists = new NpgsqlCommand(LegacyQueryStorePairExistsSql, connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return LegacyQueryStoreFreeze.NotReached;
                }
            }

            /* The milestone (the corrected hourly's oldest bucket) is read only where it decides the verdict. An attached policy short of a
               whole copy is NotReached at the milestone or short of it, so the first detach waits for the copy and nothing is read. */
            if (!detached && !copyDone)
            {
                return LegacyQueryStoreFreeze.NotReached;
            }

            /* A detached policy short of a whole copy reads the freeze latch (the first detach writes it) before the milestone. With no
               latch the store was never frozen (a policy add that failed, or an operator who removed the policy): NotReached at the
               milestone or short of it, so the sweep attaches the policy again and the copy runs whole before the first detach. With the
               latch the store was frozen before and lost its marker: it stays Frozen while the milestone holds, so a lost marker never
               re-attaches the policy, and is Unknown once the milestone slips, so neither the start-path sweep nor a pass attaches the
               policy, whether the corrected hourly holds buckets or was emptied. The milestone and the whole copy together gate only the
               first detach, so the router never reads a legacy daily that stopped. */
            if (detached)
            {
                if (!await ReadLegacyQueryStoreFreezeLatchAsync(connection, cancellationToken))
                {
                    return LegacyQueryStoreFreeze.NotReached;
                }

                return LegacyQueryStoreHourlyFreezes(await ReadCorrectedHourlyOldestBucketAsync(connection, cancellationToken), utcNow)
                    ? LegacyQueryStoreFreeze.Frozen
                    : LegacyQueryStoreFreeze.Unknown;
            }

            return LegacyQueryStoreHourlyFreezes(await ReadCorrectedHourlyOldestBucketAsync(connection, cancellationToken), utcNow)
                ? LegacyQueryStoreFreeze.Frozen
                : LegacyQueryStoreFreeze.NotReached;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return LegacyQueryStoreFreeze.Unknown;
        }
    }

    /// <summary>The <c>collect.collector_state</c> key (server 0, <see cref="QueryStoreDailyCopyOwner"/>) of the freeze latch: written
    /// at the first detach of the legacy Query Store hourly's policy, so a detached policy can be told from one that was never frozen.</summary>
    public const string LegacyQueryStoreFreezeLatchKey = "qs_legacy_hourly_frozen";

    /// <summary>Is the freeze latch written? Throws when the read fails, so the verdict reads a failure as Unknown.</summary>
    private static async Task<bool> ReadLegacyQueryStoreFreezeLatchAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(ReadQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(LegacyQueryStoreFreezeLatchKey);
        return await read.ExecuteScalarAsync(cancellationToken) is string;
    }

    private static async Task<DateTime?> ReadOldestBucketAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var probe = new NpgsqlCommand(BaselineCoverageOldestSql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
        return await probe.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>The materialization hypertable of the continuous aggregate <c>collect.$1</c> from two TimescaleDB catalog rows (no
    /// chunk is opened to answer it). No row when the view is not a continuous aggregate.</summary>
    internal const string MaterializationFromCatalogSql = @"
SELECT h.schema_name, h.table_name
FROM _timescaledb_catalog.continuous_agg AS ca
JOIN _timescaledb_catalog.hypertable AS h ON h.id = ca.mat_hypertable_id
WHERE ca.user_view_schema = 'collect' AND ca.user_view_name = $1";

    /// <summary>
    /// The corrected hourly's oldest bucket, null when it holds none: the answer <c>min(bucket)</c> over the view gives
    /// (<see cref="BaselineCoverageOldestSql"/>). The view is a compressed continuous aggregate, and a min(bucket) over it is planned
    /// over every chunk. So it reads the materialization's schema and name from the catalog and its oldest bucket the way the copy's
    /// done gate does (<see cref="ReadMaterializationOldestBucketAsync"/>): the min below the oldest chunk's upper edge, which plans
    /// that chunk alone, and the min over every chunk when the oldest chunk holds no row. Chunks do not overlap, so a row in the oldest
    /// chunk is the minimum. A view that is not a continuous aggregate, or whose materialization holds no row, reads the view itself,
    /// so a view that aggregates real-time rows over an empty materialization still answers with its own oldest bucket. Throws when a
    /// read fails.
    /// </summary>
    internal static async Task<DateTime?> ReadCorrectedHourlyOldestBucketAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        (string Schema, string Name)? mat = null;
        using (var probe = new NpgsqlCommand(MaterializationFromCatalogSql, connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            probe.Parameters.AddWithValue(QueryStoreStatsCorrectedHourlyView);
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0) && !reader.IsDBNull(1))
            {
                mat = (reader.GetString(0), reader.GetString(1));
            }
        }

        if (mat is { } materialization
            && await ReadMaterializationOldestBucketAsync(connection, materialization, cancellationToken) is DateTime oldest)
        {
            return oldest;
        }

        return await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedHourlyView, cancellationToken);
    }

    /// <summary>
    /// Detaches the legacy Query Store hourly's refresh policy when the store has reached the freeze point
    /// (<see cref="ReadLegacyQueryStoreHourlyFreezeAsync"/>), through <see cref="RemoveFrozenRollupRefreshPolicySql"/> (<c>if_exists</c>,
    /// so a store that has already lost it changes nothing). Returns the store's verdict, so the ensure sweep attaches a policy only
    /// for <see cref="LegacyQueryStoreFreeze.NotReached"/>: a frozen store gets none, and a store that could not be measured keeps
    /// the policy state it has. A detach that fails is logged and the answer is still <see cref="LegacyQueryStoreFreeze.Frozen"/>:
    /// the store is at the freeze point, and a later pass retries the detach. Logs once, on the pass that finds a policy to detach.
    /// </summary>
    public static async Task<LegacyQueryStoreFreeze> FreezeLegacyQueryStoreHourlyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var freeze = await ReadLegacyQueryStoreHourlyFreezeAsync(connection, utcNow, cancellationToken);
        if (freeze == LegacyQueryStoreFreeze.Unknown)
        {
            logger?.LogWarning(
                "Could not read whether the legacy Query Store hourly {Legacy} has reached its freeze point (#10227). Its refresh policy and every consumer of it are left as they are until a pass can read it.",
                QueryStoreStatsHourlyView);
        }

        if (freeze != LegacyQueryStoreFreeze.Frozen)
        {
            return freeze;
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
                /* The latch first, so a detach is never on record without it: a latch whose detach then fails is harmless, because the
                   verdict reads the latch only once the policy is detached. */
                await WriteQueryStoreDailyCopyStateAsync(
                    connection, null, LegacyQueryStoreFreezeLatchKey, utcNow.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture), cancellationToken);
                using var detach = new NpgsqlCommand(RemoveFrozenRollupRefreshPolicySql(QueryStoreStatsHourlyView), connection) { CommandTimeout = SetupTimeoutSeconds };
                await detach.ExecuteNonQueryAsync(cancellationToken);

                logger?.LogInformation(
                    "Legacy Query Store hourly {Legacy} frozen (#10227): {Corrected} reaches the hourly tier's horizon, so its refresh policy is detached. The raw purge, the hole repair and the collection-history audit stop waiting on it.",
                    QueryStoreStatsHourlyView, QueryStoreStatsCorrectedHourlyView);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not detach the refresh policy of the legacy Query Store hourly {Legacy}. A later pass retries it and until then it keeps refreshing: {Message}",
                QueryStoreStatsHourlyView, ex.Message);
        }

        return LegacyQueryStoreFreeze.Frozen;
    }

    /// <summary>The coverage consumers of a raw relation without the legacy Query Store hourly, for a store at the freeze point.</summary>
    internal static IReadOnlyList<string> CoverageWithoutFrozenLegacyQueryStoreHourly(IReadOnlyList<string> coverageRelations)
        => coverageRelations.Where(c => !IsLegacyQueryStoreHourly(c)).ToArray();

    /// <summary>The hole-scan targets without the legacy Query Store hourly, for a store at the freeze point.</summary>
    internal static IReadOnlyList<MaterializationHoleTarget> WithoutFrozenLegacyQueryStoreHourly(IReadOnlyList<MaterializationHoleTarget> targets)
        => targets.Where(t => !IsLegacyQueryStoreHourly(t.View)).ToArray();

    /// <summary>The raw purge's coverage consumers for a store with this verdict: the legacy Query Store hourly leaves the list only
    /// on <see cref="LegacyQueryStoreFreeze.Frozen"/>. A store that could not be measured keeps it, so the purge waits for the
    /// legacy hourly rather than guess that nothing needs it.</summary>
    internal static IReadOnlyList<string> CoverageFor(LegacyQueryStoreFreeze freeze, IReadOnlyList<string> coverageRelations)
        => freeze == LegacyQueryStoreFreeze.Frozen ? CoverageWithoutFrozenLegacyQueryStoreHourly(coverageRelations) : coverageRelations;

    /// <summary>Does the raw purge's hole gate skip the legacy Query Store hourly for a store with this verdict? Only on
    /// <see cref="LegacyQueryStoreFreeze.Frozen"/>, for the reason <see cref="CoverageFor"/> gives.</summary>
    internal static bool HoleGateSkipsLegacyQueryStoreHourly(LegacyQueryStoreFreeze freeze) => freeze == LegacyQueryStoreFreeze.Frozen;

    /// <summary>The hole walk's targets for a store with this verdict: without the legacy Query Store hourly unless the store is
    /// <see cref="LegacyQueryStoreFreeze.NotReached"/>. A repair is work, so a store that could not be measured does not refresh a
    /// rollup that may be frozen, and the next pass retries.</summary>
    internal static IReadOnlyList<MaterializationHoleTarget> HoleWalkTargetsFor(
        LegacyQueryStoreFreeze freeze, IReadOnlyList<MaterializationHoleTarget> targets)
        => freeze == LegacyQueryStoreFreeze.NotReached ? targets : WithoutFrozenLegacyQueryStoreHourly(targets);

    /// <summary>Does the collection-history audit leave the legacy Query Store hourly out for a store with this verdict? Unless the
    /// store is <see cref="LegacyQueryStoreFreeze.NotReached"/>, for the reason <see cref="HoleWalkTargetsFor"/> gives: a frozen
    /// rollup reads as a server missing from it.</summary>
    internal static bool AuditLeavesOutLegacyQueryStoreHourly(LegacyQueryStoreFreeze freeze) => freeze != LegacyQueryStoreFreeze.NotReached;

    /// <summary>Does the ensure sweep attach the legacy Query Store hourly's refresh policy for a store with this verdict? Only on
    /// <see cref="LegacyQueryStoreFreeze.NotReached"/>: a frozen store gets none, and a store that could not be measured keeps the
    /// policy state it has, so one failed read neither re-attaches a detached policy nor detaches an attached one.</summary>
    internal static bool AttachesLegacyQueryStoreHourlyPolicy(LegacyQueryStoreFreeze freeze) => freeze == LegacyQueryStoreFreeze.NotReached;
}
