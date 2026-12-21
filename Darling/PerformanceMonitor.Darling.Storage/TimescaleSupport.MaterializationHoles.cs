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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The materialization-hole repair (#3653, #3698): at service start, find each bucket range INSIDE a continuous aggregate's materialized span where
/// the source holds rows and the aggregate holds none, and close it with one targeted <c>refresh_continuous_aggregate</c> over exactly its bounds.
///
/// <para>A refresh policy re-materializes only <c>[now - start_offset, now - end_offset]</c>. After an outage longer than
/// <see cref="HourlyRefreshStartOffset"/> the raw between the last refresh window's end and the stop (about two hours) is never materialized.
/// The backfill measures the floor and cannot see a hole above it. A targeted refresh beats a wider <c>start_offset</c>, which makes every hourly
/// refresh rescan the extra span (#3012).</para>
///
/// <para>Detection is by shape: per bucket, does the materialization hold a row, and does the source hold a row the aggregate's own <c>WHERE</c>
/// admits (<see cref="MaterializationHoleSourceFilterFor"/>). Both are index probes, fenced per <see cref="MaterializationHoleScanSql"/> (#3933).
/// Buckets below the floor are the backfill's, and buckets past the last materialized one are the policy's.</para>
///
/// <para>Seam (#4186, #4301): a successor in <c>SupersededHourlyRollups</c> can have an un-materialized span below its own floor, which nothing
/// rescans because the frozen views are excluded from <see cref="MaterializationHoleTargets"/>. <see cref="MaterializationHoleScanWindows"/> adds
/// a seam window down to raw's own filtered floor, unclamped by the horizon, because <c>RollupCoverage.StitchedRelationSql</c> needs the successor
/// contiguous with everything raw admits. It is repaired newest first, and a span wider than <see cref="MaterializationHoleRepairCapBuckets"/>
/// closes over several starts. Once repaired, <see cref="RetentionArmSafetySql"/>'s seam probe releases the raw purge gate.</para>
///
/// <para>Per aggregate per start, at most one policy window of buckets is refreshed, OLDEST FIRST, since retention makes the oldest hole permanent.
/// The rest is logged and left for the next start. Failure is isolated per aggregate (#1775). The pass returns its tally
/// (<see cref="MaterializationHoleRepairSummary"/>) and the worker writes the one summary line per start (#3756).</para>
///
/// <para>Plain refresh first, forced only on a measured remainder, as the backfill escalates (<see cref="RollupBackfill.RunSliceAsync"/> then
/// <see cref="RollupBackfill.RepairAsync"/>). A hole that survives a plain refresh has no invalidation behind it
/// (<see cref="RollupBackfill.RefreshSliceSql"/> documents the trap), and a pre-2.18 store cannot force (its 42883 is caught per aggregate).
/// Every refresh carries the backfill's 55P03 retry and its <see cref="RefreshDisclosure"/>.</para>
///
/// <para>Targets walk in <see cref="RollupBackfill.Targets"/> order (a hole propagates down the tier), then the baseline aggregates.</para>
///
/// <para>A repaired successor-hourly seam chains its successor daily (#4300): the pass refreshes the dependent daily over the part strictly older
/// than the daily's own window, aligned to whole days and capped (<see cref="ChainedDailyRange"/>), on the start-path walk too. A chase error is
/// logged at Warning and never fails the pass. The chase defers a range whose hourly still holds a hole. A day already refreshed by #4716 is left
/// out (<see cref="ChaseRangesAfterRefresh"/>).</para>
///
/// <para>Launched, not awaited, like the baseline backfill (#1757), so a restarted service is not held dark. Order against
/// <see cref="EnsureRetentionPoliciesAsync"/> is not load-bearing (#4299): the only raw purge trigger is the hourly Periodic pass, gated on a repair
/// finished under the CURRENT <c>pg_postmaster_start_time()</c> (<see cref="RetentionArmSafetySql"/>). The first start after the upgrade and a DBA's
/// own <c>alter_job</c>/<c>run_job</c> bypass the gate.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>One aggregate the hole scan walks: the view, the relation its CREATE selects FROM, that
    /// relation's time column, the bucket width, and the CREATE text the source filter is read from.</summary>
    public readonly record struct MaterializationHoleTarget(
        string View, string Source, string SourceTimeColumn, TimeSpan BucketWidth, string CreateSql);

    /// <summary>
    /// The aggregates the repair walks, in dependency order: <see cref="RollupBackfill.Targets"/> then <see cref="BaselineAggregates"/>, each paired with its
    /// shipped CREATE so the source filter and group key are read from the definition. Derived, never hand-listed, so a newly registered aggregate is scanned too.
    /// </summary>
    public static IReadOnlyList<MaterializationHoleTarget> MaterializationHoleTargets =>
        RollupBackfill.Targets
            .Select(t => new MaterializationHoleTarget(
                t.View, t.Source, t.SourceTimeColumn, t.BucketWidth,
                HourlyAggregates.Concat(DailyAggregates).Concat(OffGridAggregates.Select(a => (a.CreateSql, a.View)))
                    .Single(a => string.Equals(a.View, t.View, StringComparison.Ordinal)).CreateSql))
            .Concat(BaselineAggregates.Select(a => new MaterializationHoleTarget(
                a.View, SourceTableFor(a.View), "collection_time", HourlyBucket, a.CreateSql)))
            .ToArray();

    /// <summary>
    /// The same descriptor as <see cref="MaterializationHoleTargets"/> over EVERY member of <see cref="RollupViews"/>, including the six frozen ones that
    /// <see cref="RollupBackfill.Targets"/> excludes. The daily summary's not-carried probe still names a frozen legacy rollup, while the repair walk
    /// (<see cref="RepairMaterializationHolesAsync"/>) must never refresh one. The CREATE text comes from <see cref="HourlyAggregates"/>,
    /// <see cref="DailyAggregates"/> or <see cref="FrozenRollupAggregates"/>.
    /// </summary>
    public static IReadOnlyList<MaterializationHoleTarget> RollupCoverageProbeTargets =>
        RollupViews
            .Select(r => new MaterializationHoleTarget(
                r.View, r.Source, r.SourceTimeColumn, r.BucketWidth,
                HourlyAggregates.Concat(DailyAggregates).Concat(FrozenRollupAggregates)
                    .Single(a => string.Equals(a.View, r.View, StringComparison.Ordinal)).CreateSql))
            .Concat(BaselineAggregates.Select(a => new MaterializationHoleTarget(
                a.View, SourceTableFor(a.View), "collection_time", HourlyBucket, a.CreateSql)))
            .ToArray();

    /// <summary>
    /// Buckets one aggregate may have repaired per start: its refresh policy's window in buckets (<see cref="HourlyRefreshStartSpan"/> over
    /// <see cref="HourlyBucket"/>, <see cref="DailyRefreshStartSpan"/> over <see cref="DailyBucket"/>). A wider hole takes several starts.
    /// </summary>
    public static int MaterializationHoleRepairCapBuckets(TimeSpan bucketWidth)
    {
        if (bucketWidth <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(bucketWidth), bucketWidth, "a bucket has a positive width");
        }

        var window = bucketWidth >= DailyBucket ? DailyRefreshStartSpan : HourlyRefreshStartSpan;
        return Math.Max(1, (int)(window.Ticks / bucketWidth.Ticks));
    }

    /// <summary>
    /// How far back from the last materialized bucket the scan reaches: as far as the SOURCE still holds rows. Read from <see cref="RetentionPolicies"/>
    /// when the source has a policy there, else <see cref="BaselineRetentionSpan"/> (the collector-purged raw tables the baseline aggregates read).
    /// </summary>
    public static TimeSpan MaterializationHoleScanSpanFor(string source)
    {
        foreach (var (relation, dropAfter, _, _) in RetentionPolicies)
        {
            if (!string.Equals(relation, source, StringComparison.Ordinal))
            {
                continue;
            }

            if (string.Equals(dropAfter, RawRetentionInterval, StringComparison.Ordinal)) return RawRetentionSpan;
            if (string.Equals(dropAfter, HourlyRetentionInterval, StringComparison.Ordinal)) return HourlyRetentionSpan;
            if (string.Equals(dropAfter, IntervalRetentionInterval, StringComparison.Ordinal)) return IntervalRetentionSpan;
            if (string.Equals(dropAfter, IntervalDailyRetentionInterval, StringComparison.Ordinal)) return IntervalDailyRetentionSpan;
            if (string.Equals(dropAfter, BaselineRetentionInterval, StringComparison.Ordinal)) return BaselineRetentionSpan;

            throw new InvalidOperationException(
                $"{relation}'s retention horizon '{dropAfter}' has no TimeSpan twin the hole scan knows — add the pair here when a new tier is added");
        }

        return BaselineRetentionSpan;
    }

    /// <summary>
    /// The aggregate's own row filter to append to the source probe: its CREATE's <c>WHERE</c> clause between <c>WHERE</c> and <c>GROUP BY</c>, verbatim,
    /// or empty. Without it an hour of only rows the aggregate rejects (restarts on an interval-honest successor) reads as a hole on every start.
    /// </summary>
    public static string MaterializationHoleSourceFilterFor(string createSql)
    {
        ArgumentNullException.ThrowIfNull(createSql);

        var match = Regex.Match(createSql, @"\bWHERE\b(.*?)\bGROUP BY\b", RegexOptions.Singleline);
        if (!match.Success)
        {
            return string.Empty;
        }

        var clause = string.Join(" ", match.Groups[1].Value.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
        return clause.Length == 0 ? string.Empty : clause;
    }

    /// <summary>
    /// The scan for one aggregate: every bucket in <c>[$1, $2]</c> at <c>$3</c> width that the materialization hypertable holds NO row for and the source
    /// holds a row for that the aggregate's filter admits, oldest first, the order the cap consumes. Two correlated <c>EXISTS</c> probes per bucket, so
    /// cost follows the bucket count. <paramref name="materialization"/> is read directly so a real-time aggregate's un-materialized tail does not count
    /// as covered (<see cref="ResolveMaterializationAsync"/>).
    ///
    /// <para>Fences (#3933): bare <c>NOT EXISTS</c> and <c>EXISTS</c> get pulled up into joins that read the WHOLE materialization hypertable and a
    /// <c>Materialize</c> of the WHOLE source, spilling past <c>work_mem</c> (the #3905 defect in <see cref="DailySummarySql"/>). Each probe carries
    /// <c>OFFSET 0</c>, which PostgreSQL will not pull up (<c>simplify_EXISTS_query</c>), and the candidate buckets are fenced the same way.</para>
    ///
    /// <para>The source is probed first, and the materialization only for buckets the source holds rows for (#10415), so the compressed-heap scan never
    /// runs for an empty source window. The set and order are the same either way.</para>
    ///
    /// <para>The materialization probe is a range pair, not an equality (#5521). <c>m.bucket = b.bucket</c> Seq Scanned a whole uncompressed chunk for a
    /// missing bucket, because a chunk with few distinct bucket values estimates <c>bucket = $param</c> to match nearly every row and a SubPlan under
    /// <c>EXISTS</c> is costed for its first row. <c>m.bucket &gt;= b.bucket AND m.bucket &lt;= b.bucket</c> returns the same rows for a
    /// <c>timestamp</c>, and PostgreSQL falls back to its flat 0.5% default for two non-constant bounds, so the index wins and a missing bucket costs one seek.</para>
    ///
    /// <para>Not bounded by <c>server_id</c> instead (#5521): it still Seq Scanned, and listing every <c>server_id</c> costs a seek per server per chunk. The
    /// range pair alone needs no list or index check and covers the Query Store interval hourly rollup's materialization, which has no <c>server_id</c> index.</para>
    /// </summary>
    public static string MaterializationHoleScanSql(MaterializationHoleTarget target, (string Schema, string Name) materialization)
    {
        var filter = MaterializationHoleSourceFilterFor(target.CreateSql);
        var sourceFilter = filter.Length == 0 ? string.Empty : $"\n        AND   {filter}";

        return $@"
SELECT c.bucket
FROM (
    SELECT b.bucket
    FROM generate_series($1::timestamp, $2::timestamp, $3::interval) AS b(bucket)
    WHERE EXISTS (
        SELECT 1 FROM collect.{target.Source} AS s
        WHERE s.{target.SourceTimeColumn} >= b.bucket
        AND   s.{target.SourceTimeColumn} < b.bucket + $3::interval{sourceFilter}
        OFFSET 0)
    OFFSET 0
) AS c
WHERE NOT EXISTS (SELECT 1 FROM {QuoteIdentifier(materialization.Schema)}.{QuoteIdentifier(materialization.Name)} AS m WHERE m.bucket >= c.bucket AND m.bucket <= c.bucket OFFSET 0)
ORDER BY c.bucket";
    }

    /// <summary>
    /// #10563: <see cref="MaterializationHoleScanSql"/> for one server, the check a read of one server's rows makes before it trusts the rollup over
    /// <c>[$1, $2]</c> at <c>$3</c> width. A bucket is a hole when the source holds an admitted row of server <c>$4</c> and the rollup holds none of that
    /// server's. Another server's rows never decide it.
    ///
    /// <para>The store-wide scan has no server, and the raw tables index the time only after the server, so the planner reads each source probe as a bitmap
    /// over every server's rows in the hour. The server bound makes the rollup probe a range on <c>(server_id, bucket)</c> and the source probe one range.</para>
    ///
    /// <para>The rollup is probed first, since this read's buckets lie inside raw retention and nearly every one holds source rows. The fences and range pair
    /// stay for the reasons <see cref="MaterializationHoleScanSql"/> gives. The repair pass and the retention gate keep the store-wide scan.</para>
    /// </summary>
    public static string ServerMaterializationHoleScanSql(MaterializationHoleTarget target, (string Schema, string Name) materialization)
    {
        var filter = MaterializationHoleSourceFilterFor(target.CreateSql);
        var sourceFilter = filter.Length == 0 ? string.Empty : $"\n    AND   {filter}";

        return $@"
SELECT c.bucket
FROM (
    SELECT b.bucket
    FROM generate_series($1::timestamp, $2::timestamp, $3::interval) AS b(bucket)
    WHERE NOT EXISTS (SELECT 1 FROM {QuoteIdentifier(materialization.Schema)}.{QuoteIdentifier(materialization.Name)} AS m WHERE m.server_id = $4 AND m.bucket >= b.bucket AND m.bucket <= b.bucket OFFSET 0)
    OFFSET 0
) AS c
WHERE EXISTS (
    SELECT 1 FROM collect.{target.Source} AS s
    WHERE s.server_id = $4
    AND   s.{target.SourceTimeColumn} >= c.bucket
    AND   s.{target.SourceTimeColumn} < c.bucket + $3::interval{sourceFilter}
    OFFSET 0)
ORDER BY c.bucket";
    }

    /// <summary>
    /// #11213: <see cref="MaterializationHoleScanSql"/> for a read, not the repair: the same buckets in the same order, probed so a fleet-wide check stays
    /// cheap. A bucket is a hole when the rollup holds no row for it and the source holds an admitted row of some server. This is the statement
    /// <see cref="RollupHoleFreeAsync"/> runs.
    ///
    /// <para>The repair's source probe has no server and the raw tables index the time only after the server, so proving one row exists reads an hour as a
    /// bitmap over every server's entries.</para>
    ///
    /// <para>The rollup is probed first, so a healthy store never reads the source. For a missing bucket the source probe is driven from the registered
    /// servers (<c>servers</c> and <c>config.config_monitored_servers</c>), one index range per server that stops at its first admitted row. A source row of
    /// an unregistered server id is not seen: no fleet read returns it.</para>
    /// </summary>
    public static string FleetMaterializationHoleScanSql(MaterializationHoleTarget target, (string Schema, string Name) materialization)
    {
        var filter = MaterializationHoleSourceFilterFor(target.CreateSql);
        var sourceFilter = filter.Length == 0 ? string.Empty : $"\n        AND   {filter}";

        return $@"
SELECT c.bucket
FROM (
    SELECT b.bucket
    FROM generate_series($1::timestamp, $2::timestamp, $3::interval) AS b(bucket)
    WHERE NOT EXISTS (SELECT 1 FROM {QuoteIdentifier(materialization.Schema)}.{QuoteIdentifier(materialization.Name)} AS m WHERE m.bucket >= b.bucket AND m.bucket <= b.bucket OFFSET 0)
    OFFSET 0
) AS c
WHERE EXISTS (
    SELECT 1
    FROM (SELECT server_id FROM servers UNION SELECT server_id FROM config.config_monitored_servers) AS sv
    WHERE EXISTS (
        SELECT 1 FROM collect.{target.Source} AS s
        WHERE s.server_id = sv.server_id
        AND   s.{target.SourceTimeColumn} >= c.bucket
        AND   s.{target.SourceTimeColumn} < c.bucket + $3::interval{sourceFilter}
        OFFSET 0)
    OFFSET 0)
ORDER BY c.bucket";
    }

    /// <summary>
    /// ONE hole definition for a frozen-legacy/successor pair (#4301), used by <see cref="TimescaleSupport.RetentionArmSafetySql"/>: a bucket in
    /// <c>[<paramref name="fromExpr"/>, <paramref name="toExpr"/>]</c> is a hole when raw admits a row in <c>[bucket, bucket + width)</c> AND neither the
    /// legacy nor the successor has materialized it. The bounds are SQL expressions so each caller supplies its own. OFFSET 0 fenced (#3933). A bucket
    /// below raw's current floor is never a hole here and never holds the purge.
    ///
    /// <para>The repair walk does NOT share this definition: it fills the successor down to raw's own filtered floor, so it uses the successor-only
    /// <see cref="MaterializationHoleScanSql"/>.</para>
    /// </summary>
    public static string LegacySuccessorHoleExistsSql(
        string relation, string sourceTimeColumn, string sourceFilter, string legacy, string successor,
        string fromExpr, string toExpr, string bucketWidthLiteral)
        => $"EXISTS ({LegacySuccessorHoleBodySql(relation, sourceTimeColumn, sourceFilter, legacy, successor, fromExpr, toExpr, bucketWidthLiteral)})";

    /// <summary>
    /// The body <see cref="LegacySuccessorHoleExistsSql"/> wraps in <c>EXISTS(...)</c>, its own method (#4301) so a second caller can share the buckets clause.
    /// </summary>
    private static string LegacySuccessorHoleBodySql(
        string relation, string sourceTimeColumn, string sourceFilter, string legacy, string successor,
        string fromExpr, string toExpr, string bucketWidthLiteral)
    {
        ArgumentNullException.ThrowIfNull(relation);
        ArgumentNullException.ThrowIfNull(sourceTimeColumn);
        ArgumentNullException.ThrowIfNull(sourceFilter);
        ArgumentNullException.ThrowIfNull(legacy);
        ArgumentNullException.ThrowIfNull(successor);
        ArgumentNullException.ThrowIfNull(fromExpr);
        ArgumentNullException.ThrowIfNull(toExpr);
        ArgumentNullException.ThrowIfNull(bucketWidthLiteral);

        var filterClause = sourceFilter.Length == 0 ? string.Empty : $"\n        AND   {sourceFilter}";

        /* The two bucket probes are range pairs, not equalities, for the reason in MaterializationHoleScanSql's
           #5521 paragraph: an equality against the outer bucket is estimated from n_distinct, and a chunk with few
           distinct bucket values (an upgraded store's wide hourly chunks) gets a Seq Scan for a missing bucket. */
        return $@"
    SELECT hb.bucket
    FROM generate_series({fromExpr}, {toExpr}, {bucketWidthLiteral}) AS hb(bucket)
    WHERE NOT EXISTS (SELECT 1 FROM collect.{legacy} AS hl WHERE hl.bucket >= hb.bucket AND hl.bucket <= hb.bucket OFFSET 0)
    AND   NOT EXISTS (SELECT 1 FROM collect.{successor} AS hs WHERE hs.bucket >= hb.bucket AND hs.bucket <= hb.bucket OFFSET 0)
    AND   EXISTS (
              SELECT 1 FROM collect.{relation} AS hr
              WHERE hr.{sourceTimeColumn} >= hb.bucket
              AND   hr.{sourceTimeColumn} < hb.bucket + {bucketWidthLiteral}{filterClause}
              OFFSET 0)
    OFFSET 0";
    }

    /// <summary>The materialized span of one aggregate, its oldest and newest bucket, off the materialization hypertable. NULLs for an aggregate that
    /// has never materialized. With <paramref name="batchMetadata"/> (<see cref="BatchMetadataCatalogSql"/>, #11494) the endpoints come from per-chunk
    /// walks (<see cref="OldestRowSql"/>, <see cref="MaterializationNewestRowSql"/>) so a chunk whose compression order does not lead with <c>bucket</c>
    /// is not decompressed. The values equal <c>SELECT min(bucket), max(bucket)</c>.</summary>
    public static string MaterializationSpanSql((string Schema, string Name) materialization, bool batchMetadata)
        => batchMetadata
            ? $"SELECT {MaterializationOldestRowSql(materialization, batchMetadata: true)}, {MaterializationNewestRowSql(materialization, batchMetadata: true)}"
            : $"SELECT min(bucket), max(bucket) FROM {MaterializationQualifiedName(materialization)}";

    /// <summary>The oldest bucket of one aggregate's materialization hypertable, for the passes that read only the floor (#11494):
    /// the walk with <paramref name="batchMetadata"/>, the plain <c>min</c> without it. NULL when it holds no row.</summary>
    public static string MaterializationFloorSql((string Schema, string Name) materialization, bool batchMetadata)
        => batchMetadata
            ? $"SELECT {MaterializationOldestRowSql(materialization, batchMetadata: true)}"
            : $"SELECT min(bucket) FROM {MaterializationQualifiedName(materialization)}";

    /// <summary>The materialized span of one aggregate (<see cref="MaterializationSpanSql"/>), the oldest and the newest bucket,
    /// each null when the materialization holds no row.</summary>
    internal static async Task<(DateTime? Oldest, DateTime? Newest)> ReadMaterializationSpanAsync(
        NpgsqlConnection connection, (string Schema, string Name) materialization, CancellationToken cancellationToken)
    {
        var batchMetadata = await BatchMetadataAvailableAsync(connection, cancellationToken);
        using var span = new NpgsqlCommand(MaterializationSpanSql(materialization, batchMetadata), connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await span.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return (reader.IsDBNull(0) ? null : reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }

    /// <summary>The oldest bucket of one aggregate's materialization hypertable (<see cref="MaterializationFloorSql"/>), null when it
    /// holds no row.</summary>
    internal static async Task<DateTime?> ReadMaterializationFloorAsync(
        NpgsqlConnection connection, (string Schema, string Name) materialization, CancellationToken cancellationToken)
    {
        var batchMetadata = await BatchMetadataAvailableAsync(connection, cancellationToken);
        using var floor = new NpgsqlCommand(MaterializationFloorSql(materialization, batchMetadata), connection) { CommandTimeout = SetupTimeoutSeconds };
        return await floor.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>
    /// Runs of consecutive hole buckets folded into half-open ranges <c>[Start, End)</c>, oldest first, one refresh call per run. Pure. A bucket not exactly
    /// one <paramref name="bucketWidth"/> after the previous one starts a new range, so a covered bucket between two holes is not re-materialized.
    /// </summary>
    public static IReadOnlyList<(DateTime Start, DateTime End)> MergeContiguousBuckets(IEnumerable<DateTime> buckets, TimeSpan bucketWidth)
    {
        ArgumentNullException.ThrowIfNull(buckets);
        if (bucketWidth <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(bucketWidth), bucketWidth, "a bucket has a positive width");
        }

        var ranges = new List<(DateTime Start, DateTime End)>();
        foreach (var bucket in buckets.OrderBy(b => b))
        {
            if (ranges.Count > 0 && ranges[^1].End == bucket)
            {
                ranges[^1] = (ranges[^1].Start, bucket + bucketWidth);
                continue;
            }

            ranges.Add((bucket, bucket + bucketWidth));
        }

        return ranges;
    }

    /// <summary>
    /// The cap applied to the merged ranges: up to <paramref name="capBuckets"/> buckets in total are repaired this start and the rest are reported and left.
    /// A range that straddles the cap is split at it. Pure.
    ///
    /// <para>Oldest-first (<paramref name="newestFirst"/> <c>false</c>) splits a straddler at its NEWER edge, safe for the ordinary window above the floor.
    /// Newest-first (#4186) splits at its OLDER edge so the kept portion stays adjacent to what is materialized: the seam window's floor is a bare
    /// <c>min(bucket)</c> with no contiguity check, so only a gapless top-down descent keeps every unrepaired row inside the gate's probe window.</para>
    /// </summary>
    public static (IReadOnlyList<(DateTime Start, DateTime End)> Repair, IReadOnlyList<(DateTime Start, DateTime End)> Deferred) CapMaterializationHoleRepairs(
        IReadOnlyList<(DateTime Start, DateTime End)> ranges, int capBuckets, TimeSpan bucketWidth, bool newestFirst = false)
    {
        ArgumentNullException.ThrowIfNull(ranges);
        if (capBuckets <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capBuckets), capBuckets, "the cap is at least one bucket");
        }

        var repair = new List<(DateTime Start, DateTime End)>();
        var deferred = new List<(DateTime Start, DateTime End)>();
        var remaining = capBuckets;

        var ordered = newestFirst ? ranges.OrderByDescending(r => r.Start) : ranges.OrderBy(r => r.Start);
        foreach (var range in ordered)
        {
            var width = (int)((range.End - range.Start).Ticks / bucketWidth.Ticks);
            if (remaining <= 0)
            {
                deferred.Add(range);
                continue;
            }

            if (width <= remaining)
            {
                repair.Add(range);
                remaining -= width;
                continue;
            }

            if (newestFirst)
            {
                var newestSplit = range.End - TimeSpan.FromTicks(bucketWidth.Ticks * remaining);
                repair.Add((newestSplit, range.End));
                deferred.Add((range.Start, newestSplit));
                remaining = 0;
                continue;
            }

            var split = range.Start + TimeSpan.FromTicks(bucketWidth.Ticks * remaining);
            repair.Add((range.Start, split));
            deferred.Add((split, range.End));
            remaining = 0;
        }

        return (repair, deferred);
    }

    /// <summary>
    /// The scan window(s) for one aggregate this start, from its <paramref name="floor"/> and <paramref name="ceiling"/>, the horizon
    /// <see cref="MaterializationHoleScanSpanFor"/> computes, and the seam bound (<paramref name="seamFloor"/>, equal to <paramref name="floor"/> when
    /// there is no frozen legacy or raw's filtered floor does not reach past it). Pure.
    ///
    /// <para>Two windows (#4186): clamping the seam by the horizon drops the rest of a seam longer than the horizon, so the gate's seam probe keeps finding
    /// unrepaired rows and the raw purge never releases. The horizon skips rows raw retention purged, but an outage leaves the seam empty, not purged, and an
    /// empty span costs one cheap index range per bucket. So the seam gets its own window <c>[seamFloor, floor)</c> in full, and the ordinary window stays
    /// <c>[max(floor, horizon), ceiling]</c>.</para>
    ///
    /// <para>The seam reaches raw's own filtered floor (#4301) because <c>RollupCoverage.StitchedRelationSql</c> needs contiguity upward from the successor's floor.</para>
    /// </summary>
    public static IReadOnlyList<(DateTime From, DateTime To)> MaterializationHoleScanWindows(
        DateTime floor, DateTime ceiling, DateTime horizon, DateTime seamFloor, TimeSpan bucketWidth)
    {
        if (bucketWidth <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(bucketWidth), bucketWidth, "a bucket has a positive width");
        }

        var windows = new List<(DateTime From, DateTime To)>();

        if (seamFloor < floor)
        {
            var seamTo = floor - bucketWidth;
            if (seamFloor <= seamTo)
            {
                windows.Add((seamFloor, seamTo));
            }
        }

        var ordinaryFrom = floor > horizon ? floor : horizon;
        if (ordinaryFrom <= ceiling)
        {
            windows.Add((ordinaryFrom, ceiling));
        }

        return windows;
    }

    /// <summary>
    /// What one start's pass did: the tally the worker's one summary line reports (#3756) and the live test asserts.
    ///
    /// <para><see cref="AggregatesScanned"/> were probed and <see cref="AggregatesSkipped"/> had a reason not to be (not a continuous aggregate here, never
    /// materialized, or, absent a seam, a span entirely below the source's horizon). <see cref="HolesFound"/> counts contiguous hole RANGES before the cap
    /// and <see cref="BucketsFound"/> the buckets they span, so <c>BucketsFound == BucketsRepaired + BucketsDeferred</c>, while
    /// <c>HolesRepaired + HolesDeferred</c> exceeds <c>HolesFound</c> by one per range the cap split (<see cref="CapMaterializationHoleRepairs"/>).
    /// <see cref="HolesRemaining"/> is buckets still holes after both refresh paths. <see cref="Failures"/> counts isolated scan or repair throws plus
    /// (#10663) off-grid aggregates whose chunk width could not be set. <see cref="HolesForced"/> are holes only the forced refresh closed.
    /// <see cref="Elapsed"/> is the pass's own wall clock.</para>
    ///
    /// <para><see cref="DailyBucketsChained"/> (#4300, #4716) is the DAYS of a dependent daily a closed repair range was also refreshed over: the seam
    /// chase's days plus the days a closed hourly range invalidated in a daily that already held them, plus dailies chained behind those. A day both reach
    /// counts once (<see cref="ChaseRangesAfterRefresh"/>). A failed daily refresh and a day whose hourly still holds a hole are not counted.</para>
    /// </summary>
    public sealed record MaterializationHoleRepairSummary(
        int AggregatesScanned, int AggregatesSkipped, int HolesFound, int BucketsFound, int HolesRepaired, int BucketsRepaired, int HolesDeferred, int BucketsDeferred, int HolesRemaining, int Failures, int HolesForced, TimeSpan Elapsed, int DailyBucketsChained = 0);

    /// <summary>
    /// THE PASS: scan every registered continuous aggregate for holes and close each with one forced, targeted refresh, oldest first, up to the cap.
    /// <paramref name="utcNow"/> is the service clock, the horizon anchor, bound as a parameter and never written as <c>now()</c> in store SQL
    /// (<see cref="BaselineBackfillProbeSql(string, string)"/>). It only returns the tally, since the summary line is the caller's (#3756).
    /// A store without the extension, or an aggregate that is a plain fallback view, is skipped with a Debug line.
    /// </summary>
    public static Task<MaterializationHoleRepairSummary> RepairMaterializationHolesAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken,
        NpgsqlDataSource? dataSource = null)
        => RepairMaterializationTargetsAsync(connection, logger, utcNow, MaterializationHoleTargets, seamOnly: false, cancellationToken, dataSource);

    /// <summary>
    /// #4300: the SEAM-ONLY repair the hourly Periodic pass runs (<c>DarlingWorker.ReevaluateRetentionPoliciesAsync</c>), so a seam an outage opened across
    /// the upgrade closes within the hour. It runs the per-target body of <see cref="RepairMaterializationHolesAsync"/> for targets with a frozen legacy
    /// (<see cref="LegacyOf"/> non-null), seam window alone. A target with only an interior hole, or a closed seam, is skipped, since the retention
    /// sweep's coverage read covers its ordinary window.
    /// </summary>
    public static Task<MaterializationHoleRepairSummary> RepairMaterializationSeamsAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken,
        NpgsqlDataSource? dataSource = null)
    {
        var legacyPaired = MaterializationHoleTargets.Where(t => LegacyOf(t.View) is not null).ToList();
        return RepairMaterializationTargetsAsync(connection, logger, utcNow, legacyPaired, seamOnly: true, cancellationToken, dataSource);
    }

    /// <summary>
    /// The per-target walk shared by <see cref="RepairMaterializationHolesAsync"/> and <see cref="RepairMaterializationSeamsAsync"/>, so the seam-only path
    /// cannot drift from the start path. <paramref name="seamOnly"/> restricts each scan to its seam window and skips a target with no seam left.
    /// </summary>
    private static async Task<MaterializationHoleRepairSummary> RepairMaterializationTargetsAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, IReadOnlyList<MaterializationHoleTarget> targets, bool seamOnly, CancellationToken cancellationToken,
        NpgsqlDataSource? dataSource = null)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        /* #3756: the pass times itself from here, so the summary's Elapsed is the scan's own cost — detect,
           probes, refreshes — and not whatever the caller did to get a connection. */
        var passClock = Stopwatch.StartNew();

        var scanned = 0;
        var skipped = 0;
        var holesFound = 0;
        var bucketsFound = 0;
        var holesRepaired = 0;
        var bucketsRepaired = 0;
        var holesDeferred = 0;
        var bucketsDeferred = 0;
        var holesRemaining = 0;
        var failures = 0;

        var holesForced = 0;
        var dailyBucketsChained = 0;

        if (!await DetectAsync(connection, cancellationToken))
        {
            logger?.LogDebug("Materialization-hole repair (#3653): no TimescaleDB on this store, nothing to scan.");
            return new MaterializationHoleRepairSummary(0, targets.Count, 0, 0, 0, 0, 0, 0, 0, 0, 0, passClock.Elapsed);
        }

        /* #10227: a store at the legacy Query Store hourly's freeze point does not repair it. Refreshing a frozen rollup is the one
           thing its freeze forbids, and the buckets it never took after the freeze are not holes anyone waits on. A store that could
           not be measured does not repair it either: the next pass reads the store again. */
        if (targets.Any(t => IsLegacyQueryStoreHourly(t.View)))
        {
            targets = HoleWalkTargetsFor(await ReadLegacyQueryStoreHourlyFreezeAsync(connection, utcNow, cancellationToken), targets);
        }

        var disclosure = new RefreshDisclosure(message => logger?.LogWarning(
            "Materialization-hole repair (#3653): {Message}", message));

        foreach (var target in targets)
        {
            try
            {
                var materialization = await ResolveMaterializationAsync(connection, target.View, cancellationToken);
                if (materialization is null)
                {
                    skipped++;
                    logger?.LogDebug("Materialization-hole repair (#3653): {View} is not a continuous aggregate on this store — skipped.", target.View);
                    continue;
                }

                var (floor, ceiling) = await ReadMaterializationSpanAsync(connection, materialization.Value, cancellationToken);

                if (floor is null || ceiling is null)
                {
                    skipped++;
                    logger?.LogDebug("Materialization-hole repair (#3653): {View} has materialized nothing yet — the backfill's case, not a hole.", target.View);
                    continue;
                }

                /* #4186 seam fix, lowered by #4301's ruling ("fill the successor CONTIGUOUSLY DOWNWARD"):
                   a successor whose legacy is frozen (LegacyOf, non-null only for the three
                   SupersededHourlyRollups successors and the two io hourlies, whose legacy is their frozen
                   interval hourly, #10226) can hold an un-materialized span BELOW its own floor —
                   not only the seam an outage opens between the legacy's last bucket and the successor's
                   first refresh, but any hole INSIDE the legacy's own frozen span from an outage that predates
                   this store's freeze (see this class's doc, and RetentionArmSafetySql's, for the full shape).
                   A hole is defined as a gap INSIDE the materialized span, so scanning from the successor's own
                   floor never reaches either one. Extend the lower bound down to raw's own filtered floor —
                   the successor's admitted source floor, the SAME bound RetentionArmSafetySql's stitch probes
                   from — whenever that reaches further back than the successor's own floor; below it raw
                   admits no row, so no hole can exist there and the walk has nothing left to fill (this is the
                   contiguous-downward fill: RollupCoverage.StitchedRelationSql splits its read at the
                   successor's floor, so every row below it must already be a successor bucket once this
                   converges). min() is a no-op once the successor's floor overtakes raw's floor on its own, so
                   this converges to plain floor scanning as the successor accumulates history. A raw table
                   with nothing admitted (min is NULL) leaves the floor untouched. */
                var seamFloor = floor.Value;
                var legacy = LegacyOf(target.View);
                if (legacy is not null)
                {
                    var sourceFilter = MaterializationHoleSourceFilterFor(target.CreateSql);
                    var sourceWhere = sourceFilter.Length == 0 ? string.Empty : $" WHERE {sourceFilter}";
                    using var rawFilteredFloor = new NpgsqlCommand($"SELECT min({target.SourceTimeColumn}) FROM collect.{target.Source}{sourceWhere}", connection) { CommandTimeout = SetupTimeoutSeconds };
                    if (await rawFilteredFloor.ExecuteScalarAsync(cancellationToken) is DateTime rawFloor)
                    {
                        var seamBound = AlignDown(rawFloor, target.BucketWidth);
                        if (seamBound < seamFloor)
                        {
                            seamFloor = seamBound;
                        }
                    }
                }

                if (seamOnly && seamFloor >= floor.Value)
                {
                    /* #4300: this target's seam is already closed (or it never had one this pass) — the
                       hourly seam-only repair has nothing to do for it, and skips WITHOUT the ordinary
                       window's horizon probe below (RawFloorHorizonAsync/MaterializationHoleScanSpanFor):
                       the retention sweep's own coverage read is what judges the ordinary window; this pass
                       only exists to close the seam.

                       #4300 catch-up: BEFORE skipping, ask whether the successor DAILY has already
                       caught up to where THIS hourly's own floor now reaches. A closed seam here means the
                       normal chase (ChainDailyAsync, run right after a seam range closes below) already had
                       its one chance to run for whatever repaired the hourly to this floor — if that chase
                       threw (caught inside it, logged at Warning, returns 0) or was cut off mid-flight by the
                       seam's own 2-minute budget (the OperationCanceledException propagates past this method
                       entirely, so nothing here ever ran), the hourly floor still moved but the daily never
                       heard about it, and no LATER pass would ever ask again — every later pass sees the same
                       already-closed seam and skips here exactly as this one is about to. This check is the
                       retention hold's own condition re-asked directly (does the daily's floor already reach
                       back to the hourly's?) rather than a record of any one failure mode, so it heals a
                       thrown chase, a cancelled one, or a chase that simply never got the chance to run, all
                       the same way, on the very next pass. Legacy-paired targets only (checked by the caller
                       above via LegacyOf); a target with no successor daily returns 0 immediately. */
                    dailyBucketsChained += await CatchUpDailyChaseAsync(floor.Value);
                    skipped++;
                    continue;
                }

                /* #4299: for a raw-sourced target the old time horizon (utcNow - MaterializationHoleScanSpanFor)
                   assumed raw purges on ITS OWN schedule, so nothing older than that span could still be sitting
                   in raw unrepaired. The service-triggered purge stops scheduling the three raw jobs at all —
                   raw now purges only when the service's own trigger fires — so raw can hold rows far older than that span
                   while the trigger has not yet run, and the old clamp would leave a hole below it unscanned
                   indefinitely. For raw-sourced targets the lower bound is instead the RAW FLOOR actually still
                   present (min(SourceTimeColumn) in the source table itself), so the scan reaches every bucket
                   raw genuinely still holds; a raw table with nothing in it yet (fresh install) falls back to the
                   old time horizon, which is harmless there since there is nothing to scan either way.

                   #4300: seamOnly skips this probe and clamps the horizon ABOVE the ceiling instead, so
                   MaterializationHoleScanWindows below never emits the ordinary window — the seam-only pass
                   spends nothing on the ordinary window's own horizon, which is the retention sweep's business,
                   not this repair's. */
                var horizon = seamOnly
                    ? ceiling.Value + target.BucketWidth
                    : IsRawSourced(target.Source)
                        ? await RawFloorHorizonAsync(connection, target, utcNow, cancellationToken)
                        : AlignDown(utcNow - MaterializationHoleScanSpanFor(target.Source), target.BucketWidth);
                var windows = MaterializationHoleScanWindows(floor.Value, ceiling.Value, horizon, seamFloor, target.BucketWidth);
                if (windows.Count == 0)
                {
                    skipped++;
                    continue;
                }

                scanned++;

                /* #4186 round-3 H1: the seam window's holes are scanned, capped and walked SEPARATELY from
                   the ordinary window's, never merged into one oldest-first pass. windows[0] is the seam
                   window whenever one exists — MaterializationHoleScanWindows always emits it first, and it
                   exists exactly when seamFloor < floor (both bucket-aligned, so that comparison alone
                   decides it; see that method for why). An interior (ordinary) repair can never move the
                   successor's floor (s.mn) — it only fills a gap strictly above an already-materialized
                   bucket — so oldest-first there is exactly as safe as it always was. A SEAM repair is
                   different: s.mn is a bare min(bucket) with no contiguity check behind it, so materializing
                   the OLDEST seam buckets first (the bug) can drop the floor straight to the seam's bottom
                   while newer seam buckets in between are still holes, and RetentionArmSafetySql's probe —
                   bounded above by s.mn — stops looking there. Walking the seam from the TOP (the buckets
                   next to s.mn) and stopping at the first range that fails keeps the descent gapless: the
                   floor only ever retreats into ground this pass already covered, so every unrepaired seam
                   row stays inside the probe window — the property RollupBackfill.cs:39-44 states for its own
                   newest-first slices. */
                var isSeamWindow = seamFloor < floor.Value;
                var seamWindow = isSeamWindow ? windows[0] : ((DateTime From, DateTime To)?)null;
                var ordinaryWindows = isSeamWindow ? windows.Skip(1) : windows;

                var seamHoles = seamWindow is { } sw
                    ? await ScanHolesAsync(connection, target, materialization.Value, sw.From, sw.To, cancellationToken)
                    : new List<DateTime>();

                var ordinaryHoles = new List<DateTime>();
                foreach (var (from, to) in ordinaryWindows)
                {
                    ordinaryHoles.AddRange(await ScanHolesAsync(connection, target, materialization.Value, from, to, cancellationToken));
                }

                if (seamHoles.Count == 0 && ordinaryHoles.Count == 0)
                {
                    continue;
                }

                /* #10634, #10663: a repair's refresh can create chunks of an off-grid aggregate (the CPU hourly rollups) at TimescaleDB's
                   default width when the ensure sweep's width step failed for it, so the width is set first. It runs only for a target with
                   holes to repair, and nothing happens when the width is set or the view is not off the grid. A width that cannot be set
                   repairs nothing for this target and counts as a failure: the pass then leaves the repair epoch unstamped, so the Periodic
                   pass relaunches the repair while the hole stands (a stamped epoch would leave it to the next start). Its holes are not
                   counted as found, like a target whose scan threw, so found stays repaired plus deferred. */
                if (!await TryEnsureOffGridWidthBeforeFirstWriteAsync(connection, logger, target.View, "the hole repair", "the next repair retries", cancellationToken))
                {
                    failures++;
                    continue;
                }

                var seamRanges = MergeContiguousBuckets(seamHoles, target.BucketWidth);
                var ordinaryRanges = MergeContiguousBuckets(ordinaryHoles, target.BucketWidth);

                /* #3756: found is counted as the scan saw it — contiguous ranges and the buckets they span — BEFORE
                   the cap decides what this start repairs and what it leaves, so the summary can say "found"
                   independently of "repaired" and "deferred" (the record's summary states the arithmetic). */
                holesFound += seamRanges.Count + ordinaryRanges.Count;
                bucketsFound += seamHoles.Count + ordinaryHoles.Count;

                /* One shared cap per aggregate, same total as before this fix — the seam spends from it FIRST,
                   newest end down, and whatever it leaves is what the ordinary window (oldest-first, as
                   always) has this start. That keeps "a start never re-materializes more for one aggregate
                   than an ordinary policy run does" true with the seam in the mix, not only without it. */
                var cap = MaterializationHoleRepairCapBuckets(target.BucketWidth);
                var (seamRepair, seamDeferred) = CapMaterializationHoleRepairs(seamRanges, cap, target.BucketWidth, newestFirst: true);
                var seamBucketsTaken = seamRepair.Sum(r => (int)((r.End - r.Start).Ticks / target.BucketWidth.Ticks));
                var ordinaryCap = cap - seamBucketsTaken;

                IReadOnlyList<(DateTime Start, DateTime End)> ordinaryRepair;
                IReadOnlyList<(DateTime Start, DateTime End)> ordinaryDeferred;
                if (ordinaryCap > 0)
                {
                    (ordinaryRepair, ordinaryDeferred) = CapMaterializationHoleRepairs(ordinaryRanges, ordinaryCap, target.BucketWidth);
                }
                else
                {
                    ordinaryRepair = Array.Empty<(DateTime Start, DateTime End)>();
                    ordinaryDeferred = ordinaryRanges;
                }

                /* One range's plain-then-forced repair, shared by the seam and ordinary walks below. Returns
                   the holes still standing in [start, lastBucket] after both attempts, and (#4716) the
                   (daily, day) pairs its dependent-daily refresh refreshed — empty unless the range closed —
                   which the seam walk hands to the older successor-daily chase so it skips them. */
                async Task<(int Remaining, IReadOnlyList<(string Daily, DateTime Day)> Refreshed)> RepairRangeAsync(DateTime start, DateTime end)
                {
                    /* #10692: the Query Store corrected daily's refresh floor moved the range's start to or past its end, so nothing was
                       refreshed. The range is not repaired and not remaining: it is deferred, the way a range the cap leaves is, and the
                       next pass judges it again. It is not escalated to a forced refresh, which the same floor would skip, so a pass
                       makes one attempt and stops. The hole stands, so a seam walk reads it as remaining and goes no further down. */
                    (int Remaining, IReadOnlyList<(string Daily, DateTime Day)> Refreshed) DeferFloorSkippedRange(string skipReason)
                    {
                        var skippedBuckets = (int)((end - start).Ticks / target.BucketWidth.Ticks);
                        holesDeferred++;
                        bucketsDeferred += skippedBuckets;
                        logger?.LogInformation(
                            "Materialization-hole repair (#10692): {View} has {Buckets} bucket(s) of hole in [{Start}, {End}) that cannot be refreshed because {Reason}, so nothing was refreshed and the range is not counted as repaired.",
                            target.View, skippedBuckets, start.ToString("O", CultureInfo.InvariantCulture), end.ToString("O", CultureInfo.InvariantCulture), skipReason);
                        return (skippedBuckets, Array.Empty<(string Daily, DateTime Day)>());
                    }

                    var buckets = (int)((end - start).Ticks / target.BucketWidth.Ticks);
                    var lastBucket = end - target.BucketWidth;
                    var stopwatch = Stopwatch.StartNew();
                    IReadOnlyList<(string Daily, DateTime Day)> refreshed = Array.Empty<(string Daily, DateTime Day)>();

                    /* Plain first: on the outage shape this IS the repair (measured on 2.28.1 — see the type
                       summary), and it runs on every TimescaleDB version. */
                    var plain = await RollupBackfill.RunSliceResultAsync(connection, target.View, start, end, disclosure, cancellationToken, dataSource: dataSource);
                    if (plain.Skipped)
                    {
                        return DeferFloorSkippedRange(plain.SkipReason);
                    }

                    var remaining = (await ScanHolesAsync(connection, target, materialization.Value, start, lastBucket, cancellationToken)).Count;
                    var forced = false;

                    if (remaining > 0)
                    {
                        /* A hole the plain refresh left has no invalidation behind it; the forced refresh
                           re-batches every bucket in the range regardless. Escalation on a MEASURED remainder,
                           the backfill's rule, never speculative. */
                        forced = true;
                        var repair = await RollupBackfill.RepairResultAsync(connection, target.View, start, end, disclosure, cancellationToken, dataSource);
                        if (repair.Skipped)
                        {
                            return DeferFloorSkippedRange(repair.SkipReason);
                        }

                        /* #10692: counted once the forced refresh ran, so a forced repair the floor skipped is not counted as forced. */
                        holesForced++;
                        remaining = (await ScanHolesAsync(connection, target, materialization.Value, start, lastBucket, cancellationToken)).Count;
                    }

                    stopwatch.Stop();
                    holesRepaired++;
                    bucketsRepaired += buckets;
                    holesRemaining += remaining;

                    if (remaining == 0)
                    {
                        logger?.LogInformation(
                            "Materialization-hole repair (#3653): {View} had {Buckets} bucket(s) in [{Start}, {End}) that the source held rows for and the aggregate had never materialized — {Path} over exactly those bounds closed it in {Seconds:F1}s.",
                            target.View, buckets, start.ToString("O", CultureInfo.InvariantCulture), end.ToString("O", CultureInfo.InvariantCulture),
                            forced ? "a plain refresh left it standing (no invalidation behind it) and one forced refresh" : "one refresh",
                            stopwatch.Elapsed.TotalSeconds);

                        /* #4716: the closed range invalidated the day above it in every dependent daily that already
                           holds a bucket for that day. Runs for the seam loop AND the ordinary loop (both call this),
                           only once the range is whole (a range with holes standing is not ready to back a day), and
                           is failure-isolated inside: it never fails the hourly repair. */
                        refreshed = await RefreshDependentDailiesAsync(
                            connection, logger, disclosure, target.View, CompleteDaysTouched(start, end, utcNow), cancellationToken, dataSource);
                        dailyBucketsChained += refreshed.Count;
                    }
                    else
                    {
                        logger?.LogWarning(
                            "Materialization-hole repair (#3653): {View} still shows {Remaining} of {Buckets} bucket(s) in [{Start}, {End}) as holes after a plain and a forced refresh ({Seconds:F1}s) — the source has rows there that the refresh produced no output for; the aggregate's own filter and the scan's copy of it may have diverged, or the refresh was cut short. Re-judged on a later run.",
                            target.View, remaining, buckets, start.ToString("O", CultureInfo.InvariantCulture), end.ToString("O", CultureInfo.InvariantCulture), stopwatch.Elapsed.TotalSeconds);
                    }

                    return (remaining, refreshed);
                }

                /* #4300: after a seam range closes, chase the dependent successor DAILY over the same
                   ground, ALIGNED OUT to whole days, but ONLY the part older than the daily's own 4-day
                   refresh window (DailyRefreshStartSpan) — a day inside that window is the daily policy's own
                   business and this never duplicates it. Exists because the seam repair can fill a successor
                   HOURLY back 5+ days across a long outage, and those days are below the successor DAILY's
                   floor and its own policy window, so the daily never reaches them on its own — and the
                   hourly's 90-day retention is armed only through its successor daily's coverage
                   (RequireSuccessorDailyOf), so an unchased gap holds that retention open indefinitely even
                   though the hourly itself lost no row. Runs ONLY for a seam range (never the ordinary
                   window): an ordinary interior repair sits strictly above the floor and is never the shape
                   this exists for. Bounded to MaterializationHoleRepairCapBuckets(DailyBucket) days per pass
                   (the daily tier's own cap, so this never re-materializes more of the daily per pass than an
                   ordinary daily policy run would) and failure-isolated: a throw here is caught, logged at
                   Warning, and never fails the hourly repair whose range just closed — the days left uncounted
                   here are simply re-judged by a later pass, exactly like a deferred hole. */
                async Task<int> RunDailyChaseAsync(string successorDaily, DateTime chainStart, DateTime chainEnd, DateTime logStart, DateTime logEnd, string reason)
                {
                    /* The daily is hierarchical from THIS hourly, so a day this chase would refresh must not
                       still hold an unmaterialized hourly bucket underneath it — a partial day reads Covered
                       (min/max, no contiguity check) exactly like a whole one, and once that happens nothing
                       ever refreshes it again: the day is below the daily's own 4-day policy window, so the
                       ordinary daily walk never re-visits it, and the hourly hole scan only ever runs on the
                       hourly, not on what the daily rolled up from it. Scan the HOURLY over the same bounds
                       the chase is about to hand the daily, reusing the materialization this pass already
                       resolved for target — a hole anywhere in that range means the hourly is not ready yet,
                       so this defers the whole chase rather than refreshing a day the hourly cannot back. */
                    var hourlyHoles = await ScanHolesAsync(connection, target, materialization.Value, chainStart, chainEnd - target.BucketWidth, cancellationToken);
                    if (hourlyHoles.Count > 0)
                    {
                        logger?.LogInformation(
                            "Materialization-hole repair (#4300): the successor daily {Daily} waits: the hourly {View} still has {Holes} unmaterialized bucket(s) in [{Start}, {End}) from its {Reason} — a later pass re-judges.",
                            successorDaily, target.View, hourlyHoles.Count, logStart.ToString("O", CultureInfo.InvariantCulture), logEnd.ToString("O", CultureInfo.InvariantCulture), reason);
                        return 0;
                    }

                    var chase = await RollupBackfill.RunSliceResultAsync(connection, successorDaily, chainStart, chainEnd, disclosure, cancellationToken, dataSource: dataSource);

                    var dailyMaterialization = await ResolveMaterializationAsync(connection, successorDaily, cancellationToken);
                    if (dailyMaterialization is not null)
                    {
                        var dailyTarget = MaterializationHoleTargets.FirstOrDefault(t => string.Equals(t.View, successorDaily, StringComparison.Ordinal));
                        var dailyRemaining = dailyTarget.View is null
                            ? 0
                            : (await ScanHolesAsync(connection, dailyTarget, dailyMaterialization.Value, chainStart, chainEnd - DailyBucket, cancellationToken)).Count;
                        if (dailyRemaining > 0)
                        {
                            chase = await RollupBackfill.RepairResultAsync(connection, successorDaily, chainStart, chainEnd, disclosure, cancellationToken, dataSource);
                        }
                    }

                    if (chase.Skipped)
                    {
                        /* #10720: the daily's refresh floor left the range out, so the chase ran nothing: it is not logged as chained, it adds
                           no day to the pass's count, and the hourly's retention stays held until a refresh that can run reaches those days. */
                        logger?.LogInformation(
                            "Materialization-hole repair (#4300): the successor daily {Daily} was not refreshed over [{Start}, {End}) from {View}'s {Reason} because {Skip}.",
                            successorDaily, logStart.ToString("O", CultureInfo.InvariantCulture), logEnd.ToString("O", CultureInfo.InvariantCulture), target.View, reason,
                            chase.SkipReason);
                        return 0;
                    }

                    /* #10720: a floor that moved the start up (the part below it was left as it is) leaves fewer days than the range holds. */
                    var chasedFrom = chase.RefreshedFrom is DateTime ranFrom && ranFrom > chainStart ? ranFrom : chainStart;
                    /* #10804 review: a day the refresh left alone (the day-grain daily's partial days, #10720, #10775) is not a day it refreshed,
                       including one in the middle that the older part ran around. */
                    var days = (int)((chainEnd - chasedFrom).Ticks / DailyBucket.Ticks)
                        - chase.LeftAloneDays.Count(day => day >= chasedFrom && day < chainEnd);
                    logger?.LogInformation(
                        "Materialization-hole repair (#4300): {View}'s {Reason} chained its successor daily {Daily} over {Days} day(s) in [{Start}, {End}), keeping the hourly's own 90-day retention from being held on days its daily would not otherwise reach yet.",
                        target.View, reason, successorDaily, days, logStart.ToString("O", CultureInfo.InvariantCulture), logEnd.ToString("O", CultureInfo.InvariantCulture));
                    return days;
                }

                /* #4716: refreshedByRange is what the closed range's own dependent-daily refresh (RepairRangeAsync)
                   already refreshed. That refresh force-refreshes every complete day the successor daily holds a
                   bucket for, and this chase used to refresh the same days a second time and count them twice, so
                   it chases only the days ChaseRangesAfterRefresh leaves (the ones the daily holds no bucket for
                   yet, which is what this chase is for), one contiguous range at a time. The days already chased
                   stay counted if a later range throws. */
                async Task<int> ChainDailyAsync(DateTime seamStart, DateTime seamEnd, IReadOnlyList<(string Daily, DateTime Day)> refreshedByRange)
                {
                    var successorDaily = SuccessorDailyOf(target.View);
                    if (successorDaily is null)
                    {
                        return 0;
                    }

                    var chasedDays = 0;
                    try
                    {
                        var dailyPolicyWindowStart = utcNow - DailyRefreshStartSpan;
                        var chained = ChainedDailyRange(seamStart, seamEnd, dailyPolicyWindowStart, MaterializationHoleRepairCapBuckets(DailyBucket));
                        if (chained is null)
                        {
                            return 0;
                        }

                        foreach (var (chainStart, chainEnd) in ChaseRangesAfterRefresh(chained.Value, successorDaily, refreshedByRange))
                        {
                            chasedDays += await RunDailyChaseAsync(successorDaily, chainStart, chainEnd, chainStart, chainEnd, "repaired seam range");
                        }

                        return chasedDays;
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        logger?.LogWarning(
                            "Materialization-hole repair (#4300): could not chase {View}'s successor daily over its just-repaired seam range [{Start}, {End}) this run — re-judged on a later run: {Message}",
                            target.View, seamStart.ToString("O", CultureInfo.InvariantCulture), seamEnd.ToString("O", CultureInfo.InvariantCulture), ex.Message);
                        return chasedDays;
                    }
                }

                /* #4300 catch-up: re-asks the SAME question ChainDailyAsync answers right after a seam
                   range closes — does the successor daily's own floor already reach back to where this
                   hourly's floor now sits? — but from the seam-already-closed skip, which every LATER pass
                   takes once the hourly floor has moved and the seam has nothing left to close. Runs on every
                   seamOnly pass a legacy-paired target's seam is closed, so it is exactly the retention hold's
                   own condition: whatever left the daily behind (a thrown chase, one cut short by the seam's
                   2-minute budget, or a chase that never got the chance to run at all across a service
                   restart) is healed here the same way, on the very next pass, with no separate bookkeeping of
                   which cause it was. */
                async Task<int> CatchUpDailyChaseAsync(DateTime hourlyFloor)
                {
                    var successorDaily = SuccessorDailyOf(target.View);
                    if (successorDaily is null)
                    {
                        return 0;
                    }

                    try
                    {
                        var dailyMaterialization = await ResolveMaterializationAsync(connection, successorDaily, cancellationToken);
                        if (dailyMaterialization is null)
                        {
                            return 0;
                        }

                        var dailyFloor = await ReadMaterializationFloorAsync(connection, dailyMaterialization.Value, cancellationToken);

                        /* A daily that has materialized nothing yet is the plain backfill's case (its own
                           first refresh has not landed), not this catch-up's business — the ordinary daily
                           policy or the backfill runbook owns that, not a seam-adjacent chase keyed on a
                           successor floor that does not exist yet. */
                        if (dailyFloor is null)
                        {
                            return 0;
                        }

                        var dailyPolicyWindowStart = utcNow - DailyRefreshStartSpan;
                        var chained = ChainedDailyRange(hourlyFloor, dailyFloor.Value, dailyPolicyWindowStart, MaterializationHoleRepairCapBuckets(DailyBucket));
                        if (chained is null)
                        {
                            return 0;
                        }

                        var (chainStart, chainEnd) = chained.Value;
                        return await RunDailyChaseAsync(successorDaily, chainStart, chainEnd, chainStart, chainEnd, "seam-already-closed catch-up");
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        logger?.LogWarning(
                            "Materialization-hole repair (#4300): could not catch up {View}'s successor daily {Daily} on this closed-seam pass — re-judged on a later run: {Message}",
                            target.View, successorDaily, ex.Message);
                        return 0;
                    }
                }

                /* #4186 round-3 H1: newest seam range first; stop at the first one that throws (propagates to
                   this target's own catch below, exactly the risk the ordinary window always carried) or
                   leaves buckets standing (remaining > 0) — do NOT go on to an older seam range once either
                   happens, or the floor could advance past a still-open hole the same way the bug did. */
                foreach (var (start, end) in seamRepair)
                {
                    var (remaining, refreshedByRange) = await RepairRangeAsync(start, end);
                    if (remaining > 0)
                    {
                        break;
                    }

                    /* #4300 belt-and-braces: RunDailyChaseAsync's own hourly hole-scan already refuses a day
                       the hourly cannot back, but a cap-split seam (this range repaired, older ranges of the
                       SAME seam deferred) makes that redundant here too — this target still has a hole in the
                       seam this pass, so its daily has no business chasing yet regardless of what the scan
                       would find in THIS range alone. */
                    if (seamDeferred.Count > 0)
                    {
                        continue;
                    }

                    dailyBucketsChained += await ChainDailyAsync(start, end, refreshedByRange);
                }

                /* Ordinary window: unchanged from before this fix. An interior repair cannot move the floor,
                   so a remainder here only means "re-judged on the next start" — it never risks the gate. */
                foreach (var (start, end) in ordinaryRepair)
                {
                    await RepairRangeAsync(start, end);
                }

                foreach (var (start, end) in seamDeferred.Concat(ordinaryDeferred))
                {
                    var buckets = (int)((end - start).Ticks / target.BucketWidth.Ticks);
                    holesDeferred++;
                    bucketsDeferred += buckets;
                    logger?.LogInformation(
                        "Materialization-hole repair (#3653): {View} has a further {Buckets} bucket(s) of hole in [{Start}, {End}) left for a later run — this run's cap for it is {Cap} bucket(s), one refresh policy window, so a run never re-materializes more for one aggregate than an ordinary policy run does.",
                        target.View, buckets, start.ToString("O", CultureInfo.InvariantCulture), end.ToString("O", CultureInfo.InvariantCulture), MaterializationHoleRepairCapBuckets(target.BucketWidth));
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failures++;
                logger?.LogWarning(
                    "Materialization-hole repair (#3653): could not scan or repair {View} this run — its holes, if any, stand until a later run retries: {Message}",
                    target.View, ex.Message);
            }
        }

        /* #3756: no summary line here — the tally goes back to the caller, whose one INFORMATION line per start
           is written whatever the counts are. The conditional summary this replaced (Information when something
           happened, Debug otherwise) is the exact shape the issue names: at the level a production log is read,
           a zero-hole start wrote nothing, and nothing is also what a start that never reached the scan writes. */
        passClock.Stop();
        return new MaterializationHoleRepairSummary(
            scanned, skipped, holesFound, bucketsFound, holesRepaired, bucketsRepaired, holesDeferred, bucketsDeferred, holesRemaining, failures, holesForced, passClock.Elapsed, dailyBucketsChained);
    }

    /// <summary>
    /// #4299: is <paramref name="source"/> one of the three raw tables in <see cref="RawTierCoverage"/>? A raw-sourced target's scan needs the RAW FLOOR
    /// itself and not the time horizon (<see cref="RawFloorHorizonAsync"/>).
    /// </summary>
    public static bool IsRawSourced(string source)
    {
        foreach (var (relation, _, _) in RawTierCoverage)
        {
            if (string.Equals(relation, source, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// #4299: the hole scan's lower bound for a raw-sourced target, aligned down to a bucket boundary: the oldest row <paramref name="target"/>'s source
    /// still holds, or <c>utcNow - MaterializationHoleScanSpanFor(target.Source)</c> when the source is empty.
    ///
    /// <para>The time horizon is unsafe here: the raw purge is a service-triggered <c>CALL run_job(id)</c> gated on this repair finding no hole
    /// (<see cref="HoleFreeThroughAsync"/>), so until the gate passes raw holds rows older than the horizon, and clamping there would leave a real hole
    /// unscanned for as long as the purge is held.</para>
    /// </summary>
    public static async Task<DateTime> RawFloorHorizonAsync(
        NpgsqlConnection connection, MaterializationHoleTarget target, DateTime utcNow, CancellationToken cancellationToken)
    {
        using var floorCommand = new NpgsqlCommand(
            $"SELECT min({target.SourceTimeColumn}) FROM collect.{target.Source}", connection) { CommandTimeout = SetupTimeoutSeconds };
        var rawFloor = await floorCommand.ExecuteScalarAsync(cancellationToken);
        return rawFloor is DateTime raw
            ? AlignDown(raw, target.BucketWidth)
            : AlignDown(utcNow - MaterializationHoleScanSpanFor(target.Source), target.BucketWidth);
    }

    /// <summary>
    /// #4299: the raw purge's trigger gate, a FRESH scan of the exact range the purge is about to drop, never a stale repair tally, since a range clean
    /// at the last repair can have grown a hole (a plain refresh that regressed, a collection gap). True only when every bucket in
    /// <c>[dropFrom, dropTo)</c> is covered by the materialization AND not in <paramref name="deferredRanges"/>: a range the cap left for the next start
    /// counts as a hole. <paramref name="deferredRanges"/> is the union of seam-deferred and ordinary-deferred ranges from the SAME pass.
    /// </summary>
    public static async Task<bool> HoleFreeThroughAsync(
        NpgsqlConnection connection, MaterializationHoleTarget target, (string Schema, string Name) materialization,
        DateTime dropFrom, DateTime dropTo, IReadOnlyList<(DateTime Start, DateTime End)> deferredRanges,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(deferredRanges);
        if (dropTo <= dropFrom)
        {
            return true;
        }

        foreach (var deferred in deferredRanges)
        {
            if (deferred.Start < dropTo && deferred.End > dropFrom)
            {
                return false;
            }
        }

        var holes = await ScanHolesAsync(connection, target, materialization, dropFrom, dropTo - target.BucketWidth, cancellationToken);
        return holes.Count == 0;
    }

    /// <summary>
    /// #10563: true when no bucket in <c>[from, to)</c> is a hole for server <paramref name="serverId"/>
    /// (<see cref="ServerMaterializationHoleScanSql"/>). The check a read of one server's rows makes before it trusts the rollup.
    /// </summary>
    public static async Task<bool> ServerHoleFreeThroughAsync(
        NpgsqlConnection connection, MaterializationHoleTarget target, (string Schema, string Name) materialization, int serverId,
        DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (to <= from)
        {
            return true;
        }

        using var scan = new NpgsqlCommand(ServerMaterializationHoleScanSql(target, materialization), connection) { CommandTimeout = SetupTimeoutSeconds };
        scan.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        scan.Parameters.AddWithValue(DateTime.SpecifyKind(to - target.BucketWidth, DateTimeKind.Unspecified));
        scan.Parameters.AddWithValue(target.BucketWidth);
        scan.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await scan.ExecuteReaderAsync(cancellationToken);
        return !await reader.ReadAsync(cancellationToken);
    }

    /// <summary>
    /// The hole check a read makes before it trusts the rollup <paramref name="view"/> over <c>[from, to)</c>: the registered target
    /// (<see cref="RollupCoverageProbeTargets"/>) through <see cref="HoleFreeThroughAsync"/>. True when every bucket has a rollup row or the raw source
    /// holds nothing for it. A measured ceiling says the rollup was refreshed up to a bucket, not that every bucket below it was built.
    /// With <paramref name="fromRawFloor"/> the range starts no earlier than the bucket of the oldest raw row, since earlier buckets have no raw
    /// rows to fall back to.
    /// </summary>
    public static async Task<bool> RollupHoleFreeAsync(
        NpgsqlDataSource dataSource, string view, DateTime from, DateTime to, bool fromRawFloor, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var target = RollupCoverageProbeTargets.Single(t => string.Equals(t.View, view, StringComparison.Ordinal));
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        if (fromRawFloor)
        {
            var rawFloor = await RawFloorHorizonAsync(connection, target, DateTime.UtcNow, cancellationToken);
            if (rawFloor > from)
            {
                from = rawFloor;
            }
        }

        return await FleetHoleFreeThroughAsync(connection, target, ("collect", view), from, to, cancellationToken);
    }

    /// <summary>
    /// #11213: true when no bucket in <c>[from, to)</c> is a hole (<see cref="FleetMaterializationHoleScanSql"/>).
    /// <see cref="HoleFreeThroughAsync"/> without the purge gate's deferred ranges.
    /// </summary>
    public static async Task<bool> FleetHoleFreeThroughAsync(
        NpgsqlConnection connection, MaterializationHoleTarget target, (string Schema, string Name) materialization,
        DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (to <= from)
        {
            return true;
        }

        using var scan = new NpgsqlCommand(FleetMaterializationHoleScanSql(target, materialization), connection) { CommandTimeout = SetupTimeoutSeconds };
        scan.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        scan.Parameters.AddWithValue(DateTime.SpecifyKind(to - target.BucketWidth, DateTimeKind.Unspecified));
        scan.Parameters.AddWithValue(target.BucketWidth);
        await using var reader = await scan.ExecuteReaderAsync(cancellationToken);
        return !await reader.ReadAsync(cancellationToken);
    }

    /// <summary>
    /// #11213: <see cref="RollupHoleFreeAsync"/> bound to server <paramref name="serverId"/> (<see cref="ServerHoleFreeThroughAsync"/>), for a read that
    /// ranks one server's rows (#10563). The store-wide scan probes every server's source rows, and a bucket the rollup lacks for another server does not
    /// decide this one. <paramref name="fromRawFloor"/>: the floor is the oldest raw row of the whole table, at or before this server's own, so a bucket
    /// between the two has no row of this server and is not a hole.
    /// </summary>
    public static async Task<bool> RollupServerHoleFreeAsync(
        NpgsqlDataSource dataSource, string view, int serverId, DateTime from, DateTime to, bool fromRawFloor, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var target = RollupCoverageProbeTargets.Single(t => string.Equals(t.View, view, StringComparison.Ordinal));
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        if (fromRawFloor)
        {
            var rawFloor = await RawFloorHorizonAsync(connection, target, DateTime.UtcNow, cancellationToken);
            if (rawFloor > from)
            {
                from = rawFloor;
            }
        }

        return await ServerHoleFreeThroughAsync(connection, target, ("collect", view), serverId, from, to, cancellationToken);
    }

    /// <summary>The hole buckets of one aggregate over <c>[from, to]</c> inclusive, oldest first.</summary>
    private static async Task<List<DateTime>> ScanHolesAsync(
        NpgsqlConnection connection, MaterializationHoleTarget target, (string Schema, string Name) materialization,
        DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var holes = new List<DateTime>();
        using var scan = new NpgsqlCommand(MaterializationHoleScanSql(target, materialization), connection) { CommandTimeout = SetupTimeoutSeconds };
        scan.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        scan.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        scan.Parameters.AddWithValue(target.BucketWidth);
        await using var reader = await scan.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            holes.Add(reader.GetDateTime(0));
        }

        return holes;
    }

    /// <summary>An instant aligned DOWN to a bucket boundary from the epoch — how <c>time_bucket</c> aligns for
    /// the widths in use (an hour, a day), so a scan horizon lands on a bucket the series can produce.</summary>
    public static DateTime AlignDown(DateTime instant, TimeSpan bucketWidth)
    {
        if (bucketWidth <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(bucketWidth), bucketWidth, "a bucket has a positive width");
        }

        return new DateTime(instant.Ticks - (instant.Ticks % bucketWidth.Ticks), DateTimeKind.Unspecified);
    }

    /// <summary>An instant aligned UP to a bucket boundary — <see cref="AlignDown"/>'s twin, used by
    /// <see cref="ChainedDailyRange"/> to widen a repaired hourly range OUT to whole days rather than in,
    /// so the daily chase never leaves a bucket the hourly repair touched unrefreshed.</summary>
    public static DateTime AlignUp(DateTime instant, TimeSpan bucketWidth)
    {
        var down = AlignDown(instant, bucketWidth);
        return down == instant ? down : down + bucketWidth;
    }

    /// <summary>
    /// #4300: which part, if any, of a just-repaired successor-hourly range <c>[repairedStart, repairedEnd)</c> the dependent successor DAILY should be
    /// chased over. The daily never materializes below its own 4-day window (<see cref="DailyRefreshStartSpan"/>), and the hourly's 90-day retention is
    /// armed only through the daily's coverage (<see cref="RequireSuccessorDailyOf"/>), so an unchased gap holds that retention indefinitely.
    ///
    /// <para>The range is aligned OUT to whole days, <c>[AlignDown(repairedStart, 1 day), AlignUp(repairedEnd, 1 day))</c>, since the daily only
    /// materializes whole-day buckets, then clipped to the part strictly older than <paramref name="dailyPolicyWindowStart"/>. A range inside the
    /// window returns <c>null</c>, and a straddler returns only the OLDER part.</para>
    ///
    /// <para>Capped to <paramref name="capDays"/>, newest first (<see cref="CapMaterializationHoleRepairs"/>'s <c>newestFirst</c>), so what a pass
    /// leaves behind is adjacent to what the next pass picks up. Pure.</para>
    /// </summary>
    public static (DateTime Start, DateTime End)? ChainedDailyRange(
        DateTime repairedStart, DateTime repairedEnd, DateTime dailyPolicyWindowStart, int capDays)
    {
        if (capDays <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capDays), capDays, "the cap is at least one day");
        }

        if (repairedEnd <= repairedStart)
        {
            return null;
        }

        var alignedStart = AlignDown(repairedStart, DailyBucket);
        var alignedEnd = AlignUp(repairedEnd, DailyBucket);
        var windowStart = AlignDown(dailyPolicyWindowStart, DailyBucket);

        var chainEnd = alignedEnd < windowStart ? alignedEnd : windowStart;
        if (chainEnd <= alignedStart)
        {
            return null;
        }

        var days = (int)((chainEnd - alignedStart).Ticks / DailyBucket.Ticks);
        if (days > capDays)
        {
            alignedStart = chainEnd - TimeSpan.FromDays(capDays);
        }

        return (alignedStart, chainEnd);
    }

    /// <summary>
    /// #4716: the part of a seam chase range (<see cref="ChainedDailyRange"/>) left after <see cref="RefreshDependentDailiesAsync"/> refreshed some of
    /// the same days: the days of <paramref name="chase"/> that <paramref name="refreshed"/> does not name for <paramref name="successorDaily"/>, as
    /// contiguous whole-day ranges, oldest first. Pure.
    /// </summary>
    public static IReadOnlyList<(DateTime Start, DateTime End)> ChaseRangesAfterRefresh(
        (DateTime Start, DateTime End) chase, string successorDaily, IEnumerable<(string Daily, DateTime Day)> refreshed)
    {
        ArgumentNullException.ThrowIfNull(successorDaily);
        ArgumentNullException.ThrowIfNull(refreshed);

        var skip = new HashSet<DateTime>();
        foreach (var (daily, day) in refreshed)
        {
            if (string.Equals(daily, successorDaily, StringComparison.Ordinal))
            {
                skip.Add(day);
            }
        }

        /* The chase range is whole days by construction (ChainedDailyRange aligns both ends), so a walk from its
           start in day steps lands on the same instants the refreshed days name. */
        var ranges = new List<(DateTime Start, DateTime End)>();
        DateTime? runStart = null;
        for (var day = chase.Start; day < chase.End; day += DailyBucket)
        {
            if (skip.Contains(day))
            {
                if (runStart is not null)
                {
                    ranges.Add((runStart.Value, day));
                    runStart = null;
                }
            }
            else
            {
                runStart ??= day;
            }
        }

        if (runStart is not null)
        {
            ranges.Add((runStart.Value, chase.End));
        }

        return ranges;
    }

    /// <summary>
    /// #4716: the non-frozen DAILY rollups built directly on <paramref name="view"/>, derived from <see cref="RollupViews"/>
    /// and <see cref="DailyAggregates"/>. An hourly that reads another hourly is excluded by its width.
    /// </summary>
    public static IReadOnlyList<string> DependentDailiesOf(string view) =>
        RollupViews
            .Where(r => r.BucketWidth == DailyBucket
                && string.Equals(r.Source, view, StringComparison.Ordinal)
                && DailyAggregates.Any(a => string.Equals(a.View, r.View, StringComparison.Ordinal)))
            .Select(r => r.View)
            .ToArray();

    /// <summary>
    /// #4716: the whole days a closed repaired range touched that are complete at <paramref name="utcNow"/>, oldest first.
    /// Not clipped to the daily policy's window: a complete day the daily already holds is refreshed wherever it sits. Pure.
    /// </summary>
    public static IReadOnlyList<DateTime> CompleteDaysTouched(DateTime repairedStart, DateTime repairedEnd, DateTime utcNow)
    {
        var days = new List<DateTime>();
        if (repairedEnd <= repairedStart)
        {
            return days;
        }

        var completeBefore = AlignDown(utcNow, DailyBucket);
        for (var day = AlignDown(repairedStart, DailyBucket); day < repairedEnd; day += DailyBucket)
        {
            if (day + DailyBucket <= completeBefore)
            {
                days.Add(day);
            }
        }

        return days;
    }

    /// <summary>Does the daily's MATERIALIZATION hypertable hold a bucket for <paramref name="day"/>? Probed on the
    /// materialization, never the view (a real-time view shows rows that are not materialized), with the same
    /// <c>OFFSET 0</c> fence the hole scan uses (#3933) so it stays a per-day probe.</summary>
    private static async Task<bool> DailyRowExistsAsync(
        NpgsqlConnection connection, (string Schema, string Name) materialization, DateTime day, CancellationToken cancellationToken)
    {
        using var probe = new NpgsqlCommand(
            $"SELECT EXISTS (SELECT 1 FROM {QuoteIdentifier(materialization.Schema)}.{QuoteIdentifier(materialization.Name)} AS m WHERE m.bucket = $1::timestamp OFFSET 0)",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        probe.Parameters.AddWithValue(DateTime.SpecifyKind(day, DateTimeKind.Unspecified));
        return (bool)(await probe.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// #4716: after an hourly range closes, force-refreshes the complete days (<see cref="CompleteDaysTouched"/>) each dependent daily already holds a row
    /// for (<see cref="DailyRowExistsAsync"/>), oldest first, at most <see cref="MaterializationHoleRepairCapBuckets"/> per daily, with
    /// <see cref="RollupBackfill.RepairAsync"/>. A day older than the daily policy window is never refreshed again and would become the only copy when the
    /// hourly ages out. A day with no row is left to the daily's own hole scan. A throw is a Warning per daily and never fails the hourly repair. Returns the
    /// (daily, day) pairs refreshed, chained dailies included, for the caller's count and the seam chase (<see cref="ChaseRangesAfterRefresh"/>).
    /// </summary>
    internal static async Task<IReadOnlyList<(string Daily, DateTime Day)>> RefreshDependentDailiesAsync(
        NpgsqlConnection connection, ILogger? logger, RefreshDisclosure disclosure, string closedView,
        IReadOnlyList<DateTime> touchedDays, CancellationToken cancellationToken, NpgsqlDataSource? dataSource = null)
    {
        var refreshed = new List<(string Daily, DateTime Day)>();
        if (touchedDays.Count == 0)
        {
            return refreshed;
        }

        foreach (var daily in DependentDailiesOf(closedView))
        {
            try
            {
                var materialization = await ResolveMaterializationAsync(connection, daily, cancellationToken);
                if (materialization is null)
                {
                    continue;
                }

                var cap = MaterializationHoleRepairCapBuckets(DailyBucket);
                var kept = new List<DateTime>();
                foreach (var day in touchedDays)
                {
                    if (kept.Count >= cap)
                    {
                        break;
                    }

                    if (await DailyRowExistsAsync(connection, materialization.Value, day, cancellationToken))
                    {
                        kept.Add(day);
                    }
                }

                if (kept.Count == 0)
                {
                    continue;
                }

                /* #10692: only the days this daily's refresh ran on are logged and chained on to its own dependents. */
                var refreshedDays = new List<DateTime>();
                foreach (var day in kept)
                {
                    var stopwatch = Stopwatch.StartNew();
                    RefreshResult result;
                    try
                    {
                        result = await RollupBackfill.RepairResultAsync(connection, daily, day, day + DailyBucket, disclosure, cancellationToken, dataSource);
                    }
                    catch (PostgresException ex) when (ex.SqlState == RollupBackfill.UndefinedFunctionSqlState)
                    {
                        result = await RollupBackfill.RunSliceResultAsync(connection, daily, day, day + DailyBucket, disclosure, cancellationToken, dataSource: dataSource);
                    }

                    if (result.Skipped)
                    {
                        /* #10692: the day is below the daily's refresh floor and nothing ran, so it is neither refreshed nor chained on. */
                        logger?.LogInformation(
                            "Materialization-hole repair (#10692): {Daily} for {Day} was not refreshed because {Reason}.",
                            daily, day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), result.SkipReason);
                        continue;
                    }

                    refreshed.Add((daily, day));
                    refreshedDays.Add(day);

                    /* One line per forced refresh, the shape of the heal's per-day line (the daily, the day, the
                       seconds), so a slow day shows in the log as it happens rather than only in the per-daily
                       summary below, which comes after the whole loop. */
                    logger?.LogInformation(
                        "Materialization-hole repair (#4716): refreshed {Daily} for {Day} in {Seconds:F1} s — {Source} was rebuilt under it.",
                        daily, day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), stopwatch.Elapsed.TotalSeconds, closedView);
                }

                if (refreshedDays.Count == 0)
                {
                    continue;
                }

                logger?.LogInformation(
                    "Materialization-hole repair (#4716): {Hourly}'s repaired range invalidated {Days} day(s) of {Daily} that it already held a bucket for ({FirstDay} to {LastDay}) — refreshed them so a partial day does not stand until the source ages out.",
                    closedView, refreshedDays.Count, daily, refreshedDays[0].ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), refreshedDays[^1].ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));

                refreshed.AddRange(await RefreshDependentDailiesAsync(connection, logger, disclosure, daily, refreshedDays, cancellationToken, dataSource));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Materialization-hole repair (#4716): could not refresh the days of {Daily} that {View}'s repaired range invalidated this run — re-judged on a later run: {Message}",
                    daily, closedView, ex.Message);
            }
        }

        return refreshed;
    }

    /* ─────────────── #4716: the one-time heal of daily days an earlier hourly repair left short ─────────────── */

    /// <summary>
    /// #4716: the non-frozen dailies the one-time heal walks, each with its source, hourly-sourced first so a source daily is whole before the daily above
    /// it is compared. Derived from <see cref="DailyAggregates"/> and <see cref="RollupViews"/>.
    /// </summary>
    public static IReadOnlyList<(string Daily, string Source)> PartialDailyHealOrder()
    {
        var dailies = new HashSet<string>(DailyAggregates.Select(a => a.View), StringComparer.Ordinal);
        var pairs = RollupViews
            .Where(r => r.BucketWidth == DailyBucket && dailies.Contains(r.View))
            .Select(r => (Daily: r.View, Source: r.Source, SourceIsDaily: RollupViews.Any(s =>
                string.Equals(s.View, r.Source, StringComparison.Ordinal) && s.BucketWidth == DailyBucket)))
            .ToArray();

        return pairs.Where(p => !p.SourceIsDaily)
            .Concat(pairs.Where(p => p.SourceIsDaily))
            .Select(p => (p.Daily, p.Source))
            .ToArray();
    }

    /// <summary>
    /// #4716: the complete days the one-time heal compares for one daily: from the day after the source's oldest bucket (that day may begin mid-day) to
    /// before <c>AlignDown(utcNow, 1 day)</c> minus the policy window (<see cref="DailyRefreshStartSpan"/>). Oldest first, empty for an empty source. Pure.
    /// </summary>
    public static IReadOnlyList<DateTime> PartialDailyHealDays(DateTime? sourceOldestBucket, DateTime utcNow)
    {
        var days = new List<DateTime>();
        if (sourceOldestBucket is null)
        {
            return days;
        }

        var before = AlignDown(utcNow, DailyBucket) - DailyRefreshStartSpan;
        for (var day = AlignDown(sourceOldestBucket.Value, DailyBucket) + DailyBucket; day < before; day += DailyBucket)
        {
            days.Add(day);
        }

        return days;
    }

    /// <summary>
    /// #4716: whether a day is a partial day the heal should rebuild: both sides hold rows and the daily holds fewer samples than its source. A source row
    /// with no daily row is the hole scan's. A daily with no source rows or more samples may be the only copy, which a refresh would shrink.
    /// </summary>
    public static bool PartialDayNeedsRefresh(long? sourceSamples, long? dailySamples) =>
        sourceSamples.HasValue && dailySamples.HasValue && dailySamples.Value < sourceSamples.Value;

    /// <summary>
    /// #4716: the two totals one day is judged on, in one statement, read off the materialization hypertables (a real-time view shows unmaterialized rows)
    /// behind an <c>OFFSET 0</c> fence like <see cref="DailyRowExistsAsync"/>'s. <c>$1</c> is the day, <c>$2</c> the day after. The source is read only when
    /// the daily holds a row for the day.
    /// </summary>
    public static string PartialDailyDaySamplesSql((string Schema, string Name) source, (string Schema, string Name) daily)
    {
        var sourceRelation = $"{QuoteIdentifier(source.Schema)}.{QuoteIdentifier(source.Name)}";
        var dailyRelation = $"{QuoteIdentifier(daily.Schema)}.{QuoteIdentifier(daily.Name)}";
        return $@"
WITH d AS MATERIALIZED (
    SELECT sum(x.sample_count)::bigint AS samples
    FROM (SELECT m.sample_count FROM {dailyRelation} AS m WHERE m.bucket = $1::timestamp OFFSET 0) AS x
)
SELECT
    CASE WHEN d.samples IS NULL THEN NULL
         ELSE (SELECT sum(y.sample_count)::bigint
               FROM (SELECT s.sample_count FROM {sourceRelation} AS s
                     WHERE s.bucket >= $1::timestamp AND s.bucket < $2::timestamp OFFSET 0) AS y)
    END AS source_samples,
    d.samples AS daily_samples
FROM d";
    }

    /// <summary>What the heal did for one daily. <see cref="Available"/> is false when the daily or its source is not a
    /// continuous aggregate on this store. <see cref="Completed"/> is true only when the whole walk and every refresh
    /// succeeded, the condition for writing the marker. <see cref="FailedDay"/> and <see cref="FailureCode"/> name where
    /// and why a walk stopped.</summary>
    public sealed record PartialDailyHealOutcome(
        bool Available, bool Completed, int DaysCompared, int DaysPartial, int DaysRefreshed, int DaysChained,
        DateTime? FailedDay = null, string? FailureCode = null);

    /// <summary>
    /// #4716: the one-time heal of ONE daily. A day older than the daily policy window is never refreshed again, so a day left partial by an hourly hole
    /// repair becomes the only copy when the hourly ages out. Compares sums with <see cref="PartialDailyDaySamplesSql"/> over
    /// <see cref="PartialDailyHealDays"/>, rebuilds each day <see cref="PartialDayNeedsRefresh"/> names with <see cref="RollupBackfill.RepairAsync"/>,
    /// and chains to the dependents (<see cref="RefreshDependentDailiesAsync"/>). A failure other than cancellation is logged once at Warning and returned
    /// as incomplete, so no marker is written and the next start walks the daily again.
    /// </summary>
    public static async Task<PartialDailyHealOutcome> HealPartialDailyAsync(
        NpgsqlConnection connection, ILogger? logger, RefreshDisclosure disclosure, string daily, string source,
        DateTime utcNow, CancellationToken cancellationToken, NpgsqlDataSource? dataSource = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(disclosure);

        var compared = 0;
        var partial = 0;
        var refreshed = 0;
        var chained = 0;
        DateTime? currentDay = null;
        try
        {
            var dailyMaterialization = await ResolveMaterializationAsync(connection, daily, cancellationToken);
            var sourceMaterialization = await ResolveMaterializationAsync(connection, source, cancellationToken);
            if (dailyMaterialization is null || sourceMaterialization is null)
            {
                logger?.LogDebug("Partial-daily heal (#4716): {Daily} or its source {Source} is not a continuous aggregate on this store — nothing to compare.", daily, source);
                return new PartialDailyHealOutcome(false, false, 0, 0, 0, 0);
            }

            var sourceOldest = await ReadMaterializationFloorAsync(connection, sourceMaterialization.Value, cancellationToken);

            var sql = PartialDailyDaySamplesSql(sourceMaterialization.Value, dailyMaterialization.Value);
            var healed = new List<DateTime>();
            foreach (var day in PartialDailyHealDays(sourceOldest, utcNow))
            {
                currentDay = day;
                long? sourceSamples;
                long? dailySamples;
                using (var read = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    read.Parameters.AddWithValue(DateTime.SpecifyKind(day, DateTimeKind.Unspecified));
                    read.Parameters.AddWithValue(DateTime.SpecifyKind(day + DailyBucket, DateTimeKind.Unspecified));
                    await using var reader = await read.ExecuteReaderAsync(cancellationToken);
                    await reader.ReadAsync(cancellationToken);
                    sourceSamples = reader.IsDBNull(0) ? null : reader.GetInt64(0);
                    dailySamples = reader.IsDBNull(1) ? null : reader.GetInt64(1);
                }

                if (sourceSamples is not null && dailySamples is not null)
                {
                    compared++;
                }

                if (!PartialDayNeedsRefresh(sourceSamples, dailySamples))
                {
                    continue;
                }

                partial++;
                var stopwatch = Stopwatch.StartNew();
                RefreshResult healResult;
                try
                {
                    healResult = await RollupBackfill.RepairResultAsync(connection, daily, day, day + DailyBucket, disclosure, cancellationToken, dataSource);
                }
                catch (PostgresException ex) when (ex.SqlState == RollupBackfill.UndefinedFunctionSqlState)
                {
                    healResult = await RollupBackfill.RunSliceResultAsync(connection, daily, day, day + DailyBucket, disclosure, cancellationToken, dataSource: dataSource);
                }

                if (healResult.Skipped)
                {
                    /* #10692: below the daily's refresh floor (or inside the day-grain daily's skipped partial day, #10720) and nothing ran,
                       so the day is not counted as refreshed or chained on. */
                    logger?.LogInformation(
                        "Partial-daily heal (#4716): {Daily} for {Day} was not refreshed because {Reason}, so it is not counted or chained on.",
                        daily, day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), healResult.SkipReason);
                    continue;
                }

                refreshed++;
                healed.Add(day);
                logger?.LogInformation(
                    "Partial-daily heal (#4716): refreshed {Daily} for {Day} in {Seconds:F1} s — it held {DailySamples} sample(s) against {SourceSamples} in {Source}.",
                    daily, day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), stopwatch.Elapsed.TotalSeconds, dailySamples, sourceSamples, source);
            }

            currentDay = null;
            if (healed.Count > 0)
            {
                chained = (await RefreshDependentDailiesAsync(connection, logger, disclosure, daily, healed, cancellationToken, dataSource)).Count;
            }

            return new PartialDailyHealOutcome(true, true, compared, partial, refreshed, chained);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var code = ex is PostgresException { SqlState: { Length: > 0 } sqlState } ? sqlState : ex.GetType().Name;
            logger?.LogWarning(
                "Partial-daily heal (#4716): stopped {Daily} at {Day} with {Code} — no marker is written, so the next start walks it again.",
                daily, currentDay?.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) ?? "the walk's setup", code);
            return new PartialDailyHealOutcome(true, false, compared, partial, refreshed, chained, currentDay, code);
        }
    }

    /* ─────────────── #6070: the days a daily's parent daily holds and the daily itself does not ─────────────── */

    /// <summary>
    /// #6070: days one start may refresh per daily-parented daily. Separate from <see cref="MaterializationHoleRepairCapBuckets"/> because such a daily
    /// that never filled can be many days short. Days past the cap are left for the next start, newest first.
    /// </summary>
    public const int DailyChildHoleRepairCapDays = 31;

    /// <summary>
    /// #6070: the daily-parented dailies to scan with their parent: the <see cref="PartialDailyHealOrder"/> pairs whose source
    /// is itself a daily. Derived, never hand-listed.
    /// </summary>
    public static IReadOnlyList<(string Daily, string Parent)> DailyChildHoleTargets() =>
        PartialDailyHealOrder()
            .Where(p => IsDailyParentedDaily(p.Daily))
            .Select(p => (p.Daily, p.Source))
            .ToArray();

    /// <summary>
    /// #6070: the days the PARENT daily's materialization holds and the child's does not, newest first, <c>LIMIT</c>ed to <c>$3</c>. <c>$1</c> is the
    /// oldest day (inclusive), <c>$2</c> the newest (the last complete day). Reads the materialization hypertables, never the views.
    ///
    /// <para>One probe per day: <c>generate_series</c> over <c>[$1, $2]</c>, an <c>EXISTS</c> on the parent and a <c>NOT EXISTS</c> on the child on the
    /// bucket index, fenced with <c>OFFSET 0</c> like <see cref="LegacySuccessorHoleExistsSql"/>. A <c>SELECT DISTINCT bucket</c> over the parent reads
    /// every row of every day, decompressing chunks.</para>
    /// </summary>
    public static string DailyChildHoleDaysSql((string Schema, string Name) parent, (string Schema, string Name) child)
    {
        var parentRelation = $"{QuoteIdentifier(parent.Schema)}.{QuoteIdentifier(parent.Name)}";
        var childRelation = $"{QuoteIdentifier(child.Schema)}.{QuoteIdentifier(child.Name)}";
        return $@"
SELECT d.bucket
FROM generate_series($1::timestamp, $2::timestamp, INTERVAL '1 day') AS d(bucket)
WHERE EXISTS (SELECT 1 FROM {parentRelation} AS p WHERE p.bucket = d.bucket OFFSET 0)
AND NOT EXISTS (SELECT 1 FROM {childRelation} AS c WHERE c.bucket = d.bucket OFFSET 0)
ORDER BY d.bucket DESC
LIMIT $3";
    }

    /// <summary>What the daily-child scan did. <see cref="DaysFound"/> is the holes it read (at most the cap per
    /// daily), <see cref="DaysRefreshed"/> those it refreshed, <see cref="Failures"/> the dailies whose scan or
    /// refresh threw. <see cref="DaysRemaining"/> is true when a daily hit the cap, so a later start has more.</summary>
    public sealed record DailyChildHoleRepairSummary(
        int DailiesScanned, int DaysFound, int DaysRefreshed, int Failures, bool DaysRemaining, TimeSpan Elapsed);

    /// <summary>
    /// #6070: refreshes each day a daily-parented daily lacks although its parent has it, newest first, at most <see cref="DailyChildHoleRepairCapDays"/>
    /// per daily, within the parent's materialized extent and only for COMPLETE days (<paramref name="utcNow"/> aligned down). The hole scan skips a
    /// daily that materialized nothing and the partial-daily heal leaves rows-without-a-daily-row days to that scan, so neither sees this gap.
    ///
    /// <para>Repairs with <see cref="RollupBackfill.RepairAsync"/>. A throw is one Warning and the next daily still runs.</para>
    /// </summary>
    public static async Task<DailyChildHoleRepairSummary> RepairDailyChildHolesAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken, NpgsqlDataSource? dataSource = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var clock = Stopwatch.StartNew();
        var scanned = 0;
        var found = 0;
        var refreshedDays = 0;
        var failures = 0;
        var remaining = false;

        if (!await DetectAsync(connection, cancellationToken))
        {
            return new DailyChildHoleRepairSummary(0, 0, 0, 0, false, clock.Elapsed);
        }

        var disclosure = new RefreshDisclosure(message => logger?.LogWarning(
            "Daily-child hole repair (#6070): {Message}", message));
        var lastCompleteDay = AlignDown(utcNow, DailyBucket) - DailyBucket;

        foreach (var (daily, parent) in DailyChildHoleTargets())
        {
            cancellationToken.ThrowIfCancellationRequested();
            DateTime? currentDay = null;
            try
            {
                var childMaterialization = await ResolveMaterializationAsync(connection, daily, cancellationToken);
                var parentMaterialization = await ResolveMaterializationAsync(connection, parent, cancellationToken);
                if (childMaterialization is null || parentMaterialization is null)
                {
                    continue;
                }

                scanned++;
                var parentOldest = await ReadMaterializationFloorAsync(connection, parentMaterialization.Value, cancellationToken);

                if (parentOldest is null)
                {
                    continue;
                }

                var days = new List<DateTime>();
                using (var scan = new NpgsqlCommand(DailyChildHoleDaysSql(parentMaterialization.Value, childMaterialization.Value), connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    scan.Parameters.AddWithValue(DateTime.SpecifyKind(parentOldest.Value, DateTimeKind.Unspecified));
                    scan.Parameters.AddWithValue(DateTime.SpecifyKind(lastCompleteDay, DateTimeKind.Unspecified));
                    scan.Parameters.AddWithValue(DailyChildHoleRepairCapDays);
                    await using var reader = await scan.ExecuteReaderAsync(cancellationToken);
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        days.Add(reader.GetDateTime(0));
                    }
                }

                found += days.Count;
                remaining |= days.Count >= DailyChildHoleRepairCapDays;
                var refreshedHere = 0;
                foreach (var day in days)
                {
                    currentDay = day;
                    RefreshResult childResult;
                    try
                    {
                        childResult = await RollupBackfill.RepairResultAsync(connection, daily, day, day + DailyBucket, disclosure, cancellationToken, dataSource);
                    }
                    catch (PostgresException ex) when (ex.SqlState == RollupBackfill.UndefinedFunctionSqlState)
                    {
                        childResult = await RollupBackfill.RunSliceResultAsync(connection, daily, day, day + DailyBucket, disclosure, cancellationToken, dataSource: dataSource);
                    }

                    if (childResult.Skipped)
                    {
                        /* #10692: below the daily's refresh floor (or inside the day-grain daily's skipped partial day, #10720) and nothing
                           ran, so the day is not counted as refreshed. */
                        continue;
                    }

                    refreshedDays++;
                    refreshedHere++;
                }

                if (days.Count > 0)
                {
                    logger?.LogInformation(
                        "Daily-child hole repair (#6070): {Daily} had no bucket for {Days} day(s) that its parent {Parent} holds ({Newest} back to {Oldest}); refreshed {Refreshed}, newest first.",
                        daily, days.Count, parent,
                        days[0].ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), days[^1].ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), refreshedHere);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failures++;
                var code = ex is PostgresException { SqlState: { Length: > 0 } sqlState } ? sqlState : ex.GetType().Name;
                logger?.LogWarning(
                    "Daily-child hole repair (#6070): stopped {Daily} at {Day} with {Code} - the next start scans it again: {Message}",
                    daily, currentDay?.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) ?? "the scan", code, ex.Message);
            }
        }

        return new DailyChildHoleRepairSummary(scanned, found, refreshedDays, failures, remaining, clock.Elapsed);
    }

    /// <summary>
    /// #4300: hours of open legacy/successor seam still standing across every legacy-paired target after a seam-only pass is cut short by its budget.
    /// A cheap re-read (one span read, one raw-floor read per target). A closed seam or an unregistered target contributes zero.
    /// </summary>
    public static async Task<int> CountOpenSeamHoursAsync(NpgsqlConnection connection, DateTime utcNow, CancellationToken cancellationToken)
    {
        var totalHours = 0;
        foreach (var target in MaterializationHoleTargets)
        {
            if (LegacyOf(target.View) is null)
            {
                continue;
            }

            var materialization = await ResolveMaterializationAsync(connection, target.View, cancellationToken);
            if (materialization is null)
            {
                continue;
            }

            var floor = await ReadMaterializationFloorAsync(connection, materialization.Value, cancellationToken);

            if (floor is null)
            {
                continue;
            }

            var sourceFilter = MaterializationHoleSourceFilterFor(target.CreateSql);
            var sourceWhere = sourceFilter.Length == 0 ? string.Empty : $" WHERE {sourceFilter}";
            using var rawFilteredFloor = new NpgsqlCommand($"SELECT min({target.SourceTimeColumn}) FROM collect.{target.Source}{sourceWhere}", connection) { CommandTimeout = SetupTimeoutSeconds };
            if (await rawFilteredFloor.ExecuteScalarAsync(cancellationToken) is not DateTime rawFloor)
            {
                continue;
            }

            var seamBound = AlignDown(rawFloor, target.BucketWidth);
            if (seamBound < floor.Value)
            {
                totalHours += (int)((floor.Value - seamBound).Ticks / target.BucketWidth.Ticks);
            }
        }

        return totalHours;
    }
}
