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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

public static partial class TimescaleSupport
{
    /// <summary>
    /// Detects which continuous-aggregate rollups exist (<see cref="RollupProbeSql"/>). On a plain-PostgreSQL store every
    /// flag is false, which is a COMPLETE configuration: no retention policy drops raw there, so routing to raw loses
    /// nothing. A partially-built store reports exactly what exists, so the router degrades per tier instead of a reader
    /// throwing 42P01 (#1664).
    /// </summary>
    public static async Task<RollupAvailability> DetectRollupsAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken = default)
    {
        if (dataSource is null)
        {
            throw new ArgumentNullException(nameof(dataSource));
        }

        await using var command = dataSource.CreateCommand(RollupProbeSql);
        command.CommandTimeout = JobCatalogReadTimeoutSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new RollupAvailability(
            reader.GetBoolean(0), reader.GetBoolean(1), reader.GetBoolean(2), reader.GetBoolean(3),
            reader.GetBoolean(4), reader.GetBoolean(5), reader.GetBoolean(6), reader.GetBoolean(7),
            reader.GetBoolean(8), reader.GetBoolean(9), reader.GetBoolean(10),
            reader.GetBoolean(11), reader.GetBoolean(12),
            reader.GetBoolean(13), reader.GetBoolean(14), reader.GetBoolean(15),
            reader.GetBoolean(16), reader.GetBoolean(17), reader.GetBoolean(18),
            reader.GetBoolean(19), reader.GetBoolean(20), reader.GetBoolean(21), reader.GetBoolean(22),
            reader.GetBoolean(23), reader.GetBoolean(24));
    }

    /* ─────────────── rollup COVERAGE (the un-materialized-history guard, #1759) ─────────────── */

    /// <summary>The fixed marker the cold floor measure (<see cref="RollupColdFloorSql"/>)
    /// carries beside the one view it measures (#5329): <c>(SELECT marker min(bucket) FROM collect.&lt;view&gt;)</c>. The
    /// floor-cache tests count the statements that carry the marker beside one view, so the count is of THIS probe and does not
    /// depend on how any other statement spells its <c>min(bucket)</c>.</summary>
    internal const string ColdFloorMarker = "/* coverage-floor:cold */";

    /// <summary>The fixed marker the bounded earlier-floor probe (<see cref="RollupEarlierFloorProbeSql"/>) carries (#5329); see
    /// <see cref="ColdFloorMarker"/>.</summary>
    internal const string EarlierFloorMarker = "/* coverage-floor:earlier */";

    /// <summary>
    /// #4539: for each rollup PRESENT in <paramref name="availability"/>, its materialization's OLDEST chunk, the identity
    /// the floor cache keys on. A floor moves only when the oldest chunk changes (retention drops it, or an older backfill
    /// creates an earlier one), so this catalog read lets <see cref="DetectRollupCoverageAsync"/> skip re-sorting a chunk
    /// that has not moved. A rollup with no chunks reads a NULL chunk name, which the caller treats as "always measure".
    ///
    /// <para>Also reads the materialization hypertable identity. A DROP and re-CREATE of the aggregate mints a new
    /// hypertable whose first chunk can reuse a previous incarnation's generated chunk name, so the chunk name alone is not
    /// a reliable identity. Either changing means re-measure.</para>
    ///
    /// <para>#4957: every row also carries the database's OID. A database dropped and recreated under the same name with
    /// the same layout reproduces both names, and the floor cache is held per store, so the OID is the third part of the
    /// identity.</para>
    ///
    /// <para>#5808: one row per raw table in <see cref="RolledRawTables"/> (<c>is_raw</c> true) gives its oldest chunk, NULL
    /// when it has none. Raw retention is <c>drop_chunks</c>, so <see cref="MeasureRollupCoverageAsync"/> re-reads the raw
    /// floor on the same probe instead of serving a floor the drop made too early.</para>
    /// </summary>
    public static string? RollupOldestChunkSql(RollupAvailability availability)
    {
        var present = RollupViews.Select(r => r.View).Where(availability.Has).ToArray();
        if (present.Length == 0)
        {
            return null;
        }

        var viewList = string.Join(", ", present.Select(v => $"'{v}'"));
        var rawList = string.Join(", ", RolledRawTables.Select(t => $"('{t}')"));
        return $@"
SELECT
    ca.view_name,
    oldest.chunk_name,
    oldest.range_start,
    ca.materialization_hypertable_schema || '.' || ca.materialization_hypertable_name AS materialization_hypertable,
    (SELECT d.oid::bigint FROM pg_catalog.pg_database AS d WHERE d.datname = current_database()) AS database_oid,
    false AS is_raw
FROM timescaledb_information.continuous_aggregates AS ca
LEFT JOIN LATERAL (
    SELECT c.chunk_name, c.range_start
    FROM timescaledb_information.chunks AS c
    WHERE c.hypertable_schema = ca.materialization_hypertable_schema
      AND c.hypertable_name = ca.materialization_hypertable_name
    ORDER BY c.range_start ASC
    LIMIT 1
) AS oldest ON true
WHERE ca.view_schema = 'collect'
  AND ca.view_name IN ({viewList})
UNION ALL
SELECT
    raw.table_name,
    oldest_raw.chunk_name,
    oldest_raw.range_start,
    NULL::text,
    (SELECT d.oid::bigint FROM pg_catalog.pg_database AS d WHERE d.datname = current_database()),
    true
FROM (VALUES {rawList}) AS raw (table_name)
LEFT JOIN LATERAL (
    SELECT c.chunk_name, c.range_start
    FROM timescaledb_information.chunks AS c
    WHERE c.hypertable_schema = 'collect'
      AND c.hypertable_name = raw.table_name
    ORDER BY c.range_start ASC
    LIMIT 1
) AS oldest_raw ON true";
    }

    /// <summary>
    /// #4957: the key <see cref="RollupFloorCaches"/> holds a store under: host (case-insensitive), port and database.
    /// User, password and session options are left out because the floors are a fact about the store, not the role. A
    /// connection string Npgsql cannot parse falls back to itself.
    /// </summary>
    internal static string RollupStoreKey(NpgsqlDataSource dataSource)
    {
        var connectionString = dataSource.ConnectionString;
        try
        {
            var builder = new NpgsqlConnectionStringBuilder(connectionString);
            var host = (builder.Host ?? string.Empty).Trim().ToLowerInvariant();
            /* Npgsql opens the database named after the user when none is given. */
            var database = builder.Database ?? builder.Username ?? string.Empty;
            return string.Create(CultureInfo.InvariantCulture, $"{host}:{builder.Port}/{database}");
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException)
        {
            return connectionString;
        }
    }

    /// <summary>One store's cached rollup floors, keyed by view name, plus the background re-measure (#4957).</summary>
    private sealed class RollupFloorCache
    {
        public readonly object Lock = new();
        public readonly Dictionary<string, RollupFloorCacheEntry> ByView = new(StringComparer.Ordinal);

        /// <summary>The store's one background re-measure, started under <see cref="Lock"/>. Non-null and incomplete
        /// while it runs; a completed task is history and the next caller that finds an entry due may start another.</summary>
        public Task? Remeasure;

        /// <summary>#5808: true while <see cref="Remeasure"/> is draining <see cref="Pending"/>, set and cleared under
        /// <see cref="Lock"/>, so a view queued while the drain decides to stop is never left behind.</summary>
        public bool Draining;

        /// <summary>#5808: the views the background drain still has to measure, one at a time, keyed by view so a newer
        /// identity replaces an older queued one.</summary>
        public readonly Dictionary<string, RollupFloorJob> Pending = new(StringComparer.Ordinal);

        /// <summary>#5808: the three raw tables' oldest rows, cached like the view floors.</summary>
        public readonly Dictionary<string, RawFloorCacheEntry> Raw = new(StringComparer.Ordinal);

        /// <summary>#5808: the job the drain is measuring now, so a caller does not queue it a second time.</summary>
        public RollupFloorJob? Measuring;

        /// <summary>#5808: the raw floors are due a background refresh, and the clock the refresh stamps them with.</summary>
        public DateTime? RawPendingAt;

        /// <summary>#5808: where a cold measure says which view it measured and why (the service log). Null logs nothing.</summary>
        public ILogger? Logger;

        /// <summary>#10098 test seam: awaited with a view's name just before the calling thread measures that view, so a test
        /// counts the inline measures and holds them. Null in production.</summary>
        public Func<string, CancellationToken, Task>? InlineMeasureHook;

        /// <summary>#11579: the inline measures in flight on the calling threads of this store's probes, keyed by view, with the identity each
        /// measures against. A probe that needs the same view against the same identity awaits the measure in flight
        /// (<see cref="MeasureColdRollupFloorsAsync"/>), so a cold view is measured once however many probes (a Viewer's warm-up and its
        /// first read, three pools of the service) reach it together. Under <see cref="Lock"/>.</summary>
        public readonly Dictionary<string, InlineFloorMeasure> InlineMeasuring = new(StringComparer.Ordinal);

        /// <summary>#11579 test seam: awaited with a view's name when a probe joins the inline measure in flight for it, so a test holds
        /// that measure (<see cref="InlineMeasureHook"/>) until the other probe has joined. Null in production.</summary>
        public Func<string, CancellationToken, Task>? InlineJoinHook;

        /// <summary>#11579 test seam: awaited with a view's name just before the ceiling read cached beside that view's floor (whether the
        /// floor came from the chunk catalog or from a measure), so a test makes that read throw. Null in production.</summary>
        public Func<string, CancellationToken, Task>? CeilingReadHook;

        /// <summary>#11846 test seam: called with each view the probe's one watermark statement returned, and true drops that view from the
        /// answer, so a test reaches the own ceiling read of a catalog-floor view the statement lacks. Null in production.</summary>
        public Func<string, bool>? WatermarkDropHook;

        /// <summary>#10098 test seam: awaited with a view's name just before the background drain measures that view, so a test
        /// holds the drain. Null in production.</summary>
        public Func<string, CancellationToken, Task>? DrainMeasureHook;

        /// <summary>#5808: when the chunk-catalog read started failing (null while it succeeds), and when that failure was
        /// last logged at Warning.</summary>
        public DateTime? CatalogFailingSince;
        public DateTime? CatalogFailureWarnedAt;

        /// <summary>#7240: when the per-probe watermark read last failed and was logged at Warning (null while it succeeds).</summary>
        public DateTime? CeilingReadWarnedAt;

        /// <summary>#5808: views whose floor measure failed, keyed by view: the identity it failed on, how many times in a
        /// row, when the next try is due (<see cref="RollupFloorRetryDelayFor"/>), and whether the repeat was logged.</summary>
        public readonly Dictionary<string, RollupFloorFailure> Failing = new(StringComparer.Ordinal);

        /// <summary>#10239: each legacy daily's newest bucket that holds a row, keyed by view (see <see cref="ReadLegacyDailyLastBucketsAsync"/>).</summary>
        public readonly Dictionary<string, LegacyLastBucketEntry> LastBuckets = new(StringComparer.Ordinal);
    }

    /// <summary>
    /// #10239: one legacy daily's measured newest bucket and what it was measured against: the materialization hypertable
    /// and database (a re-created aggregate or database is a new identity) and the materialization ceiling at the measure
    /// (a refresh moves it). <see cref="LastBucket"/> is null when the measure failed, retried after
    /// <see cref="RollupFloorRetryDelay"/>.
    /// </summary>
    internal readonly record struct LegacyLastBucketEntry(
        string? MaterializationHypertable, long DatabaseOid, DateTime? Ceiling, DateTime? LastBucket, DateTime MeasuredAtUtc);

    /// <summary>#5808: one view's run of failed floor measures (see <see cref="RollupFloorCache.Failing"/>).</summary>
    internal readonly record struct RollupFloorFailure(RollupChunkIdentity Identity, int Count, DateTime RetryAt, bool Warned);

    /// <summary>#11579: how an inline floor measure ended, for the probes that joined it. <see cref="Stopped"/> is a measure its own caller
    /// cancelled: no answer, and not a failure of the view.</summary>
    internal readonly record struct InlineFloorOutcome(RollupFloorCacheEntry? Entry, Exception? Failure, bool Stopped);

    /// <summary>#11579: the inline measure in flight for one view (<see cref="RollupFloorCache.InlineMeasuring"/>): the identity it measures
    /// against, and its outcome. The task never faults: a failure is a value in the outcome.</summary>
    internal readonly record struct InlineFloorMeasure(RollupChunkIdentity Identity, Task<InlineFloorOutcome> Outcome);

    /// <summary>
    /// #5808 pure: how long a view whose floor measure failed <paramref name="failures"/> times in a row waits before the
    /// next try: one minute, doubling per failure, capped at <see cref="RollupFloorMaxReuse"/>, so it is not retried on
    /// every probe.
    /// </summary>
    internal static TimeSpan RollupFloorRetryDelay(int failures)
    {
        var minutes = Math.Pow(2, Math.Clamp(failures, 1, 30) - 1);
        return minutes >= RollupFloorMaxReuse.TotalMinutes ? RollupFloorMaxReuse : TimeSpan.FromMinutes(minutes);
    }

    /// <summary>#5808: one view the background drain must measure, the catalog identity it is measured against, why it is
    /// cold, and the clock its entry is stamped with.</summary>
    internal readonly record struct RollupFloorJob(string View, RollupChunkIdentity Identity, string Reason, DateTime Now);

    /// <summary>#5808: one raw table's cached oldest row (null when it is empty), when it was read, the database it was
    /// read in, and the table's oldest chunk when it was read (null when the table had none, or the catalog was not
    /// read). A changed oldest chunk (a <c>drop_chunks</c> retention pass) re-reads the floor on the same probe.</summary>
    internal readonly record struct RawFloorCacheEntry(DateTime? Oldest, DateTime MeasuredAtUtc, long DatabaseOid, string? ChunkName = null);

    /// <summary>
    /// #4553: one view's cached floor and the identity it was measured against: the oldest chunk's name AND the
    /// materialization hypertable's name, because a DROP and re-CREATE of the aggregate can reuse a chunk name. Either
    /// changing means the floor does not describe the relation being read. <see cref="MeasuredAtUtc"/> backs
    /// <see cref="RollupFloorMaxReuse"/>. <see cref="DatabaseOid"/> (#4957) keeps a recreated database from matching its
    /// predecessor's entry (0 when the catalog read returned none).
    ///
    /// <para><see cref="Ceiling"/> (#4605) is the materialization ceiling at the measuring cycle. A probe does not report
    /// it (#7240): it moves with every refresh, so a cached one can be hours old and send a fleet read to raw. Every probe
    /// reads each rollup's <c>cagg_watermark</c> in one statement
    /// (<see cref="RollupMaterializationWatermark.GetManyAsync"/>), and this value serves only a view that statement did
    /// not return.</para>
    ///
    /// <para><see cref="NoFloor"/> (#5808): the view was measured and holds nothing. Cached like a floor, so an empty view
    /// is not measured again until its identity changes.</para>
    /// </summary>
    internal readonly record struct RollupFloorCacheEntry(string? ChunkName, string? MaterializationHypertable, DateTime Floor, DateTime MeasuredAtUtc, DateTime? Ceiling = null, long DatabaseOid = 0, bool NoFloor = false);

    /// <summary>The oldest-chunk catalog read's per-view identity, before any floor has been attached to it:
    /// the oldest chunk's name, the materialization hypertable, and (#4957) the database's OID.</summary>
    /// <para><see cref="RangeStart"/> (#5808) is the oldest chunk's catalog range start: no bucket of the view is
    /// earlier, so when a bucket sits exactly there it IS the floor (<see cref="RollupCatalogFloorCheckSql"/>).</para>
    internal readonly record struct RollupChunkIdentity(string? ChunkName, string? MaterializationHypertable, long DatabaseOid = 0, DateTime? RangeStart = null);

    /// <summary>
    /// #4957: which present views a coverage cycle cannot serve from the cache (<see cref="Inline"/>: no entry, or a changed
    /// identity) and which it serves while the background drain re-measures them (<see cref="Background"/>: the entry is at
    /// least <see cref="RollupFloorMaxReuse"/> old). #5808: an Inline view takes the catalog floor when that is honest,
    /// otherwise it is served no floor and measured in the background.
    /// </summary>
    internal readonly record struct RollupFloorPlan(IReadOnlySet<string> Inline, IReadOnlySet<string> Background);

    /// <summary>
    /// #4957: which present views of <paramref name="oldestNow"/> a coverage cycle can serve from
    /// <paramref name="cached"/>. A view with no entry or a changed identity (oldest chunk, materialization hypertable or
    /// database OID) is <see cref="RollupFloorPlan.Inline"/>. A view with a matching identity and an entry at least
    /// <see cref="RollupFloorMaxReuse"/> old is <see cref="RollupFloorPlan.Background"/> (#5808). A view with no chunk
    /// (NULL chunk name) matches like any identity, since its first chunk changes it.
    /// </summary>
    internal static RollupFloorPlan PlanRollupFloorMeasurements(
        IReadOnlyDictionary<string, RollupFloorCacheEntry> cached,
        IReadOnlyDictionary<string, RollupChunkIdentity> oldestNow,
        RollupAvailability availability,
        DateTime now)
    {
        var inline = new HashSet<string>(StringComparer.Ordinal);
        var background = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (view, identity) in oldestNow)
        {
            if (!availability.Has(view))
            {
                continue;
            }

            /* #5808: a view with no chunk is no longer measured on every probe. Its measured answer (usually "nothing")
               is cached like any floor, and its first chunk changes the identity, which measures it again. */
            if (!cached.TryGetValue(view, out var entry) || !RollupFloorEntryMatches(entry, identity))
            {
                inline.Add(view);
                continue;
            }

            /* #5808: an old entry whose identity still matches is served and refreshed in the background, however old.
               The two-hour rule used to measure it inline, and nothing refreshes a store no caller reaches, so the first
               caller after a quiet two hours paid every view's cold sort (store A, build 547). */
            if (now - entry.MeasuredAtUtc >= RollupFloorMaxReuse)
            {
                background.Add(view);
            }
        }

        return new RollupFloorPlan(inline, background);
    }

    /// <summary>
    /// #5329: the bounded "anything earlier than the cached floor?" read for <paramref name="views"/>, one column each,
    /// <c>$1</c>, <c>$2</c>... being each view's cached floor. <c>min(m.bucket) ... WHERE m.bucket &lt; floor</c> is answered
    /// from chunk constraints and, on a compressed chunk, batch metadata, so a rollup with nothing earlier costs a metadata
    /// read, not the cold sort of <see cref="RollupColdFloorSql"/>. A non-NULL answer IS the new floor. NULL means the cached
    /// floor stands. The statement carries <see cref="EarlierFloorMarker"/> and the cold probe <see cref="ColdFloorMarker"/>,
    /// which the floor-cache tests count to prove the cold probe is not re-run.
    /// </summary>
    internal static string RollupEarlierFloorProbeSql(IReadOnlyList<string> views)
        => RollupEarlierFloorProbeSql(views, Array.Empty<string>());

    /// <summary>
    /// #10226: <see cref="RollupEarlierFloorProbeSql(IReadOnlyList{string})"/> with one more column per io sample-count child
    /// in <paramref name="ioChildren"/>: the child's <c>min(bucket)</c> (<see cref="RollupCoverage.IoChildFloors"/>), so it
    /// costs no round trip of its own. With no view to check, the statement reads the children only and carries
    /// <see cref="IoChildFloorMarker"/> instead of <see cref="EarlierFloorMarker"/>.
    /// </summary>
    internal static string RollupEarlierFloorProbeSql(IReadOnlyList<string> views, string[] ioChildren)
        => "SELECT " + string.Join(", ", views.Select((view, i) =>
                string.Create(CultureInfo.InvariantCulture, $"(SELECT min(m.bucket) FROM collect.{view} AS m WHERE m.bucket < ${i + 1}::timestamp)"))
            .Concat(ioChildren.Select(child => $"(SELECT min(c.bucket) FROM collect.{child} AS c)")))
           + " " + (views.Count > 0 ? EarlierFloorMarker : IoChildFloorMarker);

    /// <summary>#10226: the marker of the statement that reads the io children's floors alone (no view's earlier floor to check).</summary>
    internal const string IoChildFloorMarker = "/* coverage-floor:io-child */";

    /// <summary>#10226: the io sample-count children whose floors a full coverage cycle reads: each child of an io hourly the store has.</summary>
    private static string[] IoChildrenToProbe(RollupAvailability availability)
        => IoHourlySampleCounts.Pairs.Where(pair => availability.Has(pair.Parent)).Select(pair => pair.Child).ToArray();

    /// <summary>
    /// #5329: runs <see cref="RollupEarlierFloorProbeSql"/> for <paramref name="views"/> against their cached floors and
    /// returns the views whose true floor is EARLIER, with that floor. A failed read returns nothing: the cached floor is
    /// kept, the conservative direction (a later floor never claims coverage a rollup lacks).
    /// </summary>
    private static async Task<(Dictionary<string, DateTime> Moved, Dictionary<string, DateTime> IoChildFloors)> ReadEarlierRollupFloorsAsync(
        NpgsqlDataSource dataSource,
        List<string> views,
        Dictionary<string, RollupFloorCacheEntry> cached,
        string[] ioChildren,
        CancellationToken cancellationToken)
    {
        var moved = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var childFloors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (views.Count == 0 && ioChildren.Length == 0)
        {
            return (moved, childFloors);
        }

        try
        {
            await using var command = dataSource.CreateCommand(RollupEarlierFloorProbeSql(views, ioChildren));
            command.CommandTimeout = JobCatalogReadTimeoutSeconds;
            foreach (var view in views)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(cached[view].Floor, DateTimeKind.Unspecified) });
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                for (var i = 0; i < views.Count; i++)
                {
                    if (!await reader.IsDBNullAsync(i, cancellationToken))
                    {
                        moved[views[i]] = reader.GetDateTime(i);
                    }
                }

                for (var j = 0; j < ioChildren.Length; j++)
                {
                    if (!await reader.IsDBNullAsync(views.Count + j, cancellationToken))
                    {
                        childFloors[ioChildren[j]] = reader.GetDateTime(views.Count + j);
                    }
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            moved.Clear();
            childFloors.Clear();
            _ = ex;

            /* A child the store cannot read (absent between the rung and the ensure sweep) fails the shared statement. The two halves are read
               apart then, so that child alone goes without a floor and the views' earlier-floor check still runs. */
            if (ioChildren.Length > 0)
            {
                (moved, _) = await ReadEarlierRollupFloorsAsync(dataSource, views, cached, Array.Empty<string>(), cancellationToken);
                childFloors = await ReadIoChildFloorsAsync(dataSource, ioChildren, cancellationToken);
            }
        }

        return (moved, childFloors);
    }

    /// <summary>
    /// #4957: writes one coverage cycle's result into a store's cache, touching only what that cycle measured: a measured
    /// view gets its new entry (or none when empty), a view whose rollup is gone is dropped, every other view is left as
    /// the cache holds it. The cycle's result came from a snapshot taken before the slow measure, so overwriting the whole
    /// cache would undo a newer measurement made meanwhile by another data source or the background re-measure. For a view
    /// both cycles measured, the last writer wins.
    /// </summary>
    internal static void ApplyRollupFloorMeasurements(
        Dictionary<string, RollupFloorCacheEntry> cache,
        IReadOnlyDictionary<string, DateTime?> measuredThisCycle,
        IReadOnlyDictionary<string, RollupFloorCacheEntry> newEntries,
        RollupAvailability availability)
    {
        foreach (var view in measuredThisCycle.Keys)
        {
            if (newEntries.TryGetValue(view, out var entry))
            {
                cache[view] = entry;
            }
            else
            {
                cache.Remove(view);
            }
        }

        foreach (var view in cache.Keys.Where(v => !availability.Has(v)).ToArray())
        {
            cache.Remove(view);
        }
    }

    /// <summary>
    /// Every rollup's materialized floor and every rolled raw table's oldest row, from the per-store floor cache
    /// (<see cref="MeasureRollupCoverageAsync"/> says where each floor comes from). <paramref name="availability"/> comes from
    /// <see cref="DetectRollupsAsync"/> in the same probe cycle and decides which relations are named.
    ///
    /// <para>A DAILY rollup's floor is the day-FLOOR of its oldest hourly bucket, so it can read up to a day earlier than
    /// its hourly source. That over-claims coverage by at most one bucket, the semantics the arming gate already runs on.</para>
    ///
    /// <para>#4539: a floor is re-measured only for a rollup whose oldest materialization chunk changed. <c>min(bucket)</c>
    /// on a compressed chunk sorts all of its batches by batch metadata before decompressing the first, which is heavy
    /// temp I/O every five minutes on a store whose oldest Query Store rollup chunks hold tens of thousands of batches.
    /// <see cref="RollupOldestChunkSql"/> decides which rollups need the sort. A reused floor can only be LATER than the
    /// true one, the conservative direction for routing.</para>
    ///
    /// <para>#5329: each reused view is also asked "is any bucket earlier than the floor I hold?"
    /// (<see cref="RollupEarlierFloorProbeSql"/>), because a fill of earlier buckets usually lands in the chunk the cache
    /// already knows and moves neither identity. #5808: a failed catalog read serves the cached floors and queues the aged
    /// ones to the background drain. A plain-PostgreSQL store has no rollup present and never reads the catalog.</para>
    /// </summary>
    public static Task<RollupCoverage> DetectRollupCoverageAsync(
        NpgsqlDataSource dataSource, RollupAvailability availability, CancellationToken cancellationToken = default)
        => DetectRollupCoverageAsync(dataSource, availability, DateTime.UtcNow, cancellationToken);

    /// <summary>
    /// #4553: the three-argument probe with <paramref name="now"/> injectable for the TTL check
    /// (<see cref="RollupFloorMaxReuse"/>), so a live test can force an expiry without sleeping an hour.
    /// </summary>
    internal static Task<RollupCoverage> DetectRollupCoverageAsync(
        NpgsqlDataSource dataSource, RollupAvailability availability, DateTime now, CancellationToken cancellationToken = default)
        => MeasureRollupCoverageAsync(dataSource, availability, now, null, cancellationToken);

    /// <summary>
    /// #10098: the floors the Daily Summary statement reads. The tier router reads the legacy hourly and daily pair, and the
    /// stitch reads each one's interval successor. #11787: the router and stitch also read the io hourly and io daily floors.
    /// The wait rollups are read for existence alone (<see cref="RollupAvailability"/>). A probe that measures these six
    /// inline leaves every other cold view for the caller that reads it.
    /// </summary>
    public static IReadOnlyCollection<string> DailySummaryFloorViews
        => new[]
        {
            QueryStatsHourlyView, QueryStatsDailyView, QueryStatsIntervalHourlyView, QueryStatsIntervalDailyView,
            QueryStatsIoHourlyView, QueryStatsIoDailyView,
        };

    /// <summary>
    /// #11841: the floors the tag rollup routes read (<c>DarlingQueryTagRollupRouting.ChooseStatsRoutesAsync</c>): for the
    /// plan-cache and the procedures section each, the legacy hourly and daily pair, the stitch's interval successor of each,
    /// and the io hourly and io daily (<see cref="RollupCoverage.For"/>, <see cref="RollupCoverage.HourlyEndCeiling"/> and
    /// <see cref="RollupCoverage.FloorOf"/> read no others). The wait and Query Store rollups are not read, so a first read
    /// does not wait on every rollup's floor.
    /// </summary>
    public static IReadOnlyCollection<string> QueryTagFloorViews
        => new[]
        {
            QueryStatsHourlyView, QueryStatsDailyView, QueryStatsIntervalHourlyView, QueryStatsIntervalDailyView,
            QueryStatsIoHourlyView, QueryStatsIoDailyView,
            ProcedureStatsHourlyView, ProcedureStatsDailyView, ProcedureStatsIntervalHourlyView, ProcedureStatsIntervalDailyView,
            ProcedureStatsIoHourlyView, ProcedureStatsIoDailyView,
        };

    /// <summary>
    /// #10098: <see cref="DetectRollupCoverageAsync(NpgsqlDataSource, RollupAvailability, CancellationToken)"/> for a caller
    /// that reads the floors of <paramref name="inlineViews"/> only. A view outside the set with no floor to serve is neither
    /// measured on the calling thread nor queued for the drain: it is named in <see cref="RollupCoverage.PendingViews"/> and
    /// the answer carries <see cref="RollupCoverage.FloorsPending"/>, so no all-views caller caches it. A view outside the
    /// set that serves a last floor, or is aged, is queued for re-measure as for any caller. Null measures every cold view
    /// inline.
    /// </summary>
    public static Task<RollupCoverage> DetectRollupCoverageAsync(
        NpgsqlDataSource dataSource, RollupAvailability availability, IReadOnlyCollection<string>? inlineViews, CancellationToken cancellationToken)
        => MeasureRollupCoverageAsync(dataSource, availability, DateTime.UtcNow, inlineViews, cancellationToken);

    /// <summary>
    /// The coverage cycle behind <see cref="DetectRollupCoverageAsync(NpgsqlDataSource, RollupAvailability, CancellationToken)"/>.
    ///
    /// <para>#5808: a view whose cached identity (oldest chunk, materialization hypertable, database) matches the catalog is
    /// served from the cache at any age, and queued for the drain when at least <see cref="RollupFloorMaxReuse"/> old. A view
    /// with a new or changed identity takes its floor from the catalog: no bucket is earlier than its oldest chunk's range
    /// start, so when a bucket sits exactly there (<see cref="RollupCatalogFloorCheckSql"/>) the range start IS the floor.
    /// Otherwise the oldest chunk starts before the first real bucket (a young rollup, or one created over existing history),
    /// the range start would claim coverage the view lacks, and the drain measures it with <c>min(bucket)</c>
    /// (<see cref="DrainRollupFloorWorkAsync"/>). Until then it is served its LAST floor when only its oldest chunk changed
    /// (a compression job replaces the chunk without moving the floor, a retention drop moves it later by one chunk). A view
    /// with no last floor to serve is measured on the calling thread to completion (#5818: a null floor would route a
    /// past-horizon window to raw), unless the drain already holds it or its last measure failed, which serves none. An answer
    /// that serves a last floor or none for a cold view carries <see cref="RollupCoverage.FloorsPending"/>, so no caller
    /// caches it. No statement names more than one rollup to find a floor.</para>
    ///
    /// <para>A failed chunk-catalog read serves every cached floor and queues each aged one to the drain against its cached
    /// identity. It logs at Warning on the first failure and once an hour while it persists.</para>
    ///
    /// <para>The raw tables' oldest rows are cached the same way: read inline only when a table has no entry for this
    /// database, refreshed in the background once an entry is <see cref="RollupFloorMaxReuse"/> old.</para>
    /// </summary>
    private static async Task<RollupCoverage> MeasureRollupCoverageAsync(
        NpgsqlDataSource dataSource, RollupAvailability availability, DateTime now, IReadOnlyCollection<string>? inlineViews, CancellationToken cancellationToken)
    {
        if (dataSource is null)
        {
            throw new ArgumentNullException(nameof(dataSource));
        }

        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());

        Dictionary<string, RollupChunkIdentity>? chunksNow = null;
        Dictionary<string, string?>? rawChunksNow = null;
        long databaseOid = 0;
        var oldestChunkSql = RollupOldestChunkSql(availability);
        if (oldestChunkSql is not null)
        {
            try
            {
                var read = new Dictionary<string, RollupChunkIdentity>(StringComparer.Ordinal);
                var rawRead = new Dictionary<string, string?>(StringComparer.Ordinal);
                await using var chunkCommand = dataSource.CreateCommand(oldestChunkSql);
                chunkCommand.CommandTimeout = JobCatalogReadTimeoutSeconds;
                await using var chunkReader = await chunkCommand.ExecuteReaderAsync(cancellationToken);
                while (await chunkReader.ReadAsync(cancellationToken))
                {
                    var view = chunkReader.GetString(0);
                    var chunkName = await chunkReader.IsDBNullAsync(1, cancellationToken) ? null : chunkReader.GetString(1);
                    DateTime? rangeStart = await chunkReader.IsDBNullAsync(2, cancellationToken) ? null : chunkReader.GetDateTime(2);
                    var materializationHypertable = await chunkReader.IsDBNullAsync(3, cancellationToken) ? null : chunkReader.GetString(3);
                    var oid = await chunkReader.IsDBNullAsync(4, cancellationToken) ? 0L : chunkReader.GetInt64(4);
                    databaseOid = oid;
                    if (chunkReader.GetBoolean(5))
                    {
                        rawRead[view] = chunkName;
                        continue;
                    }

                    read[view] = new RollupChunkIdentity(chunkName, materializationHypertable, oid, rangeStart);
                }

                chunksNow = read;
                rawChunksNow = rawRead;
                lock (cache.Lock)
                {
                    cache.CatalogFailingSince = null;
                    cache.CatalogFailureWarnedAt = null;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* A failed catalog read serves what the cache holds, queues the aged entries and the rest, below. */
                chunksNow = null;
                LogRollupCatalogReadFailure(cache, now, ex);
            }
        }

        Dictionary<string, RollupFloorCacheEntry> cachedSnapshot;
        Dictionary<string, RawFloorCacheEntry> rawSnapshot;
        lock (cache.Lock)
        {
            cachedSnapshot = new Dictionary<string, RollupFloorCacheEntry>(cache.ByView, StringComparer.Ordinal);
            rawSnapshot = new Dictionary<string, RawFloorCacheEntry>(cache.Raw, StringComparer.Ordinal);
        }

        /* A failed catalog read reports no database: keep the one the raw floors were read in, so a background raw
           refresh is stamped with it and the next successful read does not take them for another database's. */
        if (chunksNow is null && databaseOid == 0)
        {
            databaseOid = rawSnapshot.Values.Select(e => e.DatabaseOid).FirstOrDefault(oid => oid != 0);
        }

        /* The raw floors: read inline for a table with no entry (or one from another database), and, when the catalog
           was read, for a table whose oldest chunk changed since its floor was read (a drop_chunks retention pass, seen
           on this probe rather than an hour later) or that has no chunk at all (a plain table whose hypertable
           conversion failed, or an empty one: the degenerate case, cheap on an indexed heap, read on every probe). */
        var rawMissing = RolledRawTables
            .Where(t => RawFloorNeedsRead(rawSnapshot.TryGetValue(t, out var entry), entry, databaseOid, rawChunksNow, t))
            .ToArray();
        if (rawMissing.Length > 0)
        {
            var fresh = await ReadRawFloorsAsync(dataSource, rawMissing, now, databaseOid, rawChunksNow, cancellationToken);
            lock (cache.Lock)
            {
                foreach (var (table, entry) in fresh)
                {
                    cache.Raw[table] = entry;
                    rawSnapshot[table] = entry;
                }
            }
        }

        /* #5818: a cached raw floor is checked on every probe, because its oldest chunk staying the same does not keep it
           exact. A DELETE inside that chunk (a removed server's rows) or a row written before the floor into it (a
           backdated insert, as the live trend tests do) moves the true oldest row without touching the catalog, and a
           stale floor later than the truth makes RawReaches call a covered window unserved: the "quiet window" answer
           became "recorded only since <floor>", and window_truncated came back true. Dev read min(collection_time) on
           every probe, so it never served one. The check is one statement for every cached table, an exact-match probe
           and a nothing-earlier probe at the floor (chunk exclusion and the compressed batches' min/max metadata keep
           both to the oldest chunk and stop at the first row, so no sort), and only a table that fails it is re-read. */
        var rawToCheck = RolledRawTables.Where(t => !rawMissing.Contains(t) && rawSnapshot.ContainsKey(t)).ToArray();
        if (rawToCheck.Length > 0)
        {
            var moved = await RawFloorsThatMovedAsync(dataSource, rawToCheck, rawSnapshot, cancellationToken);
            if (moved.Length > 0)
            {
                var reread = await ReadRawFloorsAsync(dataSource, moved, now, databaseOid, rawChunksNow, cancellationToken);
                lock (cache.Lock)
                {
                    foreach (var (table, entry) in reread)
                    {
                        cache.Raw[table] = entry;
                        rawSnapshot[table] = entry;
                    }
                }

                rawMissing = rawMissing.Concat(moved).ToArray();
            }
        }

        var rawAged = RolledRawTables.Any(t => !rawMissing.Contains(t) && rawSnapshot.TryGetValue(t, out var entry) && now - entry.MeasuredAtUtc >= RollupFloorMaxReuse);

        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var served = new Dictionary<string, RollupFloorCacheEntry>(StringComparer.Ordinal);
        var cold = new List<RollupFloorJob>();
        var aged = new List<RollupFloorJob>();
        var catalogHits = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
        var newEntries = new Dictionary<string, RollupFloorCacheEntry>(StringComparer.Ordinal);
        var lastFloor = new HashSet<string>(StringComparer.Ordinal);

        /* A present view the catalog did not return gets the identity "not in the catalog", cached like any other, so it
           is measured once (in the background) and not again until the catalog lists it. */
        var identities = new Dictionary<string, RollupChunkIdentity>(StringComparer.Ordinal);
        foreach (var (view, _, _, _, _) in RollupViews)
        {
            if (chunksNow is not null && availability.Has(view))
            {
                identities[view] = chunksNow.TryGetValue(view, out var listed) ? listed : new RollupChunkIdentity(null, null, databaseOid);
            }
        }

        var plan = PlanRollupFloorMeasurements(cachedSnapshot, identities, availability, now);

        foreach (var (view, _, _, _, bucketWidth) in RollupViews)
        {
            if (!availability.Has(view))
            {
                continue;
            }

            var hasEntry = cachedSnapshot.TryGetValue(view, out var entry);

            if (chunksNow is null)
            {
                if (hasEntry)
                {
                    served[view] = entry;
                    if (now - entry.MeasuredAtUtc >= RollupFloorMaxReuse)
                    {
                        /* Re-measured against the identity it was measured with: the read that would say otherwise failed. */
                        aged.Add(new RollupFloorJob(
                            view,
                            new RollupChunkIdentity(entry.ChunkName, entry.MaterializationHypertable, entry.DatabaseOid),
                            "aged, and the chunk catalog read failed",
                            now));
                    }
                }
                else
                {
                    cold.Add(new RollupFloorJob(view, default, "the chunk catalog read failed", now));
                }

                continue;
            }

            var identity = identities[view];
            if (!plan.Inline.Contains(view))
            {
                served[view] = entry;
                if (plan.Background.Contains(view))
                {
                    aged.Add(new RollupFloorJob(view, identity, "aged", now));
                }

                continue;
            }

            var reason = RollupFloorColdReason(hasEntry, entry, identity, catalogMiss: !chunksNow.ContainsKey(view)) ?? "no entry";

            if (identity.RangeStart is DateTime rangeStart
                && IsBucketAligned(rangeStart, bucketWidth)
                && await RollupCatalogFloorHoldsAsync(dataSource, view, rangeStart, cancellationToken))
            {
                catalogHits[view] = rangeStart;
                newEntries[view] = new RollupFloorCacheEntry(identity.ChunkName, identity.MaterializationHypertable, rangeStart, now, null, identity.DatabaseOid);
                continue;
            }

            /* Only the oldest chunk changed: serve the last floor while the drain re-measures. A compression job
               replaces the chunk without moving the floor; a retention drop moves it later by one chunk. A null floor
               here would send the read to raw, and a 30-day window would return raw's few days as if complete. The
               answer is pending (below), so no caller caches it: the over-claim lasts only until the drain lands the
               fresh floor, seconds on a live store, not a caller's 5-minute re-probe interval. */
            if (hasEntry
                && !entry.NoFloor
                && identity.ChunkName is not null
                && string.Equals(entry.MaterializationHypertable, identity.MaterializationHypertable, StringComparison.Ordinal)
                && entry.DatabaseOid == identity.DatabaseOid)
            {
                served[view] = entry;
                lastFloor.Add(view);
            }

            cold.Add(new RollupFloorJob(view, identity, reason, now));
        }

        /* #5329: a served floor can still have an EARLIER true floor when earlier buckets were filled into the chunk the
           cache already knows. Not when the served floor is that chunk's range start: nothing in it is earlier. #10226: not
           for a frozen rollup either (FrozenRollupAggregates): nothing refreshes it, so nothing fills an earlier bucket. */
        var checkEarlier = served
            .Where(kv => !kv.Value.NoFloor
                && !IsFrozenRollupAggregate(kv.Key)
                && chunksNow is not null
                && chunksNow.TryGetValue(kv.Key, out var id)
                && (id.RangeStart is not DateTime start || kv.Value.Floor > start))
            .Select(kv => kv.Key)
            .ToList();
        /* #10226: a caller that reads the floors of some views only (inlineViews) does not route the compose raw edges, which is what the io children's
           floors serve, so only a full cycle reads them, in the same statement as the earlier-floor check. */
        var ioChildren = inlineViews is null ? IoChildrenToProbe(availability) : Array.Empty<string>();
        var (movedEarlier, ioChildFloors) = await ReadEarlierRollupFloorsAsync(dataSource, checkEarlier, cachedSnapshot, ioChildren, cancellationToken);
        foreach (var (view, earlier) in movedEarlier)
        {
            catalogHits[view] = earlier;
            newEntries[view] = served[view] with { Floor = earlier, MeasuredAtUtc = now };
            served.Remove(view);
        }

        lock (cache.Lock)
        {
            ApplyRollupFloorMeasurements(cache.ByView, catalogHits, newEntries, availability);
        }

        /* The one inline cold path: a cold view with no floor to serve (a store's first probe, before the warm-up lands; a
           view that was empty and now has rows; a new view; a changed hypertable or database) is measured on the calling
           thread, one statement per view (up to RollupColdMeasureParallelism of them at once, #10098), to completion. #5818: it had a 5 s budget, and a view the budget did not reach
           was served a null floor, which routes a past-horizon window to raw as if raw covered it and makes the hourly
           route's empty answer say the rollup materialized nothing; under CI load the first probe ran out of it. Which
           kind of nothing a read found must not depend on a clock, so only the caller's token stops it. A view served
           its last floor is left to the drain, and so is one the drain holds or whose retry is not due (pending). A caller that reads
           the floors of a set measures those inline and leaves every other cold view alone. The drain runs on the caller's data source,
           so a caller that disposes it right after the probe would otherwise never see the floor land. #11579: a view another probe of
           the store is already measuring inline on the same identity is awaited and shares that outcome, and a view whose entry landed
           since this probe read its snapshot is not measured again, so two probes that reach a cold store together (a Viewer's warm-up
           and its first read) measure each view once. */
        if (cold.Any(j => !lastFloor.Contains(j.View) && (inlineViews is null || inlineViews.Contains(j.View))))
        {
            ILogger? inlineLogger;
            HashSet<string> held;
            Func<string, CancellationToken, Task>? inlineHook;
            lock (cache.Lock)
            {
                inlineLogger = cache.Logger;
                held = RollupFloorViewsHeld(cache, cold);
                inlineHook = cache.InlineMeasureHook;
            }

            /* Served its last floor (the drain re-measures it), the drain already holds it (queued or measuring), its last
               measure failed and its retry is not due, or (#10098) the caller reads no floor of it: it stays cold, and the
               answer is pending. */
            var inlineJobs = cold
                .Where(job => !lastFloor.Contains(job.View)
                    && !held.Contains(job.View)
                    && (inlineViews is null || inlineViews.Contains(job.View)))
                .ToArray();

            /* #10098: up to RollupColdMeasureParallelism views at once, each on its own connection from the same data source.
               A cold first probe costs about the slowest view, not the sum of them. Results are applied after every measure
               finished, so the plain dictionaries below are never written from two threads. */
            foreach (var measure in await MeasureColdRollupFloorsAsync(dataSource, cache, inlineJobs, inlineLogger, inlineHook, cancellationToken))
            {
                /* A failed measure was recorded where it ran (#11579), and its view stays cold: the answer is pending. */
                if (measure.Failure is null)
                {
                    cold.Remove(measure.Job);
                    newEntries[measure.Job.View] = measure.Entry!.Value;
                }
            }
        }

        /* A caller that reads the floors of a set queues no cold view outside it that has no last floor to serve (#10098). Such a
           view stays cold and unqueued, so a caller that reads it finds it not held and measures it on its own call. Queued
           behind the serial drain it would be held and skipped by every all-views probe until the drain reached it, and each of
           those probes would route on a null floor. A view that serves a last floor is queued as ever: it has a floor to route
           on while the drain re-measures it. */
        var queued = inlineViews is null
            ? cold
            : cold.Where(job => inlineViews.Contains(job.View) || lastFloor.Contains(job.View)).ToList();

        /* Always: with nothing new to queue it still restarts a drain that stopped on a disposed data source with work
           left in the queue. */
        EnqueueRollupFloorWork(dataSource, cache, queued.Concat(aged), rawAged ? now : null, databaseOid);

        /* Every view still in cold has no floor measured against the identity the catalog reports now: either none (its
           floor is not known yet) or its LAST floor, from a chunk that changed. Both answers are pending, so neither
           ComposeStoreAvailability nor the Viewer caches them for its re-probe interval: the next probe after the drain
           lands the fresh floor serves it. */
        var floorsPending = cold.Count > 0;

        var withFloors = new Dictionary<string, RollupFloorCacheEntry>(StringComparer.Ordinal);
        foreach (var (view, entry) in served.Concat(newEntries))
        {
            if (entry.NoFloor)
            {
                continue;
            }

            floors[view] = entry.Floor;
            withFloors[view] = entry;
        }

        /* #7240: the ceiling is read on every probe, for the views served from the cache too. It moves with every refresh,
           while a cached floor is trusted for an hour and then served as it is, so a ceiling kept with the floor was hours old
           after a quiet spell and a fleet read of a 24 hour window fell to raw. One catalog statement for all of them. A store
           where that statement does not resolve (a TimescaleDB older than 2.12 has no _timescaledb_functions schema, or the
           role cannot use it) is read view by view the way GetAsync always read it, max(bucket) plus the bucket width, which is
           still fresh on every probe. Only a store where that fails too falls back to the ceiling cached with the floor. */
        Dictionary<string, DateTime>? freshCeilings = null;
        if (withFloors.Count > 0)
        {
            try
            {
                freshCeilings = await RollupMaterializationWatermark.GetManyAsync(dataSource, withFloors.Keys.ToArray(), JobCatalogReadTimeoutSeconds, cancellationToken);
                Func<string, bool>? dropFromWatermark;
                lock (cache.Lock)
                {
                    cache.CeilingReadWarnedAt = null;
                    dropFromWatermark = cache.WatermarkDropHook;
                }

                if (dropFromWatermark is not null)
                {
                    freshCeilings = freshCeilings.Where(kv => !dropFromWatermark(kv.Key)).ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);
                }
            }
            catch (PostgresException batchFailure)
            {
                freshCeilings = await ReadRollupCeilingsPerViewAsync(dataSource, cache, withFloors.Keys, now, batchFailure, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LogRollupCeilingReadFailure(cache, now, ex);
            }
        }

        /* #11841: the ceiling cached beside a floor read from the catalog is the one this probe's watermark statement just returned, so a
           cold store sends one statement for every view's ceiling and not one or two per rollup. A view that statement did not return
           (it failed, or the view has no watermark) is read on its own. Until then the entry published above holds no ceiling. Another
           probe needs that cached ceiling only when its own watermark read misses the view too, so the gap is accepted. */
        foreach (var view in catalogHits.Keys.Where(v => !movedEarlier.ContainsKey(v)).ToArray())
        {
            DateTime? ceiling = freshCeilings is not null && freshCeilings.TryGetValue(view, out var watermark)
                ? watermark
                : await ReadCeilingCachedWithFloorAsync(dataSource, cache, view, RollupViews.First(r => r.View == view).BucketWidth, cancellationToken);
            var written = newEntries[view];
            newEntries[view] = written with { Ceiling = ceiling };
            withFloors[view] = withFloors[view] with { Ceiling = ceiling };
            lock (cache.Lock)
            {
                /* Only the entry this probe wrote: another probe may have measured the view since. */
                if (cache.ByView.TryGetValue(view, out var held) && held == written)
                {
                    cache.ByView[view] = newEntries[view];
                }
            }
        }

        var ceilings = ComposeRollupCeilings(withFloors, freshCeilings);

        var rawOldest = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var (table, entry) in rawSnapshot)
        {
            if (entry.Oldest is DateTime oldest)
            {
                rawOldest[table] = oldest;
            }
        }

        var lastBuckets = await ReadLegacyDailyLastBucketsAsync(dataSource, cache, availability, floors, ceilings, chunksNow, databaseOid, inlineViews, now, cancellationToken);

        return new RollupCoverage(floors, rawOldest, availability, ceilings)
        {
            FloorsPending = floorsPending,
            PendingViews = cold.Select(job => job.View).ToArray(),
            LastBuckets = lastBuckets,
            IoChildFloors = ioChildFloors,
        };
    }

    /// <summary>
    /// #10226: the first hour each io sample-count child in <paramref name="ioChildren"/> holds a row for
    /// (<see cref="RollupCoverage.IoChildFloors"/>), one <c>min(bucket)</c> per child. The coverage cycle reads these in its
    /// earlier-floor statement, and this is the fallback when that fails. A child that is absent, empty or unreadable has no
    /// entry, which <see cref="RollupCoverage.IoChildCovers"/> reads as "does not cover", so the interval hourly keeps the panel.
    /// </summary>
    private static async Task<Dictionary<string, DateTime>> ReadIoChildFloorsAsync(
        NpgsqlDataSource dataSource, string[] ioChildren, CancellationToken cancellationToken)
    {
        var childFloors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var child in ioChildren)
        {
            try
            {
                await using var command = dataSource.CreateCommand($"SELECT min(bucket) FROM collect.{child}");
                command.CommandTimeout = JobCatalogReadTimeoutSeconds;
                if (await command.ExecuteScalarAsync(cancellationToken) is DateTime floor)
                {
                    childFloors[child] = floor;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _ = ex;
            }
        }

        return childFloors;
    }

    /// <summary>
    /// #10239: the newest bucket each legacy daily of <see cref="SupersededDailyRollups"/> holds a row for, one
    /// <c>max(bucket)</c> per view, for <see cref="RollupCoverage.DailyStitchBoundary"/>, which must not hand a day to a legacy
    /// that ends before it. #10226: each frozen interval daily of <see cref="IoSupersededDailyRollups"/> is read the same way.
    /// Only a legacy with a floor beside an existing successor daily is read, because only that pair is stitched. The legacy
    /// stopped taking new days at the #3653 freeze, so the answer is cached per store with the floors' identity and the view's
    /// materialization ceiling, and measured again only when either changes. A view whose measure fails is left out (an
    /// unknown end, which the boundary reads as "the legacy holds the first day") and retried after
    /// <see cref="RollupFloorRetryDelay"/>. A caller reading <paramref name="inlineViews"/> only does not measure a view
    /// outside it, and a failed chunk-catalog read (<paramref name="chunksNow"/> null) measures nothing and serves the cache.
    /// </summary>
    private static async Task<Dictionary<string, DateTime>> ReadLegacyDailyLastBucketsAsync(
        NpgsqlDataSource dataSource,
        RollupFloorCache cache,
        RollupAvailability availability,
        Dictionary<string, DateTime> floors,
        Dictionary<string, DateTime> ceilings,
        Dictionary<string, RollupChunkIdentity>? chunksNow,
        long databaseOid,
        IReadOnlyCollection<string>? inlineViews,
        DateTime now,
        CancellationToken cancellationToken)
    {
        var lastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var stitchedDailies = SupersededDailyRollups.Select(p => (Legacy: p.LegacyDaily, Successor: p.SuccessorDaily))
            .Concat(IoSupersededDailyRollups.Select(p => (Legacy: p.IntervalDaily, Successor: p.IoDaily)));
        foreach (var (legacyDaily, successorDaily) in stitchedDailies)
        {
            if (!availability.Has(legacyDaily) || !availability.Has(successorDaily) || !floors.ContainsKey(legacyDaily))
            {
                continue;
            }

            string? hypertable = null;
            var oid = databaseOid;
            if (chunksNow is not null && chunksNow.TryGetValue(legacyDaily, out var identity))
            {
                hypertable = identity.MaterializationHypertable;
                oid = identity.DatabaseOid;
            }

            DateTime? ceiling = ceilings.TryGetValue(legacyDaily, out var ceilingValue) ? ceilingValue : null;
            LegacyLastBucketEntry entry;
            bool held;
            lock (cache.Lock)
            {
                held = cache.LastBuckets.TryGetValue(legacyDaily, out entry);
            }

            var current = held
                && (chunksNow is null
                    || (string.Equals(entry.MaterializationHypertable, hypertable, StringComparison.Ordinal)
                        && entry.DatabaseOid == oid
                        && entry.Ceiling == ceiling))
                && (entry.LastBucket is not null || now - entry.MeasuredAtUtc < RollupFloorRetryDelay(1));
            if (!current)
            {
                if (chunksNow is null || (inlineViews is not null && !inlineViews.Contains(legacyDaily)))
                {
                    if (held && entry.LastBucket is DateTime stale)
                    {
                        lastBuckets[legacyDaily] = stale;
                    }

                    continue;
                }

                DateTime? measured = null;
                try
                {
                    await using var command = dataSource.CreateCommand($"SELECT max(bucket) FROM collect.{legacyDaily}");
                    command.CommandTimeout = JobCatalogReadTimeoutSeconds;
                    measured = await command.ExecuteScalarAsync(cancellationToken) is DateTime bucket ? bucket : null;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _ = ex;
                }

                entry = new LegacyLastBucketEntry(hypertable, oid, ceiling, measured, now);
                lock (cache.Lock)
                {
                    cache.LastBuckets[legacyDaily] = entry;
                }
            }

            if (entry.LastBucket is DateTime last)
            {
                lastBuckets[legacyDaily] = last;
            }
        }

        return lastBuckets;
    }

    /// <summary>#10098: how many cold rollup floors the calling thread measures at once. Each measure rents its own connection, so
    /// the bound is also the connections one coverage probe holds for them.</summary>
    internal const int RollupColdMeasureParallelism = 4;

    /// <summary>One inline floor measure's outcome for the probe that asked for it: the entry it holds, or the failure the measure hit
    /// (never a cancellation, which propagates). A failure is recorded once, by the probe that ran the measure.</summary>
    private readonly record struct ColdFloorMeasure(RollupFloorJob Job, RollupFloorCacheEntry? Entry, Exception? Failure);

    /// <summary>
    /// #10098: measures <paramref name="jobs"/> at most <see cref="RollupColdMeasureParallelism"/> at a time and returns every
    /// outcome in the jobs' order. No clock stops a measure (#5818): only <paramref name="cancellationToken"/> does, and it
    /// propagates once every started measure has ended. A failure is recorded (<see cref="RecordRollupFloorFailure"/>) and
    /// returned without stopping the others. <paramref name="hook"/> is awaited with each view's name just before its measure,
    /// inside the bound.
    ///
    /// <para>#11579: a view is measured once at a time per store. A probe asking for a view another probe is measuring against
    /// the same identity (<see cref="RollupFloorCache.InlineMeasuring"/>) awaits that outcome and holds no slot while it waits,
    /// and a view whose entry another probe wrote after this probe's snapshot is not measured again. Two callers reaching the
    /// same cold views together (a warm-up and a first routed read) otherwise contend on the pool and the statement timeout
    /// until a measure fails. A measure its own caller cancelled hands its joiners no answer, and each live joiner measures the
    /// view itself.</para>
    /// </summary>
    private static async Task<ColdFloorMeasure[]> MeasureColdRollupFloorsAsync(
        NpgsqlDataSource dataSource,
        RollupFloorCache cache,
        RollupFloorJob[] jobs,
        ILogger? logger,
        Func<string, CancellationToken, Task>? hook,
        CancellationToken cancellationToken)
    {
        if (jobs.Length == 0)
        {
            return Array.Empty<ColdFloorMeasure>();
        }

        using var gate = new SemaphoreSlim(RollupColdMeasureParallelism);
        var measures = jobs.Select(async job =>
        {
            while (true)
            {
                Task<InlineFloorOutcome>? running = null;
                TaskCompletionSource<InlineFloorOutcome>? lead = null;
                Func<string, CancellationToken, Task>? joinHook = null;
                RollupFloorCacheEntry? landed = null;
                lock (cache.Lock)
                {
                    if (cache.InlineMeasuring.TryGetValue(job.View, out var inFlight)
                        && inFlight.Identity == job.Identity
                        && !inFlight.Outcome.IsCompleted)
                    {
                        running = inFlight.Outcome;
                        joinHook = cache.InlineJoinHook;
                    }
                    else if (cache.ByView.TryGetValue(job.View, out var current) && RollupFloorEntryMatches(current, job.Identity))
                    {
                        landed = current;
                    }
                    else
                    {
                        lead = new TaskCompletionSource<InlineFloorOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
                        cache.InlineMeasuring[job.View] = new InlineFloorMeasure(job.Identity, lead.Task);
                    }
                }

                if (landed is not null)
                {
                    return new ColdFloorMeasure(job, landed, null);
                }

                if (running is not null)
                {
                    if (joinHook is not null)
                    {
                        await joinHook(job.View, cancellationToken);
                    }

                    var joined = await running.WaitAsync(cancellationToken);
                    if (joined.Stopped)
                    {
                        continue;
                    }

                    return new ColdFloorMeasure(job, joined.Entry, joined.Failure);
                }

                var outcome = new InlineFloorOutcome(null, null, Stopped: true);
                try
                {
                    await gate.WaitAsync(cancellationToken);
                    try
                    {
                        if (hook is not null)
                        {
                            await hook(job.View, cancellationToken);
                        }

                        outcome = new InlineFloorOutcome(await MeasureOneRollupFloorAsync(dataSource, cache, job, logger, cancellationToken), null, Stopped: false);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        RecordRollupFloorFailure(cache, job, ex, logger);
                        outcome = new InlineFloorOutcome(null, ex, Stopped: false);
                    }
                    finally
                    {
                        gate.Release();
                    }
                }
                finally
                {
                    lock (cache.Lock)
                    {
                        if (cache.InlineMeasuring.TryGetValue(job.View, out var mine) && ReferenceEquals(mine.Outcome, lead!.Task))
                        {
                            cache.InlineMeasuring.Remove(job.View);
                        }
                    }

                    lead!.SetResult(outcome);
                }

                return new ColdFloorMeasure(job, outcome.Entry, outcome.Failure);
            }
        }).ToArray();

        return await Task.WhenAll(measures);
    }

    /// <summary>#5808: the views in <paramref name="jobs"/> the inline path must not measure: queued for the drain, being
    /// measured by it, or failed on this identity with the retry not yet due. Call under the cache's lock.</summary>
    private static HashSet<string> RollupFloorViewsHeld(RollupFloorCache cache, IEnumerable<RollupFloorJob> jobs)
    {
        var held = new HashSet<string>(cache.Pending.Keys, StringComparer.Ordinal);
        if (cache.Measuring is RollupFloorJob measuring)
        {
            held.Add(measuring.View);
        }

        foreach (var job in jobs)
        {
            if (RollupFloorRetryNotDue(cache, job))
            {
                held.Add(job.View);
            }
        }

        return held;
    }

    /// <summary>#5808: <paramref name="job"/>'s view failed its last measure on this same identity and its retry is not due
    /// yet. Call under the cache's lock.</summary>
    private static bool RollupFloorRetryNotDue(RollupFloorCache cache, RollupFloorJob job)
        => cache.Failing.TryGetValue(job.View, out var failure)
            && failure.Identity == job.Identity
            && job.Now < failure.RetryAt;

    /// <summary>
    /// #11483 pure: how long a view whose floor measure failed <paramref name="failures"/> times in a row, the last one
    /// <paramref name="timedOut"/> or not, waits before the next try. Any other failure waits
    /// <see cref="RollupFloorRetryDelay"/>. A statement timeout is usually contention (a duplicate cold measure, a refresh
    /// job, a busy store), so the first is retried by the very next probe and a run of them backs off one step behind the
    /// others. Until that retry the view is held, its floor is pending and a High Impact read answers raw
    /// (<see cref="RollupFloorRetryNotDue"/>).
    /// </summary>
    internal static TimeSpan RollupFloorRetryDelayFor(int failures, bool timedOut)
        => !timedOut ? RollupFloorRetryDelay(failures)
            : failures <= 1 ? TimeSpan.Zero
            : RollupFloorRetryDelay(failures - 1);

    /// <summary>
    /// #5808: notes a failed floor measure of <paramref name="job"/>'s view and when to try again
    /// (<see cref="RollupFloorRetryDelayFor"/>). The first failure logs at Debug, the second in a row once at Warning, later
    /// ones at Debug. A stopped drain or a disposed data source is not the view's failure and is not counted.
    /// </summary>
    private static void RecordRollupFloorFailure(RollupFloorCache cache, RollupFloorJob job, Exception ex, ILogger? logger)
    {
        if (ex is OperationCanceledException or ObjectDisposedException)
        {
            logger?.LogDebug(
                "Rollup coverage floor measure for {View} stopped; the next probe queues it again: {ExceptionType}: {Message}",
                job.View, ex.GetType().Name, ex.Message);
            return;
        }

        RollupFloorFailure failure;
        bool warn;
        var timedOut = IsStatementTimeout(ex, CancellationToken.None);
        TimeSpan retryDelay;
        lock (cache.Lock)
        {
            var count = cache.Failing.TryGetValue(job.View, out var previous) && previous.Identity == job.Identity ? previous.Count + 1 : 1;
            warn = count >= 2 && !(count > 2 && previous.Warned);
            retryDelay = RollupFloorRetryDelayFor(count, timedOut);
            failure = new RollupFloorFailure(job.Identity, count, job.Now + retryDelay, Warned: count >= 2);
            cache.Failing[job.View] = failure;
        }

        if (warn)
        {
            logger?.LogWarning(
                "Rollup coverage floor measure for {View} failed {Count} times in a row ({Reason}); retrying in {RetryMinutes} min, at most {MaxMinutes} min apart, logged at Debug from now on: {ExceptionType}: {Message} (#5808).",
                job.View, failure.Count, job.Reason, (long)retryDelay.TotalMinutes, (long)RollupFloorMaxReuse.TotalMinutes, ex.GetType().Name, ex.Message);
        }
        else
        {
            logger?.LogDebug(
                "Rollup coverage floor measure for {View} failed ({Count} in a row); retrying in {RetryMinutes} min: {ExceptionType}: {Message}",
                job.View, failure.Count, (long)retryDelay.TotalMinutes, ex.GetType().Name, ex.Message);
        }
    }

    /// <summary>
    /// #11579: the ceiling cached beside <paramref name="view"/>'s floor, read after the floor was found. It is only the cached
    /// fallback of <see cref="ComposeRollupCeilings"/>, since every probe reads each view's fresh ceiling. A read that throws
    /// (a client command timeout, or a failure <see cref="RollupMaterializationWatermark.GetAsync"/> does not absorb) costs
    /// only that cached ceiling, which stays null, not the floor just found. A caller's cancellation and a disposed data
    /// source still propagate. <see cref="RollupFloorCache.CeilingReadHook"/> is a test seam awaited first with the view's name.
    /// </summary>
    private static async Task<DateTime?> ReadCeilingCachedWithFloorAsync(
        NpgsqlDataSource dataSource, RollupFloorCache cache, string view, TimeSpan bucketWidth, CancellationToken cancellationToken)
    {
        try
        {
            Func<string, CancellationToken, Task>? hook;
            lock (cache.Lock)
            {
                hook = cache.CeilingReadHook;
            }

            if (hook is not null)
            {
                await hook(view, cancellationToken);
            }

            return await RollupMaterializationWatermark.GetAsync(dataSource, view, bucketWidth, JobCatalogReadTimeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or ObjectDisposedException))
        {
            ILogger? logger;
            lock (cache.Lock)
            {
                logger = cache.Logger;
            }

            logger?.LogDebug(
                "Rollup coverage ceiling read for {View} did not complete, so no ceiling is cached with its floor: {ExceptionType}: {Message}",
                view, ex.GetType().Name, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// #7240: the ceilings a probe reports. A view's ceiling is the watermark this probe read for it
    /// (<paramref name="fresh"/>). A view that read did not return (<paramref name="fresh"/> is null when the whole statement
    /// failed) keeps the ceiling cached with its floor, if any.
    /// </summary>
    internal static Dictionary<string, DateTime> ComposeRollupCeilings(
        IReadOnlyDictionary<string, RollupFloorCacheEntry> held, IReadOnlyDictionary<string, DateTime>? fresh)
    {
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var (view, entry) in held)
        {
            if (fresh is not null && fresh.TryGetValue(view, out var watermark))
            {
                ceilings[view] = watermark;
            }
            else if (entry.Ceiling is DateTime cached)
            {
                ceilings[view] = cached;
            }
        }

        return ceilings;
    }

    /// <summary>
    /// #7240: the fallback when the one-statement watermark read (<see cref="RollupMaterializationWatermark.GetManyAsync"/>)
    /// fails with a <see cref="PostgresException"/>: each view's ceiling from <see cref="RollupMaterializationWatermark.GetAsync"/>,
    /// which answers <c>max(bucket)</c> plus the bucket width when <c>cagg_watermark</c> does not resolve. That is an expected
    /// store shape and the answer is fresh, so it logs at Debug. A view that read does not answer keeps the ceiling cached
    /// with its floor, and when none answers the original failure is logged at Warning.
    /// </summary>
    private static async Task<Dictionary<string, DateTime>?> ReadRollupCeilingsPerViewAsync(
        NpgsqlDataSource dataSource, RollupFloorCache cache, IEnumerable<string> views, DateTime now,
        PostgresException batchFailure, CancellationToken cancellationToken)
    {
        var widths = new Dictionary<string, TimeSpan>(StringComparer.Ordinal);
        foreach (var (view, _, _, _, width) in RollupViews)
        {
            widths[view] = width;
        }

        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var asked = 0;
        try
        {
            foreach (var view in views)
            {
                if (!widths.TryGetValue(view, out var width))
                {
                    continue;
                }

                asked++;
                if (await RollupMaterializationWatermark.GetAsync(dataSource, view, width, JobCatalogReadTimeoutSeconds, cancellationToken) is DateTime ceiling)
                {
                    ceilings[view] = ceiling;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogRollupCeilingReadFailure(cache, now, ex);
            return null;
        }

        if (asked > 0 && ceilings.Count == 0)
        {
            LogRollupCeilingReadFailure(cache, now, batchFailure);
            return null;
        }

        ILogger? logger;
        lock (cache.Lock)
        {
            cache.CeilingReadWarnedAt = null;
            logger = cache.Logger;
        }

        logger?.LogDebug(
            "Rollup coverage watermark batch read failed, so the ceilings are read per view as max(bucket) plus the bucket width: {ExceptionType}: {Message}",
            batchFailure.GetType().Name, batchFailure.Message);
        return ceilings;
    }

    /// <summary>
    /// #7240: logs a failed per-probe watermark read at Warning on the first failure and again each hour
    /// (<see cref="RollupFloorMaxReuse"/>) it persists, at Debug in between. A successful read resets it.
    /// </summary>
    private static void LogRollupCeilingReadFailure(RollupFloorCache cache, DateTime now, Exception ex)
    {
        ILogger? logger;
        bool warn;
        lock (cache.Lock)
        {
            logger = cache.Logger;
            warn = cache.CeilingReadWarnedAt is not DateTime warnedAt || now - warnedAt >= RollupFloorMaxReuse;
            if (warn)
            {
                cache.CeilingReadWarnedAt = now;
            }
        }

        if (logger is null)
        {
            return;
        }

        if (warn)
        {
            logger.LogWarning(
                "Rollup coverage watermark read failed, so each rollup reports the ceiling cached with its floor, which can be hours old (#7240): {ExceptionType}: {Message}",
                ex.GetType().Name, ex.Message);
        }
        else
        {
            logger.LogDebug("Rollup coverage watermark read failed again: {ExceptionType}: {Message}", ex.GetType().Name, ex.Message);
        }
    }

    /// <summary>
    /// #5808: logs a failed chunk-catalog read: at Warning on the first failure and again each hour
    /// (<see cref="RollupFloorMaxReuse"/>) it persists, at Debug in between. A successful read resets it.
    /// </summary>
    private static void LogRollupCatalogReadFailure(RollupFloorCache cache, DateTime now, Exception ex)
    {
        ILogger? logger;
        DateTime since;
        bool warn;
        lock (cache.Lock)
        {
            logger = cache.Logger;
            if (cache.CatalogFailingSince is not DateTime failingSince)
            {
                since = now;
                cache.CatalogFailingSince = now;
                cache.CatalogFailureWarnedAt = now;
                warn = true;
            }
            else
            {
                since = failingSince;
                warn = cache.CatalogFailureWarnedAt is not DateTime warnedAt || now - warnedAt >= RollupFloorMaxReuse;
                if (warn)
                {
                    cache.CatalogFailureWarnedAt = now;
                }
            }
        }

        if (logger is null)
        {
            return;
        }

        if (warn)
        {
            logger.LogWarning(
                "Rollup coverage chunk-catalog read failed (failing since {Since}); cached floors are served, and each one at least {MaxMinutes} min old is re-measured in the background: {ExceptionType}: {Message} (#5808).",
                since.ToString("O", CultureInfo.InvariantCulture), (long)RollupFloorMaxReuse.TotalMinutes, ex.GetType().Name, ex.Message);
        }
        else
        {
            logger.LogDebug(
                "Rollup coverage chunk-catalog read failed again (failing since {Since}): {ExceptionType}: {Message}",
                since.ToString("O", CultureInfo.InvariantCulture), ex.GetType().Name, ex.Message);
        }
    }

    /// <summary>
    /// #5808 pure: why a present view's cached floor cannot be served, or null when it can. Null means an entry measured
    /// against the identity the catalog reports (oldest chunk, materialization hypertable, database). A view the catalog does
    /// not list matches an entry measured while it was not listed either.
    /// </summary>
    internal static string? RollupFloorColdReason(bool hasEntry, RollupFloorCacheEntry entry, RollupChunkIdentity identity, bool catalogMiss)
    {
        if (!hasEntry)
        {
            return catalogMiss ? "no entry, and the view is not in the continuous-aggregate catalog" : "no entry";
        }

        /* The planner's test, the same helper: a "serveable" here that the planner calls changed would serve the view
           no floor AND skip queuing it (EnqueueRollupFloorWork), so it would never be measured. */
        if (RollupFloorEntryMatches(entry, identity))
        {
            return null;
        }

        if (catalogMiss && (entry.ChunkName is not null || entry.MaterializationHypertable is not null))
        {
            return "the view is no longer in the continuous-aggregate catalog";
        }

        if (!string.Equals(entry.MaterializationHypertable, identity.MaterializationHypertable, StringComparison.Ordinal))
        {
            return "the materialization hypertable changed";
        }

        if (entry.DatabaseOid != identity.DatabaseOid)
        {
            return "the database changed";
        }

        if (!string.Equals(entry.ChunkName, identity.ChunkName, StringComparison.Ordinal))
        {
            return identity.ChunkName is null ? "the view has no chunk" : "the oldest chunk changed";
        }

        return "the identity changed";
    }

    /// <summary>#5808 pure: whether <paramref name="entry"/> was measured against <paramref name="identity"/> (oldest chunk,
    /// materialization hypertable and database OID all equal). The ONE test both
    /// <see cref="PlanRollupFloorMeasurements"/> and <see cref="RollupFloorColdReason"/> make.</summary>
    internal static bool RollupFloorEntryMatches(RollupFloorCacheEntry entry, RollupChunkIdentity identity)
        => string.Equals(entry.ChunkName, identity.ChunkName, StringComparison.Ordinal)
            && string.Equals(entry.MaterializationHypertable, identity.MaterializationHypertable, StringComparison.Ordinal)
            && entry.DatabaseOid == identity.DatabaseOid;

    /// <summary>#5808 pure: whether <paramref name="value"/> is a bucket boundary for <paramref name="bucketWidth"/> (the top of
    /// an hour, or midnight for a day), the only place a <c>time_bucket</c> of that width can start.</summary>
    internal static bool IsBucketAligned(DateTime value, TimeSpan bucketWidth)
        => bucketWidth > TimeSpan.Zero && value.Ticks % bucketWidth.Ticks == 0;

    /// <summary>The fixed marker the catalog floor check (<see cref="RollupCatalogFloorCheckSql"/>) carries (#5808).</summary>
    internal const string CatalogFloorMarker = "/* coverage-floor:catalog */";

    /// <summary>The fixed marker the raw-floor read (<see cref="RawFloorProbeSql"/>) carries (#5808).</summary>
    internal const string RawFloorMarker = "/* coverage-floor:raw */";

    /// <summary>
    /// #5808: does <paramref name="view"/> hold a bucket exactly at <c>$1</c>, its oldest chunk's range start? Chunk exclusion
    /// keeps the read to that chunk, batch metadata skips batches that cannot hold the bucket, and the read stops at the first
    /// row, so this is not the sort <c>min(bucket)</c> needs.
    /// </summary>
    internal static string RollupCatalogFloorCheckSql(string view)
        => $"SELECT EXISTS (SELECT 1 FROM collect.{view} WHERE bucket = $1) {CatalogFloorMarker}";

    /// <summary>
    /// #5808: the cold floor of ONE view, with <see cref="ColdFloorMarker"/>: how far back the rollup has MATERIALIZED
    /// (#1759). An aggregate created <c>WITH NO DATA</c> over existing history serves only what was materialized, so its
    /// floor, not the age ladder, decides whether it can answer a window.
    ///
    /// <para><c>min(bucket)</c> is the SAME value <see cref="RetentionArmSafetySql"/> gates arming on (which reads compressed
    /// batch metadata through <see cref="OldestRowSql"/>, #10567, and falls back to this plain <c>min</c>), so routing and
    /// arming agree about what a rollup covers. A view is named only when <see cref="RollupAvailability"/> proved it present,
    /// since a relation is resolved at PARSE time and no in-statement <c>to_regclass</c> test could keep this off a missing
    /// view. Only the drain, and a probe measuring a view with no floor to serve, run it.</para>
    /// </summary>
    internal static string RollupColdFloorSql(string view)
        => $"SELECT (SELECT {ColdFloorMarker} min(bucket) FROM collect.{view})";

    /// <summary>#5808: the oldest row of each of <paramref name="tables"/> (a subset of <see cref="RolledRawTables"/>).</summary>
    internal static string RawFloorProbeSql(IReadOnlyList<string> tables)
        => "SELECT " + string.Join(", ", tables.Select(t => $"(SELECT min(collection_time) FROM collect.{t})")) + " " + RawFloorMarker;

    /// <summary>The fixed marker the raw-floor check (<see cref="RawFloorCheckSql"/>) carries (#5818).</summary>
    internal const string RawFloorCheckMarker = "/* coverage-floor:raw-check */";

    /// <summary>
    /// #5818: is each cached raw floor still exact? One boolean per table, in order. A table whose cached floor is a time
    /// (bound as the next <c>$n</c>) holds when a row sits exactly there and none is earlier. A table cached as empty
    /// (<paramref name="hasFloor"/> false) holds while it has no row. Each probe stops at the first row, and chunk exclusion
    /// plus batch min/max metadata keep it to the oldest chunk, so it never sorts like <c>min(collection_time)</c>.
    /// </summary>
    internal static string RawFloorCheckSql(IReadOnlyList<string> tables, IReadOnlyList<bool> hasFloor)
    {
        var parameter = 0;
        var columns = tables.Select((t, i) => hasFloor[i]
            ? $"(EXISTS (SELECT 1 FROM collect.{t} WHERE collection_time = ${++parameter}) AND NOT EXISTS (SELECT 1 FROM collect.{t} WHERE collection_time < ${parameter}))"
            : $"(NOT EXISTS (SELECT 1 FROM collect.{t}))");
        return "SELECT " + string.Join(", ", columns) + " " + RawFloorCheckMarker;
    }

    private static async Task<bool> RollupCatalogFloorHoldsAsync(NpgsqlDataSource dataSource, string view, DateTime rangeStart, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = dataSource.CreateCommand(RollupCatalogFloorCheckSql(view));
            command.CommandTimeout = JobCatalogReadTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(rangeStart, DateTimeKind.Unspecified) });
            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Unanswered: the view goes to the background drain, which measures it. */
            _ = ex;
            return false;
        }
    }

    /// <summary>
    /// #5808 pure: whether a probe reads <paramref name="table"/>'s raw floor inline: no entry, an entry from another
    /// database, or (when the catalog was read, <paramref name="rawChunksNow"/> not null) a table whose oldest chunk differs
    /// from the one its floor was read with, or that has no chunk. A failed catalog read leaves only the first two.
    /// </summary>
    internal static bool RawFloorNeedsRead(
        bool hasEntry, RawFloorCacheEntry entry, long databaseOid, IReadOnlyDictionary<string, string?>? rawChunksNow, string table)
    {
        if (!hasEntry || (databaseOid != 0 && entry.DatabaseOid != databaseOid))
        {
            return true;
        }

        if (rawChunksNow is null || !rawChunksNow.TryGetValue(table, out var chunkNow))
        {
            return false;
        }

        return chunkNow is null || !string.Equals(entry.ChunkName, chunkNow, StringComparison.Ordinal);
    }

    /// <summary>#5818: the tables among <paramref name="tables"/> whose cached floor in <paramref name="cached"/> is no
    /// longer exact (<see cref="RawFloorCheckSql"/>). A check that fails to run names every table, so each is re-read
    /// rather than served a floor nobody confirmed.</summary>
    private static async Task<string[]> RawFloorsThatMovedAsync(
        NpgsqlDataSource dataSource, string[] tables, Dictionary<string, RawFloorCacheEntry> cached, CancellationToken cancellationToken)
    {
        try
        {
            var floors = tables.Select(t => cached[t].Oldest).ToArray();
            await using var command = dataSource.CreateCommand(RawFloorCheckSql(tables, floors.Select(f => f is not null).ToArray()));
            command.CommandTimeout = JobCatalogReadTimeoutSeconds;
            foreach (var floor in floors)
            {
                if (floor is DateTime f)
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(f, DateTimeKind.Unspecified) });
                }
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return tables;
            }

            var moved = new List<string>();
            for (var i = 0; i < tables.Length; i++)
            {
                if (!reader.GetBoolean(i))
                {
                    moved.Add(tables[i]);
                }
            }

            return moved.ToArray();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Unconfirmed: re-read every checked table with min(collection_time), as a probe with no entry does. */
            _ = ex;
            return tables;
        }
    }

    /// <summary>#5808: reads <paramref name="tables"/>' oldest rows, each stamped with its oldest chunk from
    /// <paramref name="chunks"/> (null when absent).</summary>
    private static async Task<Dictionary<string, RawFloorCacheEntry>> ReadRawFloorsAsync(
        NpgsqlDataSource dataSource, string[] tables, DateTime now, long databaseOid, Dictionary<string, string?>? chunks, CancellationToken cancellationToken)
    {
        var read = new Dictionary<string, RawFloorCacheEntry>(StringComparer.Ordinal);
        await using var command = dataSource.CreateCommand(RawFloorProbeSql(tables));
        command.CommandTimeout = JobCatalogReadTimeoutSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            for (var i = 0; i < tables.Length; i++)
            {
                DateTime? oldest = await reader.IsDBNullAsync(i, cancellationToken) ? null : reader.GetDateTime(i);
                read[tables[i]] = new RawFloorCacheEntry(oldest, now, databaseOid, chunks is not null && chunks.TryGetValue(tables[i], out var chunk) ? chunk : null);
            }
        }

        return read;
    }

    /// <summary>
    /// #5808: names the service log as where a store's background floor measures report (<see cref="RollupCoverageWarmup"/>
    /// passes the worker's logger). The cache is one per store, so one registration covers every data source. A null logger
    /// leaves the current one in place.
    /// </summary>
    public static void UseRollupFloorLogger(NpgsqlDataSource dataSource, ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        if (logger is null)
        {
            return;
        }

        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());
        lock (cache.Lock)
        {
            cache.Logger = logger;
        }
    }

    /// <summary>#10098 test seam: sets the hook a store's inline measures await before each view, or clears it with null.</summary>
    internal static void UseRollupFloorInlineHook(NpgsqlDataSource dataSource, Func<string, CancellationToken, Task>? hook)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());
        lock (cache.Lock)
        {
            cache.InlineMeasureHook = hook;
        }
    }

    /// <summary>#10098 test seam: sets the hook the store's background drain awaits before it measures each view, or clears it with null.</summary>
    internal static void UseRollupFloorDrainHook(NpgsqlDataSource dataSource, Func<string, CancellationToken, Task>? hook)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());
        lock (cache.Lock)
        {
            cache.DrainMeasureHook = hook;
        }
    }

    /// <summary>#11579 test seam: sets the hook a store's probe awaits when it joins the inline measure in flight for a view, or clears it with null.</summary>
    internal static void UseRollupFloorInlineJoinHook(NpgsqlDataSource dataSource, Func<string, CancellationToken, Task>? hook)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());
        lock (cache.Lock)
        {
            cache.InlineJoinHook = hook;
        }
    }

    /// <summary>#11579 test seam: sets the hook a store's probe awaits just before the ceiling read cached beside a view's floor, or clears it
    /// with null.</summary>
    internal static void UseRollupFloorCeilingHook(NpgsqlDataSource dataSource, Func<string, CancellationToken, Task>? hook)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());
        lock (cache.Lock)
        {
            cache.CeilingReadHook = hook;
        }
    }

    /// <summary>#11846 test seam: sets the predicate that drops views from a store's probe watermark answer, or clears it with null.</summary>
    internal static void UseRollupFloorWatermarkDropHook(NpgsqlDataSource dataSource, Func<string, bool>? drop)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());
        lock (cache.Lock)
        {
            cache.WatermarkDropHook = drop;
        }
    }

    /// <summary>#5808 test seam: the store's background drain, or a completed task when none has run.</summary>
    internal static Task RollupFloorDrainFor(NpgsqlDataSource dataSource)
    {
        var cache = RollupFloorCaches.GetOrAdd(RollupStoreKey(dataSource), static _ => new RollupFloorCache());
        lock (cache.Lock)
        {
            return cache.Remeasure ?? Task.CompletedTask;
        }
    }

    /// <summary>
    /// #5808: queues <paramref name="jobs"/> (a newer job for a view replaces a queued one) and the raw refresh, and starts
    /// the store's ONE background drain unless it is running. Every data source on the store shares it, so callers arriving
    /// together queue one measure per view.
    /// </summary>
    private static void EnqueueRollupFloorWork(
        NpgsqlDataSource dataSource, RollupFloorCache cache, IEnumerable<RollupFloorJob> jobs, DateTime? rawAt, long databaseOid)
    {
        lock (cache.Lock)
        {
            foreach (var job in jobs)
            {
                /* Not again while the drain measures this view against this identity, nor once it has: callers that
                   arrive together, or while the drain runs, find the same entry due and queue it once between them. */
                if (cache.Measuring is RollupFloorJob measuring && measuring.View == job.View && measuring.Identity == job.Identity)
                {
                    continue;
                }

                /* Its last measure on this identity failed and the retry is not due: a later probe queues it then. */
                if (RollupFloorRetryNotDue(cache, job))
                {
                    continue;
                }

                if (cache.ByView.TryGetValue(job.View, out var current)
                    && RollupFloorColdReason(true, current, job.Identity, catalogMiss: job.Identity.ChunkName is null && job.Identity.MaterializationHypertable is null) is null
                    && job.Now - current.MeasuredAtUtc < RollupFloorMaxReuse)
                {
                    continue;
                }

                cache.Pending[job.View] = job;
            }

            if (rawAt is not null)
            {
                cache.RawPendingAt = rawAt;
            }

            if (cache.Draining || (cache.Pending.Count == 0 && cache.RawPendingAt is null))
            {
                return;
            }

            cache.Draining = true;
            cache.Remeasure = Task.Run(() => DrainRollupFloorWorkAsync(dataSource, cache, databaseOid));
        }
    }

    /// <summary>
    /// #5808: the store's background drain. Takes one job at a time until the queue is empty: the raw refresh, or one view,
    /// which keeps its floor when a bucket sits at its oldest chunk's range start and is otherwise measured with
    /// <see cref="RollupColdFloorSql"/>. Each cold measure logs one line naming the view and why it was cold. Runs on no
    /// caller's token. A failed measure leaves the entry as it was, and the next probe that finds the view cold or aged retries
    /// after <see cref="RollupFloorRetryDelayFor"/>. A repeated failure logs once at Warning (<see cref="RecordRollupFloorFailure"/>).
    /// </summary>
    private static async Task DrainRollupFloorWorkAsync(NpgsqlDataSource dataSource, RollupFloorCache cache, long databaseOid)
    {
        /* #9695: the views this drain found empty. Each one's own line is Debug (MeasureOneRollupFloorAsync); the drain says
           how many there were once, when it ends. */
        var emptyViews = 0;
        while (true)
        {
            RollupFloorJob job = default;
            DateTime? rawAt = null;
            ILogger? logger;
            Func<string, CancellationToken, Task>? drainHook;
            var drained = false;
            lock (cache.Lock)
            {
                logger = cache.Logger;
                drainHook = cache.DrainMeasureHook;
                if (cache.RawPendingAt is DateTime at)
                {
                    rawAt = at;
                    cache.RawPendingAt = null;
                }
                else if (cache.Pending.Count > 0)
                {
                    var first = cache.Pending.First();
                    job = first.Value;
                    cache.Pending.Remove(first.Key);
                    cache.Measuring = job;
                }
                else
                {
                    cache.Draining = false;
                    drained = true;
                }
            }

            if (drained)
            {
                if (emptyViews > 0)
                {
                    logger?.LogInformation(
                        "Rollup coverage floor: {Count} rollup(s) hold no rows yet, so none has a floor to read. Each is measured again once it gains rows (#5808).",
                        emptyViews);
                }

                return;
            }

            try
            {
                if (rawAt is DateTime rawNow)
                {
                    /* Each refreshed floor keeps the oldest chunk its entry had when the read began, and is written only
                       if a probe has not replaced that entry meanwhile: a read that began before a retention drop must
                       not overwrite the floor a probe re-read after it under the new chunk's name. */
                    Dictionary<string, string?> chunksBefore;
                    lock (cache.Lock)
                    {
                        chunksBefore = cache.Raw.ToDictionary(kv => kv.Key, kv => kv.Value.ChunkName, StringComparer.Ordinal);
                    }

                    var fresh = await ReadRawFloorsAsync(dataSource, RolledRawTables, rawNow, databaseOid, chunksBefore, CancellationToken.None);
                    lock (cache.Lock)
                    {
                        foreach (var (table, entry) in fresh)
                        {
                            if (!cache.Raw.TryGetValue(table, out var current)
                                || string.Equals(current.ChunkName, entry.ChunkName, StringComparison.Ordinal))
                            {
                                cache.Raw[table] = entry;
                            }
                        }
                    }

                    continue;
                }

                if (drainHook is not null)
                {
                    await drainHook(job.View, CancellationToken.None);
                }

                var measured = await MeasureOneRollupFloorAsync(dataSource, cache, job, logger, CancellationToken.None);
                if (measured.NoFloor)
                {
                    emptyViews++;
                }

                lock (cache.Lock)
                {
                    cache.Measuring = null;
                }
            }
            catch (ObjectDisposedException)
            {
                /* The drain runs on the data source of the probe that started it, and that caller disposed it. Not the
                   view's failure: the job goes back on the queue and the drain stops, so the next probe, on a live data
                   source, starts the drain again with it, rather than every queued job failing on this one. */
                lock (cache.Lock)
                {
                    cache.Measuring = null;
                    if (rawAt is not null)
                    {
                        cache.RawPendingAt ??= rawAt;
                    }
                    else if (!cache.Pending.ContainsKey(job.View))
                    {
                        cache.Pending[job.View] = job;
                    }

                    cache.Draining = false;
                }

                logger?.LogDebug("Rollup coverage floor drain stopped: its data source was disposed; the next probe restarts it.");
                return;
            }
            catch (Exception ex)
            {
                lock (cache.Lock)
                {
                    cache.Measuring = null;
                }

                if (rawAt is null)
                {
                    RecordRollupFloorFailure(cache, job, ex, logger);
                }
                else
                {
                    logger?.LogDebug(
                        "Rollup coverage floor measure for the raw tables did not complete; the next probe queues it again: {ExceptionType}: {Message}",
                        ex.GetType().Name, ex.Message);
                }
            }
        }
    }

    /// <summary>#5808: measures one view (the catalog check, else <see cref="RollupColdFloorSql"/>), writes its entry and
    /// returns it; a cold measure logs one line naming the view and the reason when <paramref name="logger"/> is set.</summary>
    private static async Task<RollupFloorCacheEntry> MeasureOneRollupFloorAsync(
        NpgsqlDataSource dataSource, RollupFloorCache cache, RollupFloorJob job, ILogger? logger, CancellationToken cancellationToken)
    {
        var bucketWidth = RollupViews.First(r => r.View == job.View).BucketWidth;
        DateTime? floor;
        var measuredCold = false;
        var started = Stopwatch.GetTimestamp();
        if (job.Identity.RangeStart is DateTime rangeStart
            && IsBucketAligned(rangeStart, bucketWidth)
            && await RollupCatalogFloorHoldsAsync(dataSource, job.View, rangeStart, cancellationToken))
        {
            floor = rangeStart;
        }
        else
        {
            measuredCold = true;
            await using var command = dataSource.CreateCommand(RollupColdFloorSql(job.View));
            command.CommandTimeout = JobCatalogReadTimeoutSeconds;
            floor = await command.ExecuteScalarAsync(cancellationToken) is DateTime measured ? measured : null;
        }

        var ceiling = floor is null
            ? null
            : await ReadCeilingCachedWithFloorAsync(dataSource, cache, job.View, bucketWidth, cancellationToken);

        var entry = new RollupFloorCacheEntry(
            job.Identity.ChunkName, job.Identity.MaterializationHypertable, floor ?? default, job.Now, ceiling, job.Identity.DatabaseOid, NoFloor: floor is null);
        lock (cache.Lock)
        {
            cache.ByView[job.View] = entry;
            cache.Failing.Remove(job.View);
        }

        if (measuredCold)
        {
            /* #9695: a view with no rows has no floor to report, and a new store has dozens of them: they are Debug, and the drain
               counts them in its one Information line. A view that found a floor keeps its Information line. */
            logger?.Log(
                floor is null ? LogLevel.Debug : LogLevel.Information,
                "Rollup coverage floor for {View} measured from its data in the background ({Reason}): {Floor} in {ElapsedMs} ms (#5808).",
                job.View,
                job.Reason,
                floor is DateTime f ? f.ToString("O", CultureInfo.InvariantCulture) : "no rows",
                (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        return entry;
    }
}
