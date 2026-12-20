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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11499: rebuilds the bloated indexes of the tables the hourly builders delete an hour from and insert it into again every tick. The store's
/// maintenance never rebuilt an index, and an index on such a table grows to several times its fresh size because vacuum only makes the dead
/// space reusable, so reads through it pay for pages that hold little.
///
/// <para><b>The list is the tables whose writes churn an index, named here.</b> <see cref="Targets"/> holds the indexes of three kinds of
/// table. The first kind is a table whose builder clears an hour and inserts it again: <c>QueryStatsHostHourly.DeleteHourSql</c>,
/// <c>QueryHeatmapHourly.DeleteHourSql</c>, <c>PgIoStatsHourlyBuilder.DeleteHourSql</c>, and (#11499, field check) the Query Store clutter plan
/// and slicer rollups that <c>QueryStoreClosedDayRollup</c> fills an hour at a time. The second kind is <c>query_store_plan_map</c>, which the plan
/// fetch upserts into and the liveness touch updates: its primary key takes the non-HOT updates a full page forces, and the prune's deletes. The
/// third kind is <c>plan_regression_daily</c>, partitioned by day since V360, whose builder deletes and inserts whole days. Only an index the writes
/// churn is listed: a table's other indexes are on it only when the same writes bloat them. The list is not discovered at run time, so a table
/// nobody listed is never rebuilt by this pass. The hourly host rollup's hash index is not on it: V322 drops it.</para>
///
/// <para><b>A partitioned target</b> names the parent index (<c>ux_plan_regression_daily</c>). <c>REINDEX CONCURRENTLY</c> refuses a partitioned
/// index and the estimate reads plain indexes only, so each pass resolves the parent's leaf indexes (<c>pg_partition_tree</c>, leaves only: the
/// day partitions, the DEFAULT partition and the legacy table while it is attached) and treats each as a listed index of its own, with a name
/// made per partition. The parent is never sent to <c>REINDEX</c>. A leaf the hourly retention drops between the resolve and its rebuild is logged
/// and skipped, and is not a failure. Retention's drop waits at most its own lock timeout behind a rebuild of that leaf and retries on its next pass.</para>
///
/// <para><b>The size test is the store's own estimate.</b> The same extension-free statement the store table health read splices
/// (<see cref="PgIndexBloatCollector.BuildQueryText"/>), cut to the listed indexes. An index is rebuilt when the estimate says at least
/// <see cref="RebuildThresholdBytes"/> would come back.</para>
///
/// <para><b>How.</b> One index at a time, <c>REINDEX INDEX CONCURRENTLY</c>, bounded only by <see cref="RebuildCommandTimeoutSeconds"/>. It takes
/// a lock that does not block the builders' writes, and it waits out older transactions before and after its build. A <c>lock_timeout</c> covers
/// those waits too: a short one fails the statement after the whole new index is built, and on a store that always has a transaction a few seconds
/// old it never swaps, so none is set. The statement cannot run in a transaction block, so it is its own command on its own implicit transaction.
/// A build that fails or times out leaves an invalid index whose name ends in <c>_ccnew</c>, or, when it fails after the swap, the original index
/// as <c>_ccold</c>. The next pass drops either first (<c>DROP INDEX CONCURRENTLY</c>), and the old index serves reads throughout.</para>
///
/// <para><b>A hypertable is skipped.</b> TimescaleDB does not take <c>CONCURRENTLY</c> on a hypertable's own index. None of the listed tables is a
/// hypertable (the host rollup's is asserted by its live test), so there is no chunk path: a listed table that became one is left alone and logged.</para>
///
/// <para><b>What else writes a listed table.</b> The INSERT, UPDATE and DELETE of the builders, the plan fetch and the prunes do not conflict with
/// <c>REINDEX CONCURRENTLY</c>. VACUUM, ANALYZE, <c>CREATE INDEX CONCURRENTLY</c> and another rebuild of the table do. The closed-day rollup's VACUUM of
/// the slicer table and every builder run inside the same hourly store-maintenance tick, ahead of this pass, and no ANALYZE of a table in
/// <see cref="Targets"/> exists. The one-time background builds in <see cref="QueryStoreBackgroundIndexes.All"/> run outside the tick: while one
/// builds an index on a listed table, a rebuild of that table waits for it. Autovacuum gives way to the lock request, as it does to any
/// conflicting one.</para>
///
/// <para><b>The step's detail</b> is <see cref="Result.Detail"/>: each rebuilt index with its bytes before and after, each leftover dropped and each
/// failure, cut to a length the step row keeps whole (<see cref="DetailBudget"/>).</para>
/// </summary>
public static class StoreIndexRebuild
{
    /// <summary>One index the pass may rebuild.</summary>
    public sealed record Target(string Table, string Index);

    /// <summary>The schema every listed table is in.</summary>
    public const string Schema = "collect";

    /// <summary>Rebuild an index when the estimate says at least this many bytes would come back: 256 MB.</summary>
    public const long RebuildThresholdBytes = 256L * 1024 * 1024;

    /// <summary>The only bound on one rebuild. The build reads the whole index and waits out older transactions twice, and no lock_timeout cuts those waits (#11499).</summary>
    public const int RebuildCommandTimeoutSeconds = 1800;

    private const int CatalogCommandTimeoutSeconds = 60;

    /// <summary>The indexes of the delete-and-rebuild hourly tables, in the order they are rebuilt when they tie on size.</summary>
    public static readonly IReadOnlyList<Target> Targets =
    [
        new("query_stats_host_hourly", "ux_query_stats_host_hourly"),
        new("query_heatmap_hourly", "ux_query_heatmap_hourly"),
        new("query_heatmap_hourly", "idx_query_heatmap_hourly_hour"),
        new("pg_io_stats_hourly", "ux_pg_io_stats_hourly"),
        new("pg_io_stats_hourly", "ix_pg_io_stats_hourly_combo"),
        new("pg_statement_fingerprint_hourly", "ux_pg_statement_fingerprint_hourly"),
        new("pg_statement_fingerprint_hourly", "ix_pg_statement_fingerprint_hourly_fp"),
        new("query_store_clutter_plan_hourly", "ux_query_store_clutter_plan_hourly"),
        new("query_store_slicer_hourly", "ux_query_store_slicer_hourly"),
        new("query_store_plan_map", "query_store_plan_map_pkey"),
        new("plan_regression_daily", "ux_plan_regression_daily"),
    ];

    /// <summary>The longest detail text a pass builds: under <see cref="StorePassSteps.MaxDetailLength"/>, so the step row keeps it whole.</summary>
    public const int DetailBudget = 280;

    /// <summary>What a pass did. <paramref name="Detail"/> names each rebuilt index with its bytes before and after, each dropped leftover and each failure, or is null when the pass did none of them.</summary>
    public readonly record struct Result(int Rebuilt, int Dropped, int Failed, long BytesBefore, long BytesAfter, string? Detail = null);

    /* An invalid index a failed concurrent build left behind: REINDEX CONCURRENTLY names its new copy <index>_ccnew, and a failure after the swap
       leaves the original as <index>_ccold, each with a number on a collision. */
    private const string InvalidLeftoversSql = @"
SELECT ic.relname
FROM pg_catalog.pg_index AS x
JOIN pg_catalog.pg_class AS ic ON ic.oid = x.indexrelid
JOIN pg_catalog.pg_class AS t ON t.oid = x.indrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = t.relnamespace
WHERE NOT x.indisvalid
  AND n.nspname = $1
  AND t.relname = ANY($2::text[])
  AND ic.relname ~ '_cc(new|old)[0-9]*$'
ORDER BY ic.relname;";

    /* #11499: the leaf indexes of each listed partitioned index. $1 the schema, $2 the listed index names; a plain index is not a partitioned one, so it adds no row. */
    private const string PartitionLeavesSql = @"
SELECT lt.relname, li.relname
FROM pg_catalog.pg_class AS p
JOIN pg_catalog.pg_namespace AS n ON n.oid = p.relnamespace
CROSS JOIN LATERAL pg_catalog.pg_partition_tree(p.oid) AS pt
JOIN pg_catalog.pg_class AS li ON li.oid = pt.relid AND li.relnamespace = p.relnamespace
JOIN pg_catalog.pg_index AS x ON x.indexrelid = li.oid
JOIN pg_catalog.pg_class AS lt ON lt.oid = x.indrelid
WHERE p.relkind = 'I'
  AND n.nspname = $1
  AND p.relname = ANY($2::text[])
  AND pt.isleaf
ORDER BY li.relname;";

    /* The store's estimate, cut to the listed indexes and to the ones that clear the threshold. $1 index names, $2 the threshold. */
    private const string ListedIndexFilterSql = "\n    AND n.nspname = 'collect'\n    AND c.relname = ANY($1::text[])";

    private static readonly string CandidatesSql = $@"
SELECT e.table_name, e.index_name, e.index_bytes, e.est_reclaimable_bytes
FROM (
{PgIndexBloatCollector.BuildQueryText("pg_catalog.pg_relation_size(c.oid)", ListedIndexFilterSql)}
) AS e
WHERE e.est_reclaimable_bytes >= $2
ORDER BY e.est_reclaimable_bytes DESC, e.index_name;";

    /* #11499: the rebuilt sections of the step's stored details, newest row first. The step row is what already persists across a service restart. */
    private const string RebuildDetailsSql = @"
SELECT s.detail
FROM collect.store_pass_steps AS s
WHERE s.pass = $1
  AND s.step = $2
  AND s.detail LIKE '%rebuilt %'
ORDER BY s.started_at DESC, s.step_id DESC
LIMIT 500;";

    /// <summary>The step's name in <c>collect.store_pass_steps</c>, which is where a pass finds what the last rebuild of an index left.</summary>
    public const string StepName = "store_index_rebuild";

    private static readonly System.Text.RegularExpressions.Regex RebuiltItem =
        new(@"^(?<index>\S+) (?<before>\d+)->(?<after>\d+)$", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    private static readonly System.Text.RegularExpressions.Regex MoreTail =
        new(@"\s*\(\+\d+ more\)$", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <summary>
    /// #11499: what each index weighed right after its latest recorded rebuild, read from the step details newest first (the first row that names an
    /// index wins). A rebuild that <see cref="DetailBudget"/> cut from its detail leaves the floor of the newest older row that names the index. An index
    /// that none of the read rows names has no entry.
    /// </summary>
    internal static IReadOnlyDictionary<string, long> ParseFloors(IEnumerable<string> detailsNewestFirst)
    {
        var floors = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var detail in detailsNewestFirst)
        {
            foreach (var section in detail.Split("; "))
            {
                if (!section.StartsWith("rebuilt ", StringComparison.Ordinal))
                {
                    continue;
                }

                var items = MoreTail.Replace(section["rebuilt ".Length..], string.Empty).Split(", ");
                foreach (var item in items)
                {
                    var match = RebuiltItem.Match(item);
                    if (match.Success
                        && long.TryParse(match.Groups["after"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var after)
                        && !floors.ContainsKey(match.Groups["index"].Value))
                    {
                        floors[match.Groups["index"].Value] = after;
                    }
                }
            }
        }

        return floors;
    }

    /// <summary>
    /// #11499: whether an index the estimate says would return <paramref name="thresholdBytes"/> is rebuilt. The size a rebuild left is the least the index
    /// can weigh, so an index the rebuild could not shrink further is left until it has grown past that floor by the threshold. No recorded floor, or an
    /// index now under it (dropped and created again under the same name), keeps the estimate's answer.
    /// </summary>
    internal static bool GrewPastFloor(long indexBytes, long? floorBytes, long thresholdBytes) =>
        floorBytes is null || indexBytes < floorBytes.Value || indexBytes - floorBytes.Value >= thresholdBytes;

    private static async Task<IReadOnlyDictionary<string, long>> ReadFloorsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var details = new List<string>();
        await using var read = new NpgsqlCommand(RebuildDetailsSql, connection) { CommandTimeout = CatalogCommandTimeoutSeconds };
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = StorePassSteps.StoreMaintenancePass });
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = StepName });
        await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            details.Add(reader.GetString(0));
        }

        return ParseFloors(details);
    }

    /// <summary>
    /// One pass: drops what a failed build left, then rebuilds each listed index that clears <paramref name="thresholdBytes"/>, one at a time.
    /// An index the step's last recorded rebuild left at a size it has not grown past by the threshold is skipped (#11499). It is read from the step's
    /// stored detail, so it survives a restart. Never throws for a failed rebuild: that is logged and counted, and the pass goes on to the next index.
    /// </summary>
    public static async Task<Result> RunAsync(
        NpgsqlDataSource dataSource, ILogger logger, long thresholdBytes, CancellationToken cancellationToken,
        IReadOnlyList<Target>? targets = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        targets ??= Targets;

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        targets = targets.Concat(await ReadPartitionLeavesAsync(connection, targets, cancellationToken).ConfigureAwait(false)).ToList();
        var tables = targets.Select(t => t.Table).Distinct(StringComparer.Ordinal).ToArray();
        var names = targets.Select(t => t.Index).ToArray();

        var droppedNames = await DropLeftoversAsync(connection, tables, logger, cancellationToken).ConfigureAwait(false);

        var candidates = new List<(string Table, string Index, long Bytes, long Reclaimable)>();
        await using (var read = new NpgsqlCommand(CandidatesSql, connection) { CommandTimeout = CatalogCommandTimeoutSeconds })
        {
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = names });
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = thresholdBytes });
            await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                candidates.Add((reader.GetString(0), reader.GetString(1), reader.GetInt64(2), reader.GetInt64(3)));
            }
        }

        var rebuilt = 0;
        var failed = 0;
        var rebuiltItems = new List<string>();
        var failedNames = new List<string>();
        long bytesBefore = 0;
        long bytesAfter = 0;
        IReadOnlyDictionary<string, long> floors = candidates.Count == 0 ? new Dictionary<string, long>() : await ReadFloorsAsync(connection, cancellationToken).ConfigureAwait(false);
        foreach (var (table, index, indexBytes, reclaimable) in candidates)
        {
            if (!targets.Any(t => t.Table == table && t.Index == index))
            {
                continue;
            }

            if (floors.TryGetValue(index, out var floor) && !GrewPastFloor(indexBytes, floor, thresholdBytes))
            {
                logger.LogInformation(
                    "Store index rebuild: {Index} not rebuilt, it holds {Bytes} bytes and its last rebuild left {Floor}, under the {Threshold} it must grow past that (the estimate said {Reclaimable} would come back)",
                    index, indexBytes, floor, thresholdBytes, reclaimable);
                continue;
            }

            if (await QueryStoreBackgroundIndexes.IsHypertableAsync(connection, Schema + "." + table, cancellationToken).ConfigureAwait(false))
            {
                logger.LogInformation("Store index rebuild: {Index} not rebuilt, {Table} is a hypertable and TimescaleDB takes no concurrent rebuild of its own index", index, table);
                continue;
            }

            long before = 0;
            var clock = Stopwatch.StartNew();
            try
            {
                before = await ReadSizeAsync(connection, index, cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, "REINDEX INDEX CONCURRENTLY " + PgIdentifier.Qualify(Schema, index), RebuildCommandTimeoutSeconds, cancellationToken).ConfigureAwait(false);

                var after = await ReadSizeAsync(connection, index, cancellationToken).ConfigureAwait(false);
                rebuilt++;
                rebuiltItems.Add($"{index} {before.ToString(CultureInfo.InvariantCulture)}->{after.ToString(CultureInfo.InvariantCulture)}");
                bytesBefore += before;
                bytesAfter += after;
                logger.LogInformation(
                    "Store index rebuild: {Index} rebuilt from {Before} to {After} bytes (estimate said {Reclaimable} would come back) in {Seconds:F1} s",
                    index, before, after, reclaimable, clock.Elapsed.TotalSeconds);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                /* A partition the retention dropped after the resolve: nothing to rebuild and nothing failed. */
                logger.LogInformation("Store index rebuild: {Index} skipped, it no longer exists (a dropped partition)", index);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                failedNames.Add(index);
                logger.LogWarning("Store index rebuild: {Index} could not be rebuilt and the old index stays in use, the next pass drops what the build left and retries: {Message}", index, ex.Message);
            }
        }

        return new Result(rebuilt, droppedNames.Count, failed, bytesBefore, bytesAfter, FormatDetail(failedNames, droppedNames, rebuiltItems));
    }

    /// <summary>
    /// The step's detail: failures first, then the leftovers dropped, then the rebuilt indexes with bytes before and after, as
    /// <c>failed a, b; dropped c; rebuilt d 100-&gt;40</c>. An item that would pass <see cref="DetailBudget"/> is left out and the
    /// section ends with how many were. Null when the pass did nothing.
    /// </summary>
    internal static string? FormatDetail(IReadOnlyList<string> failed, IReadOnlyList<string> dropped, IReadOnlyList<string> rebuilt)
    {
        var sections = new List<string>(3);
        var used = 0;
        AddSection("failed", failed);
        AddSection("dropped", dropped);
        AddSection("rebuilt", rebuilt);
        return sections.Count == 0 ? null : string.Join("; ", sections);

        void AddSection(string label, IReadOnlyList<string> items)
        {
            if (items.Count == 0)
            {
                return;
            }

            var text = label;
            var shown = 0;
            foreach (var item in items)
            {
                var more = items.Count - shown - 1;
                var tail = more > 0 ? $" (+{more} more)" : string.Empty;
                var candidate = text + (shown == 0 ? " " : ", ") + item;
                if (used + candidate.Length + (sections.Count > 0 ? 2 : 0) + tail.Length > DetailBudget && shown > 0)
                {
                    break;
                }

                text = candidate;
                shown++;
            }

            if (shown < items.Count)
            {
                text += $" (+{items.Count - shown} more)";
            }

            used += text.Length + (sections.Count > 0 ? 2 : 0);
            sections.Add(text);
        }
    }

    private static async Task<List<Target>> ReadPartitionLeavesAsync(NpgsqlConnection connection, IReadOnlyList<Target> targets, CancellationToken cancellationToken)
    {
        var leaves = new List<Target>();
        await using var read = new NpgsqlCommand(PartitionLeavesSql, connection) { CommandTimeout = CatalogCommandTimeoutSeconds };
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Schema });
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = targets.Select(t => t.Index).ToArray() });
        await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            leaves.Add(new Target(reader.GetString(0), reader.GetString(1)));
        }

        return leaves;
    }

    private static async Task<List<string>> DropLeftoversAsync(NpgsqlConnection connection, string[] tables, ILogger logger, CancellationToken cancellationToken)
    {
        var leftovers = new List<string>();
        await using (var read = new NpgsqlCommand(InvalidLeftoversSql, connection) { CommandTimeout = CatalogCommandTimeoutSeconds })
        {
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Schema });
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = tables });
            await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                leftovers.Add(reader.GetString(0));
            }
        }

        var dropped = new List<string>();
        foreach (var name in leftovers)
        {
            try
            {
                await ExecuteAsync(connection, "DROP INDEX CONCURRENTLY IF EXISTS " + PgIdentifier.Qualify(Schema, name), RebuildCommandTimeoutSeconds, cancellationToken).ConfigureAwait(false);
                dropped.Add(name);
                logger.LogInformation("Store index rebuild: dropped {Index}, the invalid copy a failed concurrent rebuild left behind", name);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning("Store index rebuild: could not drop the invalid {Index}, the next pass retries: {Message}", name, ex.Message);
            }
        }

        return dropped;
    }

    private static async Task<long> ReadSizeAsync(NpgsqlConnection connection, string index, CancellationToken cancellationToken)
    {
        await using var size = new NpgsqlCommand("SELECT pg_catalog.pg_relation_size($1::regclass)", connection) { CommandTimeout = CatalogCommandTimeoutSeconds };
        size.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = PgIdentifier.Qualify(Schema, index) });
        return Convert.ToInt64(await size.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    /* One statement per command, no transaction: a multi-statement batch is one implicit transaction and REINDEX CONCURRENTLY refuses it. */
    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = timeoutSeconds };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
