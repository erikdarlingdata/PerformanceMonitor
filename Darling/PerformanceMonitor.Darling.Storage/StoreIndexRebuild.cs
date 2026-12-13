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
/// <para><b>The list is the builders' tables, named here.</b> <see cref="Targets"/> is every index of the three tables whose builder clears an
/// hour and inserts it again (<c>QueryStatsHostHourly.DeleteHourSql</c>, <c>QueryHeatmapHourly.DeleteHourSql</c>,
/// <c>PgIoStatsHourlyBuilder.DeleteHourSql</c>). It is not discovered at run time, so a table nobody listed is never rebuilt by this pass.
/// The hourly host rollup's hash index is not on it: V322 drops it.</para>
///
/// <para><b>The size test is the store's own estimate.</b> The same extension-free statement the store table health read splices
/// (<see cref="PgIndexBloatCollector.BuildQueryText"/>), cut to the listed indexes. An index is rebuilt when the estimate says at least
/// <see cref="RebuildThresholdBytes"/> would come back.</para>
///
/// <para><b>How.</b> One index at a time, <c>REINDEX INDEX CONCURRENTLY</c> under a short <c>lock_timeout</c>. The statement cannot run in
/// a transaction block, so each statement here is its own command on its own implicit transaction, and the setting is set and reset by separate
/// commands. A build that fails or times out leaves an invalid index whose name ends in <c>_ccnew</c>. The next pass drops it first
/// (<c>DROP INDEX CONCURRENTLY</c>), and the old index serves reads throughout.</para>
///
/// <para><b>A hypertable is skipped.</b> TimescaleDB does not take <c>CONCURRENTLY</c> on a hypertable's own index. None of the listed tables is a
/// hypertable (the host rollup's is asserted by its live test), so there is no chunk path: a listed table that became one is left alone and logged.</para>
/// </summary>
public static class StoreIndexRebuild
{
    /// <summary>One index the pass may rebuild.</summary>
    public sealed record Target(string Table, string Index);

    /// <summary>The schema every listed table is in.</summary>
    public const string Schema = "collect";

    /// <summary>Rebuild an index when the estimate says at least this many bytes would come back: 256 MB.</summary>
    public const long RebuildThresholdBytes = 256L * 1024 * 1024;

    /// <summary>How long a rebuild waits for a lock before it gives up and leaves the index for the next pass.</summary>
    public const int LockTimeoutSeconds = 5;

    /// <summary>The ceiling on one rebuild. The build reads the whole index and waits out older transactions twice.</summary>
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
    ];

    /// <summary>What a pass did.</summary>
    public readonly record struct Result(int Rebuilt, int Dropped, int LockSkipped, int Failed, long BytesBefore, long BytesAfter);

    /* An invalid index a failed concurrent build left behind: REINDEX CONCURRENTLY names its new copy <index>_ccnew, with a number on a collision. */
    private const string InvalidLeftoversSql = @"
SELECT ic.relname
FROM pg_catalog.pg_index AS x
JOIN pg_catalog.pg_class AS ic ON ic.oid = x.indexrelid
JOIN pg_catalog.pg_class AS t ON t.oid = x.indrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = t.relnamespace
WHERE NOT x.indisvalid
  AND n.nspname = $1
  AND t.relname = ANY($2::text[])
  AND ic.relname ~ '_ccnew[0-9]*$'
ORDER BY ic.relname;";

    /* The store's estimate, cut to the listed indexes and to the ones that clear the threshold. $1 index names, $2 the threshold. */
    private const string ListedIndexFilterSql = "\n    AND n.nspname = 'collect'\n    AND c.relname = ANY($1::text[])";

    private static readonly string CandidatesSql = $@"
SELECT e.table_name, e.index_name, e.index_bytes, e.est_reclaimable_bytes
FROM (
{PgIndexBloatCollector.BuildQueryText("pg_catalog.pg_relation_size(c.oid)", ListedIndexFilterSql)}
) AS e
WHERE e.est_reclaimable_bytes >= $2
ORDER BY e.est_reclaimable_bytes DESC, e.index_name;";

    /// <summary>
    /// One pass: drops what a failed build left, then rebuilds each listed index that clears <paramref name="thresholdBytes"/>, one at a time.
    /// Never throws for a failed rebuild: that is logged and counted, and the pass goes on to the next index.
    /// </summary>
    public static async Task<Result> RunAsync(
        NpgsqlDataSource dataSource, ILogger logger, long thresholdBytes, CancellationToken cancellationToken,
        IReadOnlyList<Target>? targets = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        targets ??= Targets;

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var tables = targets.Select(t => t.Table).Distinct(StringComparer.Ordinal).ToArray();
        var names = targets.Select(t => t.Index).ToArray();

        var dropped = await DropLeftoversAsync(connection, tables, logger, cancellationToken).ConfigureAwait(false);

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
        var lockSkipped = 0;
        var failed = 0;
        long bytesBefore = 0;
        long bytesAfter = 0;
        foreach (var (table, index, _, reclaimable) in candidates)
        {
            if (!targets.Any(t => t.Table == table && t.Index == index))
            {
                continue;
            }

            if (await QueryStoreBackgroundIndexes.IsHypertableAsync(connection, Schema + "." + table, cancellationToken).ConfigureAwait(false))
            {
                logger.LogInformation("Store index rebuild: {Index} not rebuilt, {Table} is a hypertable and TimescaleDB takes no concurrent rebuild of its own index", index, table);
                continue;
            }

            var before = await ReadSizeAsync(connection, index, cancellationToken).ConfigureAwait(false);
            var clock = Stopwatch.StartNew();
            try
            {
                await ExecuteAsync(connection, $"SET lock_timeout = '{LockTimeoutSeconds.ToString(CultureInfo.InvariantCulture)}s'", CatalogCommandTimeoutSeconds, cancellationToken).ConfigureAwait(false);
                try
                {
                    await ExecuteAsync(connection, "REINDEX INDEX CONCURRENTLY " + PgIdentifier.Qualify(Schema, index), RebuildCommandTimeoutSeconds, cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    await ExecuteResetAsync(connection).ConfigureAwait(false);
                }

                var after = await ReadSizeAsync(connection, index, cancellationToken).ConfigureAwait(false);
                rebuilt++;
                bytesBefore += before;
                bytesAfter += after;
                logger.LogInformation(
                    "Store index rebuild: {Index} rebuilt from {Before} to {After} bytes (estimate said {Reclaimable} would come back) in {Seconds:F1} s",
                    index, before, after, reclaimable, clock.Elapsed.TotalSeconds);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
            {
                lockSkipped++;
                logger.LogInformation("Store index rebuild: {Index} skipped, a lock was not available within {Seconds} s, and the next pass takes it", index, LockTimeoutSeconds);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger.LogWarning("Store index rebuild: {Index} could not be rebuilt and the old index stays in use, the next pass drops what the build left and retries: {Message}", index, ex.Message);
            }
        }

        return new Result(rebuilt, dropped, lockSkipped, failed, bytesBefore, bytesAfter);
    }

    private static async Task<int> DropLeftoversAsync(NpgsqlConnection connection, string[] tables, ILogger logger, CancellationToken cancellationToken)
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

        var dropped = 0;
        foreach (var name in leftovers)
        {
            try
            {
                await ExecuteAsync(connection, "DROP INDEX CONCURRENTLY IF EXISTS " + PgIdentifier.Qualify(Schema, name), RebuildCommandTimeoutSeconds, cancellationToken).ConfigureAwait(false);
                dropped++;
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

    /* Resets the setting after the rebuild, whatever its outcome. Not tied to the pass's token: a stop must not leave the setting on a pooled connection. */
    private static async Task ExecuteResetAsync(NpgsqlConnection connection)
    {
        try
        {
            await ExecuteAsync(connection, "RESET lock_timeout", CatalogCommandTimeoutSeconds, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException)
        {
            /* A broken connection is discarded by the pool, and its settings go with it. */
            _ = ex;
        }
    }
}
