/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V337 (#10415): the query io hourly, <c>collect.query_stats_io_hourly</c>, compresses ordered by <c>query_hash, bucket DESC</c> instead of
/// <c>bucket DESC</c>, the order <see cref="TimescaleSupport.AggregateCompressionOrderByFor(string)"/> gives a fresh store. The <c>mid</c> arm of
/// <c>get_query_fleet_summary</c>'s plan cache statement reads one hash over the io hourly's compressed chunks. In the bucket order a server's batch holds the
/// newest rows of many hashes, so the <c>query_hash</c> bloom filter passes most batches and each decompresses rows of other hashes to keep one. In the hash
/// order one hash's hours sit together in a batch, and the batch metadata on <c>query_hash</c> skips the rest. A server-wide read of a bucket range is the
/// other reader of these chunks and stays correct in either order.
///
/// <para>Same shape as V324: the ALTER runs only when TimescaleDB is installed and the rollup already compresses (a store whose ensure has not enabled
/// compression yet gets the new order from the ensure itself), it is catalog-only (chunks already compressed keep <c>bucket DESC</c> until the recompress
/// drain or the next compression rewrites them, and every chunk compressed afterwards takes the new order), a refusal is recorded as <c>skipped</c> with the
/// server's message while the rollup keeps <c>bucket DESC</c> (its reads stay correct either way), and <c>lock_not_available</c> is re-raised so the
/// runner's lock retry handles a busy materialization. Each outcome is a row in <c>collect.aggregate_compression_order_history</c>, which is also how the
/// drain finds the io hourly's chunks.</para>
///
/// <para>The rung's sentinel is <see cref="SentinelIndex"/>, a <c>(compress_orderby, changed_at DESC)</c> index on that history table (a few rows, never
/// purged, so the build is instant): the table exists on every store since V279, so the index marks that the rung ran on a store with or without
/// TimescaleDB, found by catalog. Additive for an older build, which ignores the index and, because its ensure enables compression only on an aggregate
/// that has none, never rewrites the order of one that already compresses.</para>
/// </summary>
public static class IoHourlyCompressionOrder
{
    /// <summary>The rung's version, the one place it is named.</summary>
    public const int Version = 337;

    /// <summary>The sentinel index on <c>collect.aggregate_compression_order_history</c>.</summary>
    public const string SentinelIndex = "ix_aggregate_compression_order_history_orderby";

    /// <summary>The order the rung gives the io hourly.</summary>
    public const string OrderBy = "query_hash, bucket DESC";

    /// <summary>The viewer's catalog probe of the rung: the sentinel index exists.</summary>
    public const string ProbeSentinelSql = "to_regclass('collect." + SentinelIndex + "') IS NOT NULL";

    /// <summary>The rung: the sentinel index, then one guarded ALTER and one history row for the io hourly.</summary>
    public static string MigrationSql(int lockTimeoutSeconds) =>
        "SET LOCAL lock_timeout = '" + lockTimeoutSeconds.ToString(CultureInfo.InvariantCulture) + "s';\n\n"
        + "CREATE INDEX IF NOT EXISTS " + SentinelIndex + "\n    ON collect.aggregate_compression_order_history (compress_orderby, changed_at DESC);\n"
        + (lockTimeoutSeconds < 0 ? AlterSql(TimescaleSupport.QueryStatsIoHourlyView) : string.Empty);

    private static string AlterSql(string view) => $@"
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        IF EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates
                   WHERE view_schema = 'collect' AND view_name = '{view}' AND compression_enabled) THEN
            BEGIN
                ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = '{OrderBy}');
                INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                VALUES (now() AT TIME ZONE 'UTC', '{view}', '{OrderBy}', 'applied');
            EXCEPTION
                WHEN lock_not_available THEN
                    RAISE;
                WHEN OTHERS THEN
                    INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                    VALUES (now() AT TIME ZONE 'UTC', '{view}', '{OrderBy}', 'skipped: ' || SQLERRM);
            END;
        END IF;
    END IF;
END
$$;
";
}
