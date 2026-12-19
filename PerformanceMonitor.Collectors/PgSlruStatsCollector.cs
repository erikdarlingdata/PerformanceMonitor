/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The simple least-recently-used (SLRU) caches of a PostgreSQL server (#12136): <c>pg_stat_slru</c>, PostgreSQL 13 and later, one row per
/// cache per cycle. The caches hold transaction status (<c>Xact</c>), subtransaction parents (<c>Subtrans</c>), multixact members and offsets,
/// commit timestamps, <c>Notify</c> and <c>Serial</c>. A high read share on <c>Subtrans</c> is the signature of a transaction that overflowed its
/// 64 subtransaction slots, and on the multixact caches of many sessions locking the same rows. Before this the only trace of either was an LWLock
/// wait with no cache-miss evidence.
///
/// <para><b>Stored cumulative, differenced when read.</b> Every counter is cumulative since the row's own <c>stats_reset</c>, which is stored on
/// each row because <c>pg_stat_reset_slru</c> resets one cache at a time. The read compares the stamp row to row per cache and leaves out the
/// interval a reset (or a restart, which zeroes the counters, or a move to another instance, which the stored <c>postmaster_start_time</c> shows) falls in, so a reset never reads as a negative delta or as pressure. A cache the
/// server has not named yet is absent, never zero.</para>
///
/// <para>The view has the same nine columns on 13 through 18. PostgreSQL 17 made the cache sizes settable (<c>subtransaction_buffers</c> and its
/// siblings), which the advice reads from the config snapshot. Readable by <c>pg_monitor</c> (the view has no privilege gate beyond that).</para>
/// </summary>
public sealed class PgSlruStatsCollector : PostgresCollectorDefinitionBase<PgSlruStatsCollector.Row>
{
    public static PgSlruStatsCollector Instance { get; } = new();

    private PgSlruStatsCollector()
    {
    }

    /// <param name="Name">The cache name as the server reports it.</param>
    /// <param name="StatsReset">When this cache's counters were last reset, naive UTC. NULL when never reset.</param>
    /// <param name="PostmasterStartTime"><c>pg_postmaster_start_time()</c>, naive UTC: which instance produced the row. A failover or a re-point of the same target to another
    /// instance moves it, and the read leaves that interval out even when <c>stats_reset</c> is NULL or equal on both (#12136, review).</param>
    public readonly record struct Row(
        string Name,
        long? BlksZeroed,
        long? BlksHit,
        long? BlksRead,
        long? BlksWritten,
        long? BlksExists,
        long? Flushes,
        long? Truncates,
        DateTime? StatsReset,
        DateTime? PostmasterStartTime);

    /// <summary>The first major that has <c>pg_stat_slru</c>.</summary>
    public const int FirstMajor = 13;

    internal static string BuildQueryText() => @"
SELECT
    s.name::text                             AS name,
    s.blks_zeroed::bigint                    AS blks_zeroed,
    s.blks_hit::bigint                       AS blks_hit,
    s.blks_read::bigint                      AS blks_read,
    s.blks_written::bigint                   AS blks_written,
    s.blks_exists::bigint                    AS blks_exists,
    s.flushes::bigint                        AS flushes,
    s.truncates::bigint                      AS truncates,
    (s.stats_reset AT TIME ZONE 'UTC')       AS stats_reset,
    (pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC') AS postmaster_start_time
FROM pg_catalog.pg_stat_slru AS s
ORDER BY s.name";

    public override string Name => "pg_slru_stats";

    public override string TargetTable => "pg_slru_stats";

    /// <summary>A plain table: up to eight caches every five minutes is about 70,000 rows over the 30 day retention (#12136).</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets (#12136).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>PostgreSQL 13 and later. Below that the view does not exist, and the read says "not collected on this major" instead of an empty window.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target.PostgresMajorVersion >= FirstMajor;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText());

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("name", CollectorColumnType.Varchar),
        new CollectorColumn("blks_zeroed", CollectorColumnType.BigInt),
        new CollectorColumn("blks_hit", CollectorColumnType.BigInt),
        new CollectorColumn("blks_read", CollectorColumnType.BigInt),
        new CollectorColumn("blks_written", CollectorColumnType.BigInt),
        new CollectorColumn("blks_exists", CollectorColumnType.BigInt),
        new CollectorColumn("flushes", CollectorColumnType.BigInt),
        new CollectorColumn("truncates", CollectorColumnType.BigInt),
        new CollectorColumn("stats_reset", CollectorColumnType.Timestamp),
        new CollectorColumn("postmaster_start_time", CollectorColumnType.Timestamp),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                Name: reader.GetString(0),
                BlksZeroed: Long(reader, 1),
                BlksHit: Long(reader, 2),
                BlksRead: Long(reader, 3),
                BlksWritten: Long(reader, 4),
                BlksExists: Long(reader, 5),
                Flushes: Long(reader, 6),
                Truncates: Long(reader, 7),
                StatsReset: reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                PostmasterStartTime: reader.IsDBNull(9) ? null : reader.GetDateTime(9)));
        }

        return rows;

        static long? Long(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetInt64(ordinal);
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas written: every counter is cumulative since stats_reset and the read differences them, so a window is recomputable. */
        writer
            .Value(row.Name)
            .Value(row.BlksZeroed)
            .Value(row.BlksHit)
            .Value(row.BlksRead)
            .Value(row.BlksWritten)
            .Value(row.BlksExists)
            .Value(row.Flushes)
            .Value(row.Truncates)
            .Value(row.StatsReset)
            .Value(row.PostmasterStartTime);
    }
}
