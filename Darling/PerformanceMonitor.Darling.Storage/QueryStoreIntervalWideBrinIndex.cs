/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// A BRIN index on <c>collect.query_store_interval_wide (collection_time)</c> (#4605), built in the background after the
/// service is up. Without it a Query Store panel over 12 hours or more reads the table on <c>collection_time</c> with a
/// Parallel Seq Scan (24 h: 3.18M blocks, 98.8 s cold on a 28 GB store). With it, at <c>random_page_cost</c> 1.1, the same
/// read is a Bitmap Heap Scan (24 h: 4.3 s). After a retention cycle freed pages are reused, BRIN ranges widen and old
/// windows may fall back to a Seq Scan. Results stay exact. A periodic <c>REINDEX INDEX CONCURRENTLY</c> would fix that and is not done here.
///
/// <para><b>BRIN, not btree.</b> The writer's upsert rewrites <c>collection_time</c> on every update. A btree on it would make
/// every update non-HOT (#4250). From PostgreSQL 16 an update stays HOT when only summarizing (BRIN) indexed columns change.
/// Below 16 <see cref="Decide"/> skips the build.</para>
///
/// <para><b>Not a migration rung.</b> <c>CREATE INDEX CONCURRENTLY</c> cannot run in a transaction (25001), and a plain build
/// blocks the writer for the whole heap read (108 s at 25 GB). The ensure is idempotent and runs on every start.</para>
///
/// <para><b>Hypertables are refused.</b> TimescaleDB refuses <c>CONCURRENTLY</c> on a hypertable, so the ensure skips with a warning.</para>
///
/// <para><b>Autosummarize is off (#5594).</b> The autovacuum work item waits on the lock a running VACUUM holds and after
/// <c>deadlock_timeout</c> cancels that VACUUM, so a big drain never finished vacuuming. Instead a VACUUM summarizes new
/// ranges when it ends and <see cref="QueryStoreIntervalBrin.SummarizeNewRangesAsync"/> does so hourly. An unsummarized range is
/// always scanned, so results stay correct. <see cref="QueryStoreIntervalBrin.TurnOffAutosummarizeAsync"/> turns it off on an older index.</para>
///
/// <para><b>Start delay, validity read, build.</b> They are <see cref="QueryStoreBackgroundIndexes"/>'s: it waits
/// <see cref="QueryStoreBackgroundIndexes.StartDelay"/> because a big store's IOPS are capped after a restart. One attempt is made per start.
/// An interrupted build leaves an INVALID index that <c>IF NOT EXISTS</c> would keep, so the ensure drops it first.</para>
///
/// <para><b>Reads use the index only at a low <c>random_page_cost</c>.</b> At the default of 4 the planner still picks the
/// sequential scan. The managed store sets 1.1, a bring-your-own store on SSD needs its operator to.</para>
/// </summary>
public static class QueryStoreIntervalWideBrinIndex
{
    /// <summary>The index's schema-qualified name.</summary>
    public const string IndexName = "collect.ix_query_store_interval_wide_collection_time_brin";

    /// <summary>First PostgreSQL version whose HOT logic tolerates changes to summarizing-index columns.</summary>
    public const int MinimumServerVersionNum = 160000;

    internal const string CreateSql =
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_collection_time_brin "
        + "ON collect.query_store_interval_wide USING brin (collection_time) WITH (autosummarize = off);";

    internal const string DropSql =
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_collection_time_brin;";

    /// <summary>
    /// This index as <see cref="QueryStoreBackgroundIndexes"/> builds it: <c>CONCURRENTLY</c> on the plain table, no
    /// hypertable form (a hypertable is skipped with a warning), and not below PostgreSQL 16.
    /// </summary>
    public static readonly QueryStoreBackgroundIndexes.IndexSpec Spec = new(
        IndexName,
        "collect.query_store_interval_wide",
        CreateSql,
        DropSql,
        MinimumServerVersionNum,
        "a BRIN index on collection_time would make the upsert non-HOT below PG 16",
        "USING brin (collection_time) WITH (autosummarize = off)");

    /// <summary>What the ensure does about the index.</summary>
    public enum BrinAction
    {
        /// <summary>Build (or keep) the index.</summary>
        Build,

        /// <summary>Skip: the server predates summarizing-index HOT support.</summary>
        SkipServerVersionBelowSixteen,

        /// <summary>Skip: the table is a hypertable, which refuses <c>CREATE INDEX CONCURRENTLY</c>.</summary>
        SkipHypertable,
    }

    /// <summary>The decision and, for a skip, the reason to log.</summary>
    public readonly record struct BrinDecision(BrinAction Action, string Reason);

    /// <summary>
    /// The pure build-or-skip decision, <see cref="QueryStoreBackgroundIndexes.Decide"/> for this index. The version
    /// check comes first: below 160000 the BRIN makes every upsert non-HOT.
    /// </summary>
    public static BrinDecision Decide(int serverVersionNum, bool tableIsHypertable)
    {
        var decision = QueryStoreBackgroundIndexes.Decide(Spec, serverVersionNum, tableIsHypertable);
        var action = decision.Action switch
        {
            QueryStoreBackgroundIndexes.IndexAction.SkipServerVersion => BrinAction.SkipServerVersionBelowSixteen,
            QueryStoreBackgroundIndexes.IndexAction.SkipHypertable => BrinAction.SkipHypertable,
            _ => BrinAction.Build,
        };
        return new BrinDecision(action, decision.Reason);
    }

    /// <summary>
    /// Makes sure the BRIN index exists and is valid, on <paramref name="connection"/>, which must be open and
    /// outside any transaction (<c>CONCURRENTLY</c> fails with 25001 inside one).
    /// </summary>
    public static Task EnsureAsync(NpgsqlConnection connection, ILogger logger, CancellationToken cancellationToken) =>
        QueryStoreBackgroundIndexes.EnsureAsync(connection, Spec, logger, cancellationToken);
}
