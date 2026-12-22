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
/// A BRIN index on <c>collect.query_store_interval_wide (collection_time)</c> (#4605), built in the background after start, so a
/// long-window Query Store panel need not Seq Scan the table. After retention frees pages and they are reused, ranges widen and
/// old windows may Seq Scan again. Results stay exact, and nothing reindexes it.
/// <para>BRIN, not btree: the upsert rewrites <c>collection_time</c>, and a btree on it would make every update non-HOT (#4250).
/// From PostgreSQL 16 an update of only summarizing-index columns stays HOT, so <see cref="Decide"/> skips the build below 16.</para>
/// <para>Not a migration rung: <c>CREATE INDEX CONCURRENTLY</c> cannot run in a transaction (25001), and a plain build blocks the
/// writer for the whole heap read. The ensure is idempotent, runs on every start and makes one attempt. It first drops the
/// INVALID index an interrupted build leaves, which <c>IF NOT EXISTS</c> would keep. The start delay
/// (<see cref="QueryStoreBackgroundIndexes.StartDelay"/>, since a big store's IOPS are capped after a restart), validity read
/// and build are <see cref="QueryStoreBackgroundIndexes"/>'s.</para>
/// <para>TimescaleDB refuses <c>CONCURRENTLY</c> on a hypertable, so the ensure skips one with a warning.</para>
/// <para>Autosummarize is off (#5594): its autovacuum work item waits on a running VACUUM's lock and after
/// <c>deadlock_timeout</c> cancels that VACUUM. Instead a VACUUM summarizes new ranges when it ends and
/// <see cref="QueryStoreIntervalBrin.SummarizeNewRangesAsync"/> does so hourly. An unsummarized range is always scanned.
/// <see cref="QueryStoreIntervalBrin.TurnOffAutosummarizeAsync"/> turns it off on an older index.</para>
/// <para>Reads use the index only at a low <c>random_page_cost</c>: at the default 4 the planner Seq Scans. The managed store sets
/// 1.1, and a bring-your-own store on SSD needs its operator to.</para>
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
