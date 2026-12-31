/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Read indexes, mostly Query Store ones, built in the background after startup. <c>CREATE INDEX CONCURRENTLY</c> cannot run in a
/// migration's transaction (25001), and a plain build blocks writes (#6043).
/// <para><see cref="RunDelayedAsync"/> waits <see cref="StartDelay"/>, then builds one at a time, because a store's
/// volume is at its IOPS cap just after a restart. A failure is retried at the next start.</para>
/// <para>An interrupted build leaves an INVALID index that <c>IF NOT EXISTS</c> keeps and every insert maintains
/// (#11061), so it is dropped. A service stop leaves that to the next start, as <c>DROP INDEX CONCURRENTLY</c> waits.</para>
/// <para>TimescaleDB refuses <c>CONCURRENTLY</c> on a hypertable, so such a spec is skipped.
/// <c>timescaledb.transaction_per_chunk</c> ShareLocks chunks and blocks the collector's COPY.</para>
/// </summary>
public static class QueryStoreBackgroundIndexes
{
    /// <summary>How long after the service is up the background step waits before its one attempt.</summary>
    public static readonly TimeSpan StartDelay = TimeSpan.FromMinutes(20);

    /// <summary>
    /// Command deadline for a build and a drop, in seconds. A build reads a whole heap (about 108 s at 25 GB for the BRIN).
    /// Two hours bounds a build stuck behind a long transaction. Shutdown cancels it sooner.
    /// </summary>
    public const int BuildTimeoutSeconds = 7200;

    /// <summary>Deadline for the catalog reads, in seconds.</summary>
    public const int CatalogReadTimeoutSeconds = 30;

    /// <summary>Name of the btree that lets the per-server table read range-scan <c>first_execution_time</c> (#4952).</summary>
    public const string WideServerFirstExecIndexName = "collect.ix_query_store_interval_wide_server_first_exec";

    /// <summary>Name of the btree that lets the per-day plan regression build range-scan <c>first_execution_time</c> on the latest table (#5507).</summary>
    public const string LatestServerFirstExecIndexName = "collect.ix_query_store_interval_latest_server_first_exec";

    /// <summary>Name of the partial btree over the wide table's non-Regular rows (#5506).</summary>
    public const string WideNonRegularFirstExecIndexName = "collect.ix_query_store_interval_wide_nonregular_first_exec";

    /// <summary>Name of the partial btree over the wide table's rows with no interval start (#9276).</summary>
    public const string WideNullStartFirstExecIndexName = "collect.ix_query_store_interval_wide_nullstart_first_exec";

    /// <summary>Name of the btree that lets the one-query history read seek its query on the wide table (#5807).</summary>
    public const string WideDatabaseQueryFirstExecIndexName = "collect.ix_query_store_interval_wide_db_query_first_exec";

    /// <summary>Name of the btree that lets the PLAN_REGRESSION drill-down seek its offenders on the latest table (#5957).</summary>
    public const string LatestDatabaseQueryFirstExecIndexName = "collect.ix_query_store_interval_latest_db_query_first_exec";

    /// <summary>Name of the btree that lets the statement-text due check seek its server's newest row (#6043).</summary>
    public const string StatementTextServerLastSeenIndexName = "collect.ix_pg_statement_text_server_last_seen";

    /// <summary>Name of the partial btree over the statement text rows that carry <c>own_entries</c>, which the sampler-sleep filter anti-joins (#12091).</summary>
    public const string StatementTextOwnEntriesIndexName = "collect.ix_pg_statement_text_own_entries";

    /// <summary>Name of the covering btree over the closed-day rollup's ranking columns (#11061).</summary>
    public const string GridDailyRankingIndexName = "collect.ix_query_store_grid_daily_ranking";

    /// <summary>What follows <c>ON collect.query_store_grid_daily</c> in <see cref="GridDailyRanking"/>: the day range, and the keys statement's reads.</summary>
    private const string GridDailyRankingDefinition =
        "(server_id, day_utc) INCLUDE (" + QueryStoreClosedDayRollup.GridKeyColumns + ", avg_duration_us_wsum)";

    /// <summary>What the ensure does about one index.</summary>
    public enum IndexAction
    {
        /// <summary>Build (or keep) the index on a plain table.</summary>
        Build,

        /// <summary>Skip: the server predates the index's version floor.</summary>
        SkipServerVersion,

        /// <summary>Skip: the table is a hypertable, which refuses <c>CREATE INDEX CONCURRENTLY</c>.</summary>
        SkipHypertable,
    }

    /// <summary>The decision and, for a skip, the reason to log.</summary>
    public readonly record struct IndexDecision(IndexAction Action, string Reason);

    /// <summary>One background index: its names, build and drop statements, and when it may not be built.</summary>
    /// <param name="IndexName">The index's schema-qualified name.</param>
    /// <param name="TableName">The schema-qualified table, split at the last dot by the hypertable probe.</param>
    /// <param name="PlainCreateSql">The <c>CONCURRENTLY</c>, idempotent build for a plain table.</param>
    /// <param name="PlainDropSql">The drop of an INVALID leftover on a plain table.</param>
    /// <param name="MinimumServerVersionNum">The first <c>server_version_num</c> that may build it, 0 for any.</param>
    /// <param name="BelowMinimumReason">Why a server below the floor must not build it, for the log.</param>
    /// <param name="IndexDefinition">What follows <c>ON &lt;table&gt;</c>, for the partitioned path (#5571). Empty if unused.</param>
    /// <param name="Swap">Null unless the spec widens an existing index (#11356, <see cref="EnsureSwappedAsync"/>).</param>
    public sealed record IndexSpec(
        string IndexName,
        string TableName,
        string PlainCreateSql,
        string PlainDropSql,
        int MinimumServerVersionNum = 0,
        string BelowMinimumReason = "",
        string IndexDefinition = "",
        IndexSwap? Swap = null);

    /// <summary>
    /// Replaces an index with a wider one of the same key and name (#11356). Done when the index is valid, unique,
    /// <c>NULLS NOT DISTINCT</c> and its <c>INCLUDE</c> list matches <paramref name="IncludeColumns"/> in order.
    /// </summary>
    /// <param name="TemporaryIndexName">The schema-qualified name the wider index is built under.</param>
    /// <param name="DropOldSql">Drops the old index, <c>CONCURRENTLY IF EXISTS</c> so a rerun is a no-op.</param>
    /// <param name="RenameSql">Renames the temporary index to the final name.</param>
    /// <param name="IncludeColumns">The finished index's <c>INCLUDE</c> columns, in order.</param>
    public sealed record IndexSwap(
        string TemporaryIndexName,
        string DropOldSql,
        string RenameSql,
        IReadOnlyList<string> IncludeColumns);

    /// <summary>
    /// Btree on <c>query_store_interval_wide (server_id, first_execution_time)</c> (#4952). In the unique key the time is
    /// too far back for the per-server bound (#4861) to narrow the range.
    /// <para>Both columns are in the upsert identity, so updates stay HOT (#4250).</para>
    /// </summary>
    public static readonly IndexSpec WideServerFirstExec = new(
        WideServerFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_server_first_exec "
        + "ON collect.query_store_interval_wide (server_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_server_first_exec;",
        IndexDefinition: "(server_id, first_execution_time)");

    /// <summary>
    /// Partial btree for the regressions read's non-regular rows (#5506). Its predicate is the text of
    /// <see cref="QueryStoreRegressionBaseline.NonRegularPredicate"/>, so the planner can match it.
    /// <para>No INCLUDE list: a column in a key, INCLUDE or predicate that the upsert rewrites makes updates non-HOT (#4250).</para>
    /// </summary>
    public static readonly IndexSpec WideNonRegularFirstExec = new(
        WideNonRegularFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_nonregular_first_exec "
        + "ON collect.query_store_interval_wide (server_id, first_execution_time) WHERE " + QueryStoreRegressionBaseline.NonRegularPredicate + ";",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_nonregular_first_exec;",
        IndexDefinition: "(server_id, first_execution_time) WHERE " + QueryStoreRegressionBaseline.NonRegularPredicate);

    /// <summary>
    /// Partial btree for rows with no interval start (#9276), so the top read (<c>QueryStoreTopTableSplitSql</c>) gives
    /// that arm a narrow range and the other a short floor.
    /// <para>Updates stay HOT: a predicate column counts as indexed, but HOT checks whether its value changes, and the start
    /// changes only when a NULL is filled.</para>
    /// </summary>
    public static readonly IndexSpec WideNullStartFirstExec = new(
        WideNullStartFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_nullstart_first_exec "
        + "ON collect.query_store_interval_wide (server_id, first_execution_time) WHERE interval_start_time_utc IS NULL;",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_nullstart_first_exec;",
        IndexDefinition: "(server_id, first_execution_time) WHERE interval_start_time_utc IS NULL");

    /// <summary>
    /// Btree on <c>query_store_interval_latest (server_id, first_execution_time)</c> (#5507) for the per-day plan regression
    /// reads, as <see cref="WideServerFirstExec"/>. The V153 time-only index stays for the retention purge (#4608).
    /// <para>No rung: the startup transaction cancels after <c>MigrationCommandTimeoutSeconds</c> of silence. HOT: the
    /// upsert never rewrites either column.</para>
    /// </summary>
    public static readonly IndexSpec LatestServerFirstExec = new(
        LatestServerFirstExecIndexName,
        "collect.query_store_interval_latest",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_latest_server_first_exec "
        + "ON collect.query_store_interval_latest (server_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_latest_server_first_exec;",
        IndexDefinition: "(server_id, first_execution_time)");

    /// <summary>
    /// Btree on <c>(server_id, database_name, query_id, first_execution_time)</c> for <c>get_query_store_query_history</c>
    /// (#5807). The unique key has <c>query_id</c> too far back, and reordering it would mean swapping the arbiter while the
    /// writer runs. HOT: all four are upsert identity.
    /// </summary>
    public static readonly IndexSpec WideDatabaseQueryFirstExec = new(
        WideDatabaseQueryFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_db_query_first_exec "
        + "ON collect.query_store_interval_wide (server_id, database_name, query_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_db_query_first_exec;",
        IndexDefinition: "(server_id, database_name, query_id, first_execution_time)");

    /// <summary>
    /// The latest table's twin of <see cref="WideDatabaseQueryFirstExec"/> (#5957), for the PLAN_REGRESSION drill-down
    /// (<c>PgDrillDownCollector.RegressedQueriesTableSql</c>, #3902). HOT: all four are upsert identity.
    /// </summary>
    public static readonly IndexSpec LatestDatabaseQueryFirstExec = new(
        LatestDatabaseQueryFirstExecIndexName,
        "collect.query_store_interval_latest",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_latest_db_query_first_exec "
        + "ON collect.query_store_interval_latest (server_id, database_name, query_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_latest_db_query_first_exec;",
        IndexDefinition: "(server_id, database_name, query_id, first_execution_time)");

    /// <summary>
    /// Btree on <c>pg_statement_text (server_id, last_seen)</c> (#6043) for <see cref="PgStatementText.IsDueSql"/>. The
    /// existing <c>last_seen</c> index does not lead with <c>server_id</c> and stays for <c>PruneSql</c>.
    /// </summary>
    public static readonly IndexSpec StatementTextServerLastSeen = new(
        StatementTextServerLastSeenIndexName,
        "collect.pg_statement_text",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_pg_statement_text_server_last_seen "
        + "ON collect.pg_statement_text (server_id, last_seen);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_pg_statement_text_server_last_seen;",
        IndexDefinition: "(server_id, last_seen)");

    /// <summary>
    /// Partial btree on <c>pg_statement_text (server_id, queryid) WHERE own_entries IS NOT NULL</c> (#12091) for the sampler
    /// sleep anti-join (#12088). Not a rung: a plain <c>CREATE INDEX</c> would block the hourly text upsert.
    /// </summary>
    public static readonly IndexSpec StatementTextOwnEntries = new(
        StatementTextOwnEntriesIndexName,
        "collect.pg_statement_text",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_pg_statement_text_own_entries "
        + "ON collect.pg_statement_text (server_id, queryid) WHERE own_entries IS NOT NULL;",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_pg_statement_text_own_entries;",
        IndexDefinition: "(server_id, queryid) WHERE own_entries IS NOT NULL");

    /// <summary>
    /// Covering btree for the grid's ranking statement <c>QueryStoreTopRollupKeysSql</c> (#11061), giving an Index Only Scan.
    /// The ranking is fixed (<c>RankByDuration</c>), so one sum is the whole INCLUDE list.
    /// <para>HOT does not apply: <see cref="QueryStoreClosedDayRollup"/> deletes and inserts, never updates.</para>
    /// </summary>
    public static readonly IndexSpec GridDailyRanking = new(
        GridDailyRankingIndexName,
        "collect.query_store_grid_daily",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_grid_daily_ranking "
        + "ON collect.query_store_grid_daily " + GridDailyRankingDefinition + ";",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_grid_daily_ranking;",
        IndexDefinition: GridDailyRankingDefinition);

    /// <summary>Name of the unique index of the hourly host rollup, which V287 creates narrow and the swap below widens (#11356).</summary>
    public const string HostHourlyUniqueIndexName = "collect.ux_query_stats_host_hourly";

    /// <summary>The name the wider index is built under while the narrow one is still in use (#11356).</summary>
    public const string HostHourlyUniqueWideIndexName = "collect.ux_query_stats_host_hourly_wide";

    /// <summary>
    /// Columns the analysis statements on <c>query_stats_host_hourly</c> need beyond the key (#11356). Key columns are left
    /// out because PostgreSQL refuses them in <c>INCLUDE</c>. <see cref="IsFinished"/> compares the list exactly, so any
    /// change makes every store swap the index again.
    /// </summary>
    public static readonly IReadOnlyList<string> HostHourlyUniqueIncludeColumns =
        ["total_spills", "max_dop", "total_executions", "total_cpu_us", "total_elapsed_us", "total_reads", "raw_rows"];

    /// <summary>What follows <c>ON collect.query_stats_host_hourly</c> in <see cref="HostHourlyUnique"/>: V287's key, then the <c>INCLUDE</c> list, then the null rule.</summary>
    private const string HostHourlyUniqueDefinition =
        "(server_id, bucket, database_name, query_hash, host_object_name) "
        + "INCLUDE (total_spills, max_dop, total_executions, total_cpu_us, total_elapsed_us, total_reads, raw_rows) NULLS NOT DISTINCT";

    /// <summary>
    /// The hourly host rollup's unique index, widened with <see cref="HostHourlyUniqueIncludeColumns"/> for Index Only Scans
    /// (#11356). V287's rung never changes, so it is built under <see cref="HostHourlyUniqueWideIndexName"/> and swapped in
    /// by <see cref="EnsureSwappedAsync"/>, keeping one valid unique index throughout.
    /// <para>No statement uses it as an arbiter, and V287's <c>IF NOT EXISTS</c> keeps the wide one.</para>
    /// </summary>
    public static readonly IndexSpec HostHourlyUnique = new(
        HostHourlyUniqueIndexName,
        "collect.query_stats_host_hourly",
        "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS ux_query_stats_host_hourly_wide "
        + "ON collect.query_stats_host_hourly " + HostHourlyUniqueDefinition + ";",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ux_query_stats_host_hourly_wide;",
        IndexDefinition: HostHourlyUniqueDefinition,
        Swap: new IndexSwap(
            HostHourlyUniqueWideIndexName,
            "DROP INDEX CONCURRENTLY IF EXISTS collect.ux_query_stats_host_hourly;",
            "ALTER INDEX collect.ux_query_stats_host_hourly_wide RENAME TO ux_query_stats_host_hourly;",
            HostHourlyUniqueIncludeColumns));

    /// <summary>Name of the partial btree over each Query Store hint's identity, with no hint text (#12859).</summary>
    public const string QueryStoreHintIdentityIndexName = "collect.idx_query_store_hints_identity";

    /// <summary>Name of the btree that lets the tag sightings read take a key's sightings inside its window (#12859).</summary>
    public const string QueryTagSightingsKeySeenIndexName = "collect.idx_query_tag_sightings_key_seen";

    /// <summary>
    /// Partial btree for the hint history of <c>get_query_store_hints</c> (#12859,
    /// <c>DarlingQueryStoreHintReader.Ctes</c>).
    /// </summary>
    public static readonly IndexSpec QueryStoreHintIdentity = new(
        QueryStoreHintIdentityIndexName,
        "collect.query_store_hints",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_query_store_hints_identity "
        + "ON collect.query_store_hints (server_id, database_name, query_id, query_hint_id, collection_time) WHERE query_hint_id IS NOT NULL;",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.idx_query_store_hints_identity;",
        IndexDefinition: "(server_id, database_name, query_id, query_hint_id, collection_time) WHERE query_hint_id IS NOT NULL");

    /// <summary>Btree for the tag sightings read (#12859, <c>QueryTagSightingStamps.ReadSightingsSql</c>).</summary>
    public static readonly IndexSpec QueryTagSightingsKeySeen = new(
        QueryTagSightingsKeySeenIndexName,
        "collect.query_tag_sightings",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_query_tag_sightings_key_seen "
        + "ON collect.query_tag_sightings (server_id, key_kind, key, last_seen);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.idx_query_tag_sightings_key_seen;",
        IndexDefinition: "(server_id, key_kind, key, last_seen)");

    /// <summary>Name of the btree that lets a read of one statement probe each hour of the hourly hash table (#13108).</summary>
    public const string HashHourlyHourHashIndexName = "collect.ix_query_store_hash_hourly_hour_hash";

    /// <summary>Name of the btree that lets a read of one statement probe each day of the daily hash table (#13108).</summary>
    public const string HashDailyDayHashIndexName = "collect.ix_query_store_hash_daily_day_hash";

    /// <summary>
    /// Btree for the exact totals of <c>get_query_fleet_summary</c> (#13108). The hour leads, so an hour's inserts go to the
    /// end of the index. The hash first would spread them over all of it.
    /// <para>Partial, so a statement that reads whole hours of every hash (the tag roll-up, the day build, the hour's delete) cannot take it
    /// and stays on (hour, server_id). <c>query_hash = $1</c> implies the predicate.</para>
    /// </summary>
    public static readonly IndexSpec HashHourlyHourHash = new(
        HashHourlyHourHashIndexName,
        "collect.query_store_hash_hourly",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_hash_hourly_hour_hash "
        + "ON collect.query_store_hash_hourly (hour, query_hash) WHERE query_hash IS NOT NULL;",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_hash_hourly_hour_hash;",
        IndexDefinition: "(hour, query_hash) WHERE query_hash IS NOT NULL");

    /// <summary>The daily table's twin of <see cref="HashHourlyHourHash"/> (#13108).</summary>
    public static readonly IndexSpec HashDailyDayHash = new(
        HashDailyDayHashIndexName,
        "collect.query_store_hash_daily",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_hash_daily_day_hash "
        + "ON collect.query_store_hash_daily (day, query_hash) WHERE query_hash IS NOT NULL;",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_hash_daily_day_hash;",
        IndexDefinition: "(day, query_hash) WHERE query_hash IS NOT NULL");

    /// <summary>Every background index, in the order the one delayed task ensures them.</summary>
    public static readonly IReadOnlyList<IndexSpec> All = new[]
    {
        QueryStoreIntervalWideBrinIndex.Spec,
        WideServerFirstExec,
        LatestServerFirstExec,
        WideNonRegularFirstExec,
        WideNullStartFirstExec,
        WideDatabaseQueryFirstExec,
        LatestDatabaseQueryFirstExec,
        StatementTextServerLastSeen,
        StatementTextOwnEntries,
        GridDailyRanking,
        HostHourlyUnique,
        QueryStoreHintIdentity,
        QueryTagSightingsKeySeen,
        HashHourlyHourHash,
        HashDailyDayHash,
    };

    /* One read of everything the decision needs. The names are bound, never interpolated. */
    internal const string StateSql = @"
SELECT
    current_setting('server_version_num')::int AS server_version_num,
    to_regclass($1) IS NOT NULL AS table_exists,
    to_regclass('timescaledb_information.hypertables') IS NOT NULL AS has_hypertable_view,
    (SELECT i.indisvalid
     FROM pg_index AS i
     WHERE i.indexrelid = to_regclass($2)) AS index_valid,
    (SELECT c.relkind::text FROM pg_class AS c WHERE c.oid = to_regclass($1)) AS table_kind;";

    /// <summary>One boolean: <paramref name="indexName"/> exists and is valid. <c>to_regclass</c> answers NULL for a name that
    /// resolves to nothing, so a store without the index answers false and raises nothing. A day-partitioned parent index is valid
    /// once every leaf has attached its child.</summary>
    internal const string BuiltSql =
        "SELECT COALESCE((SELECT i.indisvalid FROM pg_index AS i WHERE i.indexrelid = to_regclass($1)), FALSE);";

    /// <summary>
    /// Whether <paramref name="spec"/>'s index is built and valid (#9276). Never cached, as the build runs in the background.
    /// </summary>
    public static async Task<bool> IsBuiltAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, IndexSpec spec, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(spec);
        await using var command = new NpgsqlCommand(BuiltSql, connection, transaction) { CommandTimeout = timeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = spec.IndexName });
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    /* Reached only when StateSql reported the view exists, so a store without TimescaleDB never parses it. $1 is the
       table's schema and $2 its name (SplitTableName), each compared as it is rather than through a concatenation, so
       how a spec spells its TableName decides nothing beyond the schema and the name themselves. */
    internal const string HypertableSql = @"
SELECT EXISTS
(
    SELECT 1
    FROM timescaledb_information.hypertables AS h
    WHERE h.hypertable_schema = $1
    AND   h.hypertable_name = $2
);";

    /// <summary>
    /// Whether <paramref name="tableName"/> (<c>schema.table</c>) is a hypertable. Safe without TimescaleDB, and an installed
    /// extension can still have plain heap tables (#7152).
    /// </summary>
    internal static async Task<bool> IsHypertableAsync(NpgsqlConnection connection, string tableName, CancellationToken cancellationToken, int timeoutSeconds = CatalogReadTimeoutSeconds)
    {
        await using (var viewExists = new NpgsqlCommand(
            "SELECT to_regclass('timescaledb_information.hypertables') IS NOT NULL", connection) { CommandTimeout = timeoutSeconds })
        {
            if (!(bool)(await viewExists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!)
            {
                return false;
            }
        }

        return await ReadIsHypertableAsync(connection, tableName, cancellationToken, timeoutSeconds).ConfigureAwait(false);
    }

    /// <summary>The <see cref="HypertableSql"/> read, for a caller that already knows the information view exists.</summary>
    private static async Task<bool> ReadIsHypertableAsync(NpgsqlConnection connection, string tableName, CancellationToken cancellationToken, int timeoutSeconds = CatalogReadTimeoutSeconds)
    {
        var (tableSchema, name) = SplitTableName(tableName);
        await using var hypertable = new NpgsqlCommand(HypertableSql, connection) { CommandTimeout = timeoutSeconds };
        hypertable.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = tableSchema });
        hypertable.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = name });
        return (bool)(await hypertable.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    /// <summary>
    /// A schema-qualified table name split at its last dot into the schema and the name, the two values the hypertable
    /// probe binds. A name without both parts is a defect in the spec, so it is rejected rather than guessed at.
    /// </summary>
    internal static (string Schema, string Name) SplitTableName(string tableName)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        var dot = tableName.LastIndexOf('.');
        if (dot <= 0 || dot == tableName.Length - 1)
        {
            throw new ArgumentException($"A table name must be schema-qualified (schema.name); got '{tableName}'.", nameof(tableName));
        }

        return (tableName[..dot], tableName[(dot + 1)..]);
    }

    /// <summary>
    /// The pure build-or-skip decision. The version check comes first: below the floor a build is wrong whatever the
    /// table is. A hypertable is then skipped, because TimescaleDB refuses <c>CONCURRENTLY</c> on one.
    /// </summary>
    public static IndexDecision Decide(IndexSpec spec, int serverVersionNum, bool tableIsHypertable)
    {
        if (serverVersionNum < spec.MinimumServerVersionNum)
        {
            return new IndexDecision(
                IndexAction.SkipServerVersion,
                $"server_version_num {serverVersionNum} is below {spec.MinimumServerVersionNum}: {spec.BelowMinimumReason}");
        }

        if (tableIsHypertable)
        {
            return new IndexDecision(
                IndexAction.SkipHypertable,
                $"{spec.TableName} is a hypertable and TimescaleDB refuses CREATE INDEX CONCURRENTLY on a hypertable");
        }

        return new IndexDecision(IndexAction.Build, string.Empty);
    }

    /// <summary>
    /// Waits <paramref name="delay"/>, then runs <see cref="EnsureAsync"/> per spec, each on its own connection. Never
    /// throws: a failed index is a Warning and the next still runs.
    /// </summary>
    public static Task RunDelayedAsync(
        NpgsqlDataSource postgres,
        ILogger logger,
        TimeSpan delay,
        IReadOnlyList<IndexSpec> specs,
        CancellationToken cancellationToken) =>
        RunDelayedAsync(
            logger,
            delay,
            specs,
            async (spec, token) =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreBackgroundIndexes, token).ConfigureAwait(false);
                await EnsureAsync(connection, spec, logger, token).ConfigureAwait(false);
            },
            cancellationToken);

    /// <summary>
    /// <see cref="RunDelayedAsync(NpgsqlDataSource, ILogger, TimeSpan, IReadOnlyList{IndexSpec}, CancellationToken)"/>
    /// with the one ensure attempt injected, so the in-order, failure-isolated loop runs without a store.
    /// </summary>
    internal static async Task RunDelayedAsync(
        ILogger logger,
        TimeSpan delay,
        IReadOnlyList<IndexSpec> specs,
        Func<IndexSpec, CancellationToken, Task> ensureOne,
        CancellationToken cancellationToken)
    {
        var delayFinished = false;

        /* The index the run is on, so a shutdown line can name it: the delay has no index, and the loop sets this before
           each attempt. */
        IndexSpec? inProgress = null;
        try
        {
            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            delayFinished = true;
            foreach (var spec in specs)
            {
                inProgress = spec;
                try
                {
                    await ensureOne(spec, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    LogEnsureFailure(logger, spec.IndexName, ex);
                }
            }
        }
        catch (OperationCanceledException) when (!delayFinished)
        {
            logger.LogDebug(
                "Query Store index ensure ({Indexes}) was cancelled before it started.",
                IndexNames(specs));
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation(
                "Query Store index ensure ({Index}) was cancelled at shutdown; the next start retries, "
                + "and drops any half-built leftover first.",
                inProgress?.IndexName ?? IndexNames(specs));
        }
        catch (Exception ex)
        {
            /* An error raised while the service shuts down (a connection closed under the build, say) is part of the
               shutdown, so it is Information like the line above, not a failure to retry-warn about. */
            logger.LogInformation(
                "Query Store index ensure ({Index}) stopped at shutdown: {ExceptionType}{SqlState}: {Message}; "
                + "the next start retries, and drops any half-built leftover first.",
                inProgress?.IndexName ?? IndexNames(specs), ex.GetType().Name, SqlStateSuffix(ex), ex.Message);
        }
    }

    private static string IndexNames(IReadOnlyList<IndexSpec> specs) => string.Join(", ", specs.Select(spec => spec.IndexName));

    /* ", SQLSTATE 53100" for a server error that carries a SQLSTATE (a full disk reads differently from a lock timeout),
       nothing otherwise. A block body, because a C# member scan stops short of an expression-bodied
       member that has a property pattern in it. */
    private static string SqlStateSuffix(Exception ex)
    {
        if (ex is NpgsqlException npgsql && !string.IsNullOrEmpty(npgsql.SqlState))
        {
            return $", SQLSTATE {npgsql.SqlState}";
        }

        return string.Empty;
    }

    private static void LogEnsureFailure(ILogger logger, string indexName, Exception ex)
    {
        logger.LogWarning(
            "Query Store index ensure ({Index}) failed and is retried at the next start: {ExceptionType}{SqlState}: {Message}",
            indexName, ex.GetType().Name, SqlStateSuffix(ex), ex.Message);
    }

    /// <summary>
    /// Makes sure one index exists and is valid, on <paramref name="connection"/>, which must be open and outside
    /// any transaction (<c>CONCURRENTLY</c> fails inside one).
    /// </summary>
    public static async Task EnsureAsync(
        NpgsqlConnection connection, IndexSpec spec, ILogger logger, CancellationToken cancellationToken)
    {
        int serverVersionNum;
        bool tableExists;
        bool hasHypertableView;
        bool? indexValid;
        string? tableKind;

        await using (var state = new NpgsqlCommand(StateSql, connection) { CommandTimeout = CatalogReadTimeoutSeconds })
        {
            state.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = spec.TableName });
            state.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = spec.IndexName });
            await using var reader = await state.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            serverVersionNum = reader.GetInt32(0);
            tableExists = reader.GetBoolean(1);
            hasHypertableView = reader.GetBoolean(2);
            indexValid = reader.IsDBNull(3) ? null : reader.GetBoolean(3);
            tableKind = reader.IsDBNull(4) ? null : reader.GetString(4);
        }

        if (!tableExists)
        {
            logger.LogDebug("Query Store index ensure skipped: {Table} does not exist yet.", spec.TableName);
            return;
        }

        /* #5571: a day-partitioned table (relkind p) takes the ON ONLY + per-leaf path after the version check, never the
           plain build below (CREATE INDEX CONCURRENTLY on a partitioned table is refused outright). It is never a
           hypertable, so the probe below answers false for it. */
        var isPartitioned = string.Equals(tableKind, "p", StringComparison.Ordinal);
        var isHypertable = false;
        if (hasHypertableView)
        {
            isHypertable = await ReadIsHypertableAsync(connection, spec.TableName, cancellationToken).ConfigureAwait(false);
        }

        var decision = Decide(spec, serverVersionNum, isHypertable);
        if (decision.Action == IndexAction.SkipServerVersion)
        {
            logger.LogInformation("Query Store index {Index} not built: {Reason}.", spec.IndexName, decision.Reason);
            return;
        }

        if (decision.Action == IndexAction.SkipHypertable)
        {
            logger.LogWarning("Query Store index {Index} not built: {Reason}.", spec.IndexName, decision.Reason);
            return;
        }

        if (spec.Swap is not null)
        {
            await EnsureSwappedAsync(connection, spec, spec.Swap, logger, LockRetryPlan.Production, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (isPartitioned)
        {
            await EnsurePartitionedAsync(connection, spec, logger, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (indexValid == true)
        {
            logger.LogDebug("Query Store index {Index} already exists and is valid.", spec.IndexName);
            return;
        }

        if (indexValid == false)
        {
            logger.LogWarning(
                "Query Store index {Index} exists but is INVALID (an interrupted build); dropping it and rebuilding.",
                spec.IndexName);
            await using var drop = new NpgsqlCommand(spec.PlainDropSql, connection) { CommandTimeout = BuildTimeoutSeconds };
            await drop.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var started = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await using var build = new NpgsqlCommand(spec.PlainCreateSql, connection) { CommandTimeout = BuildTimeoutSeconds };
            await build.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            await DropInvalidLeftoverOfFailedBuildAsync(connection, spec.IndexName, spec.PlainDropSql, logger, cancellationToken).ConfigureAwait(false);
            throw;
        }

        logger.LogInformation(
            "Query Store index {Index} built in {Seconds:F1}s (valid).", spec.IndexName, started.Elapsed.TotalSeconds);
    }

    /* #11356: one index's shape, read by name: valid, unique, NULLS NOT DISTINCT (PostgreSQL 15 and later, which V287's key already needs),
       and its INCLUDE columns, the ones after the first indnkeyatts, in index order. No row for a name that resolves to nothing. */
    internal const string IndexShapeSql = @"
SELECT i.indisvalid,
       i.indisunique,
       i.indnullsnotdistinct,
       COALESCE((SELECT string_agg(a.attname, ',' ORDER BY k.ord)
                 FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
                 JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                 WHERE k.ord > i.indnkeyatts), '') AS included
FROM pg_index AS i
WHERE i.indexrelid = to_regclass($1);";

    /// <summary>What <see cref="IndexShapeSql"/> read for one index: the fields that tell a finished widening from an unfinished one.</summary>
    internal readonly record struct IndexShape(bool Valid, bool Unique, bool NullsNotDistinct, string IncludedColumns);

    /// <summary>The shape of <paramref name="indexName"/>, or null when no index has that name.</summary>
    internal static async Task<IndexShape?> ReadIndexShapeAsync(NpgsqlConnection connection, string indexName, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(IndexShapeSql, connection) { CommandTimeout = CatalogReadTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = indexName });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return new IndexShape(reader.GetBoolean(0), reader.GetBoolean(1), reader.GetBoolean(2), reader.GetString(3));
    }

    /// <summary>True when the index is the finished one of <paramref name="swap"/>: valid, unique, <c>NULLS NOT DISTINCT</c>, with the planned <c>INCLUDE</c> list.</summary>
    internal static bool IsFinished(IndexShape shape, IndexSwap swap) =>
        shape.Valid && shape.Unique && shape.NullsNotDistinct
        && string.Equals(shape.IncludedColumns, string.Join(",", swap.IncludeColumns), StringComparison.Ordinal);

    /// <summary>
    /// The <see cref="IndexSwap"/> swap (#11356), resumable from any state: build the wide index under the temporary name
    /// (dropping an INVALID leftover), drop the old one, then rename under a short <c>lock_timeout</c> retry so it never
    /// queues behind a long read. A valid temporary index is never rebuilt.
    /// </summary>
    internal static async Task EnsureSwappedAsync(
        NpgsqlConnection connection, IndexSpec spec, IndexSwap swap, ILogger logger, LockRetryPlan retryPlan, CancellationToken cancellationToken)
    {
        var total = System.Diagnostics.Stopwatch.StartNew();
        var final = await ReadIndexShapeAsync(connection, spec.IndexName, cancellationToken).ConfigureAwait(false);
        if (final is { } done && IsFinished(done, swap))
        {
            logger.LogDebug("Query Store index {Index} already has its INCLUDE list ({Columns}); nothing to swap.", spec.IndexName, done.IncludedColumns);
            return;
        }

        logger.LogInformation(
            "Query Store index {Index} swap started: {State} under the final name.",
            spec.IndexName, final is null ? "no index" : final.Value.Valid ? "an index without the planned INCLUDE list" : "an INVALID index");

        var temporary = await ReadIndexShapeAsync(connection, swap.TemporaryIndexName, cancellationToken).ConfigureAwait(false);
        if (temporary is { } leftover && !IsFinished(leftover, swap))
        {
            logger.LogWarning(
                "Query Store index {Index} swap: {Temporary} exists but is not a finished wide index ({State}, an interrupted build); dropping it and rebuilding.",
                spec.IndexName, swap.TemporaryIndexName, leftover.Valid ? "valid, wrong definition" : "INVALID");
            var drop = System.Diagnostics.Stopwatch.StartNew();
            await using (var dropLeftover = new NpgsqlCommand(spec.PlainDropSql, connection) { CommandTimeout = BuildTimeoutSeconds })
            {
                await dropLeftover.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            logger.LogInformation("Query Store index {Index} swap: leftover dropped in {Seconds:F1}s.", spec.IndexName, drop.Elapsed.TotalSeconds);
            temporary = null;
        }

        if (temporary is null)
        {
            var build = System.Diagnostics.Stopwatch.StartNew();
            try
            {
                await using var create = new NpgsqlCommand(spec.PlainCreateSql, connection) { CommandTimeout = BuildTimeoutSeconds };
                await create.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                var built = await ReadIndexShapeAsync(connection, swap.TemporaryIndexName, cancellationToken).ConfigureAwait(false);
                if (built is not { } shape || !IsFinished(shape, swap))
                {
                    throw new InvalidOperationException($"{swap.TemporaryIndexName} was built but is not a valid index with the planned definition, so {spec.IndexName} is left as it is.");
                }
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                await DropInvalidLeftoverOfFailedBuildAsync(connection, swap.TemporaryIndexName, spec.PlainDropSql, logger, cancellationToken).ConfigureAwait(false);
                throw;
            }

            logger.LogInformation("Query Store index {Index} swap: built {Temporary} in {Seconds:F1}s (valid).", spec.IndexName, swap.TemporaryIndexName, build.Elapsed.TotalSeconds);
        }
        else
        {
            logger.LogInformation(
                "Query Store index {Index} swap: {Temporary} is already built and valid (a swap a stop interrupted); finishing it.", spec.IndexName, swap.TemporaryIndexName);
        }

        var dropOld = System.Diagnostics.Stopwatch.StartNew();
        await using (var dropOldCommand = new NpgsqlCommand(swap.DropOldSql, connection) { CommandTimeout = BuildTimeoutSeconds })
        {
            await dropOldCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        logger.LogInformation("Query Store index {Index} swap: old index dropped in {Seconds:F1}s.", spec.IndexName, dropOld.Elapsed.TotalSeconds);

        var rename = System.Diagnostics.Stopwatch.StartNew();
        await ExecuteWithLockRetryAsync(
            connection, swap.RenameSql, new LockAttempt("ALTER INDEX RENAME", swap.TemporaryIndexName, 1, 1), spec.IndexName, logger, retryPlan,
            [spec.TableName, swap.TemporaryIndexName], cancellationToken).ConfigureAwait(false);
        logger.LogInformation("Query Store index {Index} swap: renamed in {Seconds:F1}s.", spec.IndexName, rename.Elapsed.TotalSeconds);

        logger.LogInformation("Query Store index {Index} swapped in {Seconds:F1}s (valid, INCLUDE {Columns}).", spec.IndexName, total.Elapsed.TotalSeconds, string.Join(", ", swap.IncludeColumns));
    }

    /// <summary>Deadline, in seconds, of the drop that cleans up after a failed build (#11061), on a command and a token of its own.</summary>
    internal const int FailedBuildDropTimeoutSeconds = 30;

    /// <summary>
    /// Drops the INVALID index a failed <c>CONCURRENTLY</c> build leaves (#11061), on a fresh command and deadline because
    /// the caller's token may have ended the build. The deadline still honors a stop. A failed drop is a Warning and the
    /// next start covers it.
    /// </summary>
    private static async Task DropInvalidLeftoverOfFailedBuildAsync(
        NpgsqlConnection connection, string indexName, string dropSql, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            deadline.CancelAfter(TimeSpan.FromSeconds(FailedBuildDropTimeoutSeconds));
            /* NULL is no catalog row, true is a valid index, false is the INVALID leftover. BuiltSql folds a missing row into false,
               so it cannot tell "absent" from "INVALID" and is not used here. */
            bool? valid;
            await using (var probe = new NpgsqlCommand(
                "SELECT i.indisvalid FROM pg_index AS i WHERE i.indexrelid = to_regclass($1);", connection) { CommandTimeout = FailedBuildDropTimeoutSeconds })
            {
                probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = indexName });
                valid = await probe.ExecuteScalarAsync(deadline.Token).ConfigureAwait(false) as bool?;
            }

            if (valid != false)
            {
                return;
            }

            await using var drop = new NpgsqlCommand(dropSql, connection) { CommandTimeout = FailedBuildDropTimeoutSeconds };
            await drop.ExecuteNonQueryAsync(deadline.Token).ConfigureAwait(false);
            logger.LogInformation("Query Store index {Index}: the failed build's INVALID leftover was dropped.", indexName);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "Query Store index {Index}: dropping the failed build's INVALID leftover did not finish, so the next start drops it: {ExceptionType}{SqlState}: {Message}",
                indexName, ex.GetType().Name, SqlStateSuffix(ex), ex.Message);
        }
    }

    /// <summary>Deadline for the lock wait of the short DDL the partitioned path runs, in seconds.</summary>
    internal const int PartitionedLockTimeoutSeconds = 1;

    /* The partitioned parent's leaf partitions ($1), each with whether it already has a child of the parent index ($2). */
    internal const string LeafStateSql = @"
SELECT t.relid::regclass::text,
       c.relname,
       EXISTS
       (
           SELECT 1
           FROM pg_inherits AS ih
           JOIN pg_index AS ci ON ci.indexrelid = ih.inhrelid
           WHERE ih.inhparent = to_regclass($2)
           AND   ci.indrelid = t.relid
       ) AS attached
FROM pg_partition_tree(to_regclass($1)) AS t
JOIN pg_class AS c ON c.oid = t.relid
WHERE t.isleaf
ORDER BY c.relname;";

    /// <summary>
    /// The partitioned path (#5571), since <c>CONCURRENTLY</c> is refused on a partitioned table: parent <c>ON ONLY</c>,
    /// then a <c>CONCURRENTLY</c> child per leaf and <c>ATTACH PARTITION</c>.
    /// <para>Parent-level locks use a 1 s <c>lock_timeout</c>, because a queued lock request stalls later readers and
    /// writers (#9313). A valid unattached child is attached, not rebuilt.</para>
    /// </summary>
    internal static async Task EnsurePartitionedAsync(
        NpgsqlConnection connection, IndexSpec spec, ILogger logger, CancellationToken cancellationToken,
        Func<string, CancellationToken, Task>? beforeLeafBuild = null,
        LockRetryPlan? retryPlan = null)
    {
        var plan = retryPlan ?? LockRetryPlan.Production;
        if (string.IsNullOrEmpty(spec.IndexDefinition))
        {
            throw new InvalidOperationException($"Index spec {spec.IndexName} has no IndexDefinition, which the partitioned path needs.");
        }

        var (indexSchema, indexShortName) = SplitTableName(spec.IndexName);
        var tableShortName = SplitTableName(spec.TableName).Name;
        var started = System.Diagnostics.Stopwatch.StartNew();

        /* #9313: CREATE INDEX IF NOT EXISTS takes its SHARE lock on the parent before it notices the index exists, and a queued
           SHARE stalls every insert into the table. When the parent index exists (valid or INVALID) the statement does nothing,
           so it is not run. */
        bool parentIndexExists;
        await using (var exists = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL;", connection) { CommandTimeout = CatalogReadTimeoutSeconds })
        {
            exists.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = spec.IndexName });
            parentIndexExists = (bool)(await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
        }

        if (!parentIndexExists)
        {
            await ExecuteWithLockRetryAsync(
                connection,
                $"CREATE INDEX IF NOT EXISTS {indexShortName} ON ONLY {spec.TableName} {spec.IndexDefinition};",
                new LockAttempt("CREATE INDEX ON ONLY", spec.TableName, 1, 1),
                spec.IndexName, logger, plan, new[] { spec.TableName }, cancellationToken).ConfigureAwait(false);
        }

        var leaves = new List<(string Leaf, string Suffix, bool Attached)>();
        await using (var state = new NpgsqlCommand(LeafStateSql, connection) { CommandTimeout = CatalogReadTimeoutSeconds })
        {
            state.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = spec.TableName });
            state.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = spec.IndexName });
            await using var reader = await state.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var relName = reader.GetString(1);
                var suffix = relName.StartsWith(tableShortName + "_", StringComparison.Ordinal) ? relName[(tableShortName.Length + 1)..] : relName;
                leaves.Add((reader.GetString(0), suffix, reader.GetBoolean(2)));
            }
        }

        var built = 0;
        var unattached = new List<(string Leaf, string Child)>();
        foreach (var (leaf, suffix, attached) in leaves)
        {
            if (attached)
            {
                continue;
            }

            var childName = $"{indexShortName}_{suffix}";
            if (childName.Length > 63)
            {
                throw new InvalidOperationException($"The leaf index name {childName} is longer than 63 characters.");
            }

            if (beforeLeafBuild is not null)
            {
                await beforeLeafBuild(leaf, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                var childQualified = $"{indexSchema}.{childName}";
                bool? childValid = null;
                await using (var probe = new NpgsqlCommand(
                    "SELECT i.indisvalid FROM pg_index AS i WHERE i.indexrelid = to_regclass($1);", connection) { CommandTimeout = CatalogReadTimeoutSeconds })
                {
                    probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = childQualified });
                    if (await probe.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is bool valid)
                    {
                        childValid = valid;
                    }
                }

                if (childValid == false)
                {
                    logger.LogWarning(
                        "Query Store index {Index} exists but is INVALID (an interrupted build); dropping it and rebuilding.", childQualified);
                    await using var drop = new NpgsqlCommand($"DROP INDEX CONCURRENTLY IF EXISTS {childQualified};", connection) { CommandTimeout = BuildTimeoutSeconds };
                    await drop.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    childValid = null;
                }

                if (childValid is null)
                {
                    try
                    {
                        await using var build = new NpgsqlCommand(
                            $"CREATE INDEX CONCURRENTLY IF NOT EXISTS {childName} ON {leaf} {spec.IndexDefinition};", connection) { CommandTimeout = BuildTimeoutSeconds };
                        await build.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception) when (!cancellationToken.IsCancellationRequested)
                    {
                        /* #11061: the leaf's failed build leaves its child INVALID and unattached; drop it now, as the plain path does. */
                        await DropInvalidLeftoverOfFailedBuildAsync(
                            connection, childQualified, $"DROP INDEX CONCURRENTLY IF EXISTS {childQualified};", logger, cancellationToken).ConfigureAwait(false);
                        throw;
                    }
                }

                try
                {
                    await ExecuteWithLockRetryAsync(
                        connection, $"ALTER INDEX {spec.IndexName} ATTACH PARTITION {childQualified};",
                        new LockAttempt("ATTACH PARTITION", leaf, 1, 1), spec.IndexName, logger, plan, new[] { leaf, childQualified, spec.IndexName }, cancellationToken).ConfigureAwait(false);
                    built++;
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
                {
                    /* #9313: a writer held this leaf for every attempt. Its valid child stays, and the leaves after it still get
                       theirs. The come-back pass below tries it again once more. */
                    unattached.Add((leaf, childQualified));
                }
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                /* #5807: retention dropped this leaf between the leaf list and its build or ATTACH (the oldest leaf is built
                   first and is the next one retention drops). Its index went with it; the others still need theirs, and the
                   delayed task does not run this again until the next start, so skip the leaf instead of ending the spec.
                   When the skipped leaf was the last unattached one, no further ATTACH runs and the parent index stays INVALID
                   until the next hourly create-ahead attaches a new leaf; the leaf indexes still serve the scans. */
                logger.LogInformation(
                    "Query Store index {Index}: leaf {Leaf} was dropped by retention before its index was built; skipping it.",
                    spec.IndexName, leaf);
            }
        }

        /* #9313: the come-back pass. Each leaf whose ATTACH timed out through all its attempts gets one more bounded round,
           after every other leaf is done and the writer that held it has had the whole first pass to finish. */
        var stillUnattached = new List<string>();
        foreach (var (leaf, childQualified) in unattached)
        {
            try
            {
                await ExecuteWithLockRetryAsync(
                    connection, $"ALTER INDEX {spec.IndexName} ATTACH PARTITION {childQualified};",
                    new LockAttempt("ATTACH PARTITION", leaf, 1, 2), spec.IndexName, logger, plan, new[] { leaf, childQualified, spec.IndexName }, cancellationToken).ConfigureAwait(false);
                built++;
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
            {
                stillUnattached.Add(leaf);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                logger.LogInformation(
                    "Query Store index {Index}: leaf {Leaf} was dropped by retention before its index was attached; skipping it.",
                    spec.IndexName, leaf);
            }
        }

        if (stillUnattached.Count > 0)
        {
            throw new InvalidOperationException(
                $"Query Store index {spec.IndexName} on {spec.TableName}: the ATTACH of {stillUnattached.Count} leaf index(es) "
                + $"timed out on every attempt and is left for the next start: {string.Join(", ", stillUnattached)}. "
                + "The other leaves are attached.");
        }

        bool parentValid;
        await using (var final = new NpgsqlCommand("SELECT i.indisvalid FROM pg_index AS i WHERE i.indexrelid = to_regclass($1);", connection) { CommandTimeout = CatalogReadTimeoutSeconds })
        {
            final.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = spec.IndexName });
            parentValid = await final.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
        }

        logger.LogInformation(
            "Query Store index {Index} on partitioned {Table}: {Built} leaf index(es) built and attached in {Seconds:F1}s; parent {State}.",
            spec.IndexName, spec.TableName, built, started.Elapsed.TotalSeconds, parentValid ? "valid" : "INVALID");
    }

    /// <summary>One try of a short lock-taking statement: which statement, on what, which attempt, in which pass (1 first, 2 come-back).</summary>
    internal readonly record struct LockAttempt(string Statement, string Leaf, int Attempt, int Pass);

    /// <summary>
    /// How the partitioned path retries a lock-timed-out short statement (#9313): how many attempts, the per-attempt
    /// <c>lock_timeout</c>, the wait after each failed attempt, and a hook that runs before every attempt (tests only).
    /// </summary>
    internal sealed record LockRetryPlan(
        int MaxAttempts,
        TimeSpan LockTimeout,
        Func<int, TimeSpan> BackoffAfterAttempt,
        Func<LockAttempt, CancellationToken, Task>? BeforeAttempt = null)
    {
        /// <summary>Ten attempts of 1 s each, waiting 2, 4 and 8 s after the first three and 15 s after every later one.</summary>
        internal static readonly LockRetryPlan Production = new(
            10,
            TimeSpan.FromSeconds(PartitionedLockTimeoutSeconds),
            failedAttempt => TimeSpan.FromSeconds(failedAttempt switch { 1 => 2, 2 => 4, 3 => 8, _ => 15 }));
    }

    /* Runs one short statement under the plan's lock_timeout, up to MaxAttempts times. Only 55P03 is retried and any other
       error goes out as it is. The last attempt's 55P03 goes out too, for the caller to turn into "leave this leaf for later". */
    private static async Task ExecuteWithLockRetryAsync(
        NpgsqlConnection connection, string sql, LockAttempt first, string indexName, ILogger logger, LockRetryPlan plan,
        string[] lockTargets, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            var current = first with { Attempt = attempt };
            if (plan.BeforeAttempt is not null)
            {
                await plan.BeforeAttempt(current, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                await ExecuteInLockTimeoutAsync(connection, sql, plan.LockTimeout, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
            {
                var seconds = plan.LockTimeout.TotalSeconds.ToString("0.###", System.Globalization.CultureInfo.InvariantCulture);
                var holders = await DescribeLockHoldersAsync(connection, lockTargets, cancellationToken).ConfigureAwait(false);
                if (attempt >= plan.MaxAttempts)
                {
                    logger.LogInformation(
                        "Query Store index {Index}: lock for {Statement} on {Leaf} not granted within {Seconds} s (attempt {Attempt} of {Max}); giving up on it for now; held by: {Holders}.",
                        indexName, first.Statement, first.Leaf, seconds, attempt, plan.MaxAttempts, holders);
                    throw;
                }

                var wait = plan.BackoffAfterAttempt(attempt);
                logger.LogInformation(
                    "Query Store index {Index}: lock for {Statement} on {Leaf} not granted within {Seconds} s (attempt {Attempt} of {Max}); retrying in {Wait}s; held by: {Holders}.",
                    indexName, first.Statement, first.Leaf, seconds, attempt, plan.MaxAttempts,
                    wait.TotalSeconds.ToString("0.###", System.Globalization.CultureInfo.InvariantCulture), holders);
                if (wait > TimeSpan.Zero)
                {
                    await Task.Delay(wait, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    /* The sessions that hold a granted lock on the statement's target relations (#9313), for the timed-out attempt's log line.
       pg_locks covers the whole cluster, and another database can use the same relation number.
       Never reads query text: pid, backend type, application name, state, the lock modes and the transaction age only. */
    internal const string LockHoldersSql = @"
SELECT l.pid,
       coalesce(a.backend_type, 'unknown'),
       coalesce(a.application_name, ''),
       coalesce(a.state, 'unknown'),
       string_agg(DISTINCT l.mode, '/'),
       coalesce(floor(extract(epoch FROM (now() - coalesce(a.xact_start, a.state_change))))::bigint, 0)
FROM pg_locks AS l
LEFT JOIN pg_stat_activity AS a ON a.pid = l.pid
WHERE l.granted
AND   l.locktype = 'relation'
AND   l.database = (SELECT d.oid FROM pg_database AS d WHERE d.datname = current_database())
AND   l.pid <> pg_backend_pid()
AND   l.relation IN (SELECT to_regclass(t)::oid FROM unnest($1::text[]) AS t WHERE to_regclass(t) IS NOT NULL)
GROUP BY l.pid, a.backend_type, a.application_name, a.state, a.xact_start, a.state_change
ORDER BY min(a.xact_start), l.pid
LIMIT 5;";

    /* Runs after the timed-out attempt's transaction has rolled back. A failed read is "not seen", never an error out of the retry. */
    private static async Task<string> DescribeLockHoldersAsync(NpgsqlConnection connection, string[] lockTargets, CancellationToken cancellationToken)
    {
        try
        {
            var holders = new List<string>();
            await using var command = new NpgsqlCommand(LockHoldersSql, connection) { CommandTimeout = CatalogReadTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = lockTargets });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                holders.Add(string.Create(
                    System.Globalization.CultureInfo.InvariantCulture,
                    $"pid {reader.GetInt32(0)} {reader.GetString(1)} '{reader.GetString(2)}' {reader.GetString(3)} {reader.GetInt64(5)} s {reader.GetString(4)}"));
            }

            return holders.Count == 0 ? "not seen" : string.Join(", ", holders);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return "not seen";
        }
    }

    private static async Task ExecuteInLockTimeoutAsync(NpgsqlConnection connection, string sql, TimeSpan lockTimeout, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using (var timeout = new NpgsqlCommand($"SET LOCAL lock_timeout = '{(int)lockTimeout.TotalMilliseconds}ms';", connection, transaction) { CommandTimeout = CatalogReadTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = CatalogReadTimeoutSeconds })
        {
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }
}
