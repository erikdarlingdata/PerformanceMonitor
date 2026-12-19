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
/// The Query Store read indexes that are built in the background after the service is up rather than by a
/// migration rung (#4605's BRIN, #4952's, #5507's, #5807's and #5957's btrees), and the one piece of machinery they share: the state read,
/// the build-or-skip decision, the invalid-leftover drop, the build and the delayed start. This step also builds the
/// #6043 statement-text index: <c>collect.pg_statement_text</c> is a plain table, so a migration rung would build it
/// with a write-blocking <c>CREATE INDEX</c>, and the same background step builds it <c>CONCURRENTLY</c> instead.
///
/// <para><b>Why not a migration rung.</b> Migrations run in one transaction and block startup, and
/// <c>CREATE INDEX CONCURRENTLY</c> cannot run inside a transaction (25001). A plain in-rung build would hold a lock
/// that blocks the writer for the whole heap read. An applied rung also never changes, so each ensure is idempotent
/// and runs on every start: a fresh store builds an empty table's index instantly and no table-creation change is
/// needed.</para>
///
/// <para><b>One launch, one build at a time.</b> <see cref="RunDelayedAsync"/> waits <see cref="StartDelay"/>
/// (20 minutes) once, then ensures each index in <see cref="All"/> in order, each on its own connection and each
/// failure-isolated: a store's volume sits at its IOPS cap for about 15 minutes after an install or restart (cold
/// cache, migrations, the retention purge, the continuous-aggregate refresh), and builds that each read a whole
/// table must not stack on top of it, or on each other. One attempt is made per service start; a failure or an
/// interrupted build is retried at the next start.</para>
///
/// <para><b>An interrupted build leaves an INVALID index behind</b> (a <c>CREATE INDEX CONCURRENTLY</c> that is
/// cancelled or fails mid-build). <c>IF NOT EXISTS</c> would silently keep it, so <see cref="EnsureAsync"/> reads
/// validity first and drops an INVALID leftover before building. #11061: a build that fails (not one cut short by the
/// service stopping) also drops its own leftover at once, under a short deadline, because an INVALID index is kept up by
/// every insert and read by none. On a stop the drop is left to the next start, since <c>DROP INDEX CONCURRENTLY</c> waits
/// on other transactions and would hold the stop up.</para>
///
/// <para><b>Plain tables only.</b> Every index here is built <c>CREATE INDEX CONCURRENTLY</c>
/// (<see cref="IndexSpec.PlainCreateSql"/>), which blocks no writes. TimescaleDB refuses <c>CONCURRENTLY</c> on a
/// hypertable ("hypertables do not support concurrent index creation"), so a spec whose table is a hypertable is
/// skipped with a warning instead of failing or retrying. The per-chunk alternative
/// (<c>WITH (timescaledb.transaction_per_chunk)</c>) is deliberately not offered: it takes a ShareLock on each chunk
/// it builds, for that chunk's scan, and the collector's COPY into a chunk waits behind it under a 10 s deadline.
/// The Query Store backfill writes backdated rows into older chunks as well as the newest, so no chunk of
/// <c>collect.query_store_stats</c>, a hypertable, is safe to lock while the service runs, and no spec
/// targets it. The partial index that serves the legacy-row check is built on the start path instead
/// (<c>PgTableTuning</c>), before collectors start.</para>
/// </summary>
public static class QueryStoreBackgroundIndexes
{
    /// <summary>How long after the service is up the background step waits before its one attempt.</summary>
    public static readonly TimeSpan StartDelay = TimeSpan.FromMinutes(20);

    /// <summary>
    /// Command deadline for a build and a drop, in seconds. A build reads a whole heap (about 108 s at 25 GB for the
    /// BRIN, several minutes at a full 10 days' retention, 9 before #5809). Two hours leaves headroom on a slow volume while still
    /// bounding a build stuck behind a long transaction; shutdown cancels it sooner.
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

    /// <summary>One background index: its names, the statements that build and drop it, and when it may not be built.</summary>
    /// <param name="IndexName">The index's schema-qualified name.</param>
    /// <param name="TableName">The table's schema-qualified name (<c>schema.name</c>); the hypertable probe splits it at the last dot.</param>
    /// <param name="PlainCreateSql">The build for a plain table; <c>CONCURRENTLY</c>, idempotent. A hypertable is skipped instead.</param>
    /// <param name="PlainDropSql">The drop of an INVALID leftover on a plain table.</param>
    /// <param name="MinimumServerVersionNum">The first <c>server_version_num</c> that may build it; 0 for any.</param>
    /// <param name="BelowMinimumReason">Why a server below the floor must not build it, for the log.</param>
    /// <param name="IndexDefinition">
    /// What follows <c>ON &lt;table&gt;</c> in the index's definition (<c>(server_id, first_execution_time)</c>,
    /// <c>USING brin (collection_time) WITH (autosummarize = off)</c>). The partitioned path (#5571) builds the parent
    /// <c>ON ONLY</c> and each leaf's child from it. Empty for a spec that is never aimed at a partitioned table.
    /// </param>
    /// <param name="Swap">
    /// Null for an index that is built under its own name. A spec that widens an index which already exists under the name
    /// (#11356) carries the plan of the swap instead: <see cref="PlainCreateSql"/> and <see cref="PlainDropSql"/> then name the
    /// temporary index, and <see cref="EnsureSwappedAsync"/> runs the build, the drop of the old index and the rename.
    /// </param>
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
    /// How an index that exists under <see cref="IndexSpec.IndexName"/> is replaced by a wider one with the same key (#11356).
    /// The name is the same before and after, so a swap is finished by the index's definition and never by its name: the index under
    /// the name is the finished one when it is valid, unique, <c>NULLS NOT DISTINCT</c> and its <c>INCLUDE</c> list is
    /// <paramref name="IncludeColumns"/>, in order.
    /// </summary>
    /// <param name="TemporaryIndexName">The schema-qualified name the wider index is built under while the old one is still in use.</param>
    /// <param name="DropOldSql">Drops the old index; <c>CONCURRENTLY</c> and <c>IF EXISTS</c>, so a step that already ran is a no-op.</param>
    /// <param name="RenameSql">Renames the temporary index to the final name.</param>
    /// <param name="IncludeColumns">The <c>INCLUDE</c> columns of the finished index, in the order the definition lists them.</param>
    public sealed record IndexSwap(
        string TemporaryIndexName,
        string DropOldSql,
        string RenameSql,
        IReadOnlyList<string> IncludeColumns);

    /// <summary>
    /// A btree on <c>collect.query_store_interval_wide (server_id, first_execution_time)</c> (#4952), built
    /// <c>CONCURRENTLY</c> (the table is a plain heap).
    ///
    /// <para><b>Why.</b> The per-server table reads bound <c>first_execution_time</c> (#4861), but in the unique
    /// key it is the seventh column, behind <c>database_name</c>, <c>runtime_stats_interval_id</c>, <c>plan_id</c>,
    /// <c>query_id</c> and <c>replica_role</c>, so the bound cannot narrow the range: the scan reads every index entry
    /// the server has and tests the bound on each (4.3 s and 32,787 index blocks of a 7.7 s read at 24 h; at 168 h the
    /// planner switched to an index-order walk with random heap fetches, 28 s). The other index on the column
    /// (<c>idx_query_store_interval_wide_first_exec</c>) does not lead with <c>server_id</c>. This one does, so the
    /// bound becomes the range and the 168 h read can take a bitmap heap scan.</para>
    ///
    /// <para><b>HOT.</b> <c>first_execution_time</c> is part of the upsert's identity and <c>server_id</c> is its
    /// first key, so <c>ON CONFLICT ... DO UPDATE</c> rewrites neither and an update stays heap-only (the regression
    /// class #4250 fixed); the live tests pin both the catalog fact and a rolled-back update.</para>
    /// </summary>
    public static readonly IndexSpec WideServerFirstExec = new(
        WideServerFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_server_first_exec "
        + "ON collect.query_store_interval_wide (server_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_server_first_exec;",
        IndexDefinition: "(server_id, first_execution_time)");

    /// <summary>
    /// A PARTIAL btree on <c>collect.query_store_interval_wide (server_id, first_execution_time) WHERE execution_type_desc &lt;&gt;
    /// 'Regular'</c> (#5506), built per partition by the partitioned path.
    ///
    /// <para><b>Why.</b> The Query Store regressions read reports Aborted and Exception runs beside the Regular cost, for the
    /// 7-day baseline and the recent window (<see cref="QueryStoreRegressionBaseline.WideArmsSql"/>, its
    /// <c>nonregular_rows</c> arm). Those rows are a small share of the table, but without this index the arm walks every row
    /// the server has in the window to find them. With it the arm is one range over only those rows, so adding the
    /// side-by-side groups costs the baseline almost nothing. The read's predicate is
    /// <see cref="QueryStoreRegressionBaseline.NonRegularPredicate"/>, the index's own text, so the planner can match them.</para>
    ///
    /// <para><b>No INCLUDE list, on purpose.</b> The read also needs <c>execution_count</c>, <c>avg_cpu_time_us</c>,
    /// <c>avg_duration_us</c> and <c>last_execution_time</c>, but the upsert's DO UPDATE rewrites every one of them, and a
    /// column in an index's key, INCLUDE list or predicate makes every update of that row non-HOT, whatever the predicate
    /// says (the #4250 class; <c>QueryStoreIntervalWideBrinIndexLiveTests</c> censuses every spec in <see cref="All"/> for
    /// it). The index holds only identity columns (<c>server_id</c>, <c>first_execution_time</c>, and
    /// <c>execution_type_desc</c> in the predicate), so the upsert stays HOT. The few non-Regular rows the range finds are
    /// then read from the heap.</para>
    ///
    /// <para><b>Until it is built</b> the read still answers, just more slowly: the statement names no index.</para>
    /// </summary>
    public static readonly IndexSpec WideNonRegularFirstExec = new(
        WideNonRegularFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_nonregular_first_exec "
        + "ON collect.query_store_interval_wide (server_id, first_execution_time) WHERE " + QueryStoreRegressionBaseline.NonRegularPredicate + ";",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_nonregular_first_exec;",
        IndexDefinition: "(server_id, first_execution_time) WHERE " + QueryStoreRegressionBaseline.NonRegularPredicate);

    /// <summary>
    /// A PARTIAL btree on <c>collect.query_store_interval_wide (server_id, first_execution_time) WHERE interval_start_time_utc IS
    /// NULL</c> (#9276), built per partition by the partitioned path, the twin of <see cref="WideNonRegularFirstExec"/>.
    ///
    /// <para><b>Why.</b> The Query Store top read (<c>DarlingDataReader.QueryStoreTopTableSplitSql</c>) places a window by the
    /// interval's start, and bounds <c>first_execution_time</c> below so the <c>(server_id, first_execution_time)</c> btree
    /// narrows the range before the heap. A row WITH an interval start has a first execution no earlier than that start (an hour
    /// of slack), so its floor is one hour under the window. A row WITHOUT one (the legacy shape, or a catalog join miss) is
    /// placed by <c>collection_time</c> and needs the 26 hour floor (<see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>),
    /// and one floor for both arms was that 26 hours: about half the heap pages a first call read were rows the window then
    /// dropped (3286 cold blocks at 24 h where an hour's floor reads 1611). With this index the NULL-start arm is one range over
    /// the few rows that have no start, so the other arm can take the short floor.</para>
    ///
    /// <para><b>HOT.</b> PostgreSQL decides heap-only updates by whether an indexed column's VALUE changes (a column named in the
    /// index predicate counts as indexed; an equal value, and NULL to NULL, counts as unchanged), not by whether the upsert's SET
    /// list names the column. The upsert writes <c>interval_start_time_utc = EXCLUDED.interval_start_time_utc</c>, but an
    /// interval's start does not change between fetches of the same interval: it changes only when a NULL left by a catalog join
    /// miss is filled, which is rare. So every ordinary update stays HOT; the rare fill is one non-HOT update. The write is
    /// unconditional, so a later fetch that carries a NULL start would also clear a start that was filled: that update is non-HOT too,
    /// and the row moves back to the other arm, so reads stay correct. The one place the
    /// HOT census in <c>QueryStoreIntervalWideBrinIndexLiveTests</c> exempts a predicate-only column is this pair.
    /// <c>QueryStoreTopSplitLiveTests.TheUpsertsSetList_StaysHot_WhenTheIntervalStartIsUnchanged_AndNotWhenANullStartIsFilled</c>
    /// proves an unchanged start is HOT and a filled NULL start is not; <c>QueryStoreBackgroundIndexesLiveTests</c> proves the
    /// whole set list stays HOT with the start unchanged.</para>
    ///
    /// <para><b>Until it is built</b> the read keeps its single 26 hour floor and the statement it had before.</para>
    /// </summary>
    public static readonly IndexSpec WideNullStartFirstExec = new(
        WideNullStartFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_nullstart_first_exec "
        + "ON collect.query_store_interval_wide (server_id, first_execution_time) WHERE interval_start_time_utc IS NULL;",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_nullstart_first_exec;",
        IndexDefinition: "(server_id, first_execution_time) WHERE interval_start_time_utc IS NULL");

    /// <summary>
    /// A btree on <c>collect.query_store_interval_latest (server_id, first_execution_time)</c> (#5507), built
    /// <c>CONCURRENTLY</c> (the table is a plain heap), the twin of <see cref="WideServerFirstExec"/>.
    ///
    /// <para><b>Why.</b> <c>PlanRegressionDaily</c>'s per-day build, the live half of the PLAN_REGRESSION fact, its
    /// table route (<c>PlanRegressionTableSql</c>), the drill-down table twin and the read gate's floor all bound
    /// <c>server_id</c> and <c>first_execution_time</c> on
    /// this table. In <c>ux_query_store_interval_latest</c> <c>first_execution_time</c> is the last of seven columns,
    /// behind five other key columns, three of them high-cardinality (<c>runtime_stats_interval_id</c>,
    /// <c>plan_id</c>, <c>query_id</c>; <c>database_name</c> and <c>replica_role</c> are not), so the bound cannot
    /// narrow the range and the scan reads every index entry
    /// the server has. V153's <c>idx_query_store_interval_latest_first_exec</c> leads with <c>first_execution_time</c>
    /// alone, so it serves the retention purge (#4608) but not a per-server read. This index leads with
    /// <c>server_id</c>, so the bound becomes the range and a build reads only its server's two days. V153's index
    /// stays: the purge needs it.</para>
    ///
    /// <para><b>Why not a rung.</b> A rung would build inside the startup transaction, which cancels after
    /// <c>MigrationCommandTimeoutSeconds</c> (300 s) of backend silence, so a large store would fail every start. The
    /// background build has no such limit; until it is valid, builds run at today's cost.</para>
    ///
    /// <para><b>HOT.</b> As on the wide table: the upsert never rewrites <c>server_id</c> or
    /// <c>first_execution_time</c>, so an update stays heap-only; the live tests pin the catalog fact and a
    /// rolled-back update.</para>
    /// </summary>
    public static readonly IndexSpec LatestServerFirstExec = new(
        LatestServerFirstExecIndexName,
        "collect.query_store_interval_latest",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_latest_server_first_exec "
        + "ON collect.query_store_interval_latest (server_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_latest_server_first_exec;",
        IndexDefinition: "(server_id, first_execution_time)");

    /// <summary>
    /// A btree on <c>collect.query_store_interval_wide (server_id, database_name, query_id, first_execution_time)</c>
    /// (#5807), built per partition by the partitioned path (the table is day-partitioned since V171).
    ///
    /// <para><b>Why.</b> <c>get_query_store_query_history</c>'s table read (<c>DarlingMcpQueryStoreHistoryTools.HistoryTableSql</c>)
    /// asks for ONE query: <c>server_id</c>, <c>database_name</c> and <c>query_id</c> by equality, <c>first_execution_time</c>
    /// bounded both sides. In <c>ux_query_store_interval_wide</c> <c>query_id</c> is the fifth column, behind
    /// <c>runtime_stats_interval_id</c> and <c>plan_id</c>, so that index narrows on the server and the database only and
    /// the read tests <c>query_id</c> on every entry the database has in the window; <see cref="WideServerFirstExec"/>
    /// narrows on the server and the time range only. Either way the read's cost tracks the database's row count, not the
    /// query's (25.5 s on one call on a large store). This index puts the three equalities first and the bound last, so the
    /// read is one range per partition its bound reaches, holding only that query's rows.</para>
    ///
    /// <para><b>Why not reorder the unique key.</b> The upsert's ON CONFLICT names the key's columns, not its order, so a
    /// reordered unique index would serve too, but changing it means building a second unique index of all eight columns
    /// (about three times this index's size on the live test's rows), swapping it in as the arbiter while the writer runs,
    /// and dropping the first: a larger build and a riskier step than adding this four-column index.</para>
    ///
    /// <para><b>HOT.</b> All four columns are part of the upsert's identity (<c>QueryStoreIntervalWide.IdentityColumns</c>),
    /// so <c>ON CONFLICT ... DO UPDATE</c> rewrites none of them and an update stays heap-only; the HOT census in
    /// <c>QueryStoreIntervalWideBrinIndexLiveTests</c> covers every spec in <see cref="All"/>.</para>
    ///
    /// <para><b>Until it is built</b> the read is unchanged: the statement names no index, so the planner keeps its
    /// old plan on a store that lacks this one.</para>
    /// </summary>
    public static readonly IndexSpec WideDatabaseQueryFirstExec = new(
        WideDatabaseQueryFirstExecIndexName,
        "collect.query_store_interval_wide",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_wide_db_query_first_exec "
        + "ON collect.query_store_interval_wide (server_id, database_name, query_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_wide_db_query_first_exec;",
        IndexDefinition: "(server_id, database_name, query_id, first_execution_time)");

    /// <summary>
    /// A btree on <c>collect.query_store_interval_latest (server_id, database_name, query_id, first_execution_time)</c>
    /// (#5957), the latest table's twin of <see cref="WideDatabaseQueryFirstExec"/>, built per partition by the partitioned
    /// path (the table is day-partitioned like the wide one).
    ///
    /// <para><b>Why.</b> The PLAN_REGRESSION drill-down's table read (<c>PgDrillDownCollector.RegressedQueriesTableSql</c>)
    /// re-runs the detection for the fact's top offenders only (#3902): <c>server_id</c> by equality, <c>database_name</c>
    /// and <c>query_id</c> by <c>= ANY</c>, and <c>first_execution_time</c> bounded below over the 14-day comparison window.
    /// In <c>ux_query_store_interval_latest</c> <c>query_id</c> is the fifth column, behind <c>runtime_stats_interval_id</c>
    /// and <c>plan_id</c>, and <see cref="LatestServerFirstExec"/> narrows on the server and the time only, so the read took
    /// every row the server had in 14 days and kept five queries' rows: 50,464 pages read from disk per call on a 42-server
    /// store, run on almost every pass of every server. This index puts the equalities first and the bound last, so the read
    /// is one range per offender per partition the bound reaches.</para>
    ///
    /// <para><b>Write cost.</b> The table already carries the unique key, V153's <c>first_execution_time</c> index and
    /// <see cref="LatestServerFirstExec"/>; this is a fourth btree of four narrow columns, maintained on each new interval row.
    /// An update of an existing interval stays heap-only (HOT): all four columns are part of the upsert's identity, so
    /// <c>ON CONFLICT ... DO UPDATE</c> rewrites none of them. Pinned by
    /// <c>QueryStoreBackgroundIndexesLiveTests.TheLatestUpsertsWholeSetList_StaysHotWithTheLatestBtreePresent_AndNotWithABtreeOnASetColumn</c>,
    /// which builds every spec in <see cref="All"/> and asserts the whole SET list updates HOT (a btree on a SET column is
    /// its control); the wide census does not cover this table.</para>
    ///
    /// <para><b>Until it is built</b> the read is unchanged: the statement names no index, so the planner keeps its old plan
    /// on a store that lacks this one.</para>
    /// </summary>
    public static readonly IndexSpec LatestDatabaseQueryFirstExec = new(
        LatestDatabaseQueryFirstExecIndexName,
        "collect.query_store_interval_latest",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_query_store_interval_latest_db_query_first_exec "
        + "ON collect.query_store_interval_latest (server_id, database_name, query_id, first_execution_time);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_query_store_interval_latest_db_query_first_exec;",
        IndexDefinition: "(server_id, database_name, query_id, first_execution_time)");

    /// <summary>
    /// A btree on <c>collect.pg_statement_text (server_id, last_seen)</c> (#6043), built <c>CONCURRENTLY</c> (a plain table).
    ///
    /// <para><b>Why.</b> <see cref="PgStatementText.IsDueSql"/> asks <c>max(last_seen) ... WHERE server_id = $1</c>. The only
    /// index on <c>last_seen</c> (<c>idx_pg_statement_text_last_seen</c>) does not lead with <c>server_id</c>, so the planner
    /// walked it backwards through every other server's newer rows: 19.7 million pages a day on a 50-server store, a 114 ms
    /// mean and a 6.8 s worst case. With <c>server_id</c> first the max is the last entry of one server's range. The older
    /// index stays: <c>PruneSql</c> reads by <c>last_seen</c> across all servers.</para>
    ///
    /// <para><b>Until it is built</b> the statement is unchanged and the planner keeps its old plan.</para>
    /// </summary>
    public static readonly IndexSpec StatementTextServerLastSeen = new(
        StatementTextServerLastSeenIndexName,
        "collect.pg_statement_text",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_pg_statement_text_server_last_seen "
        + "ON collect.pg_statement_text (server_id, last_seen);",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_pg_statement_text_server_last_seen;",
        IndexDefinition: "(server_id, last_seen)");

    /// <summary>
    /// A partial btree on <c>collect.pg_statement_text (server_id, queryid) WHERE own_entries IS NOT NULL</c> (#12091), built
    /// <c>CONCURRENTLY</c> (a plain table).
    ///
    /// <para><b>Why.</b> The sampler-sleep filter (#12088, <c>PgWaitSamplingCollector.NotSamplerSleepOnStats</c>) anti-joins each statement row to
    /// the text row of the same <c>(server_id, queryid)</c> and keeps the row unless the text row's <c>own_entries</c> holds a sampler sleep. Only a
    /// text row with <c>own_entries</c> set can ever match, and fewer than one text row in a thousand has it. Without this index the planner either
    /// probes the primary key once per statement row (reading the heap to throw the row away on <c>own_entries IS NOT NULL</c>) or builds the hash side
    /// with a scan of the whole text table. The filter already says <c>own_entries IS NOT NULL</c>, so the planner proves the index predicate with no
    /// change to any read. <c>get_pg_top_queries</c> and a fleet-wide Custom Views statement measure carry the filter.</para>
    ///
    /// <para><b>Why in the background and not a rung.</b> A rung runs in the ladder's one transaction, where <c>CREATE INDEX CONCURRENTLY</c> is
    /// refused (25001), so a plain <c>CREATE INDEX</c> would take a ShareLock for one read of the 6 million row heap and block the hourly text upsert
    /// for that long. The concurrent build blocks no writes. Only the few rows with <c>own_entries</c> are written to the index.</para>
    ///
    /// <para><b>Until it is built</b> the statements are unchanged and the planner keeps its old plan: they name no index.</para>
    /// </summary>
    public static readonly IndexSpec StatementTextOwnEntries = new(
        StatementTextOwnEntriesIndexName,
        "collect.pg_statement_text",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_pg_statement_text_own_entries "
        + "ON collect.pg_statement_text (server_id, queryid) WHERE own_entries IS NOT NULL;",
        "DROP INDEX CONCURRENTLY IF EXISTS collect.ix_pg_statement_text_own_entries;",
        IndexDefinition: "(server_id, queryid) WHERE own_entries IS NOT NULL");

    /// <summary>
    /// A covering btree on <c>collect.query_store_grid_daily (server_id, day_utc)</c> that carries what the grid's ranking statement reads
    /// (#11061), built <c>CONCURRENTLY</c> (the table is a plain heap).
    ///
    /// <para><b>Why.</b> The Query Store grid's keys statement (<c>QueryStoreTopRollupKeysSql</c>) ranks every group of the window by
    /// <c>SUM(avg_duration_us_wsum)</c>. For the closed days it reads, from each daily row, the six group columns and that one sum, and nothing
    /// else, but the rows are wide (33 more double precision columns and the plan-state columns), so a bitmap heap scan loaded a wide page for about each
    /// 57 rows: on #11061's lab store 7,395 heap blocks for 420,000 rows. This index holds those seven columns for the same rows, so the planner takes an
    /// Index Only Scan over a quarter of the width. The ranking is fixed (<c>RankByDuration</c>, not chosen per sort), so one sum is the whole
    /// INCLUDE list. The by-keys statement reads the wide rows of its kept keys through <c>idx_query_store_grid_daily_query</c> and does not use this
    /// index. The unique index has the six group columns too but no sum, so it cannot serve the read alone.</para>
    ///
    /// <para><b>HOT is not in play.</b> The tick writes the table by deleting a (server, day) and inserting it again
    /// (<see cref="QueryStoreClosedDayRollup"/>), never by updating a row, so a column in the INCLUDE list costs no heap-only update.</para>
    ///
    /// <para><b>Until it is built</b> the statement is unchanged and reads the heap, as before: it names no index.</para>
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
    /// The columns that the three analysis statements reading <c>collect.query_stats_host_hourly</c> need and the key does not hold (#11356):
    /// <c>PgFactCollector.QueryStatsHostHourlySql</c> and <c>QuerySpillsRankedHostHourlySql</c> select <c>total_spills</c>, <c>max_dop</c>,
    /// <c>total_executions</c> and <c>total_cpu_us</c>, and <c>BadActorHostHourlySql</c> selects those four and also <c>total_elapsed_us</c> and
    /// <c>total_reads</c>. All three filter on <c>raw_rows</c>. <c>database_name</c> and <c>query_hash</c> are selected too, but they are key columns,
    /// and PostgreSQL refuses an <c>INCLUDE</c> column that the key already holds. The list is the union of the three statements' columns, so a
    /// change to one of them that reads another column of the table needs the list changed with it, and every store then swaps the index again,
    /// because <see cref="IsFinished"/> compares the list exactly.
    /// </summary>
    public static readonly IReadOnlyList<string> HostHourlyUniqueIncludeColumns =
        ["total_spills", "max_dop", "total_executions", "total_cpu_us", "total_elapsed_us", "total_reads", "raw_rows"];

    /// <summary>What follows <c>ON collect.query_stats_host_hourly</c> in <see cref="HostHourlyUnique"/>: V287's key, then the <c>INCLUDE</c> list, then the null rule.</summary>
    private const string HostHourlyUniqueDefinition =
        "(server_id, bucket, database_name, query_hash, host_object_name) "
        + "INCLUDE (total_spills, max_dop, total_executions, total_cpu_us, total_elapsed_us, total_reads, raw_rows) NULLS NOT DISTINCT";

    /// <summary>
    /// The unique index of the hourly host rollup, widened in place so the query facts read of the rollup's middle hours is an Index Only
    /// Scan (#11356), built <c>CONCURRENTLY</c> (the table is a plain heap) and swapped in under the same name.
    ///
    /// <para><b>Why.</b> <c>QueryStatsHostHourlySql</c>, <c>QuerySpillsRankedHostHourlySql</c> and <c>BadActorHostHourlySql</c> read value columns and
    /// the key's <c>server_id</c> and <c>bucket</c> for a window of whole hours. The key was already in the index, but the value columns were not,
    /// so each hour's rows were read from the heap through a bitmap scan. The same key with <c>INCLUDE</c> of
    /// <see cref="HostHourlyUniqueIncludeColumns"/> serves all three from the index alone. The index grows and the builder writes a little
    /// more WAL, which the PR for #11356 measures. The top queries read of the MCP service (#9164) selects every column of
    /// <see cref="QueryStatsHostHourly.ValueColumns"/>, including the text keys and digests, so it stays on the heap and the list does not try to cover it.</para>
    ///
    /// <para><b>The swap.</b> V287 created the narrow index under this name and a rung never changes, so the wider one is built beside it under
    /// <see cref="HostHourlyUniqueWideIndexName"/>, checked valid, and then the narrow one is dropped (<c>DROP INDEX CONCURRENTLY</c>) and the wide one
    /// renamed. At every point one valid unique index on the key exists, so the builder's delete and insert of an hour never run unprotected.
    /// <see cref="EnsureSwappedAsync"/> finishes or cleans up a swap that a stop left at any step.</para>
    ///
    /// <para><b>No arbiter.</b> The builder deletes an hour and inserts it again with no <c>ON CONFLICT</c>
    /// (<see cref="QueryStatsHostHourly.BuildHourSql"/>), so no statement names the index as an arbiter. The only <c>ON CONFLICT</c> in the
    /// file is on the build ledger, a different table.</para>
    ///
    /// <para><b>An older build</b> runs V287's <c>CREATE UNIQUE INDEX IF NOT EXISTS ux_query_stats_host_hourly</c> only when its ladder is below V287,
    /// and where it does run, the statement finds the wide index under the name and keeps it. The key and the uniqueness are unchanged.</para>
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
    /// Whether <paramref name="spec"/>'s index is built and valid on the store behind <paramref name="connection"/> (#9276), for a
    /// read that chooses its statement by it. Run inside the read's own transaction when it has one. Never cached: the build
    /// runs in the background after a start, and a read that finds the index gone takes the shape that needs none.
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
    /// Whether <paramref name="tableName"/> (<c>schema.table</c>) is a TimescaleDB hypertable. Safe on a store where the
    /// extension is not installed: the information view is looked up first with <c>to_regclass</c>, which answers NULL for a
    /// missing relation instead of throwing, and a store without the view answers false. An installed extension is not a
    /// hypertable: a store can have the extension and still run in plain-PostgreSQL mode with plain heap tables (#7152).
    /// Each of the two catalog reads runs under <paramref name="timeoutSeconds"/>, which a caller with a tighter bound passes.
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
    /// The background entry point: waits <paramref name="delay"/>, then makes one <see cref="EnsureAsync"/> attempt
    /// per spec, in order, each on its own connection, and never throws. A failure of one index is a Warning and the
    /// next index still runs; the next service start retries it. Cancellation (shutdown) ends it quietly, and the line
    /// it logs names the index in progress (before the delay is over, every index the run would have built); an error
    /// raised while shutting down is logged the same way, at Information.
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
    /// #11356: the swap of <see cref="IndexSwap"/>, from whatever state a stop left it in. The index under the final name is the finished one
    /// when its definition says so (<see cref="IsFinished"/>). Otherwise, in order:
    /// <list type="number">
    /// <item>an index under the temporary name that is not a finished one (an INVALID leftover of an interrupted build) is dropped;</item>
    /// <item>with none under the temporary name, the wide index is built there <c>CONCURRENTLY</c> and read back valid, else the build's own failure path drops the
    /// leftover and the swap throws, so the next start tries again;</item>
    /// <item>the old index under the final name is dropped, <c>IF EXISTS</c> (a drop a stop interrupted leaves it INVALID, still under the name);</item>
    /// <item>the temporary index is renamed, under the partitioned path's short <c>lock_timeout</c> retry, so the rename never queues behind a long read of the index.</item>
    /// </list>
    /// A valid wide index under the temporary name is never rebuilt: both indexes valid means the stop came after the build, and the swap goes on at step 3;
    /// no old index and a valid wide one under the temporary name means it came after the drop, and the swap goes on at step 4. Each step and the whole swap are
    /// logged with their durations.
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
    /// #11061: a <c>CREATE INDEX CONCURRENTLY</c> that fails part way (a statement timeout, a deadlock, a full disk) leaves its index
    /// INVALID. Inserts keep maintaining it and no read uses it, so a leftover costs write time for nothing until the next start's
    /// state check drops it. The build's own failure path drops it now, on a fresh command under a deadline of its own, since the
    /// caller's token may be the thing that ended the build. The deadline is linked to <paramref name="cancellationToken"/>, so a
    /// stop that arrives while <c>DROP INDEX CONCURRENTLY</c> waits on other transactions ends the wait at once instead of holding the
    /// stop up for the deadline. The drop is skipped when the index turned out valid (the failure came after the build committed)
    /// and when no catalog row exists at all, which logs nothing. A drop that fails or is cancelled is a Warning and the original
    /// failure still propagates: the next start's check covers the leftover as before. The caller does not call this when its own
    /// token is already cancelled.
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
    /// The partitioned path (#5571). <c>CREATE INDEX CONCURRENTLY</c> is refused on a partitioned table, so the parent
    /// index is created <c>ON ONLY</c> (catalog only, INVALID until every leaf has a child), then each leaf without an
    /// attached child gets a <c>CONCURRENTLY</c> build on the leaf (an INVALID leftover of an interrupted build dropped
    /// first) and an <c>ALTER INDEX ... ATTACH PARTITION</c>. The parent turns VALID by itself when the last leaf attaches.
    /// A partition made afterwards builds its own child at ATTACH, on an empty table, so this runs to completion once.
    /// The two short statements that take a parent-level lock run in a transaction under a 1 s <c>lock_timeout</c> (#9313: a queued
    /// lock request stalls every later reader and writer of that table, so each attempt is short). A
    /// timeout is retried within the start (#9313, <see cref="LockRetryPlan"/>): a leaf whose ATTACH still times out keeps its
    /// valid child, the later leaves go on, and one come-back pass retries it. Only a leaf still unattached after that throws
    /// (the delayed task logs it and the next start retries). A valid unattached child is attached as it is, never rebuilt.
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
