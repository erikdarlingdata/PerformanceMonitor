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
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Automatic plan correction (#1952): what the engine's plan-regression detector is doing, per database. Each row holds the
/// FORCE_LAST_GOOD_PLAN enablement state from sys.database_automatic_tuning_options and the live recommendation set from
/// sys.dm_db_tuning_recommendations, with its details JSON shredded into typed columns and the Query Store query text
/// resolved at collection time.
/// <para>The DMV keeps recommendations only until a restart, and a restart DURING a verification silently unforces the plan,
/// so a cycle that captured a Verifying row is the only surviving record. That is why this is not on the FrequencyMinutes 0
/// (on-load) tier.</para>
/// <para>Both objects are DATABASE-scoped, so this takes the enumeration path (EXECUTE [db].sys.sp_executesql per database)
/// like database_scoped_config and query_store, with the Azure SQL DB per-database-connection branch.</para>
/// <para>Every database is enumerated, not just the Query-Store-enabled ones: desired ON / actual OFF with reason
/// QUERY_STORE_OFF is the case to catch. The engine's reason_desc answers "is Query Store blocking this", so nothing here
/// re-probes it.</para>
/// </summary>
public sealed class PlanCorrectionCollector : CollectorDefinitionBase<PlanCorrectionCollector.Row>
{
    public static PlanCorrectionCollector Instance { get; } = new();

    private PlanCorrectionCollector()
    {
    }

    public sealed class Row
    {
        public string DbName { get; set; } = "";

        /* Enablement (sys.database_automatic_tuning_options) — repeated on every row of a database. */
        public string? DesiredState { get; set; }
        public string? ActualState { get; set; }
        public string? StateReason { get; set; }
        public string? CreateIndexState { get; set; }
        public string? DropIndexState { get; set; }

        /* The recommendation (sys.dm_db_tuning_recommendations). All null on the enablement-only row. */
        public string? RecommendationName { get; set; }
        public string? RecommendationType { get; set; }
        public string? RecommendationState { get; set; }
        public string? RecommendationStateReason { get; set; }
        public string? RecommendationReason { get; set; }
        public DateTime? ValidSince { get; set; }
        public DateTime? LastRefresh { get; set; }
        public int? Score { get; set; }

        /* The query the engine is working on, resolved through Query Store at collection time. */
        public long? QueryId { get; set; }
        public string? QueryText { get; set; }
        public long? RegressedPlanId { get; set; }
        public long? LastGoodPlanId { get; set; }
        public string? LastGoodPlanForcingType { get; set; }
        public bool? LastGoodPlanIsForced { get; set; }
        public string? LastGoodPlanForceFailureReason { get; set; }

        /* The regression evidence, shredded out of details.planForceDetails. */
        public long? RegressedPlanExecutionCount { get; set; }
        public double? RegressedPlanCpuTimeAverageMs { get; set; }
        public long? RegressedPlanErrorCount { get; set; }
        public long? LastGoodPlanExecutionCount { get; set; }
        public double? LastGoodPlanCpuTimeAverageMs { get; set; }
        public long? LastGoodPlanErrorCount { get; set; }
        public double? EstimatedGainSeconds { get; set; }

        /* What the engine did, or could do, about it. */
        public bool? IsExecutableAction { get; set; }
        public bool? IsRevertableAction { get; set; }
        public string? ExecuteActionInitiatedBy { get; set; }
        public DateTime? ExecuteActionInitiatedTime { get; set; }
        public DateTime? ExecuteActionStartTime { get; set; }
        public double? ExecuteActionDurationSeconds { get; set; }
        public string? RevertActionInitiatedBy { get; set; }
        public DateTime? RevertActionInitiatedTime { get; set; }
        public DateTime? RevertActionStartTime { get; set; }
        public double? RevertActionDurationSeconds { get; set; }
        public string? ImplementationScript { get; set; }
    }

    /// <summary>
    /// The per-database read, shared by both branches: the enumeration path quote-doubles it into
    /// <c>EXECUTE [db].sys.sp_executesql</c>, and the Azure branch runs it as-is on a connection already pointed at the database.
    /// <para>#2673, #2764 (the sp_QuickieStore rule, stage first): sys.dm_db_tuning_recommendations has no statistics, so the
    /// optimizer guesses its cardinality high and satisfies joins to sys.query_store_plan / sys.query_store_query by scanning
    /// the whole plan store, which tails badly on a bloated Query Store. The small recommendation set is materialised into a
    /// #temp first, then the plans, queries and texts keyed by it, and the shipping SELECT joins the temps and never the live
    /// views. SET NOCOUNT ON keeps the SELECT INTOs from emitting result sets. Every #temp is dropped explicitly.</para>
    /// <para>OPTION(RECOMPILE) on the staging SELECT INTO and the shipping SELECT is for plan cache hygiene: this body runs per
    /// database per server every cycle and its plan is never reused. Compile cost is small (about 84 ms CPU across all five
    /// statements, #2764). Do not remove the hints to save compile time (#2760 removed them on a wrong attribution).</para>
    /// <para>The details JSON is shredded with JSON_VALUE and not OPENJSON, which needs database compatibility level 130, and a
    /// compat-100 database on a 2017+ instance is legal. Numeric extractions use TRY_CAST, not TRY_CONVERT, which is not a
    /// built-in below compat 110 (Msg 195). House rule: TRY_CAST unless a CONVERT style code is needed.</para>
    /// <para>Both spellings of the aborted/error counts are COALESCEd: MS Learn's column table documents
    /// <c>regressedPlanAbortedCount</c> while its example queries shred <c>regressedPlanErrorCount</c>, and the wrong one binds
    /// a silent NULL.</para>
    /// <para>The Query Store joins are LEFT. Microsoft's Example 3 INNER JOINs sys.query_store_plan twice, which drops a live
    /// recommendation whose plan has aged out of Query Store. A recommendation with no resolvable text lands with a null
    /// query_text.</para>
    /// <para>The enablement half is a no-GROUP-BY aggregate so it yields exactly one row even when the view is empty, and the
    /// DMV is LEFT JOINed to it, so a database with zero recommendations still reports its enablement state.</para>
    /// </summary>
    private const string PayloadBodyText = @"
SET NOCOUNT ON;

/*A readable secondary replica that is not in an availability group (a cloud read replica, a geo-secondary) is skipped
  (#6252, the same rule QueryStoreCollector and QueryStoreForcedPlansCollector apply, #1558). readonly_reason bit 8 is
  the engine saying this database is read-only BECAUSE it is a readable secondary: its Query Store and its tuning
  recommendations are the PRIMARY's, arriving by replication, so reading them repeats the primary's rows, lagged. The
  HADR join in the database list only catches Always On availability group secondaries; bit 8 is the engine's flag
  for every kind of replica. The gate is EXISTS on bit 8, not NOT EXISTS on bit 0: a database with Query Store OFF
  still answers (readonly_reason 0), which is the OFF-with-FORCE_LAST_GOOD_PLAN-desired row this collector exists to
  report. It returns no result set, so the database writes nothing.*/
IF EXISTS
(
    SELECT
        1
    FROM sys.database_query_store_options AS PerformanceMonitorLite
    WHERE readonly_reason & 8 = 8
)
BEGIN
    RETURN;
END;

/*Stage the (invariably small) recommendation set with its details JSON already shredded, so the
  Query Store joins below seek a real row count instead of scanning the whole plan store off a
  statistics-free DMV cardinality guess. See the summary for why this is the 260s fix.*/
DROP TABLE IF EXISTS #pm_plan_correction_recs;
DROP TABLE IF EXISTS #pm_plan_correction_plans;
DROP TABLE IF EXISTS #pm_plan_correction_queries;
DROP TABLE IF EXISTS #pm_plan_correction_query_text;
DROP TABLE IF EXISTS #pm_plan_correction_plan_keys;
DROP TABLE IF EXISTS #pm_plan_correction_query_keys;
DROP TABLE IF EXISTS #pm_plan_correction_text_keys;

SELECT /* PerformanceMonitorLite */
    recommendation_name = dtr.name,
    recommendation_type = dtr.type,
    recommendation_state = JSON_VALUE(dtr.state, '$.currentValue'),
    recommendation_state_reason = JSON_VALUE(dtr.state, '$.reason'),
    recommendation_reason = dtr.reason,
    valid_since = dtr.valid_since,
    last_refresh = dtr.last_refresh,
    score = dtr.score,
    query_id = PerformanceMonitorLite.query_id,
    regressed_plan_id = PerformanceMonitorLite.regressed_plan_id,
    last_good_plan_id = PerformanceMonitorLite.last_good_plan_id,
    regressed_plan_execution_count = PerformanceMonitorLite.regressed_plan_execution_count,
    regressed_plan_cpu_time_average_ms = PerformanceMonitorLite.regressed_plan_cpu_time_average / 1000.0,
    regressed_plan_error_count = PerformanceMonitorLite.regressed_plan_error_count,
    last_good_plan_execution_count = PerformanceMonitorLite.last_good_plan_execution_count,
    last_good_plan_cpu_time_average_ms = PerformanceMonitorLite.last_good_plan_cpu_time_average / 1000.0,
    last_good_plan_error_count = PerformanceMonitorLite.last_good_plan_error_count,
    /*Microsoft's own Estimated Gain (sec) formula from the MS Learn automatic-tuning shredding
      examples: BOTH plans' execution counts are summed deliberately (total executions at the
      regressed rate minus the same total at the good rate). Live-captured data reproduces the
      engine's number exactly (64.84s on the repro). Computed here off the raw microsecond averages
      so the arithmetic is unchanged by the /1000 the ms columns carry.*/
    estimated_gain_seconds =
        (PerformanceMonitorLite.regressed_plan_execution_count + PerformanceMonitorLite.last_good_plan_execution_count)
        * (PerformanceMonitorLite.regressed_plan_cpu_time_average - PerformanceMonitorLite.last_good_plan_cpu_time_average)
        / 1000000.0,
    is_executable_action = dtr.is_executable_action,
    is_revertable_action = dtr.is_revertable_action,
    execute_action_initiated_by = dtr.execute_action_initiated_by,
    execute_action_initiated_time = dtr.execute_action_initiated_time,
    execute_action_start_time = dtr.execute_action_start_time,
    execute_action_duration_seconds =
        CONVERT(float, DATEDIFF(millisecond, CONVERT(time(7), '00:00:00'), dtr.execute_action_duration)) / 1000.0,
    revert_action_initiated_by = dtr.revert_action_initiated_by,
    revert_action_initiated_time = dtr.revert_action_initiated_time,
    revert_action_start_time = dtr.revert_action_start_time,
    revert_action_duration_seconds =
        CONVERT(float, DATEDIFF(millisecond, CONVERT(time(7), '00:00:00'), dtr.revert_action_duration)) / 1000.0,
    implementation_script = JSON_VALUE(dtr.details, '$.implementationDetails.script')
INTO #pm_plan_correction_recs
FROM sys.dm_db_tuning_recommendations AS dtr
CROSS APPLY
(
    SELECT
        query_id =
            TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.queryId') AS bigint),
        regressed_plan_id =
            TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.regressedPlanId') AS bigint),
        last_good_plan_id =
            TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.recommendedPlanId') AS bigint),
        regressed_plan_execution_count =
            TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.regressedPlanExecutionCount') AS bigint),
        last_good_plan_execution_count =
            TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.recommendedPlanExecutionCount') AS bigint),
        regressed_plan_cpu_time_average =
            TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.regressedPlanCpuTimeAverage') AS float),
        last_good_plan_cpu_time_average =
            TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.recommendedPlanCpuTimeAverage') AS float),
        /*Docs defect: the column table says AbortedCount, every example says ErrorCount. Read both.*/
        regressed_plan_error_count =
            COALESCE
            (
                TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.regressedPlanAbortedCount') AS bigint),
                TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.regressedPlanErrorCount') AS bigint)
            ),
        last_good_plan_error_count =
            COALESCE
            (
                TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.recommendedPlanAbortedCount') AS bigint),
                TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.recommendedPlanErrorCount') AS bigint)
            )
) AS PerformanceMonitorLite
OPTION(RECOMPILE);

/*Stage the Query Store side too (#2764, the rest of the sp_QuickieStore rule). Each temp pulls only
  the rows the recommendation set actually names, so the live catalog views are read once each here and
  never joined by the shipping SELECT below. Plans are keyed by the (query_id, last_good_plan_id) pair the
  final join needs; queries by query_id; text by query_text_id from the queries temp, the same plan ->
  query -> text chain sp_QuickieStore walks.

  #10413: the keys are staged first, DISTINCT and NOT NULL, into a temp with a clustered primary key, and the
  view is read per key with CROSS APPLY. NULL keys are filtered out of the key temps, and a key is distinct,
  so a view row matches at most once.

  Each Query Store view is a persisted table joined to an in-memory table function, and left to itself the
  optimizer can run the function once per key. HASH JOIN on the plan and query reads keeps each of them to
  one scan of the persisted table and one run of the function, whatever the key count. The text read keeps
  TOP (1) and no join hint, because a HASH JOIN hint there fails with error 8622. TOP (1) with no ORDER BY
  is deterministic here because query_text_id is the key of the text view.

  The key temps and the three reads run only when the recommendation set has a row, so an empty run pays no
  compiles for them. The three result temps are created first with the views' own column types, so the
  shipping SELECT's LEFT JOINs to them resolve either way.*/
CREATE TABLE #pm_plan_correction_plans
(
    query_id bigint NULL,
    plan_id bigint NULL,
    plan_forcing_type_desc nvarchar(60) NULL,
    is_forced_plan bit NULL,
    last_force_failure_reason_desc nvarchar(128) NULL
);

CREATE TABLE #pm_plan_correction_queries
(
    query_id bigint NULL,
    query_text_id bigint NULL
);

CREATE TABLE #pm_plan_correction_query_text
(
    query_text_id bigint NULL,
    query_sql_text nvarchar(max) NULL
);

DECLARE
    @pm_has_recs bit = 0;

SELECT TOP (1)
    @pm_has_recs = 1
FROM #pm_plan_correction_recs AS PerformanceMonitorLite
OPTION(RECOMPILE);

IF @pm_has_recs = 1
BEGIN
    CREATE TABLE #pm_plan_correction_plan_keys
    (
        query_id bigint NOT NULL,
        plan_id bigint NOT NULL,
        PRIMARY KEY CLUSTERED (query_id, plan_id)
    );

    INSERT /* PerformanceMonitorLite */
        #pm_plan_correction_plan_keys
    (
        query_id,
        plan_id
    )
    SELECT DISTINCT
        PerformanceMonitorLite.query_id,
        PerformanceMonitorLite.last_good_plan_id
    FROM #pm_plan_correction_recs AS PerformanceMonitorLite
    WHERE PerformanceMonitorLite.query_id IS NOT NULL
    AND   PerformanceMonitorLite.last_good_plan_id IS NOT NULL
    OPTION(RECOMPILE);

    CREATE TABLE #pm_plan_correction_query_keys
    (
        query_id bigint NOT NULL PRIMARY KEY CLUSTERED
    );

    INSERT /* PerformanceMonitorLite */
        #pm_plan_correction_query_keys
    (
        query_id
    )
    SELECT DISTINCT
        PerformanceMonitorLite.query_id
    FROM #pm_plan_correction_recs AS PerformanceMonitorLite
    WHERE PerformanceMonitorLite.query_id IS NOT NULL
    OPTION(RECOMPILE);

    INSERT /* PerformanceMonitorLite */
    INTO #pm_plan_correction_plans
    (
        query_id,
        plan_id,
        plan_forcing_type_desc,
        is_forced_plan,
        last_force_failure_reason_desc
    )
    SELECT
        query_id = qsp.query_id,
        plan_id = qsp.plan_id,
        plan_forcing_type_desc = qsp.plan_forcing_type_desc,
        is_forced_plan = qsp.is_forced_plan,
        last_force_failure_reason_desc = qsp.last_force_failure_reason_desc
    FROM #pm_plan_correction_plan_keys AS pk
    CROSS APPLY
    (
        SELECT
            qsp.query_id,
            qsp.plan_id,
            qsp.plan_forcing_type_desc,
            qsp.is_forced_plan,
            qsp.last_force_failure_reason_desc
        FROM sys.query_store_plan AS qsp
        WHERE qsp.plan_id = pk.plan_id
        AND   qsp.query_id = pk.query_id
    ) AS qsp
    OPTION(RECOMPILE, HASH JOIN);

    INSERT /* PerformanceMonitorLite */
    INTO #pm_plan_correction_queries
    (
        query_id,
        query_text_id
    )
    SELECT
        query_id = qsq.query_id,
        query_text_id = qsq.query_text_id
    FROM #pm_plan_correction_query_keys AS qk
    CROSS APPLY
    (
        SELECT
            qsq.query_id,
            qsq.query_text_id
        FROM sys.query_store_query AS qsq
        WHERE qsq.query_id = qk.query_id
    ) AS qsq
    OPTION(RECOMPILE, HASH JOIN);

    CREATE TABLE #pm_plan_correction_text_keys
    (
        query_text_id bigint NOT NULL PRIMARY KEY CLUSTERED
    );

    INSERT /* PerformanceMonitorLite */
        #pm_plan_correction_text_keys
    (
        query_text_id
    )
    SELECT DISTINCT
        PerformanceMonitorLite.query_text_id
    FROM #pm_plan_correction_queries AS PerformanceMonitorLite
    WHERE PerformanceMonitorLite.query_text_id IS NOT NULL
    OPTION(RECOMPILE);

    INSERT /* PerformanceMonitorLite */
    INTO #pm_plan_correction_query_text
    (
        query_text_id,
        query_sql_text
    )
    SELECT
        query_text_id = qsqt.query_text_id,
        query_sql_text = qsqt.query_sql_text
    FROM #pm_plan_correction_text_keys AS tk
    CROSS APPLY
    (
        SELECT TOP (1)
            qsqt.query_text_id,
            qsqt.query_sql_text
        FROM sys.query_store_query_text AS qsqt
        WHERE qsqt.query_text_id = tk.query_text_id
    ) AS qsqt
    OPTION(RECOMPILE);

    DROP TABLE #pm_plan_correction_text_keys;
    DROP TABLE #pm_plan_correction_query_keys;
    DROP TABLE #pm_plan_correction_plan_keys;
END;

SELECT /* PerformanceMonitorLite */
    force_last_good_plan_desired_state = o.desired_state_desc,
    force_last_good_plan_actual_state = o.actual_state_desc,
    force_last_good_plan_reason = o.reason_desc,
    create_index_actual_state = create_index.actual_state_desc,
    drop_index_actual_state = drop_index.actual_state_desc,
    recommendation_name = r.recommendation_name,
    recommendation_type = r.recommendation_type,
    recommendation_state = r.recommendation_state,
    recommendation_state_reason = r.recommendation_state_reason,
    recommendation_reason = r.recommendation_reason,
    valid_since = r.valid_since,
    last_refresh = r.last_refresh,
    score = r.score,
    query_id = r.query_id,
    query_text = qsqt.query_sql_text,
    regressed_plan_id = r.regressed_plan_id,
    last_good_plan_id = r.last_good_plan_id,
    last_good_plan_forcing_type = qsp.plan_forcing_type_desc,
    last_good_plan_is_forced = qsp.is_forced_plan,
    last_good_plan_force_failure_reason = NULLIF(qsp.last_force_failure_reason_desc, N'NONE'),
    regressed_plan_execution_count = r.regressed_plan_execution_count,
    regressed_plan_cpu_time_average_ms = r.regressed_plan_cpu_time_average_ms,
    regressed_plan_error_count = r.regressed_plan_error_count,
    last_good_plan_execution_count = r.last_good_plan_execution_count,
    last_good_plan_cpu_time_average_ms = r.last_good_plan_cpu_time_average_ms,
    last_good_plan_error_count = r.last_good_plan_error_count,
    estimated_gain_seconds = r.estimated_gain_seconds,
    is_executable_action = r.is_executable_action,
    is_revertable_action = r.is_revertable_action,
    execute_action_initiated_by = r.execute_action_initiated_by,
    execute_action_initiated_time = r.execute_action_initiated_time,
    execute_action_start_time = r.execute_action_start_time,
    execute_action_duration_seconds = r.execute_action_duration_seconds,
    revert_action_initiated_by = r.revert_action_initiated_by,
    revert_action_initiated_time = r.revert_action_initiated_time,
    revert_action_start_time = r.revert_action_start_time,
    revert_action_duration_seconds = r.revert_action_duration_seconds,
    implementation_script = r.implementation_script
FROM
(
    /*The one-row anchor. Every enablement lookup hangs off it as an OUTER APPLY, so this query
      returns a row for the database even when the view and the DMV are both empty — that is what
      keeps a database with no recommendations reporting its enablement state.*/
    SELECT
        anchor = 1
) AS a
OUTER APPLY
(
    SELECT TOP (1)
        flgp.desired_state_desc,
        flgp.actual_state_desc,
        flgp.reason_desc
    FROM sys.database_automatic_tuning_options AS flgp
    WHERE flgp.name = N'FORCE_LAST_GOOD_PLAN'
) AS o
/*Azure SQL Database only — automatic index management does not exist on box or on Managed
  Instance, so these two are NULL everywhere else.*/
OUTER APPLY
(
    SELECT TOP (1)
        PerformanceMonitorLite.actual_state_desc
    FROM sys.database_automatic_tuning_options AS PerformanceMonitorLite
    WHERE PerformanceMonitorLite.name = N'CREATE_INDEX'
) AS create_index
OUTER APPLY
(
    SELECT TOP (1)
        di.actual_state_desc
    FROM sys.database_automatic_tuning_options AS di
    WHERE di.name = N'DROP_INDEX'
) AS drop_index
LEFT JOIN #pm_plan_correction_recs AS r
  ON 1 = 1 /*keeps the enablement row when the engine has no recommendations*/
LEFT JOIN #pm_plan_correction_queries AS qsq
  ON qsq.query_id = r.query_id
LEFT JOIN #pm_plan_correction_query_text AS qsqt
  ON qsqt.query_text_id = qsq.query_text_id
LEFT JOIN #pm_plan_correction_plans AS qsp
  ON qsp.query_id = r.query_id
  AND qsp.plan_id = r.last_good_plan_id
ORDER BY r.score DESC, r.recommendation_name
OPTION(RECOMPILE);

DROP TABLE #pm_plan_correction_query_text;
DROP TABLE #pm_plan_correction_queries;
DROP TABLE #pm_plan_correction_plans;
DROP TABLE #pm_plan_correction_recs;";

    /// <summary>
    /// The database list. The version predicate rides in the WHERE clause rather than an IF so the batch always returns a
    /// result set (empty on an older instance), which the enumeration contract requires. <see cref="AppliesTo"/> gates this
    /// statically. This re-evaluates it on the server to cover the unknown-version case (SqlMajorVersion 0 = assume newest).
    /// </summary>
    private const string OnPremDatabaseListQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

DECLARE
    @product_major integer =
        CONVERT(integer, PARSENAME(CONVERT(sysname, SERVERPROPERTY('PRODUCTVERSION')), 4));

" + NoDatabaseAccessNote.ScopeProjection + @"
FROM sys.databases AS d
LEFT JOIN sys.dm_hadr_database_replica_states AS drs
    ON d.database_id = drs.database_id
    AND drs.is_local = 1
WHERE
(
    @product_major >= 14 /*automatic plan correction is 2017+; older instances enumerate nothing*/
    OR CONVERT(integer, SERVERPROPERTY('EngineEdition')) = 8 /*Managed Instance reports 12.0.x yet has it (#6889)*/
)
AND   (d.database_id > 4 OR d.database_id = 2)
AND   d.database_id < 32761
AND   d.name <> N'PerformanceMonitor'
" + DatabaseScopeFilter.VendorControlledDatabaseScreen + @"
AND   d.state_desc = N'ONLINE'
AND
(
    drs.database_id IS NULL          /*not in any AG*/
    OR drs.is_primary_replica = 1    /*primary replica*/
)
/*EXCLUSION_FILTER*/
ORDER BY d.name
OPTION(RECOMPILE);" + NoDatabaseAccessNote.ScopeResults;

    public override string Name => "plan_correction";

    public override string TargetTable => "plan_correction";

    /// <summary>
    /// 2017+ on box. Azure SQL Database and Managed Instance both carry automatic plan correction, so neither is
    /// version-gated. SqlMajorVersion 0 = unknown = assume newest, and the enumeration query re-checks PRODUCTVERSION on the
    /// server for that case.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target is null || target.MeetsMinimumVersion(14, unknownIsNewest: true);

    /// <summary>
    /// #7813: the empty answer of get_plan_corrections on a server with no plan correction rows. A version below SQL Server 2017
    /// has no automatic tuning (the same gate as <see cref="AppliesTo"/>), a fact about the version and not about collection.
    /// On any other version an empty store means no successful cycle has been stored, because every cycle writes an enablement
    /// row per database read (the one-row anchor in <see cref="PayloadBodyText"/>). The sentence points at collection health and
    /// claims nothing about Query Store. Both products' tools and the web page print it as is, so it names no store column,
    /// system view or tool.
    /// </summary>
    public static string NoRowsMessage(CollectorTargetInfo target) =>
        Instance.AppliesTo(target)
            ? "No plan correction data collected for this server yet: its plan correction collector has not stored a cycle, so nothing here says what has been recommended. Collection health shows whether it has run."
            : "This SQL Server version has no automatic tuning (it arrived in SQL Server 2017), so there is nothing to collect.";

    /// <summary>Azure SQL DB rejects three-part names, so the host connects per database there instead.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target is not null && target.IsAzureSqlDb;

    /// <summary>
    /// #2673: bounds the per-server wall-clock (execute + DRAIN). On a bloated Query Store the recommendation read once scanned
    /// the whole plan store (fixed by staging, see <see cref="PayloadBodyText"/>), and the 60s command timeout covers only
    /// execution, not the drain. This stays as the backstop: server-scoped on on-prem/RDS, per database on Azure SQL DB. A cycle
    /// that blows the budget ships nothing and retries next.
    /// </summary>
    public override TimeSpan? PerItemWallClockBudget => TimeSpan.FromSeconds(120);

    /// <summary>The Azure per-database branch: already connected to the database, so read it directly.</summary>
    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (!context.Target.IsAzureSqlDb)
        {
            throw new NotSupportedException(
                "plan_correction enumerates databases off Azure SQL DB; BuildEnumerationQuery drives the cycle.");
        }

        return new CollectorQuery(PayloadBodyText);
    }

    public override CollectorQuery? BuildEnumerationQuery(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        /* Azure SQL DB takes the per-database-connection path instead — no enumeration. */
        if (context.Target.IsAzureSqlDb)
        {
            return null;
        }

        /* #3477: the composed scope+exclusion predicate rides the same splice point the exclusion
           always used — the placeholder keeps its name because it marks WHERE the filter lands, and
           the composition (allow-list AND NOT excluded) is DatabaseScopeFilter's to state once. */
        var (exclusionClause, exclusionParameters) = DatabaseScopeFilter.BuildEnumerationPredicate(context, "d.name");
        var text = OnPremDatabaseListQueryText
            .Replace("/*EXCLUSION_FILTER*/", exclusionClause, StringComparison.Ordinal);

        return new CollectorQuery(text, exclusionParameters);
    }

    public override CollectorQuery BuildPerItemQuery(string item, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(item);

        /* [dbname].sys.sp_executesql to run in database context — both objects are database-scoped. */
        var text = $@"
EXECUTE [{item.Replace("]", "]]", StringComparison.Ordinal)}].sys.sp_executesql
    N'{PayloadBodyText.Replace("'", "''", StringComparison.Ordinal)}'";

        return new CollectorQuery(text);
    }

    public override async ValueTask ReadItemAsync(string item, DbDataReader reader, List<Row> rows, CollectorContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(rows);

        /* #4348: statement text and the implementation script are judged where they first enter a Row. */
        var scrub = context.BeginStatementScrub();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadRow(reader, item, scrub));
        }
    }

    /// <summary>The Azure per-database branch's read; the connection's database names the rows.</summary>
    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(context);

        var rows = new List<Row>();
        var databaseName = context.CurrentDatabaseName ?? "";
        var scrub = context.BeginStatementScrub();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadRow(reader, databaseName, scrub));
        }

        return rows;
    }

    /// <summary>Ordinals follow <see cref="PayloadBodyText"/>'s SELECT list, which follows PayloadColumns.</summary>
    private static Row ReadRow(DbDataReader reader, string databaseName, SensitiveStatements.Session scrub) =>
        new()
        {
            DbName = databaseName,
            DesiredState = NullableString(reader, 0),
            ActualState = NullableString(reader, 1),
            StateReason = NullableString(reader, 2),
            CreateIndexState = NullableString(reader, 3),
            DropIndexState = NullableString(reader, 4),
            RecommendationName = NullableString(reader, 5),
            RecommendationType = NullableString(reader, 6),
            RecommendationState = NullableString(reader, 7),
            RecommendationStateReason = NullableString(reader, 8),
            RecommendationReason = NullableString(reader, 9),
            ValidSince = NullableDateTime(reader, 10),
            LastRefresh = NullableDateTime(reader, 11),
            Score = NullableInt(reader, 12),
            QueryId = NullableLong(reader, 13),
            QueryText = scrub.Text(NullableString(reader, 14)),
            RegressedPlanId = NullableLong(reader, 15),
            LastGoodPlanId = NullableLong(reader, 16),
            LastGoodPlanForcingType = NullableString(reader, 17),
            LastGoodPlanIsForced = NullableBool(reader, 18),
            LastGoodPlanForceFailureReason = NullableString(reader, 19),
            RegressedPlanExecutionCount = NullableLong(reader, 20),
            RegressedPlanCpuTimeAverageMs = NullableDouble(reader, 21),
            RegressedPlanErrorCount = NullableLong(reader, 22),
            LastGoodPlanExecutionCount = NullableLong(reader, 23),
            LastGoodPlanCpuTimeAverageMs = NullableDouble(reader, 24),
            LastGoodPlanErrorCount = NullableLong(reader, 25),
            EstimatedGainSeconds = NullableDouble(reader, 26),
            IsExecutableAction = NullableBool(reader, 27),
            IsRevertableAction = NullableBool(reader, 28),
            ExecuteActionInitiatedBy = NullableString(reader, 29),
            ExecuteActionInitiatedTime = NullableDateTime(reader, 30),
            ExecuteActionStartTime = NullableDateTime(reader, 31),
            ExecuteActionDurationSeconds = NullableDouble(reader, 32),
            RevertActionInitiatedBy = NullableString(reader, 33),
            RevertActionInitiatedTime = NullableDateTime(reader, 34),
            RevertActionStartTime = NullableDateTime(reader, 35),
            RevertActionDurationSeconds = NullableDouble(reader, 36),
            ImplementationScript = scrub.Text(NullableString(reader, 37)),
        };

    private static string? NullableString(DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetValue(ordinal).ToString();

    private static DateTime? NullableDateTime(DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetDateTime(ordinal);

    private static int? NullableInt(DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : Convert.ToInt32(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    private static long? NullableLong(DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    private static double? NullableDouble(DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : Convert.ToDouble(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    private static bool? NullableBool(DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetBoolean(ordinal);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("force_last_good_plan_desired_state", CollectorColumnType.Varchar),
        new CollectorColumn("force_last_good_plan_actual_state", CollectorColumnType.Varchar),
        new CollectorColumn("force_last_good_plan_reason", CollectorColumnType.Varchar),
        new CollectorColumn("create_index_actual_state", CollectorColumnType.Varchar),
        new CollectorColumn("drop_index_actual_state", CollectorColumnType.Varchar),
        new CollectorColumn("recommendation_name", CollectorColumnType.Varchar),
        new CollectorColumn("recommendation_type", CollectorColumnType.Varchar),
        new CollectorColumn("recommendation_state", CollectorColumnType.Varchar),
        new CollectorColumn("recommendation_state_reason", CollectorColumnType.Varchar),
        new CollectorColumn("recommendation_reason", CollectorColumnType.Varchar),
        new CollectorColumn("valid_since", CollectorColumnType.Timestamp),
        new CollectorColumn("last_refresh", CollectorColumnType.Timestamp),
        new CollectorColumn("score", CollectorColumnType.Integer),
        new CollectorColumn("query_id", CollectorColumnType.BigInt),
        new CollectorColumn("query_text", CollectorColumnType.Varchar),
        new CollectorColumn("regressed_plan_id", CollectorColumnType.BigInt),
        new CollectorColumn("last_good_plan_id", CollectorColumnType.BigInt),
        new CollectorColumn("last_good_plan_forcing_type", CollectorColumnType.Varchar),
        new CollectorColumn("last_good_plan_is_forced", CollectorColumnType.Boolean),
        new CollectorColumn("last_good_plan_force_failure_reason", CollectorColumnType.Varchar),
        new CollectorColumn("regressed_plan_execution_count", CollectorColumnType.BigInt),
        new CollectorColumn("regressed_plan_cpu_time_average_ms", CollectorColumnType.Double),
        new CollectorColumn("regressed_plan_error_count", CollectorColumnType.BigInt),
        new CollectorColumn("last_good_plan_execution_count", CollectorColumnType.BigInt),
        new CollectorColumn("last_good_plan_cpu_time_average_ms", CollectorColumnType.Double),
        new CollectorColumn("last_good_plan_error_count", CollectorColumnType.BigInt),
        new CollectorColumn("estimated_gain_seconds", CollectorColumnType.Double),
        new CollectorColumn("is_executable_action", CollectorColumnType.Boolean),
        new CollectorColumn("is_revertable_action", CollectorColumnType.Boolean),
        new CollectorColumn("execute_action_initiated_by", CollectorColumnType.Varchar),
        new CollectorColumn("execute_action_initiated_time", CollectorColumnType.Timestamp),
        new CollectorColumn("execute_action_start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("execute_action_duration_seconds", CollectorColumnType.Double),
        new CollectorColumn("revert_action_initiated_by", CollectorColumnType.Varchar),
        new CollectorColumn("revert_action_initiated_time", CollectorColumnType.Timestamp),
        new CollectorColumn("revert_action_start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("revert_action_duration_seconds", CollectorColumnType.Double),
        new CollectorColumn("implementation_script", CollectorColumnType.Varchar),
    };

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(row);
        ArgumentNullException.ThrowIfNull(writer);

        writer
            .Value(row.DbName)                            /* database_name VARCHAR */
            .Value(row.DesiredState)                      /* force_last_good_plan_desired_state VARCHAR */
            .Value(row.ActualState)                       /* force_last_good_plan_actual_state VARCHAR */
            .Value(row.StateReason)                       /* force_last_good_plan_reason VARCHAR — NULL when desired = actual */
            .Value(row.CreateIndexState)                  /* create_index_actual_state VARCHAR — Azure SQL DB only */
            .Value(row.DropIndexState)                    /* drop_index_actual_state VARCHAR — Azure SQL DB only */
            .Value(row.RecommendationName)                /* recommendation_name VARCHAR — NULL on the enablement-only row */
            .Value(row.RecommendationType)                /* recommendation_type VARCHAR */
            .Value(row.RecommendationState)               /* recommendation_state VARCHAR — Active/Verifying/Success/Reverted/Expired */
            .Value(row.RecommendationStateReason)         /* recommendation_state_reason VARCHAR */
            .Value(row.RecommendationReason)              /* recommendation_reason VARCHAR */
            .Value(row.ValidSince)                        /* valid_since TIMESTAMP */
            .Value(row.LastRefresh)                       /* last_refresh TIMESTAMP */
            .Value(row.Score)                             /* score INTEGER */
            .Value(row.QueryId)                           /* query_id BIGINT */
            .Value(row.QueryText)                         /* query_text VARCHAR */
            .Value(row.RegressedPlanId)                   /* regressed_plan_id BIGINT */
            .Value(row.LastGoodPlanId)                    /* last_good_plan_id BIGINT */
            .Value(row.LastGoodPlanForcingType)           /* last_good_plan_forcing_type VARCHAR — NONE/MANUAL/AUTO */
            .Value(row.LastGoodPlanIsForced)              /* last_good_plan_is_forced BOOLEAN */
            .Value(row.LastGoodPlanForceFailureReason)    /* last_good_plan_force_failure_reason VARCHAR */
            .Value(row.RegressedPlanExecutionCount)       /* regressed_plan_execution_count BIGINT */
            .Value(row.RegressedPlanCpuTimeAverageMs)     /* regressed_plan_cpu_time_average_ms DOUBLE */
            .Value(row.RegressedPlanErrorCount)           /* regressed_plan_error_count BIGINT */
            .Value(row.LastGoodPlanExecutionCount)        /* last_good_plan_execution_count BIGINT */
            .Value(row.LastGoodPlanCpuTimeAverageMs)      /* last_good_plan_cpu_time_average_ms DOUBLE */
            .Value(row.LastGoodPlanErrorCount)            /* last_good_plan_error_count BIGINT */
            .Value(row.EstimatedGainSeconds)              /* estimated_gain_seconds DOUBLE */
            .Value(row.IsExecutableAction)                /* is_executable_action BOOLEAN */
            .Value(row.IsRevertableAction)                /* is_revertable_action BOOLEAN */
            .Value(row.ExecuteActionInitiatedBy)          /* execute_action_initiated_by VARCHAR */
            .Value(row.ExecuteActionInitiatedTime)        /* execute_action_initiated_time TIMESTAMP */
            .Value(row.ExecuteActionStartTime)            /* execute_action_start_time TIMESTAMP */
            .Value(row.ExecuteActionDurationSeconds)      /* execute_action_duration_seconds DOUBLE */
            .Value(row.RevertActionInitiatedBy)           /* revert_action_initiated_by VARCHAR */
            .Value(row.RevertActionInitiatedTime)         /* revert_action_initiated_time TIMESTAMP */
            .Value(row.RevertActionStartTime)             /* revert_action_start_time TIMESTAMP */
            .Value(row.RevertActionDurationSeconds)       /* revert_action_duration_seconds DOUBLE */
            .Value(row.ImplementationScript);             /* implementation_script VARCHAR */
    }
}
