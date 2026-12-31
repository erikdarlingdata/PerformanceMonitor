/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The regressions rows with the databases the read left out (#6654), named for the grid's banner.
/// <see cref="DatabasesLeftOut"/> is null when none were left out.
/// <para>#6750: <see cref="Source"/> is the tier that answered (<c>interval_table</c> or <c>raw</c>). <see cref="CostBaselineStart"/> and
/// <see cref="FailureBaselineStart"/> are set only when the table read reached below raw's floor, and the banner then names the cost start.</para>
/// <para>#13005: <see cref="AfterEndIntervals"/> counts the intervals of a custom range answered from a snapshot collected after its end.</para></summary>
public sealed record ViewerQueryStoreRegressionsRead(
    List<ViewerQueryStoreRegressionRow> Rows, IReadOnlyList<string>? DatabasesLeftOut,
    string Source = "raw", DateTime? CostBaselineStart = null, DateTime? FailureBaselineStart = null, int AfterEndIntervals = 0)
{
    /// <summary>#13005: what the banner adds when figures can include runs after the range, in the words of get_query_store_regressions. Null when none can.</summary>
    public string? AfterEndNote => AfterEndIntervals > 0 ? QueryStoreRegressionBaseline.AsOfAfterEndNote(AfterEndIntervals, "the end of the range") : null;

    /// <summary>#9889: how many regressions passed the read's flags before its cap, as the read counts them beside each row. Null when the read returned no row
    /// or did not carry the count.</summary>
    public long? TotalCount => Rows.Count > 0 ? Rows[0].TotalCount : null;

    /// <summary>
    /// #9889: what the grid says when this read stopped at its row cap, or null when it held everything. A read of
    /// <see cref="ViewerDataService.QueryStoreRegressionsRowCap"/> rows may have left more out. With <see cref="TotalCount"/> the note is
    /// "Showing the top 50 of N", shown only when N exceeds the rows. Without it the note says the list is a top 50.
    /// </summary>
    public string? CapNote
    {
        get
        {
            var cap = ViewerDataService.QueryStoreRegressionsRowCap;
            if (Rows.Count < cap || (TotalCount is long all && all <= Rows.Count))
            {
                return null;
            }

            var of = TotalCount is long n ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" of {n:N0}") : string.Empty;
            return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"Showing the top {cap}{of}, ranked by total added duration. Pick a database in the filter to read more of them.");
        }
    }
}

/// <summary>
/// One Query Store regression row (viewer copy of the Dashboard's <c>QueryStoreRegressionItem</c>): RECENT-window
/// averages vs BASELINE. Duration and CPU are ms, reads are raw pages, percents are plain deltas the grid formats.
/// <see cref="LastExecutionTime"/> is naive UTC, so it converts through <see cref="ViewerTimeHelper.ForDisplay"/>,
/// not <see cref="ViewerDataService.FormatServerClock"/> (the <c>sys.dm_exec_*</c> frame). No plan XML is read.
/// </summary>
public sealed class ViewerQueryStoreRegressionRow
{
    public string DatabaseName { get; set; } = "";
    public long QueryId { get; set; }
    public double BaselineDurationMs { get; set; }
    public double RecentDurationMs { get; set; }
    public double DurationRegressionPercent { get; set; }
    public double BaselineCpuMs { get; set; }
    public double RecentCpuMs { get; set; }
    public double CpuRegressionPercent { get; set; }
    public double AdditionalDurationMs { get; set; }
    public long BaselineExecCount { get; set; }
    public long RecentExecCount { get; set; }
    public int BaselinePlanCount { get; set; }
    public int RecentPlanCount { get; set; }
    public string Severity { get; set; } = "";
    public string QueryTextSample { get; set; } = "";

    /// <summary>#9889: the regressions that passed the read's flags before its row cap (#6128), the same on every row of one read. Null when a row was built without it.</summary>
    public long? TotalCount { get; set; }

    /// <summary>Regression rows aggregate across plans, so there is no single stored plan to view (View Stored Plan hidden).</summary>
    public bool HasStoredPlan => false;

    /// <summary>Gates "Get Actual Plan (re-run)" — the service re-executes by QueryId (BuildActualPlanArgsForQueryStore).</summary>
    public bool CanGetActualPlan => QueryId != 0 && QueryTextSample != QueryStoreTextStore.TextNotKept;
    public DateTime? LastExecutionTime { get; set; }

    /// <summary>#5506: why the row is listed: <c>cost</c> (Regular CPU up more than 25%, with at least 1 s of added CPU, #6781), <c>timeouts</c> (Aborted runs per hour
    /// at least doubled), <c>errors</c> (Exception runs per hour at least doubled), or a comma-separated combination.</summary>
    public string RegressionReason { get; set; } = "";

    /// <summary>#5506: Aborted runs (timeouts, cancels): count, CPU and duration per execution, baseline and recent. Null
    /// figures read as an empty cell, the count as 0.</summary>
    public long BaselineAbortedCount { get; set; }
    public long RecentAbortedCount { get; set; }
    public double? BaselineAbortedCpuMs { get; set; }
    public double? RecentAbortedCpuMs { get; set; }
    public double? BaselineAbortedDurationMs { get; set; }
    public double? RecentAbortedDurationMs { get; set; }

    /// <summary>#5506: Exception runs (errors), the same six figures.</summary>
    public long BaselineExceptionCount { get; set; }
    public long RecentExceptionCount { get; set; }
    public double? BaselineExceptionCpuMs { get; set; }
    public double? RecentExceptionCpuMs { get; set; }
    public double? BaselineExceptionDurationMs { get; set; }
    public double? RecentExceptionDurationMs { get; set; }

    /// <summary>#5506: runs per hour for each group, so the 7-day baseline and the recent window compare in one unit.</summary>
    public double? BaselineRegularPerHour { get; set; }
    public double? RecentRegularPerHour { get; set; }
    public double? BaselineAbortedPerHour { get; set; }
    public double? RecentAbortedPerHour { get; set; }
    public double? BaselineExceptionPerHour { get; set; }
    public double? RecentExceptionPerHour { get; set; }

    /// <summary>The last-execution stamp, naive UTC in the store, converted to the display mode.</summary>
    public string LastExecutionTimeLocal => ViewerDataService.FormatStoredUtc(LastExecutionTime);
}

public sealed partial class ViewerDataService
{
    /// <summary>#6750 part 3: <paramref name="sql"/> with the self-statement test on the key table once its backfill has run
    /// (<see cref="QueryStoreSelfKeys.ReadyAsync"/>, read in this read's snapshot, closed on a store without the state table), else as it
    /// is, with the text probe. The MCP read's <c>DarlingQueryStoreRegressionReader.WithSelfKeysWhenReadyAsync</c> is the same shape.</summary>
    private static async Task<string> WithSelfKeysWhenReadyAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, CancellationToken cancellationToken) =>
        await QueryStoreSelfKeys.ReadyAsync(connection, transaction, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken)
            ? QueryStoreRegressionBaseline.WithSelfKeys(sql)
            : sql;

    /// <summary>
    /// The baseline's lookback (#4217, as #4195 gave the MCP tool and Lite): a fixed 7 days ending at the recent window's start.
    /// The MCP reader (<c>DarlingQueryStoreRegressionReader.BaselineLookbackDays</c>) is in a project the viewer does not reference
    /// and Lite is a separate app, so each keeps its own copy of the value.
    /// </summary>
    public const int BaselineLookbackDays = 7;

    /// <summary>#9889: the read's row cap, bound into the statement as its LIMIT. The grid's cap note compares the rows it got with this number.</summary>
    public const int QueryStoreRegressionsRowCap = 50;

    /// <summary>
    /// The statement text of both forms (#5506). Parameters: $1 server_id, $2 window start (baseline is &lt; $2),
    /// $3 window end, $4 database filter (text[]), $5 baseline start (window start minus
    /// <see cref="BaselineLookbackDays"/>), $6 baseline days read from the daily totals (date[]), $7 and $8 the live
    /// half's <c>first_execution_time</c> bounds, $9 databases left out (#6654, text[] or NULL), $10 start of the hours
    /// held (#6750, used only by the <c>windows</c> CTE).
    /// </summary>
    /// <para><paramref name="recentFromDaily"/> (latest only, #5506): $13 the recent window's whole days (date[]), $14
    /// and $15 the recent arm's live <c>first_execution_time</c> bounds (#6750: the failure arm's row-filter start is
    /// $11, its hours-held start $12), $16 the watermark of the partial last day (#9606, timestamp or NULL).</para>
    /// <para>#11220: <paramref name="runBlocks"/> and <paramref name="recentBlocks"/> (an arm that takes whole blocks)
    /// name the block parameters from $13, or from $17 on the recent-days form
    /// (<see cref="QueryStoreRegressionBaseline.BlockParameterReferences"/>).</para>
    /// <para>#13005: <paramref name="splitAtEnd"/> and <paramref name="firstDayCut"/> are the MCP read's as-of form (#11340, #11358). The first-day
    /// cut's two parameters follow the blocks, and the as-of form adds a last column, the count behind
    /// <see cref="ViewerQueryStoreRegressionsRead.AfterEndIntervals"/>.</para>
    internal static string BuildQueryStoreRegressionsSql(
        bool wide, bool useDailyTotals, bool regularFromLatest = false, bool recentFromDaily = false, bool runBlocks = false, bool recentBlocks = false,
        bool splitAtEnd = false, bool firstDayCut = false)
    {
        var recentForm = wide && regularFromLatest && recentFromDaily;
        var (runLoose, runBlockStarts, recentLoose, recentBlockStarts) = QueryStoreRegressionBaseline.BlockParameterReferences(
            recentForm ? 17 : 13, runBlocks && useDailyTotals, recentBlocks && recentForm);
        firstDayCut &= recentForm && splitAtEnd;
        var (firstDay, firstDayLowStart) = QueryStoreRegressionBaseline.FirstDayParameterReferences(
            recentForm ? 17 : 13, runBlocks && useDailyTotals, recentBlocks && recentForm, firstDayCut);
        return QueryStoreRegressionBaseline.Bind(
            QueryStoreRegressionBaseline.Statement(wide, useDailyTotals, regularFromLatest, recentFromDaily, splitAtEnd, runBlocks, recentBlocks, firstDayCut),
            "$5", "$6", "$7", "$8", QueryStoreRegressionsRowCap.ToString(System.Globalization.CultureInfo.InvariantCulture), "$9", "$10", "$11", "$12", "$13", "$14", "$15", "$16",
            runLooseDays: runLoose, runBlocks: runBlockStarts, recentLooseDays: recentLoose, recentBlocks: recentBlockStarts,
            firstDay: firstDay, firstDayLowStart: firstDayLowStart);
    }

    /// <summary>
    /// The regressions read (Dashboard <c>report.query_store_regressions</c> ported to Postgres), twin of the MCP
    /// read (<c>DarlingQueryStoreRegressionReader</c>, SQL shared through <see cref="QueryStoreRegressionBaseline"/>).
    /// BASELINE is the <see cref="BaselineLookbackDays"/> days before window start, RECENT is [start, end]. Both are
    /// execution-weighted per-execution ms over Regular executions (#5506). Closed baseline days come from
    /// <c>collect.plan_regression_daily</c> (#5448), edge days are read live, with no interval counted twice or dropped.
    /// Rows stay when Regular CPU regressed over 25% with at least 1 s of added CPU (#6781), or Aborted or Exception
    /// runs per hour at least doubled (#5506). Ranked by <c>additional_duration_ms</c> (failure-only rows after cost
    /// rows, within a share of the cap), capped at 50.
    ///
    /// <para>Darling's store splits baseline from recent on the interval's <c>last_execution_time</c> (naive UTC) and
    /// bounds rows by <c>collection_time</c>, the toolbar's frame (the TVF uses <c>server_last_execution_time</c>).
    /// Query text comes from <c>collect.query_store_text</c> (#2150), else <c>MAX(query_text)</c> on the fact rows.
    /// The gate ports what the TVF runs (CPU-only, no run-count minimum), not the Dashboard's C# comment (#4217).</para>
    ///
    /// <para>This raw form is the fallback (#5809): <see cref="QueryStoreRegressionsTableSql"/> serves wherever the
    /// interval table's gate allows.</para>
    /// </summary>
    public static readonly string QueryStoreRegressionsSql = BuildQueryStoreRegressionsSql(wide: false, useDailyTotals: true);

    private static readonly string s_rawLiveSql = BuildQueryStoreRegressionsSql(wide: false, useDailyTotals: false);

    private static readonly string s_wideLiveSql = BuildQueryStoreRegressionsSql(wide: true, useDailyTotals: false);

    /* #5506: the table forms with the Regular arms on query_store_interval_latest, where the baseline plan's gate allows. */
    private static readonly string s_latestDailySql = BuildQueryStoreRegressionsSql(wide: true, useDailyTotals: true, regularFromLatest: true);

    private static readonly string s_latestLiveSql = BuildQueryStoreRegressionsSql(wide: true, useDailyTotals: false, regularFromLatest: true);

    private static readonly string s_recentDailySql = BuildQueryStoreRegressionsSql(wide: true, useDailyTotals: true, regularFromLatest: true, recentFromDaily: true);

    private static readonly string s_recentLiveSql = BuildQueryStoreRegressionsSql(wide: true, useDailyTotals: false, regularFromLatest: true, recentFromDaily: true);

    /// <summary>The table form for a resolved baseline plan, as the MCP read's <c>TableSqlFor</c> picks it (#5506).</summary>
    internal static string QueryStoreRegressionsTableSqlFor(QueryStoreRegressionBaseline.Plan plan, bool splitAtEnd = false) =>
        /* #11220: an arm that takes whole blocks names the block tokens, so the text is built for the plan's block shape. So is an as-of read's (#13005). */
        splitAtEnd || QueryStoreRegressionBaseline.TakesRunBlocks(plan) || QueryStoreRegressionBaseline.TakesRecentBlocks(plan)
            ? BuildQueryStoreRegressionsSql(wide: true, useDailyTotals: plan.BuiltDayCount > 0, regularFromLatest: plan.RegularFromLatest,
                recentFromDaily: QueryStoreRegressionBaseline.ReadsRecentDays(plan),
                runBlocks: QueryStoreRegressionBaseline.TakesRunBlocks(plan), recentBlocks: QueryStoreRegressionBaseline.TakesRecentBlocks(plan),
                splitAtEnd: splitAtEnd, firstDayCut: splitAtEnd && QueryStoreRegressionBaseline.CutsFirstDay(plan))
        : QueryStoreRegressionBaseline.ReadsRecentDays(plan)
            ? (plan.BuiltDayCount > 0 ? s_recentDailySql : s_recentLiveSql)
            : plan.RegularFromLatest
                ? (plan.BuiltDayCount > 0 ? s_latestDailySql : s_latestLiveSql)
                : (plan.BuiltDayCount > 0 ? QueryStoreRegressionsTableSql : s_wideLiveSql);

    /// <summary>
    /// The regression read over <c>query_store_interval_wide</c> (#5809), with the baseline's closed days from the daily totals (#5506).
    /// It is the statement the MCP read runs (<c>DarlingQueryStoreRegressionReader.QueryStoreRegressionsTableSql</c>) with this read's parameter numbers.
    /// The table holds one row per interval (its latest snapshot), so no dedupe runs. $5 is the gate's clamp (<see cref="QueryStoreIntervalWide.ClampedStart"/>).
    /// An interval is on one side of the window start only (<see cref="QueryStoreRegressionBaseline"/>).
    /// </summary>
    public static readonly string QueryStoreRegressionsTableSql = BuildQueryStoreRegressionsSql(wide: true, useDailyTotals: true);

    /// <summary>
    /// The start of the baseline window: <see cref="BaselineLookbackDays"/> days before <paramref name="startUtc"/>. The baseline arm and
    /// the data-start probe both take it from here.
    /// </summary>
    public static DateTime QueryStoreRegressionsBaselineStart(DateTime startUtc) => startUtc.AddDays(-BaselineLookbackDays);

    /// <summary>
    /// Where this server's query_store_stats coverage starts for the regressions window (#4966). The probe covers the
    /// baseline too (from <see cref="QueryStoreRegressionsBaselineStart"/>, not <paramref name="startUtc"/>), so a
    /// recently added server does not look covered. Raw table only, no rollup route. No cap rule: the grid ranks by
    /// added duration. Null when the window holds no row and no logged run, or lies wholly before coverage.
    /// </summary>
    public Task<DateTime?> GetQueryStoreRegressionsDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("query_store_stats"), serverId,
            QueryStoreRegressionsBaselineStart(startUtc), endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// The regressions for one server over the RECENT window [<paramref name="startUtc"/>, <paramref name="endUtc"/>] against the fixed
    /// <see cref="BaselineLookbackDays"/>-day baseline ending at <paramref name="startUtc"/> (#4217), ranked by execution-weighted extra duration descending.
    /// <paramref name="literalEndUtc"/> is the end of a custom range (null for a preset), the interval table gate's clause 4 as the Queries grid passes it (#3953, #5809).
    /// </summary>
    public async Task<List<ViewerQueryStoreRegressionRow>> GetQueryStoreRegressionsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, DateTime? literalEndUtc = null,
        CancellationToken cancellationToken = default) =>
        (await GetQueryStoreRegressionsWithScopeAsync(serverId, startUtc, endUtc, databaseNames, literalEndUtc, cancellationToken: cancellationToken)).Rows;

    /// <summary>
    /// <see cref="GetQueryStoreRegressionsAsync"/> plus the databases it left out (#6654) for the banner, null when none.
    /// <para><paramref name="dataStartProbe"/> (#6750) is the tab's <see cref="GetQueryStoreRegressionsDataStartAsync"/>
    /// task, so the per-hour rates and the "Showing since" banner use one start instant. A caller with none gets the
    /// same probe here. A probe that throws leaves the plan's start.</para>
    /// </summary>
    public async Task<ViewerQueryStoreRegressionsRead> GetQueryStoreRegressionsWithScopeAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, DateTime? literalEndUtc = null,
        Task<DateTime?>? dataStartProbe = null, CancellationToken cancellationToken = default)
    {
        // #4217: the baseline's lower bound, computed here (not as a SQL interval) so the bound stays a plain
        // timestamp parameter — the same reason DarlingQueryStoreRegressionReader takes it as a parameter
        // rather than computing it inside the statement (an in-statement interval costs TimescaleDB its
        // plan-time chunk exclusion).
        var baselineStartUtc = QueryStoreRegressionsBaselineStart(startUtc);

        DateTime? dataStartUtc = null;
        try
        {
            dataStartUtc = await (dataStartProbe ?? GetQueryStoreRegressionsDataStartAsync(serverId, startUtc, endUtc, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("QueryStoreRegressions", $"#6750 regressions data-start probe failed, so the rates divide by the plan's start: {ex.GetType().Name}: {ex.Message}");
        }

        /* #6654: with no database chosen the grid leaves out the databases the server DROPPED (named by an earlier database_states
           snapshot, absent from the newest), as get_query_store_regressions and the top-procedures ranking do (#5633 item 4): their
           queries would otherwise fill the 50-row cap. A database the user picked is read as asked; an unknown set leaves out nothing. */
        var excludedDatabases = databaseNames is { Count: > 0 }
            ? null
            : (await CurrentDatabaseScope.NarrowAsync(_dataSource, serverId, DatabaseFilter.All, windowStartUtc: baselineStartUtc, asOfUtc: literalEndUtc, logger: ViewerStoreLogger.Instance, cancellationToken: cancellationToken)).ExcludedNames;

        /* #5809: the interval table where the Queries grid's own gate allows, raw otherwise. */
        var schemaVersion = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        if (schemaVersion is int version && version >= QueryStoreIntervalWideMinSchemaVersion)
        {
            var table = await TryReadFromTableAsync(
                serverId, startUtc, endUtc, literalEndUtc, databaseNames, baselineStartUtc, excludedDatabases, dataStartUtc, cancellationToken);
            if (table is { } t)
            {
                return new ViewerQueryStoreRegressionsRead(t.Rows, DatabasesLeftOut.Distinct(excludedDatabases), "interval_table",
                    t.BelowRawFloor ? t.CostStart : null, t.BelowRawFloor ? t.FailureStart : null, t.AfterEnd);
            }
        }

        /* #5506: raw too reads the baseline's closed days from the daily totals, so it runs in the same kind of snapshot
           transaction as the table form: the built days it names and the live rows it reads are one view of the store. */
        await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
        }

        var plan = await QueryStoreRegressionBaseline.ResolveAsync(
            connection, transaction, serverId, baselineStartUtc, startUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, null, cancellationToken,
            clampToRawFloor: true);
        plan = QueryStoreRegressionBaseline.WithHoursHeldStart(plan, baselineStartUtc, dataStartUtc);
        /* #6750 part 3: the self-statement test on the key table once its backfill has run, read in this snapshot. */
        var rawSql = await WithSelfKeysWhenReadyAsync(connection, transaction, plan.BuiltDayCount > 0 ? QueryStoreRegressionsSql : s_rawLiveSql, cancellationToken);

        await using var command = new NpgsqlCommand(rawSql, connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds };
        AddQueryStoreRegressionsParameters(command, serverId, startUtc, endUtc, databaseNames, baselineStartUtc, plan, excludedDatabases);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        return new ViewerQueryStoreRegressionsRead((await ReadQueryStoreRegressionRowsAsync(reader, -1, cancellationToken)).Rows, DatabasesLeftOut.Distinct(excludedDatabases));
    }

    /// <summary>
    /// #5809: <see cref="QueryStoreRegressionsTableSql"/> behind <see cref="QueryStoreIntervalWide.ResolveReadAsync"/>
    /// (baseline start to window end, so the #5541 floor applies), gate and read in one read-only REPEATABLE READ
    /// transaction. Null when the gate says raw or anything faults (cancellation propagates, and so does a fault over a range raw holds
    /// none of, #13010). An empty list is a real answer. Binds <see cref="QueryStoreIntervalWide.WideReadPlan.ClampedStart"/>, the span raw would read.
    /// </summary>
    internal async Task<List<ViewerQueryStoreRegressionRow>?> TryGetQueryStoreRegressionsFromTableAsync(
        int serverId, DateTime startUtc, DateTime endUtc, DateTime? literalEndUtc, IReadOnlyList<string>? databaseNames, DateTime baselineStartUtc, IReadOnlyList<string>? excludedDatabases, CancellationToken cancellationToken, DateTime? dataStartUtc = null)
        => (await TryReadFromTableAsync(serverId, startUtc, endUtc, literalEndUtc, databaseNames, baselineStartUtc, excludedDatabases, dataStartUtc, cancellationToken))?.Rows;

    /// <summary>The table read with where each arm started (#6750), the same binding as the MCP read
    /// (<see cref="QueryStoreRegressionBaseline.ResolveSpansAsync"/>).</summary>
    private async Task<(List<ViewerQueryStoreRegressionRow> Rows, DateTime CostStart, DateTime FailureStart, bool BelowRawFloor, int AfterEnd)?> TryReadFromTableAsync(
        int serverId, DateTime startUtc, DateTime endUtc, DateTime? literalEndUtc, IReadOnlyList<string>? databaseNames, DateTime baselineStartUtc, IReadOnlyList<string>? excludedDatabases, DateTime? dataStartUtc, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
            await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* #13005: a custom range raw may have dropped reads the table through its fixed end and each interval collected after it as of that end,
               as get_query_store_regressions does. The age is the range's own start's: the baseline starts 7 days before it, so by the baseline
               every custom range would count as old, and one raw still holds would leave raw. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, baselineStartUtc, endUtc, literalEndUtc, QueryStoreIntervalWide.GridWideMinWindow,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, logger: null, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken,
                splitAtLiteralEnd: QueryStoreIntervalWide.StartIsOlderThanRaw(startUtc), inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionError is { } decisionError)
                {
                    await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(decisionError, connection, transaction, [serverId], endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
                }

                return null;
            }

            /* #6750: each arm's own exact start, as the MCP read binds it. */
            var spans = await QueryStoreRegressionBaseline.ResolveSpansAsync(
                connection, transaction, serverId, baselineStartUtc, plan, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, null, cancellationToken);
            /* #5506 step 2: the same measured margin as the MCP read (DarlingQueryStoreRegressionReader.TryGetQueryStoreRegressionsFromTableAsync
               explains it): the server's longest interval in place of the 26-hour floor, or the 26 hours where it is not known. It is resolved
               before the plan, from the lowest start the plan can choose, because an as-of plan takes its whole days by it (#11358). */
            var (edgeMargin, longestSpan, onUtcDayGrid) = await QueryStoreIntervalWide.ResolveEdgeMarginSpanAndGridAsync(
                connection, serverId, QueryStoreRegressionBaseline.EdgeMarginLookupStart(spans), endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
            var baselinePlan = await QueryStoreRegressionBaseline.ResolveAsync(
                connection, transaction, serverId, spans.RegularStart, startUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, null, cancellationToken,
                windowEnd: endUtc, spans: spans, anchored: plan.SplitAtEnd, asOfWholeMargin: edgeMargin, takeBlocks: true);
            /* #6750: the cost start the plan chose, as in the MCP read, so the banner and the divisors follow it. */
            spans = QueryStoreRegressionBaseline.WithPlanStart(spans, baselinePlan);
            baselinePlan = QueryStoreRegressionBaseline.WithArmStarts(baselinePlan, spans, plan.ClampedStart, dataStartUtc);
            /* #6750 part 3: as the MCP read, the key table once its backfill has run. */
            var wideSql = await WithSelfKeysWhenReadyAsync(connection, transaction, QueryStoreRegressionsTableSqlFor(baselinePlan, plan.SplitAtEnd), cancellationToken);

            wideSql = QueryStoreRegressionBaseline.WithMeasuredMargin(wideSql, edgeMargin);

            /* #11220: the live arms' floor is the longest interval, as in the MCP read (QueryStoreRegressionBaseline.LiveFloorFor). */
            var liveFloor = QueryStoreRegressionBaseline.LiveFloorFor(longestSpan);
            wideSql = QueryStoreRegressionBaseline.WithLiveFloor(wideSql, liveFloor);

            /* #5506: the latest form's high live range starts at the next midnight minus the same floor, as in the MCP read. */
            /* #11220: the midnight start is kept only where this server's rows show the UTC day grid, as in the MCP read. */
            onUtcDayGrid = await QueryStoreRegressionBaseline.ShowsUtcDayGridAsync(
                connection, transaction, serverId, baselinePlan, liveFloor, longestSpan, onUtcDayGrid, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
            baselinePlan = QueryStoreRegressionBaseline.WithMeasuredHighStart(baselinePlan, liveFloor, onUtcDayGrid);

            /* #6750: the 97 MB recent-sort spill, the same SET LOCAL as the MCP read (DarlingQueryStoreRegressionReader.TableReadWorkMemSql). */
            await using (var workMem = new NpgsqlCommand(QueryStoreRegressionBaseline.TableReadWorkMemSql, connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
            {
                await workMem.ExecuteNonQueryAsync(cancellationToken);
            }

            List<ViewerQueryStoreRegressionRow> rows;
            int afterEnd;
            await using (var command = new NpgsqlCommand(wideSql, connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentQueryStoreTableReadSeconds })
            {
                AddQueryStoreRegressionsParameters(command, serverId, startUtc, endUtc, databaseNames, spans.RegularStart, baselinePlan, excludedDatabases, spans.FailureStart);
                await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                (rows, afterEnd) = await ReadQueryStoreRegressionRowsAsync(reader, plan.SplitAtEnd ? QueryStoreRegressionBaseline.AsOfAfterEndOrdinal : -1, cancellationToken);
            }

            /* #13005: an empty answer has no row to carry the count, as in the MCP read. */
            if (plan.SplitAtEnd && rows.Count == 0)
            {
                afterEnd = await QueryStoreRegressionBaseline.CountAsOfAfterEndAsync(
                    connection, transaction, serverId, endUtc, DatabaseFilterParameter(databaseNames), edgeMargin, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, null, cancellationToken);
            }

            var clamp = DateTime.SpecifyKind(plan.ClampedStart, DateTimeKind.Unspecified);
            return (rows, baselinePlan.HoursHeldStart ?? spans.RegularStart, baselinePlan.FailureHoursHeldStart ?? spans.FailureStart,
                spans.RegularStart < clamp || spans.FailureStart < clamp, afterEnd);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneAsync(ex, _dataSource, [serverId], endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
            ViewerLogger.Warn("QueryStoreRegressions", $"#5809 regressions table read fell back to raw: {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>The parameters both forms take: $1 server_id, $2 window start, $3 window end, $4 database filter, $5 baseline start,
    /// $6 the baseline days read from the daily totals (#5506), $7 and $8 the live half's low and high <c>first_execution_time</c> range bounds,
    /// $9 the databases left out (#6654), $10 the start of the hours held (#6750, <see cref="QueryStoreRegressionBaseline.Plan.HoursHeldStart"/>),
    /// $11 the failure arm's row-filter start and $12 its hours-held start (#6750, the same as $5 and $10 on raw).</summary>
    private static void AddQueryStoreRegressionsParameters(
        NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, DateTime baselineStartUtc,
        QueryStoreRegressionBaseline.Plan plan, IReadOnlyList<string>? excludedDatabases, DateTime? failureBaselineStartUtc = null)
    {
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(baselineStartUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Date, Value = plan.RunDays });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.LowEnd, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.HighStart, DateTimeKind.Unspecified) });
        command.Parameters.Add(DatabaseFilter.Excluding(excludedDatabases).ExcludeParameter());
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.HoursHeldStart ?? baselineStartUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(failureBaselineStartUtc ?? baselineStartUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.FailureHoursHeldStart ?? plan.HoursHeldStart ?? baselineStartUtc, DateTimeKind.Unspecified) });
        if (QueryStoreRegressionBaseline.ReadsRecentDays(plan))
        {
            /* #5506: $13 to $16, only on the recent-days form, the only text that names them. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Date, Value = plan.RecentDays });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.RecentLowEnd, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.RecentHighStart, DateTimeKind.Unspecified) });
            /* #9606: the watermark of the recent days' partial last day, NULL when every recent day is a whole build. */
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp,
                Value = plan.RecentPartialThrough is DateTime through ? DateTime.SpecifyKind(through, DateTimeKind.Unspecified) : DBNull.Value,
            });
        }

        /* #11220: the block parameters follow, from $13 or from $17, only where an arm takes a block (the only text that names them). */
        QueryStoreRegressionBaseline.AddBlockParameters(command, plan);
    }

    private static double? NullableMs(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : Convert.ToDouble(reader.GetValue(ordinal));

    /// <summary>Reads the rows of either form of the read: both project the same <see cref="QueryStoreRegressionBaseline.SuffixSql"/>.
    /// <paramref name="afterEndOrdinal"/> (#13005) is the as-of form's count column, the same on every row, or -1 for a form without it.</summary>
    private static async Task<(List<ViewerQueryStoreRegressionRow> Rows, int AfterEnd)> ReadQueryStoreRegressionRowsAsync(NpgsqlDataReader reader, int afterEndOrdinal, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerQueryStoreRegressionRow>();
        var afterEnd = 0;
        while (await reader.ReadAsync(cancellationToken))
        {
            if (afterEndOrdinal >= 0 && rows.Count == 0)
            {
                afterEnd = Convert.ToInt32(reader.GetValue(afterEndOrdinal));
            }

            rows.Add(new ViewerQueryStoreRegressionRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryId = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                BaselineDurationMs = reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2)),
                RecentDurationMs = reader.IsDBNull(3) ? 0 : Convert.ToDouble(reader.GetValue(3)),
                DurationRegressionPercent = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                BaselineCpuMs = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                RecentCpuMs = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                CpuRegressionPercent = reader.IsDBNull(7) ? 0 : Convert.ToDouble(reader.GetValue(7)),
                AdditionalDurationMs = reader.IsDBNull(8) ? 0 : Convert.ToDouble(reader.GetValue(8)),
                BaselineExecCount = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                RecentExecCount = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                BaselinePlanCount = reader.IsDBNull(11) ? 0 : reader.GetInt32(11),
                RecentPlanCount = reader.IsDBNull(12) ? 0 : reader.GetInt32(12),
                Severity = reader.IsDBNull(13) ? "" : reader.GetString(13),
                QueryTextSample = reader.IsDBNull(14) ? "" : reader.GetString(14),
                LastExecutionTime = reader.IsDBNull(15) ? null : reader.GetDateTime(15),
                RegressionReason = reader.IsDBNull(16) ? "" : reader.GetString(16),
                BaselineAbortedCount = reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                RecentAbortedCount = reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                BaselineAbortedCpuMs = NullableMs(reader, 19),
                RecentAbortedCpuMs = NullableMs(reader, 20),
                BaselineAbortedDurationMs = NullableMs(reader, 21),
                RecentAbortedDurationMs = NullableMs(reader, 22),
                BaselineExceptionCount = reader.IsDBNull(23) ? 0 : reader.GetInt64(23),
                RecentExceptionCount = reader.IsDBNull(24) ? 0 : reader.GetInt64(24),
                BaselineExceptionCpuMs = NullableMs(reader, 25),
                RecentExceptionCpuMs = NullableMs(reader, 26),
                BaselineExceptionDurationMs = NullableMs(reader, 27),
                RecentExceptionDurationMs = NullableMs(reader, 28),
                BaselineRegularPerHour = NullableMs(reader, 29),
                RecentRegularPerHour = NullableMs(reader, 30),
                BaselineAbortedPerHour = NullableMs(reader, 31),
                RecentAbortedPerHour = NullableMs(reader, 32),
                BaselineExceptionPerHour = NullableMs(reader, 33),
                RecentExceptionPerHour = NullableMs(reader, 34),
                TotalCount = reader.FieldCount > 35 && !reader.IsDBNull(35) ? reader.GetInt64(35) : null,
            });
        }

        return (rows, afterEnd);
    }
}
