/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Collects facts from Darling's Postgres store for the analysis engine — Lite's
/// <c>DuckDbFactCollector</c> ported method-for-method (Phase-5 analysis slice AN2a): the same
/// collect methods across the same seven partial files (thirty-one fact readers plus the #3538
/// coverage witness, censused by name in <c>PgFactCollectorTests</c>), the same fact keys / values /
/// metadata shapes, the same emission order, and the same per-method degrade-to-no-facts error
/// posture — a missing table or empty store yields "no facts", never an exception. Since #2826
/// that degradation is REPORTED rather than silent on both sides (see
/// <see cref="ReportCollectionFailure"/> and Lite's counterpart): the catches used to be empty,
/// which made a query cancelled by its command timeout byte-identical to a server that genuinely
/// had nothing to report, and on the dogfood box that hid 325 cancellations in one day. Lite's analysis SQL was
/// deliberately written in the PG-shared dialect and the V4 passthrough <c>v_&lt;table&gt;</c>
/// views exist precisely so these queries run VERBATIM — every query string here is
/// byte-identical to Lite's.
///
/// <para>
/// The documented PG-port deviations, none of which touch a query's text:
/// <list type="bullet">
/// <item><description>/* PG port: Lite wraps every read in <c>_duckDb.AcquireReadLock()</c> —
/// DuckDB is a single-writer embedded file and Lite serializes readers against the writer.
/// Postgres is MVCC; no read lock exists or is needed, so the lock line is dropped from every
/// method. */</description></item>
/// <item><description>/* PG port: parameters bind positionally as <c>$N</c> exactly like Lite's
/// DuckDB SQL already did, via Npgsql's positional <c>AddWithValue</c> (the PgFindingStore
/// pattern); every <see cref="DateTime"/> is bound naive-UTC Kind-Unspecified — the
/// PgCollectorRowWriter discipline, because Npgsql 6+ maps Kind-Utc to <c>timestamptz</c> and
/// rejects it against the store's naive <c>timestamp</c> columns. AnalysisContext times are
/// used as-is (host-UTC window semantics — no offset math). */</description></item>
/// <item><description>/* PG port: Lite's BigInteger-tolerant <c>ToInt64</c> exists because
/// DuckDB hands wide aggregates back boxed as <see cref="System.Numerics.BigInteger"/>; Npgsql
/// never does — Postgres returns <c>numeric</c> aggregates as <see cref="decimal"/>, which
/// <see cref="Convert.ToInt64(object)"/> already handles — so the BigInteger branch is dropped
/// (see <see cref="PgBlockingPairRowQuery.ToInt64"/>). */</description></item>
/// <item><description>/* PG port: the SQL moves from inline literals to <c>public const</c>
/// fields (text unchanged) so Darling.Tests can pin the dialect ungated — the
/// PgFindingStore/DarlingAlertReadAdapter convention. */</description></item>
/// </list>
/// No query used <c>NOW()</c>/<c>CURRENT_TIMESTAMP</c> (every window bound is a parameter), no
/// <c>QUALIFY</c> appears (that lives in BaselineProvider, a different slice), and no read picks
/// a plan_id's hash with <c>any_value()</c> (#10200) — all pinned by <c>PgFactCollectorTests</c>.
/// </para>
/// </summary>
public sealed partial class PgFactCollector : IFactCollector
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    /// <summary>
    /// #4535: the plan analyzer's per-rule config (darling.json's optional "analyzer" section).
    /// Same optional-and-defaulted pattern as <see cref="_logger"/>: a caller that constructs this
    /// collector without one gets <c>AnalyzerConfig.Default</c> — today's behavior, byte-for-byte.
    /// </summary>
    private readonly PerformanceMonitor.PlanAnalysis.AnalyzerConfig _analyzerConfig;

    /// <summary>
    /// The per-command deadline for every fact read in this collector (#2810), set explicitly so the
    /// value is a deliberate choice rather than Npgsql's undocumented 30 s default — the #2795 lesson.
    ///
    /// <para><b>Why 30 s was wrong.</b> Nobody ever chose it; it was inherited. Measured on the
    /// production store AFTER retention was restored (#2809) and after #2827's dedup rewrite, the
    /// heaviest servers still cross it on a COLD run — 34.7 s and 32.4 s on the two largest, against
    /// 10.6-21.2 s for the same servers warm. That few-second overshoot is the whole defect: the read
    /// fails only on the cold/large combination, which is why it looked intermittent rather than
    /// broken, and why the two changes before it did not fix it. #2827 made the query 2.4x faster and
    /// #2826 made the failure visible; neither touched the ceiling it was failing against.</para>
    ///
    /// <para><b>Why not simply raise it further.</b> The whole analysis pass gets 120 s
    /// (<c>DarlingWorker.s_analysisTimeout</c>) and THIRTY collect methods share it. A per-command
    /// timeout at or near that figure would let one stalled read consume the entire pass and cost the
    /// server its other twenty-nine facts — strictly worse than today's failure, which loses one. At
    /// 60 s a timing-out read still leaves half the pass for everything else, while clearing the
    /// measured cold worst case by 1.7x. That headroom is the growth margin: when a store outgrows it
    /// the read starts warning (#2826) instead of failing silently, which is the signal to look at the
    /// scanned window rather than at the ceiling.</para>
    ///
    /// <para>Applied to EVERY command in this collector, not just the plan-regression read that
    /// exposed it. All thirty-one share the same pass budget and had the same missing value, and
    /// pinning one site while leaving thirty identical ones is the enumerated-list mistake this repo
    /// has already paid for twice (#2344, <c>PgStatementText</c>). A generous ceiling is inert on a
    /// query that returns in milliseconds, so uniformity costs nothing and removes the trap.</para>
    /// </summary>
    internal const int FactCommandTimeoutSeconds = 60;

    /// <summary>
    /// The logger is OPTIONAL and defaulted, matching <see cref="PgBaselineProvider"/>,
    /// <see cref="PgAnomalyDetector"/> and <see cref="PgPlanFetcher"/> in this project — so #2826
    /// cost no call-site churn, and a test constructing a collector without one still compiles.
    /// </summary>
    public PgFactCollector(NpgsqlDataSource postgres, ILogger? logger = null, PerformanceMonitor.PlanAnalysis.AnalyzerConfig? analyzerConfig = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
        _analyzerConfig = analyzerConfig ?? PerformanceMonitor.PlanAnalysis.AnalyzerConfig.Default;
    }

    /// <summary>
    /// Reports a fact-collection failure that is being swallowed, so a collector that CANNOT run is
    /// distinguishable from one that ran and found nothing (#2826).
    ///
    /// <para>Every collect method here ends in a catch that degrades to "no facts". That is the right
    /// behaviour — one unavailable table must not lose a server its other twenty-seven facts — but
    /// until now the catch body was empty, so a <c>PlanRegressionSql</c> cancelled by its inherited
    /// 30 s Npgsql deadline produced output byte-identical to <c>if (offenderCount == 0) return;</c>.
    /// On the dogfood box that happened 325 times in one day and plan-regression detection was, in
    /// effect, off. The collected data is unaffected either way, which is exactly why nothing else
    /// noticed.</para>
    ///
    /// <para>Three outcomes, three levels, because they need three different reactions:</para>
    /// <list type="bullet">
    /// <item><description><b>Command timeout</b> — WARNING. The query outgrew its deadline, which is
    /// a growth signal and the thing #2826 exists to surface. Classified by
    /// <see cref="PgBaselineProvider.IsCommandTimeout"/> — the house discipline of detecting this
    /// STRUCTURALLY (57014, or a <see cref="TimeoutException"/> in the chain) rather than by message
    /// text, because Npgsql renders its own client-side deadline as "Exception while reading from
    /// stream", which read literally says the network broke.</description></item>
    /// <item><description><b>The schema does not have what the query asked for</b> — DEBUG. Two
    /// SQLSTATEs, and BOTH are needed: 42P01 undefined_table and 42703 undefined_column. This is the
    /// case the original comments were actually written for, and they name both shapes —
    /// "Table may not exist" at most sites, "Columns may not exist yet (pre-migration)" at
    /// <c>CollectServerMetadataFactsAsync</c>, whose <c>engine_edition</c> / <c>product_version</c>
    /// arrived in a later migration rung. A rolling deploy that puts the analysis service ahead of a
    /// not-yet-migrated store (or the reverse) raises 42703 there, NOT 42P01, and classifying only
    /// the table case would log an ERROR every pass for the whole migration window — for exactly the
    /// transient, self-resolving condition this arm exists to keep quiet. It stays quiet by default;
    /// quiet is not the same as invisible, so it is still emitted and can be turned up.</description></item>
    /// <item><description><b>Anything else</b> — ERROR. Assuming a fault is a missing table is what
    /// produced this defect; an unrecognised failure is a fault until someone says otherwise.</description></item>
    /// </list>
    ///
    /// <para>The site names itself via <see cref="CallerMemberNameAttribute"/> rather than a literal,
    /// so a renamed or copy-pasted collect method cannot report under the wrong name.</para>
    ///
    /// <para>#3691: the failure is also RECORDED on the context, beside the log line, under the same
    /// three-way classification (<see cref="ClassifyOutcome"/>) plus <c>cancelled</c> for a stray
    /// <see cref="OperationCanceledException"/> in the ERROR arm — so the pass and the tool payloads learn
    /// what only the log knew: a pass whose families failed used to score an empty fact list and render as
    /// the <c>empty</c> all-clear. The log levels are unchanged.</para>
    /// </summary>
    private void ReportCollectionFailure(
        Exception ex,
        AnalysisContext context,
        [CallerMemberName] string collectMethod = "",
        bool record = true)
    {
        /* record: false logs the classified reason without marking the family unread — for a read whose caller decides, once
           per pass, whether the family counts as unread (#5630's plan-input check: a fact that carries the gap is not unread). */
        if (record)
            context.RecordCollectionFailure(CollectionFailure.FamilyOf(collectMethod), collectMethod, ClassifyOutcome(ex), ex);

        if (PgBaselineProvider.IsCommandTimeout(ex))
        {
            _logger?.LogWarning(
                ex,
                "[PgFactCollector] {CollectMethod} did not finish within its command timeout on server {ServerId} ({ServerName}), that analysis input is MISSING for this pass, which is not the same as the server having none. The store side logs this as 'canceling statement due to user request'. If it repeats, the window this query scans has outgrown the timeout: {Message}",
                collectMethod, context.ServerId, context.ServerName, ex.Message);
        }
        else if (ex is PostgresException { SqlState: "42P01" or "42703" } pgEx)
        {
            _logger?.LogDebug(
                ex,
                "[PgFactCollector] {CollectMethod} skipped on server {ServerId} ({ServerName}): the store does not have a table or column it reads (SQLSTATE {SqlState}), which is the pre-migration / version-skew case, so it contributes no facts. {Message}",
                collectMethod, context.ServerId, context.ServerName,
                pgEx.SqlState, ex.Message);
        }
        else
        {
            _logger?.LogError(
                ex,
                "[PgFactCollector] {CollectMethod} failed on server {ServerId} ({ServerName}) and contributes no facts this pass: {Message}",
                collectMethod, context.ServerId, context.ServerName, ex.Message);
        }
    }

    /// <summary>
    /// The recorded outcome for a swallowed failure (#3691): the same three arms the reporter above logs by,
    /// in the same order and through the same structural classifier — timeout via
    /// <see cref="PgBaselineProvider.IsCommandTimeout"/> (never message text), 42P01 / 42703 as
    /// <see cref="CollectionFailureOutcome.MissingSchema"/> — with the ERROR arm split once more so an
    /// <see cref="OperationCanceledException"/> that was not the pass's own abandonment reads as
    /// <c>cancelled</c> rather than as a fault. Shared with <see cref="PgTargetFactCollector"/> so the two
    /// PostgreSQL-store collectors cannot classify the same exception two ways.
    /// </summary>
    internal static CollectionFailureOutcome ClassifyOutcome(Exception ex)
    {
        if (PgBaselineProvider.IsCommandTimeout(ex)) return CollectionFailureOutcome.Timeout;
        if (ex is PostgresException { SqlState: "42P01" or "42703" }) return CollectionFailureOutcome.MissingSchema;
        return ex is OperationCanceledException ? CollectionFailureOutcome.Cancelled : CollectionFailureOutcome.Error;
    }

    /// <summary>
    /// The number of family reads this collector runs, derived from the type (#3691) — the
    /// <c>families_total</c> a collection caveat is stated against. Reflection once per process, not per pass.
    /// </summary>
    private static readonly int s_familyCount = CollectionCaveats.CountFamilies(typeof(PgFactCollector));

    private async Task WaitStatsAndGroupStepAsync(AnalysisContext context, List<Fact> facts)
    {
        await CollectWaitStatsFactsAsync(context, facts);
        FactCollectorHelpers.GroupGeneralLockWaits(facts, context);
        FactCollectorHelpers.GroupParallelismWaits(facts, context);
    }

    /// <summary>
    /// #11356: the family reads one pass runs after the coverage stamp, in the order their facts land in the reply. One
    /// list, so a test can ask each family for its start tier (<see cref="StartTier"/>).
    /// </summary>
    internal List<Func<AnalysisContext, List<Fact>, Task>> Families() =>
    [
        WaitStatsAndGroupStepAsync,
        CollectBlockingFactsAsync,
        CollectBlockingChainFactsAsync,
        CollectDeadlockFactsAsync,
        CollectServerConfigFactsAsync,
        CollectMemoryFactsAsync,
        CollectDatabaseSizeFactAsync,
        CollectServerMetadataFactsAsync,
        CollectCpuUtilizationFactsAsync,
        CollectRunnableTaskFactsAsync,
        CollectIoLatencyFactsAsync,
        CollectTempDbFactsAsync,
        CollectMemoryGrantFactsAsync,
        CollectQueryStatsFactsAsync,
        CollectParameterSensitivityFactsAsync,
        CollectPlanRegressionFactsAsync,
        CollectBadActorFactsAsync,
        CollectPerfmonFactsAsync,
        CollectMemoryClerkFactsAsync,
        CollectPlanCacheFactsAsync,
        CollectMemoryPressureEventFactsAsync,
        CollectDatabaseConfigFactsAsync,
        CollectFileAutogrowthFactsAsync,
        CollectTempDbFileSetupFactsAsync,
        CollectProcedureStatsFactsAsync,
        CollectActiveQueryFactsAsync,
        CollectRunningJobFactsAsync,
        CollectSessionFactsAsync,
        CollectTraceFlagFactsAsync,
        CollectServerPropertiesFactsAsync,
        CollectDiskSpaceFactsAsync,
        CollectPlanAdvisoryFactsAsync
    ];

    /// <summary>#11356: one opening read, recorded on the call's timeline when it has one.</summary>
    private static Task RecordPrefixAsync(AnalysisContext context, string name, Func<Task> read) =>
        context.ReadTimeline is { } timeline ? timeline.RecordAsync(ReadTimeline.PrefixStage, name, read) : read();

    public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
    {
        var facts = new List<Fact>();

        /* #3691: the denominator for the collection caveat, stamped before any family runs so a pass that
           failed at its first read still states "1 of 32" rather than "1 of 0". */
        context.CollectionFamilyCount = s_familyCount;

        /* #3538 A2: the coverage stamp comes FIRST, because every rate and fraction fact below divides by
           it. Nothing else may run ahead of it — a wait fact emitted before the stamp would have no
           denominator, and the only "safe" fallback (the nominal window) is the defect being fixed. */
        /* #3896: every latest-value read below binds its collector's lower bound, resolved once from the
           cadence that collector actually runs at. Emits no fact, so it cannot disturb the stamp above.
           #9879: the two are opening reads of the pass, so on an on-demand pass they stop at its last instant. A pass
           that could not finish them reads no family: without the stamp no rate has a denominator. */
        /* #11356: the two reads neither use nor change the same state (the stamp sets the coverage and may add the gap fact, the
           bounds set the latest-value starts), so they run side by side and the first family starts when the slower one ends. A failure
           comes out of the stamp first, as it did when they ran in turn. */
        if (!await StageDeadline.RunUnownedAsync(context, StageTimeBudget.OpeningReads, async () =>
            {
                var coverage = RecordPrefixAsync(context, "coverage stamp", () => CollectObservedCoverageAsync(context, facts));
                var bounds = RecordPrefixAsync(context, "latest-value bounds", () => PgLatestValueBounds.EnsureAsync(_postgres, context, _logger));
                await Task.WhenAll(coverage, bounds);
            }))
        {
            return facts;
        }

        /* #9149: the family reads run through one helper so an on-demand pass (context.FamilyParallelism above 1) can overlap them.
           The order of this list is the order the facts land in. The wait family groups its own facts (the general-lock and
           parallelism rows) inside its own step, which is where the serial pass grouped them: the list held only the coverage
           stamp and the wait facts at that point. */
        /* #8570: a read asked for some sources only (get_analysis_facts with source) runs the families those sources need. */
        await RunFamiliesAsync(context, facts, NarrowToRequestedSources(context, Families()));

        return facts;
    }

    /// <summary>
    /// #8570: the families for <see cref="AnalysisContext.RequestedFactSources"/> (<see cref="FamiliesFor"/>). When it skips
    /// any, the context's family total drops by as many, so a collection caveat counts the families this pass read.
    /// </summary>
    private static List<Func<AnalysisContext, List<Fact>, Task>> NarrowToRequestedSources(
        AnalysisContext context, List<Func<AnalysisContext, List<Fact>, Task>> families)
    {
        var kept = FamiliesFor(context.RequestedFactSources, families, out var skipped);
        if (skipped > 0)
        {
            context.CollectionFamilyCount -= skipped;
            context.FactSourcesNarrowed = true;
        }

        return kept;
    }

    /// <summary>
    /// audit_config's own collection (#4192): exactly the config, hardware, memory and database-size
    /// families — CONFIG_CTFP/MAXDOP/MAX_MEMORY_MB/MAX_WORKER_THREADS, SERVER_EDITION, SERVER_HARDWARE,
    /// MEMORY_TOTAL_PHYSICAL_MB, DATABASE_TOTAL_SIZE_MB — none of the other ~28 families
    /// <see cref="CollectFactsAsync"/> runs (wait stats, blocking, query stats, plan regression, …), and no
    /// anomaly detector or scorer after it. Those are exactly the 8 point-in-time facts audit_config projects;
    /// the full pass answered them at the cost of every other family too — on one busy store the plan-regression
    /// read alone measured 4.8 s mean / 6.5 s max per call. No coverage witness runs here either: every fact
    /// below is a latest-snapshot read, which is why audit_config already discards WindowCoverage.
    /// <see cref="PgLatestValueBounds.EnsureAsync"/> still runs, so the two latest-value reads
    /// (<see cref="CollectMemoryFactsAsync"/>, <see cref="CollectDatabaseSizeFactAsync"/>) bind the same
    /// per-collector cadence bound the full pass gives them, not the flat 24-hour fallback.
    /// </summary>
    public async Task<List<Fact>> CollectConfigAuditFactsAsync(AnalysisContext context)
    {
        var facts = new List<Fact>();
        await PgLatestValueBounds.EnsureAsync(_postgres, context, _logger);
        await CollectServerConfigFactsAsync(context, facts);
        await CollectServerMetadataFactsAsync(context, facts);
        await CollectServerPropertiesFactsAsync(context, facts);
        await CollectMemoryFactsAsync(context, facts);
        await CollectDatabaseSizeFactAsync(context, facts);
        return facts;
    }

    /// <summary>
    /// Every query this collector executes, for the ungated dialect/hygiene pins in
    /// Darling.Tests (no QUALIFY, no bare NOW()/CURRENT_TIMESTAMP, no read_parquet, $N
    /// positional parameters only, and every FROM/JOIN target resolves to a V4 passthrough
    /// view or a V1/V2 table). Built on each read, not once at type initialization: <see cref="RunnableTaskStatsSql"/> is a
    /// static readonly (it composes the #5710 combine text) and the order static fields initialize in across the
    /// partial files is not defined, so a once-built list could capture it as null.
    /// </summary>
    public static IReadOnlyList<string> AllSql => new[]
    {
        CoverageSql,
        WaitStatsSql,
        BlockingSql,
        BlockingChainSql,
        PgBlockingPairRowQuery.DmvSnapshotNotMonitorOnlySql,
        DeadlocksSql,
        ServerConfigSql,
        MemoryStatsSql,
        DatabaseSizeSql,
        DatabaseSizeNewestSql,
        ServerMetadataSql,
        CpuUtilizationSql,
        RunnableTaskStatsSql,
        IoLatencySql,
        TempDbSql,
        MemoryGrantSql,
        QueryStatsSql,
        QuerySpillsRankedSql,
        ParameterSensitivitySql,
        PlanRegressionSql,
        PlanRegressionTableSql,
        PlanRegressionDailySql,
        BadActorSql,
        PerfmonSql,
        MemoryClerkSql,
        PlanCacheStatsSql,
        MemoryPressureEventsSql,
        DatabaseConfigSql,
        FileAutogrowthSql,
        ProcedureStatsSql,
        ActiveQuerySql,
        RunningJobsSql,
        SessionStatsSql,
        TraceFlagsSql,
        ServerPropertiesSql,
        DiskSpaceSql,
        PlanAdvisorySql,
        PgTempDbFileSetupReader.FilesSql,
        PgTempDbFileSetupReader.SchedulerCountSql
    };

    // Single impl lives in PgBlockingPairRowQuery (shared with the pair-row reader);
    // delegate so the check isn't duplicated — the Lite shape, minus DuckDB's BigInteger case.
    private static long ToInt64(object value) => PgBlockingPairRowQuery.ToInt64(value);

    /// <summary>Kind-Unspecified for parameter binds — Npgsql 6+ rejects Kind-Utc against
    /// <c>timestamp</c> (the PgCollectorRowWriter / PgFindingStore discipline).</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
