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
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Collects facts for a PostgreSQL-target analysis pass from Darling's store (#3542), the engine-sibling of
/// <see cref="PgFactCollector"/>. It is deliberately not methods added to that class (D1): Lite has no PostgreSQL target, so
/// the Lite-parity census <c>PgFactCollectorTests</c> encodes would be poisoned. The census here is a self-pin, and the SQL is
/// free to use full PostgreSQL dialect (<c>FILTER</c>, <c>IS DISTINCT FROM</c>, named windows).
///
/// <para>Shared with the SQL Server collector: <see cref="FactCommandTimeoutSeconds"/> is the same constant (see
/// <see cref="DarlingAnalysisService.AnalysisCommandTimeoutSeconds"/>), <see cref="ReportCollectionFailure"/> is the same
/// three-outcome degrade classified through <see cref="PgBaselineProvider.IsCommandTimeout"/>, the coverage stamp finishes
/// through <see cref="PgFactCollector.BuildCoverage"/>, parameters bind positionally as <c>$N</c> with naive-UTC
/// <see cref="DateTime"/>, every store call carries <c>context.CancellationToken</c>, and no query names <c>now()</c>.
/// <c>AnalysisPassCommandTimeoutTests</c>, <c>AnalysisPassTokenThreadingTests</c> and <c>StoreSqlClockDisciplineTests</c> pin
/// all of that over this file.</para>
///
/// <para>One collect method per family, each in its own partial file, pre-declared in emission order, so content lanes fill
/// their own file. The coverage witness (without it every PostgreSQL pass is <c>unavailable</c> under #3538 A2) and the
/// registry metadata fact are the plumbing's own.</para>
/// </summary>
public sealed partial class PgTargetFactCollector : IFactCollector
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    /// <summary>
    /// Per-command deadline for every read here, <see cref="PgFactCollector.FactCommandTimeoutSeconds"/> by reference: both
    /// collectors share the one 120 s pass budget, and 60 s leaves half of it for everything else after a stalled read.
    /// </summary>
    internal const int FactCommandTimeoutSeconds = PgFactCollector.FactCommandTimeoutSeconds;

    /// <summary>The logger is optional and defaulted, as on every analysis component in this project.</summary>
    public PgTargetFactCollector(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
    }

    /// <summary>
    /// Reports a swallowed fact-collection failure so a collector that cannot run is distinguishable from one that found nothing
    /// (#2826), with <see cref="PgFactCollector"/>'s three outcomes:
    /// <list type="bullet">
    /// <item><description><b>Command timeout</b>: WARNING, classified structurally by
    /// <see cref="PgBaselineProvider.IsCommandTimeout"/> (57014 or a wrapped <see cref="TimeoutException"/>), never by message
    /// text, because Npgsql renders its client-side deadline as "Exception while reading from stream".</description></item>
    /// <item><description><b>Schema lacks what the query asked for</b>: DEBUG, for both 42P01 and 42703. A rolling deploy puts
    /// this service ahead of a not-yet-migrated store and raises 42703 for a column a later rung added
    /// (<c>postgres_major_version</c>, V100).</description></item>
    /// <item><description><b>Anything else</b>: ERROR.</description></item>
    /// </list>
    /// The site names itself via <see cref="CallerMemberNameAttribute"/> so a copied collect method cannot report under the wrong
    /// name.
    ///
    /// <para>#3691: the failure is also recorded on the context, classified by <see cref="PgFactCollector.ClassifyOutcome"/>
    /// (the same arms plus <c>cancelled</c>). The family label is the partial file the catch sits in
    /// (<see cref="CollectionFailure.FamilyOfFile"/>: <c>PgTargetFactCollector.Write.cs</c> gives <c>write</c>), not the
    /// reporting method, because several families split reads across helpers. The method name is kept as the entry's
    /// <c>read</c>. <see cref="CallerFilePathAttribute"/> is a compile-time constant at each call site.</para>
    /// </summary>
    private void ReportCollectionFailure(
        Exception ex,
        AnalysisContext context,
        [CallerMemberName] string collectMethod = "",
        [CallerFilePath] string collectFile = "")
    {
        context.RecordCollectionFailure(CollectionFailure.FamilyOfFile(collectFile), collectMethod, PgFactCollector.ClassifyOutcome(ex), ex);

        if (PgBaselineProvider.IsCommandTimeout(ex))
        {
            _logger?.LogWarning(
                ex,
                "[PgTargetFactCollector] {CollectMethod} did not finish within its command timeout on server {ServerId} ({ServerName}), that analysis input is MISSING for this pass, which is not the same as the server having none. The store side logs this as 'canceling statement due to user request'. If it repeats, the window this query scans has outgrown the timeout: {Message}",
                collectMethod, context.ServerId, context.ServerName, ex.Message);
        }
        else if (ex is PostgresException { SqlState: "42P01" or "42703" } pgEx)
        {
            _logger?.LogDebug(
                ex,
                "[PgTargetFactCollector] {CollectMethod} skipped on server {ServerId} ({ServerName}): the store does not have a table or column it reads (SQLSTATE {SqlState}), which is the pre-migration / version-skew case, so it contributes no facts. {Message}",
                collectMethod, context.ServerId, context.ServerName,
                pgEx.SqlState, ex.Message);
        }
        else
        {
            _logger?.LogError(
                ex,
                "[PgTargetFactCollector] {CollectMethod} failed on server {ServerId} ({ServerName}) and contributes no facts this pass: {Message}",
                collectMethod, context.ServerId, context.ServerName, ex.Message);
        }
    }

    /// <summary>
    /// The number of family reads this collector runs, derived from the type (#3691): the <c>families_total</c> a collection
    /// caveat is stated against. Reflection once per process.
    /// </summary>
    private static readonly int s_familyCount = CollectionCaveats.CountFamilies(typeof(PgTargetFactCollector));

    /// <summary>
    /// The collect surface in emission order. <c>PgTargetFactCollectorTests</c> pins this exact list so adding, removing or
    /// renaming a family is a visible decision.
    /// </summary>
    public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var facts = new List<Fact>();

        /* #3691: the denominator for the collection caveat, stamped before any family runs so a pass that
           failed at its first read still states "1 of 20" rather than "1 of 0". */
        context.CollectionFamilyCount = s_familyCount;

        /* #3538 A2: the coverage stamp comes FIRST, because every rate and fraction fact below divides by
           it. Nothing may run ahead of it — and for a PostgreSQL target the witness is pg_database_stats,
           the one universal one-minute series every flavour writes (D3), not the wait table. */
        await CollectObservedCoverageAsync(context, facts);

        /* #9966: an on-demand pass starts its anomaly read here, through StageDeadline.StartAnomalyReadBeside, so the detectors
           read while the families read. Started after the families, the detectors would begin past the detector deadline on a
           long window and every one would be named as left out. Nothing the detectors read is written by a family: they read the
           pass identity and window and the coverage stamp set above. The stages share no list and each opens its own connection.
           The scheduled pass carries no read to start. The read is waited for here, failed or not. */
        var anomalyRead = StageDeadline.StartAnomalyReadBeside(context, gate: null);
        try
        {
            await RunFamiliesAfterCoverageAsync(context, facts);
        }
        finally
        {
            await StageDeadline.SettleAsync(anomalyRead);
        }

        return facts;
    }

    /// <summary>
    /// Every family after the coverage stamp, one after another against the pass's one fact list, in the order the
    /// later ones need: a family reads the facts the ones ahead of it added.
    /// </summary>
    private async Task RunFamiliesAfterCoverageAsync(AnalysisContext context, List<Fact> facts)
    {
        /* #11356: every family is named up front, so one a cut pass never reaches is in the timeline as not started. The two heavy
           families keep the names RunUnderTheFamilyDeadlineAsync is given (the file's, which is not what the method name
           derives to for the queries family), the rest the name a collection failure of the family carries. */
        (string Name, Func<AnalysisContext, List<Fact>, Task> Read)[] families =
        [
            (Named(CollectServerMetadataFactsAsync), CollectServerMetadataFactsAsync),
            (Named(CollectConfigFactsAsync), CollectConfigFactsAsync),
            (Named(ReadStatementsEvictionFactAsync), ReadStatementsEvictionFactAsync),
            (Named(ReadSequenceHeadroomFactAsync), ReadSequenceHeadroomFactAsync),
            (Named(ReadStandbyStalledFactAsync), ReadStandbyStalledFactAsync),
            (Named(ReadStandbyConflictsFactAsync), ReadStandbyConflictsFactAsync),
            (Named(ReadSyncStandbyFactAsync), ReadSyncStandbyFactAsync),
            (Named(ReadSubscriptionStalledFactAsync), ReadSubscriptionStalledFactAsync),
            (Named(ReadInvalidIndexFactAsync), ReadInvalidIndexFactAsync),
            (Named(ReadIndexGapsFactsAsync), ReadIndexGapsFactsAsync),
            (Named(ReadWalDirectoryGrowthFactAsync), ReadWalDirectoryGrowthFactAsync),
            (Named(ReadCapacityHeadroomFactsAsync), ReadCapacityHeadroomFactsAsync),
            (Named(ReadPendingRestartFactAsync), ReadPendingRestartFactAsync),
            (Named(CollectPostureFactsAsync), CollectPostureFactsAsync),
            (Named(CollectDatabaseFactsAsync), CollectDatabaseFactsAsync),
            (Named(ReadLocalStorageFactAsync), ReadLocalStorageFactAsync),
            (Named(ReadHostDiskFactAsync), ReadHostDiskFactAsync),
            (Named(ReadTlsCertificateFactAsync), ReadTlsCertificateFactAsync),
            (Named(CollectWriteFactsAsync), CollectWriteFactsAsync),
            (Named(CollectBufferFactsAsync), CollectBufferFactsAsync),
            (Named(CollectSessionFactsAsync), CollectSessionFactsAsync),
            (Named(CollectVacuumFactsAsync), CollectVacuumFactsAsync),
            (Named(CollectWaitFactsAsync), CollectWaitFactsAsync),
            /* #9966: the queries family here and the io family below are the two an on-demand pass runs under its family
               deadline (RunUnderTheFamilyDeadlineAsync says why). Every other family always runs. */
            (QueriesFamily, ReadQueriesFamilyWithJitShareAsync),
            (Named(CollectCpuFactsAsync), CollectCpuFactsAsync),
            /* v2 (#3691): the three new families, after every v1 family so a v2 fact composed at collect time can
               read a v1 context fact already in the list (the Config-first rule, extended). Stubs until lanes 11 /
               12 / 13 land. */
            (IoFamily, CollectIoFactsAsync),
            (Named(CollectReplicationFactsAsync), CollectReplicationFactsAsync),
            (Named(CollectBloatFactsAsync), CollectBloatFactsAsync),
            /* wave 3 (#3691, between waves): the blocking family, last — its chain fact reads the idle-in-transaction and
               Lock-wait facts already in the list to attribute a root by name. Stub until lane 17 lands. */
            (Named(CollectBlockingFactsAsync), CollectBlockingFactsAsync),
            /* v3 (#3691 plumbing): the plan, kernel and memory families, after every earlier family — the plan facts
               name bad actors the queries family already emitted, the kernel decomposition reads the wait facts, and the
               memory composition reads the config family's knob facts by key. Stubs until lanes 27 / 28 / 32 land. */
            (Named(CollectPlanFactsAsync), CollectPlanFactsAsync),
            (Named(CollectKernelFactsAsync), CollectKernelFactsAsync),
            (Named(CollectMemoryFactsAsync), CollectMemoryFactsAsync),
            /* lane 38 (#3691): the object-growth family, last — its trend reads only its own table, and its bloat co-fire
               (a growing database whose bloat trend also grew) is decided in the scorer and the graph over the bloat family's
               fact already in the list; declared and filled by the content lane in one PR (P3 declared no stub). */
            (Named(CollectGrowthFactsAsync), CollectGrowthFactsAsync)
        ];

        context.ReadTimeline?.Register(ReadTimeline.FamilyStage, families.Select(f => f.Name));

        foreach (var (name, read) in families)
        {
            if (name == QueriesFamily || name == IoFamily)
                await RunUnderTheFamilyDeadlineAsync(context, facts, read, name);
            else
                await StageDeadline.RunRecordedAsync(context, ReadTimeline.FamilyStage, name, () => read(context, facts));
        }
    }

    private static string Named(Func<AnalysisContext, List<Fact>, Task> family) => CollectionFailure.FamilyOf(family.Method.Name);

    /// <summary>
    /// Runs one heavy family of an on-demand pass under its time budget (#9966). The heavy families are the two that take every
    /// row of the window from a many-rows-per-collection table: queries (<c>pg_statement_stats</c>) and io (<c>pg_io_stats</c>).
    /// Every other family reads a latest snapshot or an hourly or daily table and is called directly.
    ///
    /// <para>When the context carries a <see cref="AnalysisContext.FamilyDeadline"/>, <paramref name="family"/> reads through a
    /// token that also ends at the deadline (<see cref="StageDeadline.RunAsync"/>). It runs against <paramref name="facts"/>
    /// itself because a family reads the facts of the families before it. If the deadline stops it, or fired before it starts,
    /// its facts are removed, its recorded failures dropped, and <paramref name="familyName"/> is added to
    /// <see cref="AnalysisContext.FamiliesLeftOutForTime"/>: a budget stop is not a failed read. A stop from the pass's own
    /// token still unwinds the pass. With no deadline (the scheduled pass) the family is called directly.</para>
    /// </summary>
    internal static async Task RunUnderTheFamilyDeadlineAsync(
        AnalysisContext context, List<Fact> facts, Func<AnalysisContext, List<Fact>, Task> family, string familyName)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(facts);
        ArgumentNullException.ThrowIfNull(family);

        var deadline = context.FamilyDeadline;
        if (!deadline.CanBeCanceled)
        {
            await family(context, facts);
            return;
        }

        /* The family's failures are kept aside until it finishes, so one the deadline stops leaves none behind. */
        var factsBefore = facts.Count;
        var ownFailures = context.BufferCollectionFailuresForThisFlow();
        bool finished;
        try
        {
            finished = await StageDeadline.RunTimedAsync(context, ReadTimeline.FamilyStage, familyName, () => family(context, facts), deadline);
        }
        finally
        {
            context.StopBufferingCollectionFailuresForThisFlow();
        }

        if (!finished)
        {
            facts.RemoveRange(factsBefore, facts.Count - factsBefore);
            context.FamiliesLeftOutForTime.Add(familyName);
            return;
        }

        context.CollectionFailures.AddRange(ownFailures);

        /* #10096: a caller that asked for it gets the facts this family added, so it can take the family out of this
           window when another window left it out for time. */
        if (context.FactsByFamilyUnderDeadline is { } byFamily)
            byFamily[familyName] = facts.GetRange(factsBefore, facts.Count - factsBefore);
    }

    /// <summary>
    /// The family label of the partial file the caller sits in: the label <see cref="ReportCollectionFailure"/> gives a
    /// failure recorded in that file, so a family the time budget leaves out is named as its failures are.
    /// </summary>
    private static string FamilyOfThisFile([CallerFilePath] string file = "") => CollectionFailure.FamilyOfFile(file);

    /// <summary>
    /// audit_config's own collection (#4192): the three families its CONFIG_PG_* and PG_HOST_MEMORY_PRESSURE facts come from
    /// (<see cref="CollectConfigFactsAsync"/>, <see cref="CollectMemoryFactsAsync"/>, <see cref="CollectVacuumFactsAsync"/>),
    /// with no other family, detector or scorer. No coverage witness runs because audit_config discards WindowCoverage (every
    /// fact is a latest-snapshot read).
    /// </summary>
    public async Task<List<Fact>> CollectConfigAuditFactsAsync(AnalysisContext context)
    {
        var facts = new List<Fact>();
        /* #4206: Metadata FIRST so CollectConfigFactsAsync can read the is_aurora flag off the registry
           fact when stamping not_applicable on max_wal_size and checkpoint_timeout for Aurora targets. */
        await CollectServerMetadataFactsAsync(context, facts);
        await CollectConfigFactsAsync(context, facts);
        await CollectMemoryFactsAsync(context, facts);
        await CollectVacuumFactsAsync(context, facts);
        return facts;
    }

    /// <summary>
    /// Every query this collector executes, for the dialect and hygiene pins in Darling.Tests (<c>$N</c> positional only, no bare
    /// <c>now()</c> / <c>CURRENT_TIMESTAMP</c>, every <c>FROM</c> / <c>JOIN</c> target a collector table or <c>servers</c>).
    ///
    /// <para>Derived by reflection over the <c>public const string *Sql</c> fields rather than hand-listed as
    /// <see cref="PgFactCollector.AllSql"/> is, because several lanes write SQL here in parallel partial files and a hand list
    /// would conflict on every merge. <c>PgTargetFactCollectorTests</c> pins the convention by asserting every
    /// <c>NpgsqlCommand</c> construction in <c>PgTargetFactCollector.*.cs</c> names such a const.</para>
    /// </summary>
    public static IReadOnlyList<string> AllSql { get; } = typeof(PgTargetFactCollector)
        .GetFields(BindingFlags.Public | BindingFlags.Static)
        .Where(f => f.IsLiteral && f.FieldType == typeof(string) && f.Name.EndsWith("Sql", StringComparison.Ordinal))
        .OrderBy(f => f.Name, StringComparer.Ordinal)
        .Select(f => (string)f.GetRawConstantValue()!)
        .ToList();

    /// <summary>Kind-Unspecified for parameter binds — Npgsql 6+ rejects Kind-Utc against
    /// <c>timestamp</c> (the PgCollectorRowWriter / PgFindingStore discipline).</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static long ToInt64(object value) => PgBlockingPairRowQuery.ToInt64(value);

    /* ── Family partials, one per file, in the emission order above. The plumbing lane fills Coverage and
       Metadata; each other file names the lane that fills it. ── */

    private partial Task CollectObservedCoverageAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectServerMetadataFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectConfigFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectPostureFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectDatabaseFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectWriteFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectBufferFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectSessionFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectVacuumFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectWaitFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectQueryFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectCpuFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectIoFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectReplicationFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectBloatFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectBlockingFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectPlanFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectKernelFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectMemoryFactsAsync(AnalysisContext context, List<Fact> facts);
    private partial Task CollectGrowthFactsAsync(AnalysisContext context, List<Fact> facts);
}
