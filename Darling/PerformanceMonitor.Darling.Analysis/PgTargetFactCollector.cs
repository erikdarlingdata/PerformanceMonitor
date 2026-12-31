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
/// Collects facts for a PostgreSQL-target analysis pass from Darling's store (#3542). A separate class from
/// <see cref="PgFactCollector"/> because Lite has no PostgreSQL target and that class's tests assume Lite parity.
/// <para>Parameters bind as <c>$N</c> with naive UTC, every store call takes the context token, and no query names
/// <c>now()</c>. Without the coverage witness every pass is <c>unavailable</c> (#3538).</para>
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
    /// Reports a swallowed fact-read failure so it is not mistaken for "nothing found" (#2826): a command timeout is WARNING
    /// (<see cref="PgBaselineProvider.IsCommandTimeout"/>, never by message text), 42P01 and 42703 are DEBUG (the service can
    /// run ahead of a store migration), anything else ERROR.
    /// <para>The failure is recorded on the context (#3691), with the family taken from the partial file the catch is in
    /// (<see cref="CollectionFailure.FamilyOfFile"/>).</para>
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
            (Named(ReadSecurityFactsAsync), ReadSecurityFactsAsync),
            (Named(CollectPostureFactsAsync), CollectPostureFactsAsync),
            (Named(CollectDatabaseFactsAsync), CollectDatabaseFactsAsync),
            (Named(ReadLocalStorageFactAsync), ReadLocalStorageFactAsync),
            (Named(ReadHostDiskFactAsync), ReadHostDiskFactAsync),
            (Named(ReadDiskFullForecastFactAsync), ReadDiskFullForecastFactAsync),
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
    /// Runs one heavy family (queries, io) of an on-demand pass under <see cref="AnalysisContext.FamilyDeadline"/> (#9966).
    /// It writes into <paramref name="facts"/> because families read earlier ones. A deadline stop removes its facts and
    /// failures and adds <paramref name="familyName"/> to <see cref="AnalysisContext.FamiliesLeftOutForTime"/>. The pass's own
    /// token still unwinds the pass.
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
    /// with no other family, detector or scorer. No coverage witness runs here: every fact is a
    /// latest-snapshot read. <see cref="CollectConfigSizingFactsAsync"/> stamps the coverage its rates need.
    /// </summary>
    public async Task<List<Fact>> CollectConfigAuditFactsAsync(AnalysisContext context)
    {
        var facts = new List<Fact>();
        /* #4206: Metadata FIRST so CollectConfigFactsAsync can read the is_aurora flag off the registry
           fact when stamping not_applicable on max_wal_size and checkpoint_timeout for Aurora targets. */
        await CollectServerMetadataFactsAsync(context, facts);
        await CollectConfigFactsAsync(context, facts);
        /* #13508: the audit is these settings, so a failed read of them is no empty audit. A store without the table has none. */
        if (context.CollectionFailures.Find(f => f.Read == nameof(CollectConfigFactsAsync)
            && f.Outcome != CollectionFailureOutcome.MissingSchema) is { } failure)
        {
            throw new InvalidOperationException($"The PostgreSQL settings could not be read ({failure.Message}).");
        }

        await CollectMemoryFactsAsync(context, facts);
        await CollectVacuumFactsAsync(context, facts);
        return facts;
    }

    /// <summary>The spill, checkpoint and read latency facts the setting suggestions read. Returned apart from
    /// <paramref name="config"/> so they are scored on their own and no setting's severity moves.</summary>
    public async Task<List<Fact>> CollectConfigSizingFactsAsync(AnalysisContext context, IReadOnlyList<Fact> config)
    {
        /* These facts are rates over observed time. Without the stamp the setting rows still stand, so a failure ends only this read. */
        try
        {
            await CollectObservedCoverageAsync(context, []);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return [];
        }

        var facts = new List<Fact>(config);
        await AddDatabaseCounterFactsAsync(context, facts, spillOnly: true);
        await AddWriteFactsAsync(context, facts, checkpointOnly: true);
        await CollectIoFactsAsync(context, facts);
        facts.RemoveRange(0, config.Count);
        return facts;
    }

    /// <summary>
    /// Every query this collector runs, for the dialect pins in Darling.Tests. Found by reflection over the
    /// <c>public const string *Sql</c> fields, and <c>PgTargetFactCollectorTests</c> pins that every command names one.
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
