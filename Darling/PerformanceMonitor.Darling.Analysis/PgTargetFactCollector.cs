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
/// Collects facts for a POSTGRESQL-TARGET analysis pass from Darling's store (#3542) — the engine-sibling of
/// <see cref="PgFactCollector"/>, which reads the SQL Server collector tables and is Lite's
/// <c>DuckDbFactCollector</c> ported method-for-method. This class is deliberately NOT a set of methods added
/// to that one (design decision D1): Lite has no PostgreSQL target, so there is no twin to port from, and the
/// Lite-parity census <c>PgFactCollectorTests</c> encodes would be poisoned by methods with no Lite
/// counterpart. The census here is a SELF-pin instead — its value is "changes are deliberate", not "matches
/// Lite" — and the SQL is free to use full PostgreSQL dialect (<c>FILTER</c>, <c>IS DISTINCT FROM</c>,
/// named windows), because no DuckDB engine will ever run it.
///
/// <para><b>What is shared with the SQL Server collector, and how.</b> Everything that is a discipline
/// rather than a query: <see cref="FactCommandTimeoutSeconds"/> is the SAME constant (one number in one
/// budget — <see cref="DarlingAnalysisService.AnalysisCommandTimeoutSeconds"/>'s note explains why two would
/// be a trap); <see cref="ReportCollectionFailure"/> is the same three-outcome degrade (timeout WARN /
/// missing table-or-column DEBUG / else ERROR), classified through the one
/// <see cref="PgBaselineProvider.IsCommandTimeout"/>; the coverage stamp is finished through the same
/// <see cref="PgFactCollector.BuildCoverage"/>; every parameter binds positionally as <c>$N</c> and every
/// <see cref="DateTime"/> naive-UTC Kind-Unspecified; every store call carries
/// <c>context.CancellationToken</c>; no query names <c>now()</c>. The directory-wide pins
/// (<c>AnalysisPassCommandTimeoutTests</c>, <c>AnalysisPassTokenThreadingTests</c>,
/// <c>StoreSqlClockDisciplineTests</c>) hold all of that over this file exactly as over its sibling.</para>
///
/// <para><b>Shape: one collect method per family, each in its own partial file, pre-declared in emission
/// order.</b> The plumbing lane ships every method as a stub that returns immediately, so the content lanes
/// (2–9 in the v1 plan) fill their own file and never edit this one, the census, or each other. The two
/// methods that are NOT stubs are the plumbing's own: the coverage witness (step 0 — without it every
/// PostgreSQL pass is structurally <c>unavailable</c> under the #3538 A2 rule) and the registry metadata fact
/// (the one point-in-time fact a skeleton pass can honestly emit).</para>
/// </summary>
public sealed partial class PgTargetFactCollector : IFactCollector
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    /// <summary>
    /// The per-command deadline for every read here — <see cref="PgFactCollector.FactCommandTimeoutSeconds"/>
    /// by reference, not a second number. Both collectors' reads share the one 120 s pass budget with the
    /// baseline computations, the detector and the drill-down, and a deadline that differed by engine would
    /// have to be reasoned about twice every time either moved; the argument for 60 s (half the budget: one
    /// stalled read still leaves half the pass for everything else) is engine-independent.
    /// </summary>
    internal const int FactCommandTimeoutSeconds = PgFactCollector.FactCommandTimeoutSeconds;

    /// <summary>The logger is optional and defaulted, as on every analysis component in this project.</summary>
    public PgTargetFactCollector(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
    }

    /// <summary>
    /// Reports a fact-collection failure that is being swallowed, so a collector that CANNOT run is
    /// distinguishable from one that ran and found nothing (#2826) — <see cref="PgFactCollector"/>'s
    /// three-outcome classification, verbatim, because the three reactions are the same on either engine:
    /// <list type="bullet">
    /// <item><description><b>Command timeout</b> — WARNING, classified STRUCTURALLY by
    /// <see cref="PgBaselineProvider.IsCommandTimeout"/> (57014 or a wrapped <see cref="TimeoutException"/>),
    /// never by message text: Npgsql renders its own client-side deadline as "Exception while reading from
    /// stream", which read literally says the network broke.</description></item>
    /// <item><description><b>The schema does not have what the query asked for</b> — DEBUG, and BOTH 42P01
    /// undefined_table and 42703 undefined_column: a rolling deploy that puts this service ahead of a
    /// not-yet-migrated store raises 42703 for a column a later rung added (<c>postgres_major_version</c>,
    /// V100), and classifying only the table case would log an ERROR every pass for the whole migration
    /// window.</description></item>
    /// <item><description><b>Anything else</b> — ERROR. An unrecognised failure is a fault until someone says
    /// otherwise.</description></item>
    /// </list>
    /// The site names itself via <see cref="CallerMemberNameAttribute"/> so a copied collect method cannot
    /// report under the wrong name.
    ///
    /// <para>#3691: the failure is also RECORDED on the context, beside the log line, classified by the
    /// shared <see cref="PgFactCollector.ClassifyOutcome"/> (the same three arms plus <c>cancelled</c>), so
    /// the pass and the tool payloads learn what only the log knew — a PostgreSQL target whose
    /// <c>pg_write_stats</c> read failed used to score everything else and say nothing about writes. The
    /// family label is the partial FILE the catch sits in (<see cref="CollectionFailure.FamilyOfFile"/>:
    /// <c>PgTargetFactCollector.Write.cs</c> → <c>write</c>), not the reporting method, because here a family
    /// is one file and several of them split their reads across helper methods (vacuum is three) — the method
    /// name is kept as the entry's <c>read</c>. <see cref="CallerFilePathAttribute"/> is a compile-time constant
    /// at each call site, so a content lane's catch names its family by being in its file.</para>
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
    /// The number of family reads this collector runs, derived from the type (#3691) — the
    /// <c>families_total</c> a collection caveat is stated against; the census below keeps it equal to the
    /// emission list's length. Reflection once per process, not per pass.
    /// </summary>
    private static readonly int s_familyCount = CollectionCaveats.CountFamilies(typeof(PgTargetFactCollector));

    /// <summary>
    /// The collect surface (v1 + the v2 families of #3691), in emission order. Every method below exists today; the ones a content lane
    /// owns return immediately until that lane lands, and the census in <c>PgTargetFactCollectorTests</c>
    /// names this exact list so that adding, removing or renaming a family is a visible decision.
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

        /* #9966: an on-demand pass starts its anomaly read here, beside the families below, through the starter the SQL
           Server collector uses (StageDeadline.StartAnomalyReadBeside). The families run one after another and the
           detectors after them would start when the last family ended, which on a long window is past the detector
           deadline: every detector would be named as left out and the pass would store nothing. Started here, the
           detectors read while the families read. Nothing the detectors read is written by a family below: they read
           the pass's identity and window, set before the pass starts, and the coverage stamp, set by the read above.
           The two stages share no list: the detectors add to their own, their collection failures go to the read's own
           buffer, and each stage writes only its own left-out record. Each read opens its own connection. The scheduled
           pass carries no read to start, so its detectors run after this method returns, as they always have. The read
           is waited for here, failed or not, and the pass takes its result and its failure where it runs the detector. */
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
    /// Runs one heavy family of an on-demand pass under its time budget (#9966). The heavy families are the two whose
    /// read takes every row of the window from a table that holds many rows per collection, at a one-minute cadence:
    /// the queries family (<c>pg_statement_stats</c>, one row per statement series per collection) and the io family
    /// (<c>pg_io_stats</c>, one row per backend type, object and context per collection). A long window on a busy target
    /// makes those two slow. Every other family reads a latest snapshot, one row per collection or per database, or a
    /// table collected hourly or daily, and is called directly.
    ///
    /// <para>When the context carries a <see cref="AnalysisContext.FamilyDeadline"/>, <paramref name="family"/> reads
    /// through a token that also ends at the deadline (<see cref="StageDeadline.RunAsync"/>, the helper the detector and
    /// drill-down stages use). The families of this collector run one after another against one list, and a family reads
    /// the facts of the families before it from that list, so the family runs against <paramref name="facts"/> itself. If
    /// the deadline stops it, or has fired before it starts, the facts it added are removed again, the failures it
    /// recorded are dropped, and <paramref name="familyName"/> is added to
    /// <see cref="AnalysisContext.FamiliesLeftOutForTime"/>: a family the budget stopped is not a failed read. A stop
    /// from the pass's own token still unwinds the pass. With no deadline (the scheduled pass) the family is called
    /// directly, as every other family is.</para>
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
    /// audit_config's own collection (#4192): exactly the three families its CONFIG_PG_* facts and its
    /// PG_HOST_MEMORY_PRESSURE fact come from — <see cref="CollectConfigFactsAsync"/> (the pg_settings reads),
    /// <see cref="CollectMemoryFactsAsync"/> (the composition check and the host-memory pressure fact) and
    /// <see cref="CollectVacuumFactsAsync"/> (the per-table autovacuum reloption) — none of
    /// <see cref="CollectFactsAsync"/>'s other families and no anomaly detector or scorer after it. No coverage
    /// witness runs here: audit_config already discards WindowCoverage because every fact it reads is a
    /// latest-snapshot read.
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
    /// Every query this collector executes, for the ungated dialect / hygiene pins in Darling.Tests
    /// (<c>$N</c> positional only, no bare <c>now()</c> / <c>CURRENT_TIMESTAMP</c>, every <c>FROM</c> /
    /// <c>JOIN</c> target a collector table or <c>servers</c>).
    ///
    /// <para>DERIVED by reflection over this class's <c>public const string *Sql</c> fields rather than
    /// hand-listed as <see cref="PgFactCollector.AllSql"/> is, and the difference is deliberate: that list
    /// lives in one file that one lane owns, while THIS collector's SQL is written by up to eight lanes in
    /// parallel, each in its own partial file. A hand list would make this file the merge conflict every
    /// lane hits. The convention the derivation rests on — every executed query is a <c>public const string</c>
    /// whose name ends in <c>Sql</c> — is itself pinned: <c>PgTargetFactCollectorTests</c> scans every
    /// <c>NpgsqlCommand</c> construction in the <c>PgTargetFactCollector.*.cs</c> files and asserts its SQL
    /// argument names such a const, so a query executed from a private literal fails a test rather than
    /// escaping the dialect pins.</para>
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
