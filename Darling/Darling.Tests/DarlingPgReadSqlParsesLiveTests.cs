/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Every shipped PostgreSQL read must survive PARSE ANALYSIS against a real PostgreSQL (#2554).
///
/// <para><b>The category, not the instance.</b> <c>get_pg_top_queries</c> shipped a query that could not
/// parse: #2219's <c>LEFT JOIN collect.pg_statement_text AS t</c> put <c>t.queryid</c> in scope beside
/// <c>differenced.queryid</c> and made the unqualified references ambiguous (42702). It threw on every call,
/// on every engine, for months. Roughly a dozen tests assert things about that query's TEXT and every one of
/// them passed throughout, because a substring assertion cannot resolve a name — only a server can. Fixing
/// the qualifier without adding this would leave the next <c>LEFT JOIN</c> free to do it again.</para>
///
/// <para><b>PREPARE is the right instrument, and it is cheap.</b> It runs the full front end — name
/// resolution, ambiguity detection, type inference — and stops before execution, so it needs no fixture, no
/// seeded rows and no engine-specific data. The defect it catches fires identically against an empty store
/// and a full one, which is exactly why zero rows was never a defence.</para>
///
/// <para><b>Derived, never enumerated.</b> The reads are discovered by reflection over the
/// <c>DarlingPg*Reader</c> types rather than listed here, so a new read is covered the day it lands instead
/// of the day someone remembers to add it. That makes the discovery itself load-bearing, so the count is
/// asserted too: a filter that quietly matched nothing would otherwise turn this into a test that passes by
/// finding no work to do — the precise failure mode of the text pins it replaces.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPgReadSqlParsesLiveTests
{
    /// <summary>
    /// A ratchet, not a slack floor, and it sits AT the live population rather than below it. Growth never
    /// trips it — a read added only ever raises the count — so it still does not need editing when one
    /// lands; a read REMOVED reds, which is the whole point, because that is the direction a coverage loss
    /// travels in.
    ///
    /// <para><b>What the number replaced.</b> This was 10, against a doc claim of "twelve constants across
    /// nine readers" that had gone badly stale: measured, 28 reader types ship 49 reads. A floor of 10
    /// against 49 tolerated a 39-read drop — 79% of the population could leave silently while the guard
    /// reported a clean pass. That is not a floor catching a broken reflection filter, which is what it was
    /// written to be; it is a floor that could only catch total filter collapse, and #2530's namespace break
    /// is the only shape it ever would have seen.</para>
    /// </summary>
    private const int MinimumExpectedReads = 49;

    /// <summary>
    /// The reader TYPE count, on the same ratchet and for the same reason. Separate from the read count
    /// because the two fail differently: a namespace or name-pattern break takes every type at once, while
    /// reads leaving one at a time keep the type count intact.
    /// </summary>
    private const int MinimumReaderTypes = 28;

    /// <summary>
    /// Static string fields on a reader that are NOT queries, so the source census below can tell a field
    /// that legitimately holds no SQL from a read that has dropped out of reflection's reach. Named
    /// explicitly rather than inferred, because every rule for inferring it reads the field's VALUE — which
    /// is reflection, the very thing the census exists to check independently.
    ///
    /// <para>All but one are SQL FRAGMENTS interpolated into a query rather than queries themselves,
    /// and the one is the trap that makes a name-shaped rule useless here:
    /// <c>StaleStatisticsChurnRatioSql</c> is spelled like a query and holds <c>"0.2"</c>. Keyed per SITE
    /// rather than per name, so the same name on a different reader is not excused by inheritance from
    /// this one — and the unused-entry clause below makes a move show up as an edit here rather than as
    /// a silently widened exemption.</para>
    /// </summary>
    private static readonly HashSet<string> NotQueryFields = new(StringComparer.Ordinal)
    {
        /* #12101: the three state words get_pg_subscriptions reports, labels and not statements. */
        "DarlingPgSubscriptionReader.StateStreaming",
        "DarlingPgSubscriptionReader.StateNoWorker",
        "DarlingPgSubscriptionReader.StateDisabled",
        "DarlingPgColumnStatsReader.EvidenceStatusList",
        /* #12246: the database name shown for the shared relations row, a label and not a statement. */
        "DarlingPgDatabaseReader.SharedRelationsLabel",
        /* #8970: a database name, spliced into the Long-Running Query read as a string literal. Not a statement, and the read it is spliced into is in the parse-checked population. */
        "DarlingPgSessionStatesReader.ManagedMaintenanceDatabase",
        /* #7616: the pg_blocking capture predicate and the FROM ... WHERE clause built on it, spliced into PgBlockingCaptureCountsSql and
           PgBlockingCaptureCountsByServerSql (both in the parse-checked population). Not statements, and verified where they are spliced. */
        "DarlingPgBlockingReader.PgBlockingCaptureFilter",
        "DarlingPgBlockingReader.PgBlockingCaptureLogWhere",
        /* #12276: the three status words get_pg_blocking_tree answers with, labels and not statements. */
        "DarlingPgBlockingReader.TreeStatusTree",
        "DarlingPgBlockingReader.TreeStatusEmpty",
        "DarlingPgBlockingReader.TreeStatusUnavailable",
        /* #7551: the suppression rule as one boolean expression, spliced into PgTableBloatSql and PgTableBloatTotalsSql (both in
           the parse-checked population). Not a statement, and verified where it is spliced. */
        "DarlingPgTableBloatReader.UnpublishableConditionSql",
        /* #7575: the window's two sets, their join and the rule fragments that PgIndexUsageSql and PgIndexUsageTotalsSql both splice in.
           WindowCtesSql is a WITH clause that ends before its SELECT, so it is not a statement alone, and it holds the word SELECT, so
           QueryFields leaves out anything listed here. Both whole queries ARE in the parse-checked population, so every fragment is
           verified where it is spliced. */
        "DarlingPgIndexUsageReader.WindowCtesSql",
        /* #12055: the CASE expression that reads a queryid out of a stored Performance Insights sql_db_id, spliced into PgWaitInsightsSql (in the parse-checked population). Not a statement, and verified where it is spliced. */
        "DarlingPgWaitSamplingReader.QueryIdFromDbIdSql",
        "DarlingPgIndexUsageReader.WindowJoinSql",
        "DarlingPgIndexUsageReader.StatsResetConditionSql",
        "DarlingPgIndexUsageReader.UnscannedConditionSql",
        "DarlingPgIndexUsageReader.InvalidConditionSql",
        /* #12132: the busy-share CTE pair (samples, per_capture) that follows a WITH. Not a statement alone, and it holds the word SELECT, so QueryFields
           leaves out anything listed here. TrendSql (a reader field, in the parse-checked population) splices it, and the anomaly read
           PgTargetAnomalyDetector.MaintenanceShapeWindowSql splices it too (parsed in PgTargetAnomalyTests), so it is verified where it is used. */
        "DarlingPgAutovacuumWorkersReader.BusyShareCtes",
        /* #12274: the has_capacity_history column, one EXISTS expression spliced into the fleet card's Performance Insights read
           (FleetPgCpuSql, in the parse-checked population) and the two viewer card reads (ServerSummaryPgCpuSql and the fleet summary read). Not a
           statement, and verified where it is spliced. */
        "DarlingPgCpuUtilizationReader.HasCapacityHistoryColumn",
        /* #6836: the window's WAL aggregate, one CASE expression spliced into PgTopQueriesSql (in the parse-checked
           population) and into the bad-actor detail read of PgTargetDrillDownCollector. Not a statement, and verified
           where it is spliced. */
        "DarlingPgStatementReader.WalBytesWindowSql",
        /* #12244: the row predicate behind the window's WAL flag, spliced into PgTopQueriesSql (in the parse-checked population) and into
           the bad-actor detail read of PgTargetDrillDownCollector. A boolean expression, not a statement, and verified where it is spliced. */
        "DarlingPgStatementReader.WalReportedRowSql",
        /* #7909: the seed lookup's bound, one INTERVAL literal spliced into PgTopQueriesSql (in the parse-checked population)
           and into the bad-actor detail read of PgTargetDrillDownCollector (executed on a real store by
           PgOldVersionReadPathLiveTests and DarlingPgTopQueriesLiveTests). Not a statement, and verified where it is spliced. */
        "DarlingPgStatementReader.SeedLookbackSql",
        "DarlingPgStatementReader.IsServiceStatementSql",
        /* #3278's twin of the line above, and the same reasoning: an IN-list fragment built from
           EnumeratedCollectorDriver.FreshnessSuccessStatuses, so it is 'SUCCESS', 'SKIPPED' and not a
           statement. The query it is spliced into - CoverageEvidenceSql - IS in the parse-checked
           population, so the fragment is verified where it is used rather than left unverified. */
        "DarlingPgIndexBloatReader.EvidenceStatusList",
        "DarlingPgServerConfigReader.SessionScopedSources",
        /* #7455: the two words a buffer row without a name shows. Display text, not a statement. */
        /* #9508: the words and the statement the read names for a snapshot with no relation rows. Not queries. */
        "DarlingPgBufferUsageReader.RelationsListed",
        "DarlingPgBufferUsageReader.SkippedOverCap",
        "DarlingPgBufferUsageReader.Precondition",
        "DarlingPgBufferUsageReader.PreconditionStatement",
        "DarlingPgBufferUsageReader.NotResolvedLabel",
        "DarlingPgBufferUsageReader.SharedOrDroppedLabel",
        /* #7409: two expression fragments spliced into CurrentConfigSql (in the parse-checked population): the default
           shown in the base of the value, and the "differs from the default" predicate. Verified where spliced. */
        "DarlingPgServerConfigReader.DefaultAsSettingSql",
        "DarlingPgServerConfigReader.DiffersFromDefaultSql",
        /* #3539: the PostgreSQL Long-Running Query read's switchable dump/restore opt-out - one AND
           predicate spliced into CurrentLongRunningSessionsSqlTemplate by BuildCurrentLongRunningSessionsSql.
           Not a statement; both renderings of the template it is spliced into
           (CurrentLongRunningSessionsSql with it, CurrentLongRunningSessionsSqlBackupsIncluded without) ARE
           in the parse-checked population, so the fragment is verified where it is used. */
        "DarlingPgSessionStatesReader.BackupUtilitiesFilter",
        /* #3743: the PostgreSQL Long-Running Query read's opt-out knob, applied through the SHARED
           LongRunningQueryExclusions.BuildSqlPredicates builder. Two COLUMN EXPRESSIONS the host hands the
           builder (s.application_name / s.username) and the builder's own spelling of an empty arm (FALSE),
           spliced into CurrentLongRunningSessionsSqlTemplate at {1} / {2}. None is a statement; the two
           field renderings of the template (both with the knob EMPTY, the only shape this assembly can
           render without the builder) ARE in the parse-checked population, so the empty-arm fragment is
           verified where it is spliced; the knob-SET shape is executed by PgLongRunningQueryExclusionTests'
           live class against a planted capture. */
        "DarlingPgSessionStatesReader.ExclusionProgramNameColumn",
        "DarlingPgSessionStatesReader.ExclusionLoginNameColumn",
        /* #3742: the third column expression the same builder call takes (s.database_name), for the shared
           excludedDatabases arm spliced at {3} — the same reasoning as the two above, and the list-SET shape is
           executed by the same live class. */
        "DarlingPgSessionStatesReader.ExclusionDatabaseNameColumn",
        "DarlingPgSessionStatesReader.NoExclusionPredicate",
        "DarlingPgTableBloatReader.StaleStatisticsChurnRatioSql",
        /* #3601: the severity CASE expression, spliced into EventsSql so the read and the tool's label-to-rank
           mapping share one spelling. A fragment, not a statement; the query it is spliced into IS in the
           parse-checked population, so the fragment is verified where it is used. */
        "DarlingPgLogEventReader.SeverityRankSql",
        /* #3937: the change feed's three change_kind spellings, which ScopedConfigChangesSql projects as
           literals and PgConfigChangeRow.ChangeKind carries. Values, not statements; the read that spells them
           IS in the parse-checked population. */
        "PgConfigChangeKind.Changed",
        "PgConfigChangeKind.Set",
        "PgConfigChangeKind.Reset",
        /* #12049: the slow-statement family's dedupe CTE, one WITH clause that ends before its SELECT, spliced in front of
           SlowestSql, ByStatementSql and TrendSql (all in the parse-checked population), and the cancel reason CASE
           expression, spliced into CancelsSql (also in the population: it holds SELECT and is a static readonly field).
           Neither is a statement alone, and both are verified where they are spliced. */
        "DarlingPgSlowStatementReader.SlowRowsCte",
        "DarlingPgSlowStatementReader.CancelReasonSql",
        /* #12055: the sampled-wait first-snapshot rule. FirstSnapshotCte is a CTE fragment (no SELECT of its own to end on), spliced into
           PgWaitSamplingSql and StatementWaitsSql, and StartingReading is the CASE expression those two read through; both whole reads ARE in
           the parse-checked population, so each fragment is verified where it is spliced. FirstSnapshotKeyCap is a number's text and
           PrevCountSql (#12233) a CASE expression spliced into the trend and analysis readers' per-series LAG copies (the trend and Dominant reads
           are in this population; the analysis copies are outside it, executed on a real store by PgTargetSampledWaitFirstSeenLiveTests,
           PgSampledWaitFirstSightingReadersLiveTests and PgWaitSamplingSparseRowsLiveTests). None is a statement alone. */
        "DarlingPgWaitSamplingReader.FirstSnapshotCte",
        "DarlingPgWaitSamplingReader.FirstSnapshotKeyCap",
        "DarlingPgWaitSamplingReader.PrevCountSql",
        "DarlingPgWaitSamplingReader.StartingReading",
        /* #12291: the kernel read's newest, oldest, paired and differenced CTEs, one WITH list that ends before its next CTE, spliced into PgKernelStatsSql,
           PgKernelStatsPinnedSql and PgKernelStatsSummarySql, all in the parse-checked population. Not a statement alone, verified where it is spliced. */
        "DarlingPgKernelStatsReader.DifferencedCtes",
    };

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// Every reader type the reads are discovered from. Anchored to a reader TYPE rather than a namespace
    /// string (#2530) for the reason the discovery is reflective at all: the readers moved to
    /// <c>PerformanceMonitor.Darling.Storage</c> so the WPF viewer could run the same query text, and a
    /// hardcoded namespace matched nothing afterwards.
    /// </summary>
    private static IReadOnlyList<Type> ReaderTypes() =>
        typeof(DarlingPgStatementReader).Assembly.GetTypes()
            .Where(t => t.Namespace == typeof(DarlingPgStatementReader).Namespace
                        && t.Name.StartsWith("DarlingPg", StringComparison.Ordinal)
                        && t.Name.EndsWith("Reader", StringComparison.Ordinal))
            .OrderBy(t => t.Name, StringComparer.Ordinal)
            .ToList();

    /// <summary>
    /// Every static string field on a <c>DarlingPg*Reader</c> that is actually a query. Fields rather than
    /// the reader methods because a method would need a connection, a server and a window; the field IS the
    /// shipped text, which is the thing under test.
    ///
    /// <para><b>Both field kinds, not just <c>const</c>.</b> This read <c>f.IsLiteral</c> only, and a
    /// <c>static readonly string</c> composed by concatenation is not a literal — so
    /// <c>DarlingPgColumnStatsReader.CoverageEvidenceSql</c>, a shipped read executed at every column-stats
    /// coverage call, had never been parse-checked at all. Composing SQL that way is ordinary here (a status
    /// list and two collector thresholds are interpolated into that one), and it is not a shape a guard can
    /// ask people to avoid to stay covered.</para>
    /// </summary>
    private static IReadOnlyList<(string Name, string Sql)> ShippedReadSql() =>
        ReaderTypes()
            .SelectMany(t => QueryFields(t).Select(f => (Name: t.Name + "." + f.Name, Sql: FieldText(f))))
            .OrderBy(p => p.Name, StringComparer.Ordinal)
            .ToList();

    private static IEnumerable<FieldInfo> QueryFields(Type reader) =>
        reader.GetFields(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static)
            .Where(f => f.FieldType == typeof(string) && (f.IsLiteral || f.IsInitOnly))
            .Where(f => !NotQueryFields.Contains(reader.Name + "." + f.Name))
            .Where(f => FieldText(f).Contains("SELECT", StringComparison.OrdinalIgnoreCase));

    /// <summary><c>GetRawConstantValue</c> for a <c>const</c>, <c>GetValue</c> for a <c>static readonly</c>
    /// — the latter runs the type's initializer, which is exactly what makes the composed text readable.
    /// </summary>
    private static string FieldText(FieldInfo field) =>
        (field.IsLiteral ? (string?)field.GetRawConstantValue() : (string?)field.GetValue(null))
        ?? string.Empty;

    /// <summary>
    /// <para>The population itself, asserted without a server so it runs everywhere the suite runs — the
    /// Windows <c>build</c> job included, where <c>DARLING_TEST_PG</c> is unset and the parse check below
    /// skips. The anti-vacuity assertion used to live inside that skipped test, so on half the CI matrix
    /// nothing checked the discovery at all.</para>
    ///
    /// <para><b>Three clauses, because they fail differently.</b> A total ratchet catches reads deleted. A
    /// per-type clause catches a type whose reads all left while the total still cleared — <c>DarlingPgTrendReader</c>
    /// alone ships 9, so a total floor with any slack cannot see one type emptying. And the SOURCE census is
    /// the only clause with a denominator from outside reflection: it counts what the reader FILES declare,
    /// so a read that leaves reflection's reach while its declaration sits in the file — a type renamed off
    /// the <c>DarlingPg*Reader</c> pattern, a field moved to another namespace, a field kind the filter does
    /// not read — reds instead of quietly shrinking the population.</para>
    /// </summary>
    [Fact]
    public void TheReadPopulationIsWhatTheReaderFilesDeclare()
    {
        var types = ReaderTypes();

        Assert.True(
            types.Count >= MinimumReaderTypes,
            $"only {types.Count} DarlingPg*Reader types were found (ratchet {MinimumReaderTypes}); the "
            + "namespace anchor or the name pattern has stopped matching, so every clause below is vacuous");

        var reads = ShippedReadSql();

        Assert.True(
            reads.Count >= MinimumExpectedReads,
            $"only {reads.Count} shipped PostgreSQL reads were discovered (ratchet {MinimumExpectedReads}); "
            + "reads have left the population, so the parse check below no longer covers what it did");

        var empty = types.Where(t => !QueryFields(t).Any()).Select(t => t.Name).ToList();

        Assert.True(
            empty.Count == 0,
            "these reader types contribute no parse-checked read at all, so nothing verifies their SQL "
            + "resolves: " + string.Join(", ", empty));

        /* The census, keyed by the DECLARING TYPE on both sides. It was keyed by file stem, which held
           only while every reader file declared exactly the one type it is named for — an invariant
           nothing asserted, and CONTRIBUTING.md endorses partial classes for large files. Splitting
           DarlingPgFooReader.cs would have keyed its other half DarlingPgFooReader.Extra.SomeSql,
           matched nothing, and failed LOUDLY for a field reflection covers fine. */
        var discovered = new HashSet<string>(reads.Select(r => r.Name), StringComparer.Ordinal);
        var declared = DeclaredStringFields();
        var missing = declared.Where(d => !discovered.Contains(d) && !NotQueryFields.Contains(d)).ToList();

        Assert.True(
            declared.Count >= MinimumExpectedReads,
            $"only {declared.Count} static string fields were read out of the reader SOURCE (expected at "
            + $"least the {MinimumExpectedReads} reads reflection finds); the file glob or the declaration "
            + "pattern has broken, and a census with no denominator cannot fail");

        /* Attribution breaking is a different fault from a field being uncovered, and reporting it as
           the latter would send the next reader to the wrong file. */
        var unattributed = declared
            .Where(d => d.StartsWith(CSharpMemberMap.Unknown + ".", StringComparison.Ordinal))
            .ToList();

        Assert.True(
            unattributed.Count == 0,
            "these declared string fields could not be attributed to a declaring type, so the census "
            + "cannot be compared against reflection at all: " + string.Join(", ", unattributed));

        Assert.True(
            missing.Count == 0,
            "these string fields are declared in a DarlingPg*Reader source file but are not in the "
            + "parse-checked population, so their SQL is shipped unverified — add them to the population, or "
            + $"to {nameof(NotQueryFields)} if they hold no query: " + string.Join(", ", missing));

        /* A stale allowlist is the same defect one level down: an entry for a field nobody declares any more
           silently excuses whatever later takes that name. */
        var unused = NotQueryFields.Where(n => !declared.Contains(n)).ToList();

        Assert.True(
            unused.Count == 0,
            $"{nameof(NotQueryFields)} excuses fields no reader declares any more: " + string.Join(", ", unused));
    }

    /* The reader files are one repository-relative path literal: the CI test map reads path literals to
       learn which files a test class depends on, so a change to any of them selects this class (#12255). */
    private const string ReaderFiles = "Darling/PerformanceMonitor.Darling.Storage/DarlingPg*Reader*.cs";

    /// <summary>
    /// <c>Type.Field</c> for every <c>const string</c> and <c>static readonly string</c> declared in the
    /// Storage project's <c>DarlingPg*Reader*.cs</c> files, read from the SOURCE.
    ///
    /// <para>Read through <see cref="CSharpMemberMap.EnclosingType"/> — which walks with
    /// <see cref="CSharpSourceWalker"/> — so a declaration spelled in a doc comment or inside a string
    /// cannot enter the census, and so each field is attributed to the type that DECLARES it rather
    /// than to the file that holds it. The file stem is not the key: it agrees with the type name only
    /// while no reader file is split, and a partial-class split would key half the fields to a name no
    /// CLR type has. Attribution is the SHARED containment scan rather than a private copy of it, so it
    /// cannot drift from the member-side answer about an unterminated body — a copy here did exactly
    /// that, treating one as running to EOF where the shared scan escalates to
    /// <see cref="CSharpMemberMap.Unknown"/>.</para>
    /// </summary>
    private static IReadOnlyList<string> DeclaredStringFields([CallerFilePath] string thisFile = "")
    {
        var root = Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, "..", ".."));
        var storage = Path.GetFullPath(Path.Combine(root, Path.GetDirectoryName(ReaderFiles)!));

        var fields = new List<string>();

        foreach (var path in Directory.EnumerateFiles(storage, Path.GetFileName(ReaderFiles)!, SearchOption.TopDirectoryOnly))
        {
            var map = CSharpMemberMap.Of(File.ReadAllText(path));

            foreach (var declaration in map.Declarations)
            {
                /* Anchored at a DECLARATION, not matched anywhere in the file. A free regex for
                   `const string X =` also matches a LOCAL const inside a method body — C# allows
                   those — and reflection only ever sees static fields, so such a local would sit in
                   `missing` permanently and the only way to quiet it would be putting a local into
                   NotQueryFields, which is for fields that hold no query rather than for things the
                   pattern over-matched. CSharpMemberMap.DeclarationHead requires an access modifier,
                   which a local cannot carry, so anchoring here is what excludes them. */
                if (declaration.Kind != CSharpMemberMap.DeclarationKind.Member
                    || declaration.NextStart <= declaration.Start)
                {
                    continue;
                }

                var head = map.Code[declaration.Start..Math.Min(declaration.NextStart, map.Code.Length)];

                if (!StaticStringField.IsMatch(head))
                {
                    continue;
                }

                fields.Add(CSharpMemberMap.EnclosingType(map, declaration.Start) + "." + declaration.Name);
            }
        }

        return fields;
    }

    /// <summary>A <c>const string</c> or <c>static readonly string</c> field, matched from the START of
    /// a declaration <see cref="CSharpMemberMap"/> already found — so declaration POSITION comes from the
    /// shared walk and this pattern only has to say which declarations are static string fields. The
    /// modifier run is bounded to one line because a wrapped declaration would put the name out of reach
    /// of the name the map read; the count floor below is what would catch that if one ever wraps.</summary>
    private static readonly Regex StaticStringField = new(
        @"\A[ \t]*(?:public|private|protected|internal)\b[^\r\n=]*?"
        + @"\b(?:const|static[ \t]+readonly|readonly[ \t]+static)[ \t]+string[ \t]+",
        RegexOptions.Compiled);

    /// <summary>
    /// #3653 (from #3541): no shipped read orders by an INTEGER EXPRESSION. <c>ORDER BY 3 + 4 DESC</c> reads as
    /// "ordinal 3 plus ordinal 4" and is nothing of the kind: PostgreSQL treats a bare integer in ORDER BY as an
    /// output-column ordinal but an expression as an expression, so <c>3 + 4</c> is the constant 7 and the sort
    /// is no sort — #3613 found <c>get_pg_kernel_stats</c> had never been ranked, and returned whatever the
    /// hash join emitted first, under a LIMIT. DuckDB folds the same way, so Lite's readers are swept too.
    ///
    /// <para><b>Parse analysis cannot see this.</b> The statement is valid; it means the wrong thing. That is
    /// why this sits beside <see cref="EveryShippedPostgreSqlReadPassesParseAnalysis"/> rather than inside it,
    /// and why it needs no server: the defect is a textual shape, and the fix is always the same — name the
    /// columns (<c>ORDER BY user_ms + system_ms DESC</c>) or alias the sum and order by the alias.</para>
    ///
    /// <para><b>Two populations, two instruments.</b> Darling's readers are reflected (every <c>*Reader</c>
    /// type in the Storage assembly, not only <c>DarlingPg*</c> — SQL Server-side reads fold identically),
    /// which reads the composed text of a <c>static readonly</c> as well as a literal; Lite's DuckDB SQL lives
    /// inline in <c>LocalDataService.*.cs</c> command strings, so it is read from SOURCE. SQL comments are
    /// blanked first so a rationale that QUOTES the defect (the kernel reader's does, in C#, but a SQL comment
    /// could) is not a hit. Both populations carry a floor, and the two matchers are witnessed on a
    /// defect/fixed pair, because a sweep that matched nothing would pass for free.</para>
    /// </summary>
    [Fact]
    public void NoShippedRead_OrdersByAnIntegerExpression_OnEitherSku()
    {
        /* The leading item, and any later item of the same clause — `ORDER BY x, 3 + 4` is the same fold one
           comma in. Tolerant of the ASC/DESC and NULLS that follow. */
        var hits = new List<string>();

        var darlingFields = typeof(DarlingPgStatementReader).Assembly.GetTypes()
            .Where(t => t.Namespace == typeof(DarlingPgStatementReader).Namespace
                        && t.Name.EndsWith("Reader", StringComparison.Ordinal))
            .SelectMany(t => t.GetFields(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static)
                .Where(f => f.FieldType == typeof(string) && (f.IsLiteral || f.IsInitOnly))
                .Select(f => (Name: t.Name + "." + f.Name, Sql: FieldText(f))))
            .Where(p => OrderByClause.IsMatch(p.Sql))
            .OrderBy(p => p.Name, StringComparer.Ordinal)
            .ToList();

        /* 48 fields and 225 Lite clauses when this was written, measured by executing this exact sweep against
           the built assemblies and the tree; the floors sit under those with room for a read to leave. */
        Assert.True(
            darlingFields.Count >= 40,
            $"only {darlingFields.Count} Darling reader fields carry an ORDER BY (expected at least 40); the "
            + "reflection filter has stopped matching and a sweep over nothing proves nothing");

        foreach (var (name, sql) in darlingFields)
        {
            if (IntegerExpressionOrderBy.IsMatch(WithoutSqlComments(sql)))
            {
                hits.Add("Darling " + name);
            }
        }

        var liteDir = Path.Combine(RepoFile.Root, "Lite", "Services");
        var liteFiles = Directory.EnumerateFiles(liteDir, "*.cs", SearchOption.TopDirectoryOnly)
            .OrderBy(f => f, StringComparer.Ordinal)
            .ToList();
        var liteOrderBys = 0;

        foreach (var file in liteFiles)
        {
            var text = WithoutSqlComments(File.ReadAllText(file));
            liteOrderBys += OrderByClause.Matches(text).Count;
            if (IntegerExpressionOrderBy.IsMatch(text))
            {
                hits.Add("Lite " + Path.GetFileName(file));
            }
        }

        Assert.True(
            liteOrderBys >= 150,
            $"only {liteOrderBys} ORDER BY clauses were found under Lite/Services (expected at least 150); the "
            + "directory glob has broken and the Lite half of this sweep is empty");

        Assert.True(
            hits.Count == 0,
            "these reads order by an integer EXPRESSION, which PostgreSQL and DuckDB fold to a constant — the "
            + "rows come back in no order at all (#3613's get_pg_kernel_stats class). Name the columns: "
            + string.Join(", ", hits));

        /* The matcher, witnessed: the shipped defect in both of its positions, and the fixed shapes beside it
           — a plain ordinal list, a named-column sum, a negative literal, and a numeric literal inside a
           function — which must NOT match, or the sweep would red every legitimate read. */
        Assert.Matches(IntegerExpressionOrderBy, "ORDER BY 3 + 4 DESC");
        Assert.Matches(IntegerExpressionOrderBy, "ORDER BY\n    3+4 DESC, database_name");
        Assert.Matches(IntegerExpressionOrderBy, "ORDER BY database_name, 3 * 4 DESC NULLS LAST");
        Assert.DoesNotMatch(IntegerExpressionOrderBy, "ORDER BY 3 DESC, 4 DESC");
        Assert.DoesNotMatch(IntegerExpressionOrderBy, "ORDER BY user_ms + system_ms DESC");
        Assert.DoesNotMatch(IntegerExpressionOrderBy, "ORDER BY coalesce(c.sourceline, 0) DESC, c.name");
        Assert.DoesNotMatch(IntegerExpressionOrderBy, "ORDER BY total_ms * 1.5 DESC");
        Assert.DoesNotMatch(IntegerExpressionOrderBy, "ORDER BY collection_time DESC LIMIT 20");
        Assert.DoesNotMatch(IntegerExpressionOrderBy, WithoutSqlComments("ORDER BY x /* was ORDER BY 3 + 4 */ DESC"));
    }

    /// <summary>Any ORDER BY, for the population floors.</summary>
    private static readonly Regex OrderByClause = new(@"\bORDER\s+BY\b", RegexOptions.Compiled | RegexOptions.IgnoreCase);

    /// <summary>
    /// An ORDER BY whose leading item, or any later comma-separated item on the same clause, is two integer
    /// literals joined by an arithmetic operator. The later-item arm stays on one line (<c>[^\n;]*</c>) so it
    /// cannot run from one statement's ORDER BY into the next statement's text.
    /// </summary>
    private static readonly Regex IntegerExpressionOrderBy = new(
        @"\bORDER\s+BY\s+(?:\d+\s*[-+*/]\s*\d+\b|[^\n;]*,\s*\d+\s*[-+*/]\s*\d+\b)",
        RegexOptions.Compiled | RegexOptions.IgnoreCase);

    /// <summary>Blanks <c>/* … */</c> and <c>-- …</c> SQL comments, keeping the newlines, so quoted prose
    /// about the defect cannot register as an instance of it.</summary>
    private static string WithoutSqlComments(string sql) =>
        Regex.Replace(
            Regex.Replace(sql, @"/\*.*?\*/", m => Regex.Replace(m.Value, @"[^\n]", " "), RegexOptions.Singleline),
            @"--[^\n]*", string.Empty);

    [Fact]
    public async Task EveryShippedPostgreSqlReadPassesParseAnalysis()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to parse-check the shipped PostgreSQL reads.");

        var reads = ShippedReadSql();

        /* The anti-vacuity assertion. Without it, a reflection filter that stopped matching would report
           success over an empty list — a guard that has silently stopped guarding. Kept here as well as
           in TheReadPopulationIsWhatTheReaderFilesDeclare because that pin is what makes this number
           mean anything, and this test is the one that skips: if it ever runs against a shrunken
           population it should say so itself rather than parse-check a handful of reads and pass. */
        Assert.True(
            reads.Count >= MinimumExpectedReads,
            $"only {reads.Count} shipped PostgreSQL reads were discovered (ratchet {MinimumExpectedReads}); "
            + "the reflection filter has stopped matching, so this test is no longer checking anything");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var failures = new List<string>();
        var index = 0;

        foreach (var (name, sql) in reads)
        {
            /* A distinct name per read: PREPARE is session-scoped, and reusing one name would make the
               second read fail as "already exists" rather than on its own merits. */
            var statement = "pg_parse_probe_" + index++;
            try
            {
                await using (var prepare = new NpgsqlCommand($"PREPARE {statement} AS {sql}", connection))
                {
                    await prepare.ExecuteNonQueryAsync(ct);
                }

                await using var deallocate = new NpgsqlCommand($"DEALLOCATE {statement}", connection);
                await deallocate.ExecuteNonQueryAsync(ct);
            }
            catch (PostgresException ex)
            {
                failures.Add($"{name}: {ex.SqlState} {ex.MessageText}");
            }
        }

        Assert.True(
            failures.Count == 0,
            $"{failures.Count} of {reads.Count} shipped PostgreSQL reads do not parse:"
            + Environment.NewLine
            + string.Join(Environment.NewLine, failures));
    }
}
