// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.IO;
using PerformanceMonitor.Darling.Service;
using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #4605: the Custom Views runner runs the hourly-raw-edges count guard and passes its verdict. These pins read the
/// runner's source (line endings normalized) because the guard's value is its order and its scope: the guard and the panel
/// statement share one REPEATABLE READ READ ONLY transaction, the guard runs under its own shorter statement_timeout that is
/// put back before the panel statement, the guard's scope is bound only from the normalized server scope, and any fault
/// returns no verdict.
/// </summary>
public class ComposeHourlyEdgesRunnerTests
{
    private static string Source(params string[] relative) =>
        RepoFile.ReadRepoFile(relative).Replace("\r\n", "\n");

    /* #6390 S2c: the run core moved to Storage; the rules read the endpoints and the runner as one text. */
    private static string Web() => Source("Darling", "PerformanceMonitor.Darling.Service", "DarlingWebEndpoints.cs") + Source("Darling", "PerformanceMonitor.Darling.Storage", "Compose", "ComposePanelRunner.cs");

    private static string Resolver()
    {
        var code = Web();
        var at = code.IndexOf("internal static async Task<ComposeHourlyEdgesVerdict?> ResolveHourlyEdgesVerdictAsync(", StringComparison.Ordinal);
        Assert.True(at >= 0, "ResolveHourlyEdgesVerdictAsync not found");
        var end = code.IndexOf("/// <summary>Runs a compiled composed query", at, StringComparison.Ordinal);
        Assert.True(end > at);
        return code[at..end];
    }

    [Fact]
    public void TheGuardScope_IsBoundOnlyFromTheNormalizedServerScope()
    {
        var body = Resolver();

        Assert.Contains("var scope = ComposeSourceRouter.NormalizeServerScope(serverScope);", body, StringComparison.Ordinal);
        Assert.Contains("Value = scope is null ? DBNull.Value : scope.ToArray(),", body, StringComparison.Ordinal);
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(body, @"\bserverScope\b").Count); // the parameter and the one normalize call
        Assert.Contains("candidate.HourEndUtc, scope, candidate.SuccessorView)", body.Replace("\n", " ").Replace("  ", " "), StringComparison.Ordinal);
    }

    [Fact]
    public void TheGuardTimestampParameters_AreBoundNaive_BecauseNpgsqlRefusesKindUtcForTimestamp()
    {
        /* an hours-based panel gives the router Kind=Utc hour instants; they must be made Unspecified before the bind */
        var body = Resolver();
        Assert.Contains("Value = DateTime.SpecifyKind(candidate.HourStartUtc, DateTimeKind.Unspecified)", body, StringComparison.Ordinal);
        Assert.Contains("Value = DateTime.SpecifyKind(candidate.HourEndUtc, DateTimeKind.Unspecified)", body, StringComparison.Ordinal);
        Assert.DoesNotContain("Value = candidate.Hour", body, StringComparison.Ordinal);
    }

    [Fact]
    public void TheGuardTimeout_IsSetBeforeTheGuard_AndRestoredAfterItAndBeforeThePanel()
    {
        var body = Resolver();
        var set = body.IndexOf("HourlyEdgesGuardTimeoutSql(guardSeconds), StorageCommandDeadlines", StringComparison.Ordinal);

        /* The guard's own statement: the schema-version probe (#4605) also executes a scalar, but ahead of the timeout, by design. */
        var guard = body.IndexOf("guard.ExecuteScalarAsync(", StringComparison.Ordinal);
        var restore = body.IndexOf("HourlyEdgesRestoreTimeoutSql, StorageCommandDeadlines", StringComparison.Ordinal);

        Assert.True(set > 0 && guard > set && restore > guard, "SET LOCAL statement_timeout, then the guard, then the restore");
        Assert.DoesNotContain("SET LOCAL statement_timeout = '15s'", Web(), StringComparison.Ordinal);
        Assert.Contains("SET LOCAL statement_timeout = DEFAULT", Web(), StringComparison.Ordinal);

        var core = Web();
        var begin = core.IndexOf("await BeginHourlyEdgesSnapshotAsync(postgres, hourlyEdgesCandidate", StringComparison.Ordinal);
        var panel = core.IndexOf("RunComposedQueryAsync(postgres, compiled!, clientSeconds, cancellationToken, snapshot?.Connection)", StringComparison.Ordinal);
        Assert.True(begin > 0 && panel > begin, "the snapshot (guard and restore) comes before the panel statement");
    }

    [Fact]
    public void TheGuardTimeout_IsTheSmallerOf15sAndTheComposeDeadline_FromAnIntegerCount()
    {
        var code = Web();

        Assert.Contains("HourlyEdgesGuardSeconds(int composedSeconds) => Math.Max(1, Math.Min(HourlyEdgesGuardMaxSeconds, composedSeconds));", code, StringComparison.Ordinal);
        Assert.Contains("internal const int HourlyEdgesGuardMaxSeconds = 15;", code, StringComparison.Ordinal);
        Assert.Contains("var guardSeconds = HourlyEdgesGuardSeconds(composedSeconds);", Resolver(), StringComparison.Ordinal);
        Assert.Contains("CommandTimeout = guardSeconds + HourlyEdgesGuardClientHeadroomSeconds", Resolver(), StringComparison.Ordinal);
        Assert.Contains("$\"SET LOCAL statement_timeout = '{guardSeconds}s'\"", code, StringComparison.Ordinal);
        Assert.Equal(15, ComposePanelRunner.HourlyEdgesGuardSeconds(60));
        Assert.Equal(15, ComposePanelRunner.HourlyEdgesGuardSeconds(15));
        Assert.Equal(8, ComposePanelRunner.HourlyEdgesGuardSeconds(8));
        Assert.Equal(1, ComposePanelRunner.HourlyEdgesGuardSeconds(0));
        Assert.Equal("SET LOCAL statement_timeout = '8s'", ComposePanelRunner.HourlyEdgesGuardTimeoutSql(8));
    }

    [Fact]
    public void OnTheCandidatePath_TheDeadlineIsResolvedBeforeTheSnapshotOpensItsConnection()
    {
        var code = Web();
        var core = code.IndexOf("internal static async Task<ComposeRunOutcome> RunComposedPanelCoreAsync(", StringComparison.Ordinal);
        Assert.True(core > 0);
        var candidate = code.IndexOf("if (hourlyEdgesCandidate is not null)", core, StringComparison.Ordinal);
        var resolve = code.IndexOf("candidateComposedSeconds = await host.ResolveComposedQuerySeconds(postgres, cancellationToken);", candidate, StringComparison.Ordinal);
        var begin = code.IndexOf("await BeginHourlyEdgesSnapshotAsync(postgres, hourlyEdgesCandidate", core, StringComparison.Ordinal);
        var panelResolve = code.IndexOf("candidateComposedSeconds ?? await host.ResolveComposedQuerySeconds(postgres, cancellationToken)", core, StringComparison.Ordinal);

        Assert.True(candidate > core && resolve > candidate && begin > resolve, "the deadline is resolved before the snapshot begins");
        Assert.True(panelResolve > begin, "the panel uses the value already resolved, and resolves itself only without a candidate");
    }

    [Fact]
    public void AFailedSnapshotOpen_IsNotSwallowed_AndTheCallerAnswersItLikeThePanelsOwnFailedOpen()
    {
        var code = Web();
        var at = code.IndexOf("private static async Task<HourlyEdgesSnapshot?> BeginHourlyEdgesSnapshotAsync(", StringComparison.Ordinal);
        var end = code.IndexOf("private static async Task ExecuteSnapshotStatementAsync(", at, StringComparison.Ordinal);
        Assert.True(at > 0 && end > at);
        var begin = code[at..end];

        var open = begin.IndexOf("var connection = await OpenComposeConnectionAsync(postgres, cancellationToken);", StringComparison.Ordinal);
        var firstTry = begin.IndexOf("\n        try\n", StringComparison.Ordinal);
        Assert.True(open > 0 && firstTry > open, "the open sits before any try");
        Assert.DoesNotContain("ComposeStoreOpenException", begin[firstTry..], StringComparison.Ordinal);
        Assert.DoesNotContain("catch (Exception ex) when (ex is not OperationCanceledException)", begin[..firstTry], StringComparison.Ordinal);

        var core = code.IndexOf("internal static async Task<ComposeRunOutcome> RunComposedPanelCoreAsync(", StringComparison.Ordinal);
        var call = code.IndexOf("await BeginHourlyEdgesSnapshotAsync(postgres, hourlyEdgesCandidate", core, StringComparison.Ordinal);
        var pg = code.IndexOf("catch (PostgresException ex)", call, StringComparison.Ordinal);
        var pgOutcome = code.IndexOf("return FromPostgresException(ex);", pg, StringComparison.Ordinal);
        var general = code.IndexOf("catch (Exception ex) when (ex is not OperationCanceledException)", pgOutcome, StringComparison.Ordinal);
        var seam = code.IndexOf("onRunException?.Invoke(ex);", general, StringComparison.Ordinal);
        var outcome = code.IndexOf("return FromRunException(ex, remapClientTimeout);", seam, StringComparison.Ordinal);
        var panelOutcome = code.IndexOf("return FromRunException(ex, remapClientTimeout);", outcome + 1, StringComparison.Ordinal);
        Assert.True(call > 0 && pg > call && pgOutcome > pg && general > pgOutcome && seam > general && outcome > seam,
            "the begin is covered by the main try's arms, in the same order: PostgresException, then the non-cancellation arm");
        Assert.True(outcome - call < 1800, "the handlers are the begin's own");
        Assert.True(panelOutcome > outcome, "and they answer through the same FromPostgresException / FromRunException the panel's own failed open uses");
        Assert.DoesNotContain("catch (OperationCanceledException", code[call..outcome], StringComparison.Ordinal);
        Assert.DoesNotContain("catch (ComposeStoreOpenException", code[call..outcome], StringComparison.Ordinal);
    }

    [Fact]
    public void AFailedRollback_AbandonsTheSnapshot_SoThePanelReadsRawOnAFreshConnection()
    {
        var body = Resolver();
        var rollbackCatch = body.IndexOf("catch (Exception rollbackEx) when (rollbackEx is not OperationCanceledException)", StringComparison.Ordinal);
        Assert.True(rollbackCatch > 0);
        var tail = body[rollbackCatch..];
        Assert.True(tail.IndexOf("throw;", StringComparison.Ordinal) is > 0 and var rethrow && rethrow < tail.IndexOf("return null;", StringComparison.Ordinal),
            "a failed rollback rethrows to the snapshot begin, which disposes and returns null");
    }

    [Fact]
    public void TheClockSeam_ReachesTheCoreAndIsNotUsedByAnyProductionCaller()
    {
        var code = Web();
        Assert.Contains("DateTime? nowUtc = null)", code, StringComparison.Ordinal);
        Assert.Contains("var now = nowUtc ?? DateTime.UtcNow;", code, StringComparison.Ordinal);
        Assert.Contains("includeDataStartFields, cancellationToken, readLatency?.Logger, onRunException, authorizedServerIds, nowUtc);", code, StringComparison.Ordinal);
        Assert.DoesNotContain("nowUtc:", Source("Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingMcpCustomViewTools.cs"), StringComparison.Ordinal);
        Assert.Contains("internal static JsonValue? DbValueToJson(object value)", code, StringComparison.Ordinal);
    }

    [Fact]
    public void TheGuardAndThePanel_ShareOneRepeatableReadReadOnlyTransactionOnOneConnection()
    {
        var code = Web();
        var begin = code.IndexOf("BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead", StringComparison.Ordinal);
        var readOnly = code.IndexOf("HourlyEdgesReadOnlySql, StorageCommandDeadlines", begin, StringComparison.Ordinal);
        var guard = code.IndexOf("await ResolveHourlyEdgesVerdictAsync(connection, candidate", readOnly, StringComparison.Ordinal);

        Assert.True(begin > 0 && readOnly > begin && guard > readOnly, "transaction begins, is made read only, then the guard runs on the same connection");
        Assert.Contains("SET TRANSACTION READ ONLY", code, StringComparison.Ordinal);
        Assert.Contains("NpgsqlConnection? sharedConnection = null)", code, StringComparison.Ordinal);
        Assert.Contains("var connection = sharedConnection ?? ownedConnection!;", code, StringComparison.Ordinal);
        Assert.Contains("HourlyEdges: snapshot?.Verdict", code, StringComparison.Ordinal);
        Assert.Contains("if (hourlyEdgesCandidate is not null)", code, StringComparison.Ordinal);
        Assert.Contains("HourlyEdgesSnapshot? hourlyEdgesSnapshot = null;", code, StringComparison.Ordinal);
    }

    [Fact]
    public void OnlyACountOfZeroPasses_AndAnyFaultReturnsNoVerdict()
    {
        var body = Resolver();

        Assert.Contains("return mismatches == 0", body, StringComparison.Ordinal);
        var catchAt = body.IndexOf("catch (Exception ex) when (ex is not OperationCanceledException)", StringComparison.Ordinal);
        Assert.True(catchAt > 0);
        var tail = body[catchAt..];
        Assert.Contains("return null;", tail, StringComparison.Ordinal);
        Assert.DoesNotContain("new ComposeHourlyEdgesVerdict(", tail, StringComparison.Ordinal);
    }

    [Fact]
    public void AnUncoveredLedger_IsNotedQuietlyAsLedgerUncovered_AfterTheTimeoutRestore_AndBeforeThePassTest()
    {
        var body = Resolver();
        var restore = body.IndexOf("HourlyEdgesRestoreTimeoutSql, StorageCommandDeadlines", StringComparison.Ordinal);
        var uncovered = body.IndexOf("if (mismatches == IntervalRollupCountGuard.UncoveredResult)", StringComparison.Ordinal);
        var pass = body.IndexOf("return mismatches == 0", StringComparison.Ordinal);
        Assert.True(restore > 0 && uncovered > restore && pass > uncovered, "restore, then the uncovered branch, then the pass test");

        var branch = body[uncovered..pass];
        Assert.Contains("ComposeReadNotes.Note(ReadFallback.LedgerUncovered);", branch, StringComparison.Ordinal);
        Assert.Contains("return null;", branch, StringComparison.Ordinal);
        Assert.DoesNotContain("GateFailed", branch, StringComparison.Ordinal);
        Assert.DoesNotContain("NoteFallback", branch, StringComparison.Ordinal);
        Assert.DoesNotContain("Warn", branch, StringComparison.Ordinal);

        /* The runner's constant is the guard's own literal, so the two cannot drift apart. */
        Assert.Equal(-1L, PerformanceMonitor.Darling.Storage.IntervalRollupCountGuard.UncoveredResult);
        Assert.Contains("ELSE -1 END", PerformanceMonitor.Darling.Storage.IntervalRollupCountGuard.QueryStatsSql, StringComparison.Ordinal);
    }

    [Fact]
    public void AStoreBeforeTheLedger_IsFoundByItsSchemaVersion_BeforeTheGuardRuns_WhileEveryGuardFaultStillWarns()
    {
        var body = Resolver();
        var savepoint = body.IndexOf("HourlyEdgesSavepointSql, StorageCommandDeadlines", StringComparison.Ordinal);
        var probe = body.IndexOf("new NpgsqlCommand(QueryStoreWideSchemaVersionSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds }", StringComparison.Ordinal);
        var below = body.IndexOf("if (schemaVersion < IntervalRollupCountGuard.RungVersionFor(candidate.SourceTable))", StringComparison.Ordinal);
        var quiet = body.IndexOf("ComposeReadNotes.Note(ReadFallback.GateFailed);", StringComparison.Ordinal);
        var set = body.IndexOf("HourlyEdgesGuardTimeoutSql(guardSeconds), StorageCommandDeadlines", StringComparison.Ordinal);
        var guardSql = body.IndexOf("var guardSql = IntervalRollupCountGuard.SqlFor(", StringComparison.Ordinal);
        Assert.True(savepoint > 0 && probe > savepoint && below > probe && quiet > below && set > quiet && guardSql > set,
            "savepoint, then the schema-version read, then the below-the-rung branch, then the guard's timeout and SQL");

        /* A store below the rung returns from the branch before the guard's timeout is set, so nothing is left to put back. */
        var branch = body[below..set];
        Assert.Contains("return null;", branch, StringComparison.Ordinal);
        Assert.DoesNotContain("NoteFallback", branch, StringComparison.Ordinal);

        /* The only other statement that reads the version is the Query Store route's constant, shared, not copied. */
        Assert.DoesNotContain("darling_schema_version", body, StringComparison.Ordinal);
        Assert.Equal("SELECT COALESCE(MAX(version), 0) FROM darling_schema_version", DarlingWebEndpoints.QueryStoreWideSchemaVersionSql);

        /* No fault is special-cased: every one, an undefined table included, warns once, then rolls back to the savepoint. */
        var catchAt = body.IndexOf("catch (Exception ex) when (ex is not OperationCanceledException)", StringComparison.Ordinal);
        Assert.True(catchAt > guardSql);
        var tail = body[catchAt..];
        Assert.DoesNotContain("UndefinedTable", body, StringComparison.Ordinal);
        Assert.DoesNotContain("PostgresException", body, StringComparison.Ordinal);
        Assert.DoesNotContain("ComposeReadNotes.Note(ReadFallback.GateFailed);", tail, StringComparison.Ordinal);
        var loud = tail.IndexOf("ComposeReadNotes.NoteFallback(ReadFallback.GateFailed, \"#4605 compose hourly-edges count guard\", ex);", StringComparison.Ordinal);
        var rollback = tail.IndexOf("HourlyEdgesRollbackToSavepointSql", StringComparison.Ordinal);
        Assert.True(loud >= 0 && rollback > loud, "any guard fault warns, then rolls back to the savepoint");
    }

    [Fact]
    public void TheModuleMapWatermark_IsReadOnlyForAModuleJoinPanelWhoseGuardPassed_InTheSnapshotsOwnTransaction()
    {
        var code = Web();
        var at = code.IndexOf("private static async Task<HourlyEdgesSnapshot?> BeginHourlyEdgesSnapshotAsync(", StringComparison.Ordinal);
        Assert.True(at > 0);
        var end = code.IndexOf("private static async Task<DateTime?> ReadModuleMapWatermarkInSnapshotAsync(", at, StringComparison.Ordinal);
        Assert.True(end > at);
        var begin = code[at..end];

        Assert.Contains("bool readModuleMapWatermark", begin, StringComparison.Ordinal);
        Assert.Contains("verdict is not null && readModuleMapWatermark", begin, StringComparison.Ordinal);
        Assert.Contains("ReadModuleMapWatermarkInSnapshotAsync(connection, cancellationToken)", begin, StringComparison.Ordinal);
        Assert.Contains("hourlyEdgesCandidate, serverScope, candidateComposedSeconds.Value, plan!.UsesModuleJoin, cancellationToken", code, StringComparison.Ordinal);
        Assert.Contains("ModuleMapThrough: snapshot?.ModuleMapThrough", code, StringComparison.Ordinal);

        var read = code[end..code.IndexOf("private static async Task ExecuteSnapshotStatementAsync(", end, StringComparison.Ordinal)];
        var save = read.IndexOf("HourlyEdgesModuleMapSavepointSql", StringComparison.Ordinal);
        var watermark = read.IndexOf("DarlingModuleMap.ReadWatermarkAsync(connection, cancellationToken)", StringComparison.Ordinal);
        var rollback = read.IndexOf("HourlyEdgesModuleMapRollbackSql", StringComparison.Ordinal);
        Assert.True(save >= 0 && watermark > save && rollback > watermark, "savepoint, then the watermark read, then the rollback to the savepoint");
    }

    [Fact]
    public void ThePanelRunPath_IsTheOnlyPlaceTheWatermarkIsRead_SoTheWebRouteAndTheMcpToolShareIt()
    {
        var tool = Source("Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingMcpCustomViewTools.cs");
        Assert.Contains("DarlingWebEndpoints.RunComposedPanelAsync(", tool, StringComparison.Ordinal);
        Assert.DoesNotContain("ReadWatermarkAsync", tool, StringComparison.Ordinal);
        Assert.DoesNotContain("ModuleMapThrough", Source("Darling", "PerformanceMonitor.Darling.Service", "CustomAlertEvaluator.cs"), StringComparison.Ordinal);
    }

    [Fact]
    public void CustomAlerts_NeverSetAVerdict()
    {
        Assert.DoesNotContain("HourlyEdges", Source("Darling", "PerformanceMonitor.Darling.Service", "CustomAlertEvaluator.cs"), StringComparison.Ordinal);
    }
}
