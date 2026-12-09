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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;


/// <summary>
/// The one #3817 property that can be DRIVEN rather than read off the source: a convergence step that throws
/// on one pass is retried on the NEXT pass, and the summary counts say which pass was which — <c>F=1</c> then
/// <c>C=1</c>.
///
/// <para><b>Why this is the behavioural pin and the rest are source pins.</b> The retry is not a mechanism
/// anywhere in the code — there is no retry loop, no backoff, no state remembering that a step failed. It is
/// an emergent property of two facts: the pass is scheduled again in an hour, and every step is idempotent.
/// That is exactly the kind of claim a source pin cannot hold and a reader cannot verify by inspection, so it
/// is driven here over the product's own step runner
/// (<see cref="DarlingWorker.RunStoreObjectConvergenceStepAsync"/>) with a fake step standing in for an
/// ensure. The fake is the FAILURE INJECTOR, not a re-implementation: the runner, the tally, the signal
/// discrimination and the warning are all the product's.</para>
///
/// <para>The connection is passed as <c>null!</c> and never dereferenced — the fake step ignores it. That is
/// deliberate rather than lazy: a step that touched a store would make this test a live test, and the
/// property under test has nothing to do with a store. Every product step DOES use its connection, which is
/// why they are exercised against a real TimescaleDB in the live suites their own issues left behind.</para>
/// </summary>
public sealed class StoreObjectConvergenceStepBehaviourTests
{
    /// <summary>
    /// A step that fails once then succeeds: pass one counts it failed and changes nothing, pass two counts it
    /// changed. Two tallies, because a pass's tally is a pass's — an hourly pass does not inherit the previous
    /// hour's failure, which is what makes the second pass's summary line readable as "it healed".
    /// </summary>
    [Fact]
    public async Task AStepThatThrowsOnce_IsRetriedOnTheNextPass_AndTheSummaryCountsSayWhichPassWasWhich()
    {
        var logger = new CapturingTestLogger();
        var attempts = 0;

        var step = new DarlingWorker.StoreObjectConvergenceStep(
            "fake ensure",
            DarlingWorker.StoreObjectConvergenceStage.Timescale,
            DarlingWorker.StoreObjectChangeSignal.Delta,
            (_, _, _) =>
            {
                attempts++;
                return attempts == 1
                    ? throw new InvalidOperationException("the store said no this hour")
                    : Task.FromResult(1);
            });

        /* ── PASS 1: the hour the step fails. Counted as a step that ran and as a failure, named in the
              failed list, and NOTHING in the changed list — a failed step must never read as a change. ── */
        var pass1 = new DarlingWorker.StoreObjectConvergenceTally();
        await DarlingWorker.RunStoreObjectConvergenceStepAsync(
            null!, step, pass1, logger, TestContext.Current.CancellationToken);

        Assert.Equal(1, pass1.Steps);
        Assert.Equal(new[] { "fake ensure" }, pass1.Failed);
        Assert.Empty(pass1.Changed);

        /* The step's own WARNING names the step and the message — the line an operator reads to find out
           which ensure did not complete, as distinct from the per-item warnings the ensure itself writes. */
        Assert.Contains("Warning: Store object convergence step 'fake ensure' failed", logger.Joined, StringComparison.Ordinal);
        Assert.Contains("the store said no this hour", logger.Joined, StringComparison.Ordinal);

        /* ── PASS 2: the next hour. The step is called AGAIN — no state anywhere suppressed it, which is the
              retry — and this time its change is counted with its count. ── */
        var pass2 = new DarlingWorker.StoreObjectConvergenceTally();
        await DarlingWorker.RunStoreObjectConvergenceStepAsync(
            null!, step, pass2, logger, TestContext.Current.CancellationToken);

        Assert.Equal(2, attempts);
        Assert.Equal(1, pass2.Steps);
        Assert.Empty(pass2.Failed);
        Assert.Equal(new[] { "fake ensure 1" }, pass2.Changed);
    }

    /// <summary>
    /// The quiet pass: a step that succeeds having changed nothing is counted as a step and contributes to
    /// NEITHER list, so the summary line reads <c>1 steps, 0 changed (none), 0 failed (none)</c>. The shape a
    /// converged store produces every hour, and the one whose absence would be indistinguishable from the pass
    /// never running — which is why the line is unconditional (pinned on the source in
    /// <see cref="StoreObjectConvergenceTests"/>).
    /// </summary>
    [Fact]
    public async Task ANoOpPass_CountsTheStep_AndReportsNoChangeAndNoFailure()
    {
        var tally = new DarlingWorker.StoreObjectConvergenceTally();
        var step = new DarlingWorker.StoreObjectConvergenceStep(
            "converged ensure",
            DarlingWorker.StoreObjectConvergenceStage.Timescale,
            DarlingWorker.StoreObjectChangeSignal.Delta,
            (_, _, _) => Task.FromResult(0));

        await DarlingWorker.RunStoreObjectConvergenceStepAsync(
            null!, step, tally, new CapturingTestLogger(), TestContext.Current.CancellationToken);

        Assert.Equal(1, tally.Steps);
        Assert.Empty(tally.Changed);
        Assert.Empty(tally.Failed);
    }

    /// <summary>
    /// An <c>InPlace</c> step's non-zero return is NOT a change — the discrimination that keeps the hourly
    /// line from claiming a store which has not changed since July had just been rebuilt. Driven rather than
    /// only read off the list, because the honest failure here is a later edit that widens the condition to
    /// "count > 0" and is green on every pin that only ever looks at Delta steps.
    /// </summary>
    [Fact]
    public async Task AnInPlaceStepsCount_IsNeverReportedAsAChange()
    {
        var tally = new DarlingWorker.StoreObjectConvergenceTally();
        var step = new DarlingWorker.StoreObjectConvergenceStep(
            "hypertable conversion",
            DarlingWorker.StoreObjectConvergenceStage.Timescale,
            DarlingWorker.StoreObjectChangeSignal.InPlace,
            (_, _, _) => Task.FromResult(51));

        await DarlingWorker.RunStoreObjectConvergenceStepAsync(
            null!, step, tally, new CapturingTestLogger(), TestContext.Current.CancellationToken);

        Assert.Equal(1, tally.Steps);
        Assert.Empty(tally.Changed);
        Assert.Empty(tally.Failed);
    }

    /// <summary>
    /// Cancellation is RETHROWN rather than recorded as a step failure — so the pass's budget and a shutdown
    /// reach the pass's own catches (which say "cut short, the rest are retried next hour") instead of being
    /// reported as every ensure broken, which is the diagnosis a reader would act on wrongly.
    /// </summary>
    [Fact]
    public async Task Cancellation_IsRethrown_NotCountedAsAStepFailure()
    {
        var tally = new DarlingWorker.StoreObjectConvergenceTally();
        var step = new DarlingWorker.StoreObjectConvergenceStep(
            "interrupted ensure",
            DarlingWorker.StoreObjectConvergenceStage.Timescale,
            DarlingWorker.StoreObjectChangeSignal.Delta,
            (_, _, ct) => throw new OperationCanceledException(ct));

        using var cancelled = new System.Threading.CancellationTokenSource();
        await cancelled.CancelAsync();

        await Assert.ThrowsAsync<OperationCanceledException>(() => DarlingWorker.RunStoreObjectConvergenceStepAsync(
            null!, step, tally, new CapturingTestLogger(), cancelled.Token));

        Assert.Empty(tally.Failed);
        Assert.Empty(tally.Changed);
    }
}

/// <summary>
/// #3817 rider: the convergence pass issues NO DDL on a converged store, which the pass's own contract
/// promises and which was false when the lane first landed.
///
/// <para><b>The measurement that produced this guard.</b>
/// <c>ALTER TABLE ... SET (timescaledb.compress ...)</c> is idempotent in EFFECT but not in COST. On
/// TimescaleDB 2.28.1 / PostgreSQL 17.10, with one session holding a plain <c>SELECT</c> on the hypertable,
/// the re-issued no-op ALTER appears in <c>pg_locks</c> as <c>AccessExclusiveLock</c> with
/// <c>granted = false</c>, and an <c>INSERT</c> arriving behind it queues its <c>RowExclusiveLock</c> behind
/// the ALTER. One long reader plus one no-op DDL therefore blocks every writer to that table. That cost was
/// invisible while these statements ran once per start, before any collector was writing; putting them on
/// the hourly tick at :30 past the minute placed ~73 of them inside the window the collectors are COPYing
/// into these tables and the heaviest hourly refresh is still open — a lock convoy at the worst minute of
/// the hour, arriving with a change whose stated selling point was that it is cheap when nothing is
/// missing.</para>
///
/// <para>The DDL-free property is measured end-to-end on the rig rather than only pinned here: with
/// <c>log_statement = 'ddl'</c>, a converged pass emits ZERO <c>ALTER</c>/<c>CREATE</c>/<c>DROP</c>
/// statements between two log markers, and the same instrument counts 1 for a single deliberate no-op ALTER
/// (the positive control, without which "zero" could mean the log was not recording). The figures are in
/// the PR body; what lives here is the shape that keeps them true.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class CompressionEnableGuardTests
{
    /// <summary>
    /// The guard's read asks the two questions that together decide the ALTER, and asks them of the LONG-
    /// STABLE view. <c>hypertable_compression_settings</c> reports the same facts more conveniently and is
    /// 2.18+, younger than this file's 2.x floor, so the per-column
    /// <c>compression_settings</c> view is the one the product reads — pinned because "use the nicer view"
    /// is exactly the tidying that would silently raise the floor.
    /// </summary>
    [Fact]
    public void TheGuardsRead_AsksForEnabledAndSegmentBy_FromTheLongStableView_ScopedToCollect()
    {
        var sql = TimescaleSupport.CompressionEnabledStateSql;

        Assert.Contains("h.compression_enabled", sql, StringComparison.Ordinal);
        Assert.Contains("timescaledb_information.compression_settings", sql, StringComparison.Ordinal);
        Assert.Contains("cs.segmentby_column_index IS NOT NULL", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("hypertable_compression_settings", sql, StringComparison.Ordinal);

        /* The columns are joined with the separator the statement writes them with (#4951: collection_log's
           segmentby has two columns), so a converged two-column setting reads back exactly as it was written.
           Any other separator would read every converged pass as "not converged" and re-issue the ALTER, and its
           ACCESS EXCLUSIVE lock, every hour. */
        Assert.Contains("string_agg(cs.attname, ', ' ORDER BY cs.segmentby_column_index)", sql, StringComparison.Ordinal);

        /* Scoped, for the reason CompressionPolicyStateSql gives: a bring-your-own store may carry its own
           wait_stats hypertable in another schema, and this product must not read — let alone ALTER — it. */
        Assert.Contains("h.hypertable_schema = 'collect'", sql, StringComparison.Ordinal);

        /* It READS. A guard that could write would be the thing it exists to avoid. */
        foreach (var verb in new[] { "ALTER", "CREATE", "DROP", "alter_job" })
        {
            Assert.DoesNotContain(verb, sql, StringComparison.OrdinalIgnoreCase);
        }
    }

    /// <summary>
    /// The statement and the guard's comparison read the SAME segmentby name, through one constant. A guard
    /// that skipped the ALTER by comparing against a second spelling of this would be exactly as wrong as no
    /// guard and silently so — the store would keep whatever segmentby it had while the log said converged.
    /// </summary>
    [Fact]
    public void TheStatementAndTheComparison_ShareOneSegmentByConstant()
    {
        Assert.Equal("server_id", TimescaleSupport.CompressionSegmentByColumn);
        Assert.Contains(
            $"timescaledb.compress_segmentby = '{TimescaleSupport.CompressionSegmentByColumn}'",
            TimescaleSupport.EnableCompressionSql("query_stats"),
            StringComparison.Ordinal);

        /* #4951: collection_log alone segments by collector as well, and every other table keeps server_id. */
        Assert.Contains(
            "timescaledb.compress_segmentby = 'server_id, collector_name'",
            TimescaleSupport.EnableCompressionSql("collection_log"),
            StringComparison.Ordinal);

        /* The two halves are tied THROUGH the constant, not through a shared spelling: the statement
           interpolates it, and the guard compares against it. Both are asserted on the SOURCE, because a
           rendered statement cannot tell you whether the name came from the constant or from a literal that
           happens to agree with it today — which is the whole failure mode. A file-wide count of the literal
           would be the wrong instrument in the other direction: the aggregate path has its own segmentby
           constant (AggregateCompressionSegmentBy, same value, different decision — it segments
           MATERIALIZATIONS), so "exactly one" would red the moment either path was touched. */
        var raw = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "TimescaleSupport.cs");
        /* The statement's half is read off the RAW source: the interpolation lives inside a string literal,
           which StripCommentsAndStrings blanks by design. */
        /* #4951: the value is per table now (collection_log has its own), so both halves go through the one
           per-table lookup rather than the shared column constant. */
        Assert.Contains("timescaledb.compress_segmentby = '{CompressionSegmentByFor(table)}'", raw, StringComparison.Ordinal);
        /* The guard's half is code, so it is read off the stripped source — prose about the comparison is not
           the comparison. */
        Assert.Contains(
            "string.Equals(segmentBy, CompressionSegmentByFor(table), StringComparison.Ordinal)",
            CSharpSourceWalker.StripCommentsAndStrings(raw),
            StringComparison.Ordinal);
    }

    /// <summary>
    /// The sweep issues the ALTER for exactly the tables the read did NOT report as converged, and the
    /// policy half stays unconditional — source-parsed, because the decision is a branch inside a loop over
    /// a catalog the unit suite has no store for, and what regresses is the branch being written the wrong
    /// way round.
    ///
    /// <para>The unconditional policy call is not an oversight and is pinned as such:
    /// <c>add_compression_policy</c>'s <c>if_not_exists</c> returns -1 against an existing policy and takes
    /// no exclusive lock on the hypertable, so it is idempotent in cost as well as in effect. Only the ALTER
    /// needed guarding, and a later edit that "consistently" guarded both would stop converging policy
    /// parameters on a store whose compression was already enabled.</para>
    /// </summary>
    [Fact]
    public void TheSweep_AltersOnlyWhatTheReadDidNotReportConverged_AndLeavesThePolicyHalfUnconditional()
    {
        var storage = CSharpSourceWalker.StripCommentsAndStrings(
            RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "TimescaleSupport.cs"));
        var sweep = MethodBody(storage, "public static async Task<int> ApplyCompressionPolicyAsync(");
        Assert.False(string.IsNullOrEmpty(sweep), "could not locate ApplyCompressionPolicyAsync — this pin cannot silently pass on a parse miss");

        /* ONE read for the whole sweep, before the loop: 73 reads would trade a lock storm for a query
           storm, and the issue asked for one. */
        var readAt = sweep.IndexOf("await ReadTablesNeedingCompressionEnableAsync(connection, logger, cancellationToken);", StringComparison.Ordinal);
        var loopAt = sweep.IndexOf("foreach (var schema in HypertableTables)", StringComparison.Ordinal);
        Assert.True(readAt > 0 && loopAt > readAt, "the compression-settings read happens ONCE, before the per-table loop");

        /* The branch: skip when the read says converged, ALTER otherwise. */
        Assert.Contains("if (converged is not null && converged.Contains(schema.TargetTable))", sweep, StringComparison.Ordinal);
        Assert.Contains("EnableCompressionSql(schema)", sweep, StringComparison.Ordinal);

        /* The ALTER is inside the else; the policy is not inside either arm. Positions, because that is what
           the property is. */
        var elseAt = sweep.IndexOf("else", readAt, StringComparison.Ordinal);
        var enableAt = sweep.IndexOf("EnableCompressionSql(schema)", StringComparison.Ordinal);
        var policyAt = sweep.IndexOf("AddCompressionPolicySql(schema)", StringComparison.Ordinal);
        Assert.True(elseAt > 0 && enableAt > elseAt, "the enable ALTER sits in the else arm of the converged test");
        Assert.True(policyAt > enableAt, "the policy call follows the enable branch rather than sitting inside it");

        /* collection_log carries the same guard: it is written by every collector cycle, so the convoy
           applies to it as much as to the collector tables. */
        var collectionLog = MethodBody(storage, "public static async Task<bool> EnsureCollectionLogHypertableAsync(");
        Assert.False(string.IsNullOrEmpty(collectionLog));
        Assert.Contains("ReadTablesNeedingCompressionEnableAsync(connection, logger, cancellationToken);", collectionLog, StringComparison.Ordinal);
        Assert.Contains("if (converged is null || !converged.Contains(CollectionLogTable))", collectionLog, StringComparison.Ordinal);

        /* #4951: and collection_log's ALTER goes only through the bounded helper, which runs it inside its own
           transaction and treats a lock it could not get as "try next pass" (the live
           CollectionLogSegmentByLiveTests prove the wait is bounded; this keeps the shape in the unit tier). */
        Assert.Contains("TryRunBoundedDdlAsync(", collectionLog, StringComparison.Ordinal);
        Assert.Contains("new[] { EnableCompressionSql(CollectionLogTable) }", collectionLog, StringComparison.Ordinal);
        Assert.DoesNotContain("new NpgsqlCommand(EnableCompressionSql(CollectionLogTable)", collectionLog, StringComparison.Ordinal);

        /* Below TimescaleDB 2.14 the change cannot run while compressed chunks exist, so the version check comes
           first and the ALTER is not attempted there. No live tier here runs a TimescaleDB that old, so the order
           is pinned in this one. */
        var versionCheckAt = collectionLog.IndexOf("CollectionLogSettingsChangeBlockedAsync(connection, logger, cancellationToken)", StringComparison.Ordinal);
        var alterAt = collectionLog.IndexOf("TryRunBoundedDdlAsync(", StringComparison.Ordinal);
        Assert.True(versionCheckAt >= 0 && versionCheckAt < alterAt,
            "EnsureCollectionLogHypertableAsync must check the TimescaleDB version and compressed chunks before it attempts the settings change");
        Assert.Contains("BoundedDdlOutcome.LockBusy", collectionLog, StringComparison.Ordinal);
        /* The label is a string literal, which the stripped text above cannot hold: read it from the raw source of the same method. */
        var rawStorage = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "TimescaleSupport.cs").Replace("\r\n", "\n", StringComparison.Ordinal);
        var rawStart = rawStorage.IndexOf("public static async Task<bool> EnsureCollectionLogHypertableAsync(", StringComparison.Ordinal);
        Assert.True(rawStart >= 0, "could not locate EnsureCollectionLogHypertableAsync in the raw source");
        var rawEnd = rawStorage.IndexOf("\n    }\n", rawStart, StringComparison.Ordinal);
        Assert.True(rawEnd > rawStart, "could not find the end of EnsureCollectionLogHypertableAsync in the raw source");
        Assert.Contains("\"collection_log's compression settings\"", rawStorage[rawStart..rawEnd], StringComparison.Ordinal);

        /* A read failure must issue every ALTER rather than skip every ALTER: the conservative direction,
           because a needless ALTER costs one lock and a skipped one costs a table that never compresses.
           Both call sites treat null as "not converged", which is what the two conditions above encode. */
        var guard = MethodBody(storage, "public static async Task<IReadOnlySet<string>?> ReadTablesNeedingCompressionEnableAsync(");
        Assert.False(string.IsNullOrEmpty(guard));
        Assert.Contains("return null;", guard, StringComparison.Ordinal);
    }

    private static int CountOf(string text, string needle)
    {
        var count = 0;
        for (var at = text.IndexOf(needle, StringComparison.Ordinal); at >= 0; at = text.IndexOf(needle, at + needle.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    private static string MethodBody(string source, string signature)
    {
        var start = source.IndexOf(signature, StringComparison.Ordinal);
        if (start < 0)
        {
            return string.Empty;
        }

        var open = source.IndexOf('{', start);
        if (open < 0)
        {
            return string.Empty;
        }

        var depth = 0;
        for (var i = open; i < source.Length; i++)
        {
            if (source[i] == '{')
            {
                depth++;
            }
            else if (source[i] == '}')
            {
                depth--;
                if (depth == 0)
                {
                    return source[start..(i + 1)];
                }
            }
        }

        return string.Empty;
    }
}

/// <summary>
/// The live half of the #3817 rider: against a real TimescaleDB, a hypertable that already carries
/// compression with the shipped segmentby is reported converged (so the sweep skips its ALTER), one that does
/// not is reported as needing it, and a segmentby that no longer matches is reported as needing it too — the
/// arm that makes this a settings comparison rather than a boolean.
/// </summary>
[Collection("live-postgres")]
public sealed class CompressionEnableGuardLiveTests
{
    private const int ReadTimeoutSeconds = 30;
    private const string Table = "guard3817";

    [Fact]
    public async Task TheGuard_ReportsConvergedOnlyForTablesCarryingTheShippedSettings_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the compression-enable guard test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);

        /* SET the search path, never inherit it — the rule LiveCleanupBatchTests and LiveStoreCleanup both
           document, and this test is the reason to state it a third time. TimescaleSupport.CreateHypertableSql
           calls by_range(...) UNQUALIFIED and the TimescaleDB helpers live in public, so a session whose path
           omits public dies "42883 function by_range(unknown, interval) does not exist" — naming the inner
           function, because it is an argument to create_hypertable and resolves first. This passed locally
           and failed in CI on exactly that: my rig's connection string pinned its own Search Path and CI's
           DARLING_TEST_PG does not, which is precisely the asymmetry the existing note warns about. Npgsql
           pools physical sessions, so the path a pooled one carries otherwise depends on when it was first
           opened. */
        using (var setPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection) { CommandTimeout = ReadTimeoutSeconds })
        {
            await setPath.ExecuteNonQueryAsync(ct);
        }

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        var bodySucceeded = false;
        try
        {
            await ExecuteAsync(connection, $"CREATE SCHEMA IF NOT EXISTS collect", ct);
            await ExecuteAsync(connection, $"DROP TABLE IF EXISTS collect.{Table} CASCADE", ct);
            await ExecuteAsync(connection, $"CREATE TABLE collect.{Table} (collection_time timestamp NOT NULL, server_id int NOT NULL, v int)", ct);
            /* The LEGACY create_hypertable signature, not the by_range dimension builder the product's own
               CreateHypertableSql uses. by_range is the 2.13+ API and it resolves through the search path
               (the helpers live in public), so it is two portability assumptions this fixture has no reason
               to take: CI's DARLING_TEST_PG pins no Search Path, and this test's subject is the compression
               SETTINGS guard, not hypertable creation. The 42883 this replaces ("function by_range(unknown,
               interval) does not exist") passed on my rig and failed in CI on exactly that asymmetry. The
               legacy form is what every other live fixture in this suite uses and is accepted by every 2.x
               including the 2.28.1 the rig measured on; if_not_exists keeps the fixture re-runnable after a
               cleanup that left the table behind. */
            await ExecuteAsync(connection, $"SELECT create_hypertable('collect.{Table}', 'collection_time', chunk_time_interval => INTERVAL '1 day', if_not_exists => true)", ct);

            /* NOT enabled yet: the guard must not report it converged, or the sweep would skip the one ALTER
               that actually matters and the table would never compress. */
            var beforeEnable = await TimescaleSupport.ReadTablesNeedingCompressionEnableAsync(connection, null, ct);
            Assert.NotNull(beforeEnable);
            Assert.DoesNotContain(Table, beforeEnable!);

            /* Enabled with the shipped segmentby, through the shipped statement — so the test and the product
               cannot disagree about what "the shipped settings" are. */
            await ExecuteAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{Table}"), ct);
            var afterEnable = await TimescaleSupport.ReadTablesNeedingCompressionEnableAsync(connection, null, ct);
            Assert.NotNull(afterEnable);
            Assert.Contains(Table, afterEnable!);

            /* Segmentby changed out from under the product: converged must go FALSE again, which is the whole
               reason the guard compares settings instead of reading the boolean. */
            await ExecuteAsync(connection, $"ALTER TABLE collect.{Table} SET (timescaledb.compress, timescaledb.compress_segmentby = 'v')", ct);
            var afterDrift = await TimescaleSupport.ReadTablesNeedingCompressionEnableAsync(connection, null, ct);
            Assert.NotNull(afterDrift);
            Assert.DoesNotContain(Table, afterDrift!);

            /* And re-applying the shipped statement converges it back. */
            await ExecuteAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{Table}"), ct);
            var afterReconverge = await TimescaleSupport.ReadTablesNeedingCompressionEnableAsync(connection, null, ct);
            Assert.NotNull(afterReconverge);
            Assert.Contains(Table, afterReconverge!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                using var drop = new NpgsqlCommand($"DROP TABLE IF EXISTS collect.{Table} CASCADE", cleanup) { CommandTimeout = ReadTimeoutSeconds };
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = ReadTimeoutSeconds };
        await command.ExecuteNonQueryAsync(ct);
    }
}

/// <summary>
/// #5444, live: a convergence step whose failure makes Npgsql close the shared connection (XX000 is in the
/// classes Npgsql 10 closes on) must not fail the steps behind it on the same connection.
/// </summary>
[Collection("live-postgres")]
public sealed class StoreObjectConvergenceReopenLiveTests
{
    private static DarlingWorker.StoreObjectConvergenceStep Step(string name, Func<NpgsqlConnection, Task> body) =>
        new(name, DarlingWorker.StoreObjectConvergenceStage.Timescale, DarlingWorker.StoreObjectChangeSignal.Delta,
            async (c, _, _) => { await body(c); return 0; });

    private static async Task ExecAsync(NpgsqlConnection c, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    [Theory]
    [InlineData("XX000", true)]
    [InlineData("P0001", false)]
    public async Task AStepThatBreaksTheConnection_DoesNotFailTheStepAfterIt_AgainstDevPostgres(string sqlState, bool breaksConnection)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live convergence reopen test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync(ct);
            var logger = new CapturingTestLogger();
            var tally = new DarlingWorker.StoreObjectConvergenceTally();
            var stateAfterA = (System.Data.ConnectionState?)null;

            var a = Step("step A", async c =>
            {
                try { await ExecAsync(c, $"DO $$ BEGIN RAISE EXCEPTION 'planted #5444' USING ERRCODE = '{sqlState}'; END $$"); }
                catch { stateAfterA = c.State; throw; }
            });
            var bRan = false;
            var b = Step("step B", async c => { await ExecAsync(c, "SELECT 1"); bRan = true; });

            await DarlingWorker.RunStoreObjectConvergenceStepAsync(connection, a, tally, logger, ct);
            await DarlingWorker.RunStoreObjectConvergenceStepAsync(connection, b, tally, logger, ct);

            Assert.Equal(breaksConnection, stateAfterA != System.Data.ConnectionState.Open);
            Assert.True(bRan, "step B must run on the reopened connection: " + logger.Joined);
            Assert.Equal(new[] { "step A" }, tally.Failed);
            Assert.Equal(2, tally.Steps);
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(breaksConnection ? 1 : 0, logger.Lines.Count(l => l.Contains("it was reopened", StringComparison.Ordinal)));
            Assert.DoesNotContain("Connection is not open", logger.Joined, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The common shape: a step that isolates its own statements (as the reshape drop does) catches the
    /// connection-breaking error and RETURNS normally with the connection closed. The runner must reopen it
    /// anyway, so the next step runs, and the step is not counted failed because it did not throw.
    /// </summary>
    [Fact]
    public async Task AStepThatSwallowsAConnectionBreakingError_StillLeavesAnOpenConnectionForTheNextStep_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live convergence reopen test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync(ct);
            var logger = new CapturingTestLogger();
            var tally = new DarlingWorker.StoreObjectConvergenceTally();
            var stateAfterA = (System.Data.ConnectionState?)null;

            var a = Step("step A", async c =>
            {
                try { await ExecAsync(c, "DO $$ BEGIN RAISE EXCEPTION 'planted #5444' USING ERRCODE = 'XX000'; END $$"); }
                catch (PostgresException) { stateAfterA = c.State; }
            });
            var bRan = false;
            var b = Step("step B", async c => { await ExecAsync(c, "SELECT 1"); bRan = true; });

            await DarlingWorker.RunStoreObjectConvergenceStepAsync(connection, a, tally, logger, ct);
            await DarlingWorker.RunStoreObjectConvergenceStepAsync(connection, b, tally, logger, ct);

            Assert.NotEqual(System.Data.ConnectionState.Open, stateAfterA);
            Assert.True(bRan, "step B must run on the reopened connection: " + logger.Joined);
            Assert.Empty(tally.Failed);
            Assert.Equal(2, tally.Steps);
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(1, logger.Lines.Count(l => l.Contains("step 'step A' left the store connection closed; it was reopened", StringComparison.Ordinal)));
            Assert.DoesNotContain("Connection is not open", logger.Joined, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
