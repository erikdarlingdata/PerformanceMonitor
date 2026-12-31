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
using System.Net.Sockets;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #2936: the collection loop's first store interaction triages its failures instead of treating a
/// two-second outage and a rung that can never apply as the same terminal event.
///
/// <para>The classification is the substance, so most of this file is the boundary rather than the loop.
/// A retry policy that retries EVERYTHING passes any test that only counts attempts — it looks exactly
/// like a working one until the day a broken rung is retried into silence instead of producing the one
/// critical line that says what is wrong. So the terminal half is pinned as hard as the retryable half,
/// state by state, and <see cref="Class57IsSplitStateByState_NotSweptInByClass"/> pins the case where a
/// plausible shortcut (classify on the two-character class) gets it wrong.</para>
/// </summary>
/* #1776 own-store: the one live test runs on its own scratch database. */
public class StartupFailureTriageTests
{
    /* Observed against PostgreSQL 17.11 / TimescaleDB 2.29.2 rather than reasoned about: each of these is
       a shape a real failure arrived in, with the scenario that produced it. */

    [Fact]
    public void NothingListening_IsRetryable()
        => Assert.True(StartupFailureTriage.IsRetryable(
            new NpgsqlException("Failed to connect to 127.0.0.1:5432", new SocketException(61))));

    [Fact]
    public void ConnectTimeout_IsRetryable()
        => Assert.True(StartupFailureTriage.IsRetryable(
            new NpgsqlException("Failed to connect to 10.0.0.1:5432", new TimeoutException("Timeout during connection attempt"))));

    [Fact]
    public void StoreDyingMidStatement_IsRetryable()
        => Assert.True(StartupFailureTriage.IsRetryable(
            new NpgsqlException(
                "Exception while reading from stream",
                new IOException("Unable to read data from the transport connection.", new SocketException(54)))));

    /// <summary>
    /// A rung overrunning its own <c>CommandTimeout</c> and a blocking <c>pg_advisory_lock</c> overrunning
    /// its lock-wait budget are BYTE-IDENTICAL here (both
    /// <c>NpgsqlException -&gt; TimeoutException("Timeout during reading attempt")</c>), which is why
    /// #2935 stopped spelling the lock wait that way. Retried either way: this classification does not
    /// depend on whether that change has landed.
    /// </summary>
    [Fact]
    public void CommandTimeoutExpiry_IsRetryable()
        => Assert.True(StartupFailureTriage.IsRetryable(
            new NpgsqlException("Exception while reading from stream", new TimeoutException("Timeout during reading attempt"))));

    /// <summary>#2935's polling waiter throws a plain TimeoutException carrying both schema versions.</summary>
    [Fact]
    public void BareTimeoutException_IsRetryable()
        => Assert.True(StartupFailureTriage.IsRetryable(
            new TimeoutException("Timed out after 1500s waiting for the migration advisory lock.")));

    public static TheoryData<string, string> RetryableStates => new()
    {
        /* Observed: SIGKILL the store and the in-flight session gets this. */
        { "57P01", "store restarting / backend terminated" },
        { "57P02", "the cluster crashed and is coming back" },
        /* Observed: 74 consecutive attempts during crash recovery of a 1.7 GB store. */
        { "57P03", "the store is not yet accepting connections" },
        { "08000", "connection exception" },
        { "08001", "could not establish the connection" },
        { "08003", "connection does not exist" },
        { "08004", "connection rejected" },
        { "08006", "connection failure" },
        /* The rung's DDL and its version stamp commit in ONE transaction, so a concurrency rollback left
           nothing applied and nothing stamped and re-entering re-attempts that same rung. */
        { "40001", "serialization failure" },
        { "40P01", "deadlock detected" },
        { "55P03", "lock not available" },
        { "55006", "object in use" },
        /* #4733: the store is full right now and stops being full by itself when other connections close: a
           restart storm, the previous instance's connections still closing, another application holding
           them. Alone in class 53; the other three states there need an operator. */
        { "53300", "too many connections" },
    };

    [Theory]
    [MemberData(nameof(RetryableStates))]
    public void RetryableSqlStates_AreRetryable(string sqlState, string why)
        => Assert.True(
            StartupFailureTriage.IsRetryable(new PostgresException(why, "FATAL", "FATAL", sqlState)),
            $"{sqlState} ({why}) must be retryable");

    public static TheoryData<string, string> TerminalStates => new()
    {
        /* A rung that cannot apply against this store — the case the old uniform behaviour was right about. */
        { "42601", "syntax error in the rung" },
        { "42P01", "the rung references a relation that does not exist" },
        { "42703", "the rung references a column that does not exist" },
        { "42501", "the login cannot create objects" },
        /* V62's exact shape: a CHECK the store's existing rows violate. Waiting does not change rows. */
        { "23514", "check constraint violated by existing rows" },
        { "23505", "unique violation" },
        { "28P01", "wrong password" },
        { "28000", "invalid authorization" },
        { "3D000", "the database does not exist" },
        { "55000", "datallowconn is false on this database" },
        /* Same class 57 as three retryable states, and both terminal — see the class-split test. */
        { "57014", "somebody else's statement_timeout cancelled the rung" },
        { "57P04", "the database was dropped" },
        /* Capacity findings an operator has to see now; two minutes clears none of them. The fourth state in
           class 53, 53300 too many connections, is retryable (#4733) and is in RetryableStates. */
        { "53100", "disk full" },
        { "53200", "out of memory" },
        { "53400", "configuration limit exceeded" },
        { "58030", "I/O error under the store" },
        { "58P01", "undefined file" },
        /* Deliberately absent from the class 08 allowlist. */
        { "08P01", "protocol violation — a defect that recurs identically" },
        { "08007", "transaction resolution unknown — worth saying out loud" },
        /* Not a state this code knows: default-deny. */
        { "XX999", "an unrecognised state" },
    };

    [Theory]
    [MemberData(nameof(TerminalStates))]
    public void TerminalSqlStates_AreTerminal(string sqlState, string why)
        => Assert.False(
            StartupFailureTriage.IsRetryable(new PostgresException(why, "ERROR", "ERROR", sqlState)),
            $"{sqlState} ({why}) must NOT be retried — retrying it replaces the one diagnostic line with warnings forever");

    /// <summary>
    /// The sharpest boundary in the classifier, and the reason it classifies on individual states rather
    /// than on the two-character class: class 57 (operator_intervention) holds three states that mean
    /// "not yet" and two that mean "no", and the cheap shortcut of matching <c>57</c> sweeps in both of
    /// the latter.
    /// </summary>
    [Fact]
    public void Class57IsSplitStateByState_NotSweptInByClass()
    {
        foreach (var retryable in new[] { "57P01", "57P02", "57P03" })
        {
            Assert.True(
                StartupFailureTriage.IsRetryable(new PostgresException("not yet", "FATAL", "FATAL", retryable)),
                $"{retryable} is the store going down or coming up");
        }

        foreach (var terminal in new[] { "57014", "57P04" })
        {
            Assert.False(
                StartupFailureTriage.IsRetryable(new PostgresException("no", "ERROR", "ERROR", terminal)),
                $"{terminal} shares class 57 with the three above and is still terminal");
        }
    }

    /// <summary>
    /// The server's verdict decides however deeply it sits. A single chain walk that returned on the first
    /// transport type it met would call this retryable, because the IOException is OUTSIDE the
    /// PostgresException — and a rung that can never apply would then be retried.
    /// </summary>
    [Fact]
    public void APostgresVerdictDecides_EvenWrappedInATransportFault()
    {
        var terminalUnderTransport = new NpgsqlException(
            "Exception while reading from stream",
            new IOException("transport", new PostgresException("relation does not exist", "ERROR", "ERROR", "42P01")));

        Assert.False(
            StartupFailureTriage.IsRetryable(terminalUnderTransport),
            "a 42P01 verdict wrapped in transport noise is still a rung that cannot apply");

        /* Positive control through the IDENTICAL wrapping, so the assertion above cannot be passing
           because the shape is unreachable or because IsRetryable rejects every nested exception. */
        var retryableUnderTransport = new NpgsqlException(
            "Exception while reading from stream",
            new IOException("transport", new PostgresException("not yet", "FATAL", "FATAL", "57P03")));

        Assert.True(
            StartupFailureTriage.IsRetryable(retryableUnderTransport),
            "control: the same nesting with a retryable state must be retryable");
    }

    /// <summary>
    /// The malformed-connection-string case. SqlClient/Npgsql reject a bad keyword while still PARSING,
    /// raising an ArgumentException that is neither an NpgsqlException nor a PostgresException — the exact
    /// exception that missed both fault-classification arms in #2213. Default-deny puts it on the terminal
    /// side without it having to be enumerated, which is the property being pinned.
    /// </summary>
    [Fact]
    public void AnExceptionThatIsNeitherNpgsqlNorTransport_IsTerminal()
    {
        Assert.False(StartupFailureTriage.IsRetryable(new ArgumentException("Keyword not supported: 'host'")));
        Assert.False(StartupFailureTriage.IsRetryable(new InvalidOperationException("nonsense")));
        Assert.False(StartupFailureTriage.IsRetryable(new ManagedStoreStartException("pg_ctl cannot load", mayPass: false)));
        Assert.False(StartupFailureTriage.IsRetryable(new System.ComponentModel.Win32Exception(5)), "access denied is an install to fix");
        Assert.True(StartupFailureTriage.IsRetryable(new System.ComponentModel.Win32Exception(32)), "#14080: a held exe is let go again");
        Assert.False(StartupFailureTriage.IsRetryable(null));
    }

    /// <summary>
    /// A bare NpgsqlException with nothing recognisable under it is still Npgsql saying the connection
    /// did not work, so it is retryable — the last arm of the classifier, and the one that carries the
    /// pre-#2935 lock-expiry spelling if Npgsql ever stops nesting the TimeoutException.
    /// </summary>
    [Fact]
    public void ABareNpgsqlException_IsRetryable()
        => Assert.True(StartupFailureTriage.IsRetryable(new NpgsqlException("connection went away")));

    /// <summary>
    /// Drift tripwire on the budget. Two minutes is derived in the constant's own remarks from
    /// <c>DarlingManagedPostgres.PgCtlWaitSeconds</c> = 60 below and
    /// <c>DarlingWorker.ColdStartSpreadSeconds</c> = 150 above; a change to either attempt count or delay
    /// that moves the total off two minutes has to come back through that derivation.
    /// </summary>
    [Fact]
    public void RetryBudget_IsTwoMinutes()
    {
        Assert.Equal(25, StartupFailureTriage.Attempts);
        Assert.Equal(5, (int)StartupFailureTriage.RetryDelay.TotalSeconds);
        Assert.Equal(120, (int)StartupFailureTriage.RetryBudget.TotalSeconds);

        Assert.True(
            StartupFailureTriage.RetryBudget.TotalSeconds >= 2 * 60,
            "must outlast the 60s this repo allows a PostgreSQL start (DarlingManagedPostgres.PgCtlWaitSeconds)");
        Assert.True(
            StartupFailureTriage.RetryBudget.TotalSeconds <= 150,
            "must stay inside DarlingWorker.ColdStartSpreadSeconds so even a spent budget lands in a normal cold start");

        /* The two caps must AGREE on the ordinary case, which is a failure that returns immediately: the
           pauses the attempt count allows have to fill the wall-clock budget rather than expire early
           (retrying for less than the derived two minutes) or overrun it (an attempt count that can never
           be reached, making the log line's "of 25" a number nothing counts to). */
        var pausesAllowed =
            (StartupFailureTriage.Attempts - 1) * StartupFailureTriage.RetryDelay.TotalSeconds;

        Assert.Equal(StartupFailureTriage.RetryBudget.TotalSeconds, pausesAllowed);
    }

    /// <summary>
    /// Every attempt opens a FRESH connection, because a connector that died on a transport failure cannot
    /// carry the next attempt — the same reason <c>DarlingManagedPostgres.OpenProbedMaintenanceConnectionAsync</c>
    /// retries the connect and its first query as one unit rather than just the open.
    ///
    /// <para>Asserted by OFFSET, not by occurrence count. Hoisting the open above the loop is a
    /// RELOCATION: it leaves every count in this file invariant (one loop, one open, one migrate call), so
    /// a count-based pin reports clean on the one edit that breaks the property.</para>
    /// </summary>
    [Fact]
    public void EveryAttemptOpensAFreshStoreConnection()
    {
        var source = ReadWorkerSource();

        var storeBudgetAt = source.IndexOf("var storeRetryBudget = System.Diagnostics.Stopwatch.StartNew();", StringComparison.Ordinal);
        Assert.True(storeBudgetAt > 0, "the store site's retry budget is gone");
        var loopAt = source.IndexOf("for (var attempt = 1; ; attempt++)", storeBudgetAt + 1, StringComparison.Ordinal);
        var openAt = source.IndexOf("await postgres.OpenConnectionAsync(StoreSessionNames.Startup, stoppingToken)", StringComparison.Ordinal);
        var migrateAt = source.IndexOf("await PgMigrations.MigrateAsync(migrateConnection, _logger, startRecorder, stoppingToken)", StringComparison.Ordinal);

        Assert.True(loopAt > 0, "the retry loop around the migrate is gone");
        Assert.True(openAt > 0, "the store connection open is gone");
        Assert.True(migrateAt > 0, "the migrate call is gone");

        Assert.True(loopAt < openAt, "the connection open must be INSIDE the retry loop, not hoisted above it");
        Assert.True(openAt < migrateAt, "the open still precedes the migrate within the loop body");
    }

    /// <summary>
    /// What makes re-entering the applier safe: a rung's DDL and its <c>darling_schema_version</c> stamp commit
    /// together. The rung here makes its own stamp fail, so its table must not survive. A table left behind
    /// without a stamp, or a stamp without its table, would be a store a retry can never repair.
    /// </summary>
    [Fact]
    public async Task TheApplierCommitsEachRungsDdlAndItsStampInOneTransaction()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "DARLING_TEST_PG is not set");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var ladder = new[]
        {
            new PgMigrations.Migration(1, "probe-atomic",
                "CREATE TABLE public.probe_atomic (id integer); "
                + "ALTER TABLE darling_schema_version ADD CONSTRAINT probe_no_stamp CHECK (version > 1);"),
        };
        await Assert.ThrowsAsync<PostgresException>(
            () => PgMigrations.ApplyLadderForTestsAsync(connection, null, ladder, 60, ct));

        await using var check = new NpgsqlCommand(
            "SELECT to_regclass('public.probe_atomic') IS NULL "
            + "AND NOT EXISTS (SELECT 1 FROM darling_schema_version WHERE version = 1)", connection);
        Assert.True((bool)(await check.ExecuteScalarAsync(ct))!);
    }

    /* ---- the file-I/O half: the config-load and bootstrap sites (#2936, widened) ---- */

    /// <summary>
    /// A sharing violation on a file another process is mid-write. This is the config-load site's whole
    /// reason for existing: <c>DarlingConfig.Load</c> is <c>File.Exists</c> then <c>File.ReadAllText</c>,
    /// and an installer, the Viewer's Settings save or a config-management tool holding
    /// <c>darling.json</c> open for a moment used to end collection for the process lifetime.
    /// </summary>
    [Fact]
    public void AFileSharingViolation_IsRetryable()
        => Assert.True(StartupFailureTriage.IsRetryable(
            new IOException("The process cannot access the file 'darling.json' because it is being used by another process.")));

    /// <summary>
    /// The carve-out, and the reason it is not optional. <see cref="FileNotFoundException"/> and
    /// <see cref="DirectoryNotFoundException"/> BOTH derive from <see cref="IOException"/>, so the
    /// transport arm would sweep them in — and <c>DarlingConfig.Load</c> throws
    /// <see cref="FileNotFoundException"/> for a config that is not there, which on a first install is the
    /// likeliest way it ever fails. Retried, the operator would get warnings for two minutes and then the
    /// line naming the missing path, instead of the line immediately.
    /// </summary>
    [Fact]
    public void TheNotFoundSubtypes_AreTerminal_DespiteBeingIOExceptions()
    {
        Assert.True(typeof(IOException).IsAssignableFrom(typeof(FileNotFoundException)),
            "control: FileNotFoundException must really be an IOException, or this carve-out guards nothing");
        Assert.True(typeof(IOException).IsAssignableFrom(typeof(DirectoryNotFoundException)),
            "control: DirectoryNotFoundException must really be an IOException");

        Assert.False(
            StartupFailureTriage.IsRetryable(new FileNotFoundException("Configuration file not found: darling.json", "darling.json")),
            "a config that is not there does not appear by waiting");
        Assert.False(
            StartupFailureTriage.IsRetryable(new DirectoryNotFoundException("install directory missing")),
            "a missing directory does not appear by waiting");

        /* Nested too, since Load() resolves env:/file: references and can wrap. */
        Assert.False(StartupFailureTriage.IsRetryable(
            new InvalidOperationException("resolving postgres.connectionString", new FileNotFoundException("secret file missing"))));

        /* Positive control through the IDENTICAL wrapping, so the three assertions above cannot be
           passing because IsRetryable rejects everything file-shaped or everything nested. */
        Assert.True(StartupFailureTriage.IsRetryable(
            new InvalidOperationException("resolving postgres.connectionString", new IOException("file is locked"))));
    }

    /// <summary>
    /// A malformed config is terminal. <see cref="System.Text.Json.JsonException"/> and
    /// <c>InvalidDataException</c> are not <see cref="IOException"/>s, so default-deny already covers them
    /// — pinned because that is a property of the type hierarchy rather than of anything written here,
    /// and a future carve-out could break it without touching the classifier.
    /// </summary>
    [Fact]
    public void AMalformedConfig_IsTerminal()
    {
        Assert.False(StartupFailureTriage.IsRetryable(new System.Text.Json.JsonException("bad token at line 4")));
        Assert.False(StartupFailureTriage.IsRetryable(new InvalidDataException("Configuration file parsed to null.")));
    }

    /// <summary>
    /// A config this account cannot read is terminal, asserted in the shape the runtime ACTUALLY raises.
    ///
    /// <para><b>This is the fixture that hid a real bug.</b> The first version of this test constructed a
    /// bare <see cref="UnauthorizedAccessException"/>, which is terminal for a trivial reason — it matches
    /// no arm — and so it passed while the classifier was wrong. On Unix .NET raises that exception
    /// WRAPPING an <c>IOException("Permission denied")</c>, measured against a <c>chmod 000</c> file and
    /// against a directory in place of the config, and the transport pass therefore called an ACL problem
    /// transient. Both shapes are asserted now, and the wrapped one is the one that matters.</para>
    /// </summary>
    [Fact]
    public void AnUnreadableConfig_IsTerminal_InTheShapeTheRuntimeActuallyRaises()
    {
        /* The bare shape: terminal, but for a reason that proves nothing on its own. */
        Assert.False(StartupFailureTriage.IsRetryable(new UnauthorizedAccessException("Access to the path is denied.")));

        /* The REAL shape, measured: chmod 000 and a directory-as-config both produce this. */
        Assert.False(
            StartupFailureTriage.IsRetryable(new UnauthorizedAccessException(
                "Access to the path '/etc/darling.json' is denied.",
                new IOException("Permission denied"))),
            "an ACL problem wrapping an IOException must not be read as a transient file lock");

        /* Positive control through the identical wrapping: swap only the OUTER type for one that is not
           carved out, and the same inner IOException must make it retryable. Without this, the assertion
           above could be passing because any nested IOException is rejected. */
        Assert.True(
            StartupFailureTriage.IsRetryable(new InvalidOperationException(
                "reading darling.json", new IOException("Resource temporarily unavailable"))),
            "control: the same inner IOException under a non-carved-out outer type is retryable");
    }

    /// <summary>
    /// All THREE collection-blocking startup steps are triaged, and they all call the SAME predicate.
    ///
    /// <para>The point is the shared classifier. Three sites each classifying for themselves is three
    /// places for the boundary to drift, and the one genuine per-site difference — the not-found carve-out
    /// — is expressed as a type check inside <see cref="StartupFailureTriage.IsRetryable"/> rather than as a
    /// second predicate. So this asserts each site is present, bounded both ways, and delegates.</para>
    /// </summary>
    [Theory]
    [InlineData("configRetryBudget", "Cannot load configuration yet")]
    [InlineData("bootstrapRetryBudget", "Managed Postgres bootstrap failed, retrying")]
    [InlineData("storeRetryBudget", "Cannot reach or migrate the Postgres store yet")]
    public void EveryTriagedStartupSiteSharesTheOneClassifierAndBothCaps(string budgetVariable, string warningOpening)
    {
        var site = ExtractRetrySite(ReadWorkerSource(), budgetVariable);

        Assert.Contains("attempt < StartupFailureTriage.Attempts", site, StringComparison.Ordinal);
        Assert.Contains(budgetVariable + ".Elapsed < StartupFailureTriage.RetryBudget", site, StringComparison.Ordinal);
        Assert.Contains("StartupFailureTriage.IsRetryable(ex)", site, StringComparison.Ordinal);
        Assert.Contains(warningOpening, site, StringComparison.Ordinal);

        /* Negative control through the identical slice, so "the phrase is absent" below cannot be the
           slice having come back empty or misaligned. */
        Assert.DoesNotContain("PLANTED-PHRASE-THAT-IS-NOT-THERE", site, StringComparison.Ordinal);

        /* Each site's warning template names each thing once, for the same LogValuesFormatter reason the
           store site's own pin documents at length. */
        var warning = ExtractRetryWarning(ReadWorkerSource(), budgetVariable);
        var template = string.Concat(
            Regex.Matches(warning, "\"(?<text>[^\"]*)\"").Select(m => m.Groups["text"].Value));
        var placeholders = Regex.Matches(template, "\\{(?<name>[A-Za-z][A-Za-z0-9]*)\\}")
            .Select(m => m.Groups["name"].Value)
            .ToList();

        Assert.Equal(new[] { "Message", "Attempt", "Total", "Delay" }, placeholders);
    }

    /// <summary>
    /// The two new sites keep their terminal arms exactly as they were, so everything the classifier
    /// declines still lands on the same critical line and the same stand-down.
    /// </summary>
    [Theory]
    [InlineData("_logger.LogCritical(ex, \"Cannot load configuration: {Message}\", ex.Message);")]
    [InlineData("_logger.LogCritical(ex, \"Managed Postgres bootstrap failed: {Message}\", ex.Message);")]
    public void TheNewSitesTerminalArmsStillLogCriticalAndStandDown(string criticalLine)
    {
        var terminalArm = Slice(ReadWorkerSource(), criticalLine, "}");

        Assert.Contains("return;", terminalArm, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4508: within the fast budget, a retryable failure gets <see cref="StartupRetryDecision.RetryFast"/>
    /// at <see cref="StartupFailureTriage.RetryDelay"/> — the decision the loop's own inline filter used to
    /// make without a name.
    /// </summary>
    [Fact]
    public void NextAction_WithinBudget_IsRetryFast()
    {
        var next = StartupFailureTriage.NextAction(
            attempt: 1, elapsed: TimeSpan.FromSeconds(1), new NpgsqlException("connection went away"));

        Assert.Equal(StartupRetryDecision.RetryFast, next.Decision);
        Assert.Equal(StartupFailureTriage.RetryDelay, next.Delay);
    }

    /// <summary>
    /// #4508, the defect itself. Before this PR the loop had no arm for "fast budget spent, still
    /// retryable" — it fell through to the terminal catch, stood down, and never collected again. This is
    /// the pin RED against dev: <see cref="StartupFailureTriage.NextAction"/> and
    /// <see cref="StartupRetryDecision.RetrySustained"/> do not exist on dev at all, so this is a compile
    /// failure there rather than a runtime assertion failure — see the PR body for the RED transcript.
    /// </summary>
    [Fact]
    public void NextAction_BudgetSpentButStillRetryable_IsRetrySustained()
    {
        var next = StartupFailureTriage.NextAction(
            attempt: StartupFailureTriage.Attempts,
            elapsed: StartupFailureTriage.RetryBudget,
            new NpgsqlException("connection went away"));

        Assert.Equal(StartupRetryDecision.RetrySustained, next.Decision);
        Assert.Equal(StartupFailureTriage.SustainedRetryDelay, next.Delay);

        /* Either cap alone reaching its edge is enough — not just both together. */
        var attemptCapOnly = StartupFailureTriage.NextAction(
            attempt: StartupFailureTriage.Attempts,
            elapsed: TimeSpan.FromSeconds(1),
            new NpgsqlException("connection went away"));
        Assert.Equal(StartupRetryDecision.RetrySustained, attemptCapOnly.Decision);

        var wallClockCapOnly = StartupFailureTriage.NextAction(
            attempt: 2,
            elapsed: StartupFailureTriage.RetryBudget,
            new NpgsqlException("connection went away"));
        Assert.Equal(StartupRetryDecision.RetrySustained, wallClockCapOnly.Decision);
    }

    /// <summary>
    /// #4508: a non-retryable failure is <see cref="StartupRetryDecision.Stop"/> at ANY attempt and ANY
    /// elapsed time — including attempt 1, before either cap has moved at all. The budget running out
    /// changes nothing about a rung that can never apply; #4508 must not blur that boundary while fixing
    /// the retryable side of it.
    /// </summary>
    [Theory]
    [InlineData(1, 0)]
    [InlineData(25, 120)]
    public void NextAction_NonRetryableFailure_IsAlwaysStop(int attempt, int elapsedSeconds)
    {
        var terminal = new PostgresException("relation does not exist", "ERROR", "ERROR", "42P01");

        var next = StartupFailureTriage.NextAction(attempt, TimeSpan.FromSeconds(elapsedSeconds), terminal);

        Assert.Equal(StartupRetryDecision.Stop, next.Decision);
        Assert.Equal(TimeSpan.Zero, next.Delay);
    }

    /// <summary>
    /// #4733: a store at its connection limit when the service starts (<c>53300</c>, "sorry, too many
    /// clients already") is retried, not stood down on. It clears by itself when other connections close,
    /// and the old rule stopped collection until somebody restarted the service. Driven through the same
    /// decision the three startup loops make, at the first attempt and inside the fast budget, so the
    /// assertion is on what the loop would do and not on a predicate nobody calls.
    /// </summary>
    [Fact]
    public void NextAction_TooManyConnectionsAtStart_IsRetryFast()
    {
        var full = new PostgresException("sorry, too many clients already", "FATAL", "FATAL", "53300");

        var next = StartupFailureTriage.NextAction(attempt: 1, elapsed: TimeSpan.Zero, full);

        Assert.Equal(StartupRetryDecision.RetryFast, next.Decision);
        Assert.Equal(StartupFailureTriage.RetryDelay, next.Delay);
    }

    /// <summary>
    /// #4733: a store that stays full past the fast budget keeps being retried on the sustained delay, the
    /// same pacing every other retryable failure gets, instead of falling through to the terminal arm.
    /// </summary>
    [Fact]
    public void NextAction_TooManyConnectionsPastTheFastBudget_IsRetrySustained()
    {
        var full = new PostgresException("sorry, too many clients already", "FATAL", "FATAL", "53300");

        var next = StartupFailureTriage.NextAction(
            attempt: StartupFailureTriage.Attempts, elapsed: StartupFailureTriage.RetryBudget, full);

        Assert.Equal(StartupRetryDecision.RetrySustained, next.Decision);
        Assert.Equal(StartupFailureTriage.SustainedRetryDelay, next.Delay);
    }

    /// <summary>
    /// #4733: the other three states in class 53 still stop at the first attempt and after the budget. A
    /// full disk, an exhausted memory limit and a configuration limit do not clear themselves, so retrying
    /// them would trade the one diagnostic line for warnings on a cadence. This is the boundary the 53300
    /// change must not blur: it is one state, not the class.
    /// </summary>
    [Theory]
    [InlineData("53100", "could not extend file: No space left on device", 1, 0)]
    [InlineData("53100", "could not extend file: No space left on device", 25, 120)]
    [InlineData("53200", "out of memory", 1, 0)]
    [InlineData("53200", "out of memory", 25, 120)]
    [InlineData("53400", "configuration limit exceeded", 1, 0)]
    [InlineData("53400", "configuration limit exceeded", 25, 120)]
    public void NextAction_TheOtherClass53States_StillStop(string sqlState, string why, int attempt, int elapsedSeconds)
    {
        var terminal = new PostgresException(why, "ERROR", "ERROR", sqlState);

        var next = StartupFailureTriage.NextAction(attempt, TimeSpan.FromSeconds(elapsedSeconds), terminal);

        Assert.Equal(StartupRetryDecision.Stop, next.Decision);
        Assert.Equal(TimeSpan.Zero, next.Delay);
    }

    /// <summary>
    /// #4508: the sustained arm still publishes <see cref="CollectorRuntimeState.CollectorPhase.Retrying"/>,
    /// not <see cref="CollectorRuntimeState.CollectorPhase.Stopped"/> — the published state has to keep
    /// saying "retrying" for as long as the loop keeps retrying, or <c>/api/ping</c> would report the
    /// service stopped while it is, in fact, still trying every minute.
    /// </summary>
    [Fact]
    public void TheStoreSustainedRetryArm_PublishesRetryingNotStopped()
    {
        var sustainedArm = ExtractSustainedRetrySite(ReadWorkerSource(), "storeRetryBudget");

        Assert.Contains("_collectorState.PublishRetrying(", sustainedArm, StringComparison.Ordinal);
        Assert.DoesNotContain("_collectorState.PublishStopped(", sustainedArm, StringComparison.Ordinal);
        Assert.DoesNotContain("return;", sustainedArm, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4508: the config-load sustained arm still publishes Retrying, never Stopped, and still routes its
    /// delay through <see cref="StartupFailureTriage.NextAction"/> rather than falling into the terminal
    /// catch that stands collection down for the life of the process.
    /// </summary>
    [Fact]
    public void TheConfigSustainedRetryArm_PublishesRetryingNotStopped()
    {
        var sustainedArm = ExtractSustainedRetrySite(ReadWorkerSource(), "configRetryBudget");

        Assert.Contains("_collectorState.PublishRetrying(", sustainedArm, StringComparison.Ordinal);
        Assert.DoesNotContain("_collectorState.PublishStopped(", sustainedArm, StringComparison.Ordinal);
        Assert.DoesNotContain("return;", sustainedArm, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4508: the bootstrap sustained arm still publishes Retrying, never Stopped, and still routes its
    /// delay through <see cref="StartupFailureTriage.NextAction"/> rather than the terminal catch that
    /// stands collection down for the life of the process.
    /// </summary>
    [Fact]
    public void TheBootstrapSustainedRetryArm_PublishesRetryingNotStopped()
    {
        var sustainedArm = ExtractSustainedRetrySite(ReadWorkerSource(), "bootstrapRetryBudget");

        Assert.Contains("_collectorState.PublishRetrying(", sustainedArm, StringComparison.Ordinal);
        Assert.DoesNotContain("_collectorState.PublishStopped(", sustainedArm, StringComparison.Ordinal);
        Assert.DoesNotContain("return;", sustainedArm, StringComparison.Ordinal);
    }

    /// <summary>
    /// The retry site whose wall-clock budget is <paramref name="budgetVariable"/>, from its
    /// <c>Stopwatch.StartNew()</c> through its <c>Task.Delay</c>.
    ///
    /// <para><b>Keyed on the budget variable because the three sites are otherwise IDENTICAL in shape.</b>
    /// The obvious anchor — the <c>catch ... when (ex is not OperationCanceledException &amp;&amp; attempt &lt;</c>
    /// line — now matches all three at the same indentation, and <see cref="Slice"/> takes the FIRST match,
    /// so every store-site pin in this file would have silently retargeted the config site when the second
    /// site landed and gone on passing, because the arms are deliberately the same shape. The three
    /// variables are named so that none is a substring of another
    /// (<c>storeRetryBudget</c> / <c>configRetryBudget</c> / <c>bootstrapRetryBudget</c>).</para>
    /// </summary>
    private static string ExtractRetrySite(string workerSource, string budgetVariable)
        => Slice(
            workerSource,
            "var " + budgetVariable + " = System.Diagnostics.Stopwatch.StartNew();",
            "await Task.Delay(StartupFailureTriage.RetryDelay, stoppingToken);");

    /// <summary>
    /// The sustained retry arm at the site whose wall-clock budget is <paramref name="budgetVariable"/>.
    ///
    /// <para>Anchored on the site's own <c>StartupFailureTriage.NextAction(attempt, &lt;budgetVariable&gt;.Elapsed, ex)</c>
    /// line rather than the shared <c>catch (Exception ex) when (ex is not OperationCanceledException &amp;&amp;
    /// StartupFailureTriage.IsRetryable(ex))</c> filter: all three sustained arms now share that filter
    /// verbatim at the same indentation, so a first-match <see cref="Slice"/> on the filter alone always
    /// takes the config site, whichever site the test is meant to read.</para>
    /// </summary>
    private static string ExtractSustainedRetrySite(string workerSource, string budgetVariable)
        => Slice(
            workerSource,
            "StartupFailureTriage.NextAction(attempt, " + budgetVariable + ".Elapsed, ex)",
            "await Task.Delay(next.Delay, stoppingToken);");

    /// <summary>
    /// Just the retry warning's <c>LogWarning</c> call within a site.
    ///
    /// <para>Narrower than <see cref="ExtractRetrySite"/> on purpose: that slice opens at the site's
    /// <c>Stopwatch.StartNew()</c>, which is ABOVE the <c>try</c>, so it also contains the SUCCESS log
    /// line — <c>{Version}</c>/<c>{Applied}</c> at the store site, <c>{Path}</c>/<c>{ServerCount}</c> at
    /// the config site. A placeholder census over the whole site therefore counts template holes that
    /// belong to a different message, which is what this exists to avoid.</para>
    /// </summary>
    private static string ExtractRetryWarning(string workerSource, string budgetVariable)
        => Slice(
            ExtractRetrySite(workerSource, budgetVariable),
            "_logger.LogWarning(",
            "await Task.Delay(");

    /// <summary>
    /// Substring from <paramref name="start"/> through the first <paramref name="end"/> after it, failing
    /// loudly when either anchor has moved. A slice that silently came back empty makes every
    /// <c>DoesNotContain</c> over it pass, so the anchors are asserted before the slice is used.
    /// </summary>
    private static string Slice(string source, string start, string end)
    {
        var from = source.IndexOf(start, StringComparison.Ordinal);
        Assert.True(from >= 0, $"anchor not found, this pin is reading nothing: {start}");

        var to = source.IndexOf(end, from + start.Length, StringComparison.Ordinal);
        Assert.True(to > from, $"closing anchor not found after the opening one: {end}");

        var slice = source[from..(to + end.Length)];
        Assert.False(string.IsNullOrWhiteSpace(slice), "empty slice");
        return slice;
    }

    private static string ReadWorkerSource()
        => ReadRepoFileLf("Darling/PerformanceMonitor.Darling.Service/DarlingWorker.cs");
}
