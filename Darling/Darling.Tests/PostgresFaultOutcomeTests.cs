/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.RegularExpressions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins how a PostgreSQL fault becomes a collection_log outcome. The point of the mapping is that a
/// PERSISTENT, operator-actionable condition must not log ERROR every cycle forever — and that the ones
/// which genuinely are errors still do.
/// </summary>
[Trait("Stage", "Guard")]
public class PostgresFaultOutcomeTests
{
    /// <summary>
    /// PostgresException's public constructor takes the fields the classifier reads. SqlState is the only
    /// one that decides anything; the message text just has to survive into the explanation.
    /// </summary>
    private static PostgresException Pg(string sqlState, string message = "boom")
        => new(message, "ERROR", "ERROR", sqlState);

    /* A collector that does NOT opt into the lock-timeout yield, so 55P03 stays an error for it. */
    private const string PlainCollector = "pg_wait_stats";

    /* The runtime the planted-byte sentence reads. Its storage name is never cached by any test, so the
       sentence takes its UTF8 branch here whatever the statics collection is doing in parallel. */
    private static readonly ServerRuntime FaultRuntime =
        PgReadBinaryFileCapabilityTests.Runtime("fault-outcome-tests", connectedDatabase: "appdb");

    /* The 42P01 the companion arm is written for, spelled once because #3830's pins assert whole
       sentences and the message is the first clause of every one of them. */
    private const string CompanionMissingMessage = "relation \"public.pg_stat_statements_info\" does not exist";

    /* The two origins whose sentences the pins in this class read. Constructed rather than classified,
       because these pins ask what a given origin RENDERS - what a given fault classifies AS is
       PostgresCancelOriginTests' question, and running the classifier here would make a rendering pin fail
       for a classification reason. */
    private static readonly CollectorFaultCancelOrigin OurDeadline =
        new(PostgresCancelSource.OurCommandDeadline, null);

    private static readonly CollectorFaultCancelOrigin TargetDeadline =
        new(PostgresCancelSource.TargetStatementTimeout, "canceling statement due to statement timeout");

    [Fact]
    public void PermissionDeniedIsRecordedAsPermissionsAndNamesTheRoleThatFixesIt()
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg("42501"), PlainCollector);

        Assert.Equal("PERMISSIONS", status);
        Assert.Contains("pg_monitor", explanation, StringComparison.Ordinal);
        Assert.Contains("42501", explanation, StringComparison.Ordinal);

        /* #3240 must not widen: a genuine grant refusal on a collector that DECLARES an extension is
           still a grant refusal — the declaration routes only the missing-OBJECT fault. */
        Assert.Equal("PERMISSIONS", DarlingWorker.PostgresFaultOutcome(Pg("42501"), "pg_buffer_usage").Status);

        /* And the general sentence stays general: pg_monitor genuinely covers this collector, and the
           #3239 log-reader EXECUTE grant named here would send an operator widening a role for nothing. */
        Assert.DoesNotContain("pg_read_server_files", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3239 and #9723: the two self-hosted log readers are the exception to the general pg_monitor
    /// sentence. Reading the log with pg_read_file needs an explicit EXECUTE grant, because the function's
    /// ACL is postgres=X/postgres and pg_monitor does not carry it. That grant alone reads any file under
    /// the data directory or an absolute log_directory, so the hint does not ask for the pg_read_server_files role.
    /// The EXECUTE grant is a per-database catalog fact, so the hint names the database the way #2638's
    /// extension sentence does: measured on the 20260910 dogfood soak, the grant issued in the wrong
    /// database leaves a failure identical to no grant at all.
    /// </summary>
    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_plan_capture")]
    public void ALogReaderDenialNamesTheExecuteGrantsAndTheDatabaseItMustBeIssuedIn(string collectorName)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42501", "permission denied for function pg_read_file"), collectorName, "appdb");

        /* Still the non-fatal-degradation bucket — #3239 changes the sentence, not the classification. */
        Assert.Equal("PERMISSIONS", status);

        /* The grant, with the exact signature the collectors call spelled out so the fix is paste-able, and no
           ask for the pg_read_server_files role, which the read does not need (#9723). The text may say the
           role is not needed, so the assert is on the ask, not on the name. */
        Assert.Contains(
            "GRANT EXECUTE ON FUNCTION pg_read_file(text, bigint, bigint)", explanation, StringComparison.Ordinal);
        Assert.Contains("pg_read_server_files is not needed", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_read_server_files role", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("BOTH", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_read_file(text), ", explanation, StringComparison.Ordinal);

        /* The per-database nuance, with the database named. */
        Assert.Contains("database 'appdb'", explanation, StringComparison.Ordinal);
        Assert.Contains("DIFFERENT database on the same cluster", explanation, StringComparison.Ordinal);

        /* And it must not repeat the sentence this fixes. */
        Assert.DoesNotContain("covers every collector", explanation, StringComparison.Ordinal);

        /* #4046: whoever is granting pg_read_file for the first time is told to grant the binary twin in
           the same breath, so a fresh setup never has to discover the 22021 byte the hard way. */
        Assert.Contains(
            "GRANT EXECUTE ON FUNCTION pg_read_binary_file(text, bigint, bigint)", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #9723: PostgreSQL refuses a relative path that leads out of the data directory, such as a log_directory of
    /// '../pglog', to any role without pg_read_server_files, with this 42501. No EXECUTE grant answers it, so the hint
    /// names the setting and the two fixes instead of sending the operator after grants the login may already hold.
    /// </summary>
    [Theory]
    [InlineData("pg_deadlocks", "path must be in or below the data directory")]
    [InlineData("pg_plan_capture", "path must be in or below the data directory")]
    [InlineData("pg_deadlocks", "path must be in or below the current directory")]
    [InlineData("pg_plan_capture", "path must be in or below the current directory")]
    public void ARelativeLogDirectoryOutsideTheDataDirectory_NamesTheSetting_NotTheExecuteGrant(string collectorName, string refusal)
    {
        /* PostgreSQL 16 says "data directory" and PostgreSQL 13 says "current directory", both measured. */
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg("42501", refusal), collectorName, "appdb");

        Assert.Equal("PERMISSIONS", status);
        Assert.Contains("log_directory is a relative path that leads out of the data directory", explanation, StringComparison.Ordinal);
        Assert.Contains("Set log_directory to an absolute path", explanation, StringComparison.Ordinal);
        Assert.Contains("grant pg_read_server_files", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_read_server_files is not needed", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3410, the half #3414 left open. The classifier has always told 42501 and 58P01 apart —
    /// Permissions versus Unclassified — and nothing the operator reads showed the difference: both
    /// rendered as a failed collector, so the natural first move was the grant chase, right for one and a
    /// dead end for the other. A 58P01 on a log reader now records the same non-fatal skip the 42501 does,
    /// with the OTHER half of the advice: the path the server itself named, where it resolves, and an
    /// explicit refusal to send anyone after a grant.
    /// </summary>
    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_plan_capture")]
    public void ALogReaderMissingFileNamesThePathAndRefusesTheGrantChase(string collectorName)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("58P01", "could not open file \"/pglogs/postgresql-Mon.log\" for reading: No such file or directory"),
            collectorName, "appdb");

        /* The same non-fatal bucket the 42501 uses — a persistent, operator-actionable state must not log
           ERROR every cycle forever — so the MESSAGE is where the two diverge, which is the point. */
        Assert.Equal("PERMISSIONS", status);

        /* What was looked for: the server's own message text survives verbatim, path and all. */
        Assert.Contains("/pglogs/postgresql-Mon.log", explanation, StringComparison.Ordinal);
        Assert.Contains("58P01", explanation, StringComparison.Ordinal);

        /* Where the path came from and where it resolves — the two facts an operator needs to check it. */
        Assert.Contains("log_directory", explanation, StringComparison.Ordinal);
        Assert.Contains("MONITORED server's filesystem", explanation, StringComparison.Ordinal);

        /* And it must NOT restate 42501's advice, which is this fault's dead end. */
        Assert.Contains("not a missing grant", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_read_server_files", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("GRANT EXECUTE", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The discrimination itself, asserted as a pair: the reporter's complaint was that the two SQLSTATEs
    /// read the SAME, so one fact holds both renderings side by side and requires each to carry its own
    /// advice and not the other's. Either sentence drifting toward the other reds here rather than in the
    /// field.
    /// </summary>
    [Fact]
    public void TheTwoLogReadFaults_RenderDifferentAdvice()
    {
        var denial = DarlingWorker.PostgresFaultOutcome(
            Pg("42501", "permission denied for function pg_read_file"), "pg_deadlocks", "appdb").Explanation;
        var missing = DarlingWorker.PostgresFaultOutcome(
            Pg("58P01", "could not open file \"/pglogs/x.log\" for reading: No such file or directory"),
            "pg_deadlocks", "appdb").Explanation;

        /* The denial sends the operator to the EXECUTE grant; the missing file must not. */
        Assert.Contains("GRANT EXECUTE ON FUNCTION pg_read_file(text, bigint, bigint)", denial, StringComparison.Ordinal);
        Assert.DoesNotContain("GRANT EXECUTE", missing, StringComparison.Ordinal);

        /* The missing file names what was looked for; the denial has no path to name. */
        Assert.Contains("/pglogs/x.log", missing, StringComparison.Ordinal);
        Assert.DoesNotContain("/pglogs/x.log", denial, StringComparison.Ordinal);
    }

    /// <summary>
    /// The arm must not widen: a 58P01 from any collector that is not one of the two log readers is a
    /// genuinely unexpected fault — there is no listing-then-reading shape to explain it — and stays on
    /// the loud default, exactly as the classifier's Unclassified answer intends.
    /// </summary>
    [Fact]
    public void AMissingFileOnAnyOtherCollectorStaysLoud()
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("58P01", "could not open file \"pg_wal/0000000100000000000000A1\": No such file or directory"),
            PlainCollector);

        Assert.Equal("ERROR", status);
        Assert.Contains("could not open file", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4046 part 1c (#4051 review M1): a 22021 on a log-tail reader gets no PostgresFaultOutcome arm. It
    /// declines with ERROR, so the general handler records it and the blinding counts as an error there.
    /// </summary>
    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_plan_capture")]
    [InlineData("pg_log_events")]
    public void ALogReader22021KeepsErrorForTheGeneralHandler(string collectorName)
    {
        var (status, _) = DarlingWorker.PostgresFaultOutcome(
            Pg("22021", "invalid byte sequence for encoding \"UTF8\": 0xff"), collectorName, "appdb");

        Assert.Equal("ERROR", status);
    }

    /// <summary>
    /// The sentence the general handler records for that 22021: the SQLSTATE, the mechanism (pg_read_file
    /// validates text against the database encoding before this process sees a row), and the exact grant that
    /// switches the collector to the binary route on its own.
    /// </summary>
    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_plan_capture")]
    [InlineData("pg_log_events")]
    public void ALogReader22021NamesThePlantedByteAndTheBinaryGrant(string collectorName)
    {
        var explanation = DarlingWorker.LogTailUndecodableByteExplanation(
            Pg("22021", "invalid byte sequence for encoding \"UTF8\": 0xff"), collectorName, FaultRuntime);

        Assert.NotNull(explanation);
        Assert.Contains("22021", explanation, StringComparison.Ordinal);
        Assert.Contains("not valid UTF-8", explanation, StringComparison.Ordinal);
        Assert.Contains(
            "EXECUTE ON FUNCTION pg_read_binary_file(text, bigint, bigint)", explanation, StringComparison.Ordinal);
        Assert.Contains("database 'appdb'", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4051 round-2 review, L-1 (#4062 changed the sentence's own reasoning, not this pin): a 22P05 is a
    /// WIN1252 byte with no UTF-8 equivalent, on a database whose encoding this collector does not map. The
    /// sentence says that the grant does not help there, with no issue reference in the served text.
    /// </summary>
    [Fact]
    public void ALogReader22P05SaysTheGrantDoesNotHelp()
    {
        var explanation = DarlingWorker.LogTailUndecodableByteExplanation(
            Pg("22P05", "character with byte sequence 0x81 in encoding WIN1252 has no equivalent in encoding UTF8"),
            "pg_log_events", FaultRuntime);

        Assert.NotNull(explanation);
        Assert.Contains("22P05", explanation, StringComparison.Ordinal);
        Assert.Contains("does not help", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("#4062", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("Grant EXECUTE", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The sentence must not widen: a 22021 on a collector that is not one of the three log-tail readers, any
    /// other SQLSTATE on one that is, and a fault that is not a PostgresException all keep the general
    /// handler's own message.
    /// </summary>
    [Fact]
    public void TheUndecodableByteSentenceIsForALogReadersPlantedByteFaultsOnly()
    {
        Assert.Null(DarlingWorker.LogTailUndecodableByteExplanation(
            Pg("22021", "invalid byte sequence for encoding \"UTF8\": 0xff"), PlainCollector, FaultRuntime));
        Assert.Null(DarlingWorker.LogTailUndecodableByteExplanation(
            Pg("58P01", "could not open file"), "pg_log_events", FaultRuntime));
        Assert.Null(DarlingWorker.LogTailUndecodableByteExplanation(
            new InvalidOperationException("not a server fault"), "pg_log_events", FaultRuntime));
    }

    /// <summary>
    /// #4051 review L3: a 22021 proven to come from a write to the STORE is not about the target's log, so it
    /// keeps the general handler's own message (#3111's rule).
    /// </summary>
    [Fact]
    public void AStoreWrites22021KeepsTheGeneralMessage()
    {
        var fault = Pg("22021", "invalid byte sequence for encoding \"UTF8\": 0x00");
        CollectorFaultCopyPhase.Stamp(fault, StoreCopyPhase.Data);

        Assert.Null(DarlingWorker.LogTailUndecodableByteExplanation(fault, "pg_log_events", FaultRuntime));
    }

    /// <summary>
    /// The arm must not widen: a 22021 on any collector that is not one of the three log-tail readers has no
    /// listing-then-reading shape to explain it, and stays on the loud default exactly as the classifier's
    /// Unclassified answer intends — the same discipline <see cref="AMissingFileOnAnyOtherCollectorStaysLoud"/>
    /// pins for 58P01.
    /// </summary>
    [Fact]
    public void A22021OnAnyOtherCollectorStaysLoud()
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("22021", "invalid byte sequence for encoding \"UTF8\": 0xff"), PlainCollector);

        Assert.Equal("ERROR", status);
        Assert.Contains("invalid byte sequence", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_read_binary_file", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// An unknown connected database degrades to a phrase rather than inventing a name — the same rule
    /// the ObjectMissing arm's WhereToCreateIt follows.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void ALogReaderDenialFallsBackWhenTheDatabaseIsUnknown(string? connectedDatabase)
    {
        var (_, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42501"), "pg_deadlocks", connectedDatabase);

        Assert.Contains("the database this collector connects to", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("''", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The UNDECLARED arm: a missing object on a collector that declares no extension dependency keeps
    /// the original degradation — quiet, PERMISSIONS, and saying plainly that it is not a grant problem.
    /// This is the version-gated-relation shape and the extension-nothing-declares shape, where the code
    /// cannot name the absent thing and the generic sentence is the honest one.
    /// </summary>
    [Theory]
    [InlineData("42P01")]
    [InlineData("42883")]
    public void AMissingObjectDegradesQuietlyAndSaysItIsNotAGrant(string sqlState)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg(sqlState), PlainCollector);

        Assert.Equal("PERMISSIONS", status);
        Assert.Contains("NOT a missing grant", explanation, StringComparison.Ordinal);
        Assert.Contains("CREATE EXTENSION", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3240, the case that issue is about. A missing object on a collector that DECLARES the extension
    /// it reads (<see cref="ICollectorSchemaInfo.RequiredPgExtensions"/>, #3191) is not ambiguous: the
    /// absent thing is that extension, so the run records EXTENSION_MISSING — never PERMISSIONS, whose
    /// health band hints at pg_monitor — and the sentence names the extension and the CREATE EXTENSION
    /// that fixes it. Pinned per named source: these are the collectors a stock self-hosted PostgreSQL
    /// without optional extensions fails every cycle (pg_index_bloat left the set when #3235 removed its
    /// pgstattuple dependency — see the regression pin below).
    /// </summary>
    [Theory]
    [InlineData("pg_buffer_usage", "pg_buffercache", "42P01")]
    [InlineData("pg_kernel_stats", "pg_stat_kcache", "42883")]
    [InlineData("pg_predicate_stats", "pg_qualstats", "42883")]
    [InlineData("pg_statement_stats", "pg_stat_statements", "42P01")]
    [InlineData("pg_wait_sampling", "pg_wait_sampling", "42P01")]
    public void ADeclaredExtensionsAbsence_RecordsExtensionMissing_AndNamesTheExtension(
        string collectorName, string extensionName, string sqlState)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg(sqlState), collectorName);

        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        Assert.Equal("EXTENSION_MISSING", status);
        Assert.Contains(extensionName, explanation, StringComparison.Ordinal);
        Assert.Contains($"CREATE EXTENSION {extensionName}", explanation, StringComparison.Ordinal);
        Assert.Contains("NOT a missing grant", explanation, StringComparison.Ordinal);
        Assert.Contains(sqlState, explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// Both SQLSTATEs reach the declared arm — the issue's five sources presented as a mix of 42P01
    /// (missing relation) and 42883 (missing function), and the seam is the declaration, not the code.
    /// </summary>
    [Theory]
    [InlineData("42P01")]
    [InlineData("42883")]
    public void BothMissingObjectSqlStates_ReachTheDeclaredArm(string sqlState)
    {
        Assert.Equal(
            CollectorRuntimePrecondition.ExtensionMissingStatus,
            DarlingWorker.PostgresFaultOutcome(Pg(sqlState), "pg_buffer_usage").Status);
    }

    /// <summary>
    /// The preload half of the remedy: for a declaration whose install kind is SharedPreloadLibraries
    /// the sentence has to say the module needs shared_preload_libraries and a restart FIRST, because a
    /// CREATE EXTENSION issued before that is inert and the operator concludes the fix does not work. A
    /// CreateExtension-only declaration must NOT get that sentence — sending someone to schedule a
    /// restart that pg_buffercache does not need is the same wrong-remedy defect pointed the other way.
    /// </summary>
    [Fact]
    public void TheExtensionSentence_CarriesTheRestartCost_ExactlyWhenDeclared()
    {
        var preloaded = DarlingWorker.PostgresFaultOutcome(Pg("42883"), "pg_kernel_stats").Explanation;
        var createOnly = DarlingWorker.PostgresFaultOutcome(Pg("42P01"), "pg_buffer_usage").Explanation;

        Assert.Contains("shared_preload_libraries", preloaded, StringComparison.Ordinal);
        Assert.DoesNotContain("shared_preload_libraries", createOnly, StringComparison.Ordinal);
    }

    /// <summary>
    /// The seam is the DECLARATION, derived over the whole catalog rather than a hand-list that goes
    /// stale in the passing direction: every PostgreSQL collector that declares an extension routes its
    /// missing-object fault to EXTENSION_MISSING, and every one that declares none keeps PERMISSIONS.
    /// A new dependent collector gets the right classification by declaring, with no edit here.
    /// </summary>
    [Fact]
    public void EveryPostgresCollector_RoutesItsMissingObjectFault_ByItsDeclaration()
    {
        var postgresCollectors = System.Linq.Enumerable.ToArray(
            System.Linq.Enumerable.Where(
                CollectorCatalog.All, d => d.TargetEngine == CollectorTargetEngine.PostgreSql));

        Assert.NotEmpty(postgresCollectors);

        foreach (var definition in postgresCollectors)
        {
            var expected = definition.RequiredPgExtensions.Count > 0
                ? CollectorRuntimePrecondition.ExtensionMissingStatus
                : "PERMISSIONS";

            Assert.Equal(expected, DarlingWorker.PostgresFaultOutcome(Pg("42P01"), definition.Name).Status);
        }
    }

    /// <summary>
    /// pg_index_bloat was in #3240's field table and is deliberately NOT pinned to the new status: #3235
    /// rewrote it to estimate from catalog statistics, its query no longer calls pgstatindex, and its
    /// declaration is empty — so its 42883 cannot occur, and if some other object went missing the
    /// generic sentence is the honest one. If it ever regains a dependency, declaring it flips this via
    /// the derived pin above.
    /// </summary>
    [Fact]
    public void PgIndexBloat_DeclaresNoExtension_SoItsMissingObjectStaysGeneric()
    {
        Assert.Empty(CollectorCatalog.Find("pg_index_bloat")!.RequiredPgExtensions);
        Assert.Equal("PERMISSIONS", DarlingWorker.PostgresFaultOutcome(Pg("42883"), "pg_index_bloat").Status);
    }

    /// <summary>
    /// #2638: and it names WHICH database, because extensions are per-database and "create it somewhere" is
    /// not an instruction.
    ///
    /// <para>Measured on the fleet: <c>pg_buffercache</c> was installed on the cluster — in a different
    /// database from the one the collector connects to — while the collector reported it missing. Both
    /// statements were true. An operator who checked the obvious database would have found the extension
    /// already there and concluded the collector was broken.</para>
    /// </summary>
    [Theory]
    [InlineData("42P01")]
    [InlineData("42883")]
    public void AMissingObjectNamesTheDatabaseItIsMissingFrom(string sqlState)
    {
        /* pg_buffer_usage declares pg_buffercache, so this rides the #3240 arm — which must KEEP #2638's
           property: the database is named, and the exact statement to run there is spelled out. */
        var (_, explanation) = DarlingWorker.PostgresFaultOutcome(Pg(sqlState), "pg_buffer_usage", "appdb");

        Assert.Contains("database 'appdb'", explanation, StringComparison.Ordinal);
        Assert.Contains("CREATE EXTENSION pg_buffercache in database 'appdb'", explanation, StringComparison.Ordinal);

        /* The half that makes the name worth printing: it says the extension may exist elsewhere on the
           same cluster, which is the situation the message used to leave someone to discover alone. */
        Assert.Contains("DIFFERENT database on the same cluster", explanation, StringComparison.Ordinal);

        /* And the undeclared arm keeps #2638's naming too — the two arms degrade the same way. */
        var (_, generic) = DarlingWorker.PostgresFaultOutcome(Pg(sqlState), PlainCollector, "appdb");
        Assert.Contains("database 'appdb'", generic, StringComparison.Ordinal);
        Assert.Contains("CREATE EXTENSION in 'appdb'", generic, StringComparison.Ordinal);
        Assert.Contains("DIFFERENT database on the same cluster", generic, StringComparison.Ordinal);
    }

    /// <summary>
    /// And an unknown database degrades to what the sentence always said, rather than inventing a name — a
    /// message that confidently names the wrong database is worse than one that names none.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void AnUnknownDatabaseFallsBackRatherThanGuessing(string? connectedDatabase)
    {
        /* Both arms: the declared one (pg_buffer_usage) and the generic one (PlainCollector). */
        var (_, declared) = DarlingWorker.PostgresFaultOutcome(Pg("42P01"), "pg_buffer_usage", connectedDatabase);
        var (_, generic) = DarlingWorker.PostgresFaultOutcome(Pg("42P01"), PlainCollector, connectedDatabase);

        Assert.Contains("in the connected database", declared, StringComparison.Ordinal);
        Assert.DoesNotContain("database ''", declared, StringComparison.Ordinal);
        Assert.Contains("in the connected database", generic, StringComparison.Ordinal);
        Assert.DoesNotContain("database ''", generic, StringComparison.Ordinal);
    }

    /* ---- #3818: a missing COMPANION object is not the extension missing. ---- */

    /// <summary>
    /// #3818, the case that issue is about, and the sentence a fault carries when NOTHING has read the
    /// catalog. On 23 of 50 clusters in one fleet the collector's read of <c>pg_stat_statements_info</c> -
    /// created by the 1.9 update script - failed 42P01 every cycle for 25 hours with the base view readable.
    /// The stored sentence was #3240's: "the pg_stat_statements extension this collector reads is not
    /// installed on this target", with <c>CREATE EXTENSION</c> and a <c>shared_preload_libraries</c> restart as
    /// the remedy, which is what the mapping says when the missing object is the extension's BASE object. The
    /// declared companion (<see cref="PgExtensionDependency.Companions"/>) is what lets the mapping tell a
    /// companion apart from a base object and say the two states that produce it instead.
    ///
    /// <para>WHICH of those two states that fleet was in is a separate question #3818 did not have an answer
    /// to and guessed at; #3830 read <c>pg_extension_availability</c> and it was the other one. So this pin
    /// now asserts the no-answer sentence specifically - a hedge, correct only because nothing here supplies
    /// a row - and the four pins below assert the sentences a row produces.</para>
    /// </summary>
    [Theory]
    [InlineData("relation \"public.pg_stat_statements_info\" does not exist")]
    [InlineData("relation \"pg_stat_statements_info\" does not exist")]
    public void AMissingCompanionObject_IsNotRecordedAsTheExtensionMissing(string message)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", message), "pg_statement_stats", "appdb");

        /* NOT EXTENSION_MISSING: that status word says the extension is absent and every health surface
           bands it as an optional module left uninstalled - a legitimate resting state. The general
           non-fatal bucket, with the text carrying the truth, is the shape the generic ObjectMissing arm has
           always used. */
        Assert.NotEqual(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
        Assert.Equal("PERMISSIONS", status);

        /* The server's own words survive, and the object it named is called out by its bare name. */
        Assert.Contains(message, explanation, StringComparison.Ordinal);
        Assert.Contains("42P01", explanation, StringComparison.Ordinal);
        Assert.Contains("the missing object is pg_stat_statements_info", explanation, StringComparison.Ordinal);

        /* The true statements: the extension is present, at a version below 1.9 or outside the schema the
           query names, in the named database. */
        Assert.Contains("extension IS installed in database 'appdb'", explanation, StringComparison.Ordinal);
        Assert.Contains("this is not the extension missing", explanation, StringComparison.Ordinal);
        Assert.Contains("catalog version below 1.9", explanation, StringComparison.Ordinal);
        Assert.Contains("installed outside the schema the query text names", explanation, StringComparison.Ordinal);
        Assert.Contains("ALTER EXTENSION pg_stat_statements UPDATE in database 'appdb'", explanation, StringComparison.Ordinal);
        Assert.Contains("pg_extension.extversion and extnamespace", explanation, StringComparison.Ordinal);
        Assert.Contains("NOT a missing grant", explanation, StringComparison.Ordinal);

        /* The three lies the base sentence would have told here: not installed, CREATE EXTENSION, and a
           preload restart to schedule. The update is a statement, and the sentence says so in as many words. */
        Assert.DoesNotContain("is not installed on this target", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("CREATE EXTENSION", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("has to be in shared_preload_libraries", explanation, StringComparison.Ordinal);
        Assert.Contains("a statement, with no restart and no shared_preload_libraries change", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The inference that motivated #3240 still holds when the object the server named IS the extension's
    /// base object - the view itself on the vanilla flavor, Aurora's function on the other - and when the
    /// message has no shape this can read (the bare "boom" every other pin here sends): both stay on the
    /// EXTENSION_MISSING arm, exactly as before. #3818 narrows the claim; it does not remove it.
    /// </summary>
    [Theory]
    [InlineData("42P01", "relation \"public.pg_stat_statements\" does not exist")]
    [InlineData("42883", "function aurora_stat_statements(boolean) does not exist")]
    [InlineData("42P01", "boom")]
    public void TheBaseObjectMissing_StillRecordsExtensionMissing(string sqlState, string message)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg(sqlState, message), "pg_statement_stats", "appdb");

        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        Assert.Contains("CREATE EXTENSION pg_stat_statements", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("the missing object is", explanation, StringComparison.Ordinal);
    }

    /* ---- #3830: the companion remedy is the state's, and the state ARRIVES. ---- */

    /// <summary>
    /// #3830, the defect. #3818's sentence had ONE remedy - <c>ALTER EXTENSION pg_stat_statements UPDATE</c> -
    /// and reached it by inference: the base object resolved, so the extension is present, so it must be
    /// present at an old version. The middle step is false on Aurora, where the base object that resolved is
    /// <c>aurora_stat_statements()</c> - not the extension's, and needing none. The 23 clusters #3818 was
    /// filed on are exactly that population: <c>pg_extension</c> has no row at all, the extension was never
    /// created in any database, and they were being told to UPDATE it.
    ///
    /// <para>The remedy now follows the <c>pg_extension</c> row the connect-time read observed. This is the
    /// Aurora arm of the no-row case: nothing to alter, the collector not waiting on anything, and the create
    /// named as OPTIONAL with what it buys spelled out. Asserted as the whole sentence, because the defect
    /// was a sentence that was individually-true-sounding and wrong as a whole.</para>
    /// </summary>
    [Fact]
    public void NoPgExtensionRowOnAurora_SaysTheCreateIsOptional_AndNeverOffersAlterExtension()
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", CompanionMissingMessage),
            "pg_statement_stats",
            "appdb",
            PgExtensionRowObservation.From(null, "appdb"),
            isAurora: true);

        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);

        Assert.Equal(
            CompanionMissingMessage + " (SQLSTATE 42P01): the missing object is pg_stat_statements_info, "
            + "which is NOT the pg_stat_statements extension's base object. pg_extension has NO row for "
            + "pg_stat_statements in database 'appdb': the extension was never created there, so it is not "
            + "present at any version and there is nothing for ALTER EXTENSION pg_stat_statements UPDATE to "
            + "update. This target is Aurora, where this collector's source is aurora_stat_statements() "
            + "(which needs no extension), so the collector is not waiting on one: running CREATE EXTENSION "
            + "pg_stat_statements in database 'appdb' is OPTIONAL, and what it buys is pg_stat_statements_info "
            + "and nothing else. This is NOT a missing grant, and no GRANT will change it. Recorded as a "
            + "non-fatal skip rather than an error so it does not fill the log every cycle; the collector "
            + "retries every cycle.",
            explanation);

        /* The lie this arm exists to delete: an update of an extension that is not there. Asserted as an
           absence as well, because the whole sentence above would still pass a reader who skimmed it. */
        Assert.DoesNotContain("is at catalog version", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("extension IS installed", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The same no-row state on a VANILLA target is a different remedy, and the difference is declared rather
    /// than guessed: <c>PgExtensionDependency.AuroraNativeAlternative</c> says what the collector reads on
    /// Aurora instead, and without that alternative in play the create is not optional. The preload sentence
    /// comes back here - and only here - because <c>pg_stat_statements</c> declares
    /// <c>SharedPreloadLibraries</c> and a <c>CREATE EXTENSION</c> before the module is loaded does nothing.
    /// </summary>
    [Fact]
    public void NoPgExtensionRowOnVanilla_AsksForCreateExtension_AndSaysThePreloadComesFirst()
    {
        var (_, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", CompanionMissingMessage),
            "pg_statement_stats",
            "appdb",
            PgExtensionRowObservation.From(null, "appdb"),
            isAurora: false);

        Assert.Equal(
            CompanionMissingMessage + " (SQLSTATE 42P01): the missing object is pg_stat_statements_info, "
            + "which is NOT the pg_stat_statements extension's base object. pg_extension has NO row for "
            + "pg_stat_statements in database 'appdb': the extension was never created there, so it is not "
            + "present at any version and there is nothing for ALTER EXTENSION pg_stat_statements UPDATE to "
            + "update. The remedy is CREATE EXTENSION pg_stat_statements in database 'appdb', and "
            + "pg_stat_statements has to be in shared_preload_libraries before that does anything: a "
            + "parameter-group change and a restart. This is NOT a missing grant, and no GRANT will change it. "
            + "Recorded as a non-fatal skip rather than an error so it does not fill the log every cycle; the "
            + "collector retries every cycle.",
            explanation);

        /* The Aurora clause must not leak onto a target that is not Aurora - it would call a required
           install optional. */
        Assert.DoesNotContain("OPTIONAL", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("aurora_stat_statements()", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// A row BELOW the companion's version is #3818's case, and it keeps #3818's remedy - now stated as a
    /// fact read out of the catalog, with the version named, rather than as the first of two possibilities.
    /// Still no <c>CREATE EXTENSION</c> and still no preload restart: the extension is there.
    /// </summary>
    [Fact]
    public void AVersionBelowTheCompanions_NamesTheVersionAndKeepsAlterExtensionUpdate()
    {
        var (_, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", CompanionMissingMessage),
            "pg_statement_stats",
            "appdb",
            PgExtensionRowObservation.From("1.8", "appdb"),
            isAurora: true);

        Assert.Equal(
            CompanionMissingMessage + " (SQLSTATE 42P01): the missing object is pg_stat_statements_info, "
            + "which is NOT the pg_stat_statements extension's base object. That resolved, so the extension IS "
            + "installed in database 'appdb' and this is not the extension missing. pg_extension says it is at "
            + "catalog version 1.8, below the 1.9 whose update script creates pg_stat_statements_info: an "
            + "engine upgraded in place or restored keeps the version the extension was created at until "
            + "someone runs ALTER EXTENSION pg_stat_statements UPDATE in database 'appdb', a statement, "
            + "with no restart and no shared_preload_libraries change; RDS and Aurora do not run it for you. "
            + "This is NOT a missing grant, and no GRANT will change it. Recorded as a non-fatal skip rather "
            + "than an error so it does not fill the log every cycle; the collector retries every cycle.",
            explanation);

        Assert.DoesNotContain("CREATE EXTENSION", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("shared_preload_libraries before", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// At or above the companion's version the update is already done, so recommending it is the same
    /// wrong-remedy defect in its third form. 1.10 is the case that decides whether the comparison is
    /// numeric: an ordinal string compare ranks <c>1.10</c> BELOW <c>1.9</c> and would send a fleet two
    /// releases ahead back to run an update it ran twice.
    /// </summary>
    [Theory]
    [InlineData("1.9")]
    [InlineData("1.10")]
    public void AVersionAtOrAboveTheCompanions_SaysNoUpdateIsOwed(string extversion)
    {
        var (_, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", CompanionMissingMessage),
            "pg_statement_stats",
            "appdb",
            PgExtensionRowObservation.From(extversion, "appdb"),
            isAurora: true);

        Assert.Equal(
            CompanionMissingMessage + " (SQLSTATE 42P01): the missing object is pg_stat_statements_info, "
            + "which is NOT the pg_stat_statements extension's base object. That resolved, so the extension IS "
            + "installed in database 'appdb' and this is not the extension missing. pg_extension says it is at "
            + $"catalog version {extversion}, which already carries pg_stat_statements_info (1.9 and later), so "
            + "no ALTER EXTENSION pg_stat_statements UPDATE is owed and it would change nothing. The object is "
            + "installed outside the schema the query text names (a relocatable extension lives in whatever "
            + "schema it was created in; check pg_extension.extnamespace), or the error text above names a "
            + "reason of its own. This is NOT a missing grant, and no GRANT will change it. Recorded as a "
            + "non-fatal skip rather than an error so it does not fill the log every cycle; the collector "
            + "retries every cycle.",
            explanation);
    }

    /// <summary>
    /// Three ways to have no answer, all of which must produce #3818's two-possibilities sentence rather than
    /// a confident one: nothing was read at all; the row was read in a DIFFERENT database than the fault came
    /// from (<c>pg_extension</c> is per database, and a per-database collector faults in databases the
    /// connect-time read never saw); and a version string nothing can rank, which <c>extversion</c> permits
    /// because its format is the extension author's choice.
    ///
    /// <para>Asserted against the sentence #3824 shipped, verbatim, so "the fallback is the old sentence" is
    /// a pinned fact rather than a comment.</para>
    /// </summary>
    [Theory]
    [InlineData("unobserved")]
    [InlineData("other-database")]
    [InlineData("unrankable")]
    public void WithNoUsableRow_TheSentenceIsTheTwoPossibilitiesOne(string shape)
    {
        var row = shape switch
        {
            "unobserved" => PgExtensionRowObservation.NotObserved,
            "other-database" => PgExtensionRowObservation.From(null, "otherdb"),
            _ => PgExtensionRowObservation.From("release-candidate", "appdb"),
        };

        var (_, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", CompanionMissingMessage), "pg_statement_stats", "appdb", row, isAurora: true);

        Assert.Equal(
            DarlingWorker.PostgresFaultOutcome(
                Pg("42P01", CompanionMissingMessage), "pg_statement_stats", "appdb").Explanation,
            explanation);

        Assert.Contains("so either the extension is present at a catalog version below 1.9", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_extension has NO row", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_extension says it is at catalog version", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The verdict is what the collector's own declaration says it is. The companion version comes off
    /// <c>PgStatementStatsCollector</c>'s declaration rather than a literal here, so a declaration that moves
    /// to 1.11 moves these answers with it instead of leaving a test asserting the old boundary.
    /// </summary>
    [Fact]
    public void TheVerdictComesFromTheDeclaredCompanionVersion_NotALiteralHere()
    {
        var companion = PgStatementStatsCollector.Instance.RequiredPgExtensions[0].Companions[0];

        Assert.Equal(
            PgExtensionCompanionVerdict.Undetermined,
            companion.VerdictFrom(PgExtensionRowObservation.NotObserved));
        Assert.Equal(
            PgExtensionCompanionVerdict.NoRow,
            companion.VerdictFrom(PgExtensionRowObservation.From(null, "appdb")));
        Assert.Equal(
            PgExtensionCompanionVerdict.BelowCompanionVersion,
            companion.VerdictFrom(PgExtensionRowObservation.From("1.8", "appdb")));
        Assert.Equal(
            PgExtensionCompanionVerdict.AtOrAboveCompanionVersion,
            companion.VerdictFrom(PgExtensionRowObservation.From(companion.SinceExtensionVersion, "appdb")));
    }

    /// <summary>
    /// A companion name on a collector that declares NO companions routes as it always did: the declaration
    /// is per collector, so pg_buffer_usage's 42P01 naming some other extension's info view is still, for
    /// pg_buffer_usage, its declared extension missing. And the unknown-database fallback holds on the
    /// companion arm too, without inventing a name.
    /// </summary>
    [Fact]
    public void TheCompanionArm_IsScopedToTheDeclaringCollector_AndFallsBackOnAnUnknownDatabase()
    {
        var other = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", "relation \"public.pg_stat_statements_info\" does not exist"), "pg_buffer_usage");
        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, other.Status);

        var (_, unknownDb) = DarlingWorker.PostgresFaultOutcome(
            Pg("42P01", "relation \"pg_stat_statements_info\" does not exist"), "pg_statement_stats", null);
        Assert.Contains("extension IS installed in the connected database", unknownDb, StringComparison.Ordinal);
        Assert.Contains("ALTER EXTENSION pg_stat_statements UPDATE in the connected database", unknownDb, StringComparison.Ordinal);
        Assert.DoesNotContain("database ''", unknownDb, StringComparison.Ordinal);
    }

    /// <summary>
    /// How the mapping reads the object out of the server's message: the quoted relation of a 42P01, the
    /// function name of a 42883, the LAST segment when the query text qualified it, and null - never a
    /// guess - for a message with neither shape. Npgsql's relation/function fields are not consulted, because
    /// PostgreSQL fills them for constraint and datatype errors and not for an unresolved name.
    /// </summary>
    [Theory]
    [InlineData("relation \"public.pg_stat_statements_info\" does not exist", "pg_stat_statements_info")]
    [InlineData("relation \"pg_stat_statements_info\" does not exist", "pg_stat_statements_info")]
    [InlineData("relation \"ext.pg_stat_statements\" does not exist", "pg_stat_statements")]
    [InlineData("function aurora_stat_statements(boolean) does not exist", "aurora_stat_statements")]
    [InlineData("function public.pg_stat_kcache() does not exist", "pg_stat_kcache")]
    [InlineData("boom", null)]
    [InlineData("column \"toplevel\" does not exist", null)]
    public void TheMissingObjectIsReadOffTheMessage_OrNotAtAll(string message, string? expected)
    {
        Assert.Equal(expected, DarlingWorker.MissingObjectNamedBy(Pg("42P01", message)));
    }

    /// <summary>
    /// Aurora does not implement some community sources at all (0A000 for pg_stat_wal) and gates others by
    /// parameter group (55006). Neither will change until the platform or the parameter group does, so
    /// neither is worth an error every cycle — and neither is a grant.
    /// </summary>
    [Theory]
    [InlineData("0A000")]
    [InlineData("55000")]
    [InlineData("55006")]
    public void AnUnsupportedOrDisabledFeatureDegradesQuietly(string sqlState)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg(sqlState), PlainCollector);

        Assert.Equal("PERMISSIONS", status);
        Assert.Contains("NOT a missing grant", explanation, StringComparison.Ordinal);
        Assert.Contains("parameter group", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #12281: Aurora's aurora_stat_statements() raises P0002 when pg_stat_statements is not in shared_preload_libraries. The statement
    /// collector records the quiet skip a stock target gets for the same state, with the parameter-group advice, and the match is on
    /// the SQLSTATE: a translated message gets the same outcome.
    /// </summary>
    [Theory]
    [InlineData("pg_stat_statements is not enabled, please create extension pg_stat_statements.")]
    [InlineData("pg_stat_statements ist nicht aktiviert")]
    public void AnAuroraStatementReadThatRaisesP0002IsTheNotLoadedSkip_NotAnError(string message)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("P0002", message), "pg_statement_stats", isAurora: true);

        Assert.Equal("PERMISSIONS", status);
        Assert.Contains("NOT a missing grant", explanation, StringComparison.Ordinal);
        Assert.Contains("shared_preload_libraries", explanation, StringComparison.Ordinal);
        Assert.Contains("parameter group", explanation, StringComparison.Ordinal);
        Assert.Contains("CREATE EXTENSION pg_stat_statements", explanation, StringComparison.Ordinal);
        Assert.Contains("(SQLSTATE P0002)", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #12281: P0002 is plpgsql's generic no_data_found, so the skip is only for the Aurora statement read. The same code from a
    /// non-Aurora target, or from another collector on Aurora, is still an error.
    /// </summary>
    [Theory]
    [InlineData("pg_statement_stats", false)]
    [InlineData("pg_wait_stats", true)]
    public void P0002OutsideTheAuroraStatementReadStaysAnError(string collector, bool isAurora)
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            Pg("P0002", "no data found"), collector, isAurora: isAurora);

        Assert.Equal("ERROR", status);
        Assert.Contains("no data found", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("shared_preload_libraries", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// A lock timeout is a YIELD only for a collector that deliberately set a short lock timeout. For any
    /// other collector it is a genuine error and must reach the general handler.
    /// </summary>
    [Fact]
    public void LockTimeoutYieldsOnlyForACollectorThatOptedIn()
    {
        Assert.Equal("ERROR", DarlingWorker.PostgresFaultOutcome(Pg("55P03"), PlainCollector).Status);

        /* Whichever collectors declare the guard, at least one must yield — otherwise the branch is dead
           and the classifier's yieldsOnLockTimeout argument is being ignored. */
        var yielding = Array.Find(
            System.Linq.Enumerable.ToArray(CollectorCatalog.All),
            d => CollectorCatalog.YieldsOnLockTimeout(d.Name));

        if (yielding is not null)
        {
            var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg("55P03"), yielding.Name);
            Assert.Equal("YIELDED", status);
            Assert.Contains("lock contention", explanation, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// A statement timeout is a slow query, not a dead socket. It must fall through to the general handler
    /// as an ERROR — and, critically, must NOT be classified ConnectionFatal, because the general handler
    /// drops and reprobes the connection for that, turning a tuning problem into a reconnect storm.
    /// </summary>
    [Fact]
    public void AStatementTimeoutIsAnErrorButNotAConnectionFailure()
    {
        Assert.Equal("ERROR", DarlingWorker.PostgresFaultOutcome(Pg("57014"), PlainCollector).Status);

        Assert.Equal(
            CollectorTargetFault.CommandTimeout,
            PostgresTargetProvider.Instance.Classify(Pg("57014"), yieldsOnLockTimeout: false));
        Assert.NotEqual(
            CollectorTargetFault.ConnectionFatal,
            PostgresTargetProvider.Instance.Classify(Pg("57014"), yieldsOnLockTimeout: false));
    }

    /// <summary>
    /// Connection-level failures DO belong to the general handler, and are the cases that force the
    /// reconnect. Pinned through the provider, which is what the handler's own filter consults.
    /// </summary>
    [Theory]
    [InlineData("08006")]
    [InlineData("08003")]
    [InlineData("57P01")]
    [InlineData("57P02")]
    [InlineData("57P03")]
    public void ConnectionLevelFailuresReachTheGeneralHandlerAndForceAReprobe(string sqlState)
    {
        Assert.Equal("ERROR", DarlingWorker.PostgresFaultOutcome(Pg(sqlState), PlainCollector).Status);

        Assert.Equal(
            CollectorTargetFault.ConnectionFatal,
            PostgresTargetProvider.Instance.Classify(Pg(sqlState), yieldsOnLockTimeout: false));
    }

    /// <summary>An unrecognized SQLSTATE stays loud rather than being quietly bucketed as a skip.</summary>
    [Fact]
    public void AnUnknownSqlStateStaysAnError()
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(Pg("XX000", "internal error"), PlainCollector);

        Assert.Equal("ERROR", status);
        Assert.Contains("internal error", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// Every non-ERROR status the mapper can emit must be one the store's readers understand. Inventing a
    /// status no health read counts would break the dashboards, health bands and self-alerts that read
    /// this column — EXTENSION_MISSING is in the set because #3240 taught every banding read to count it,
    /// which is the bar a new value has to clear before this list may grow.
    /// </summary>
    [Theory]
    [InlineData("42501")]
    [InlineData("42P01")]
    [InlineData("0A000")]
    [InlineData("55006")]
    [InlineData("57014")]
    [InlineData("08006")]
    [InlineData("XX000")]
    public void OnlyEverEmitsAStatusTheStoreAlreadyUnderstands(string sqlState)
    {
        var understood = new[] { "SUCCESS", "PERMISSIONS", "EXTENSION_MISSING", "ERROR", "SESSION_MISSING", "YIELDED" };

        Assert.Contains(DarlingWorker.PostgresFaultOutcome(Pg(sqlState), PlainCollector).Status, understood);

        /* And through the declared arm, which is the one that emits the newest member. */
        Assert.Contains(DarlingWorker.PostgresFaultOutcome(Pg(sqlState), "pg_buffer_usage").Status, understood);
    }

    /// <summary>
    /// The gap #2997 is about, stated as an assertion: a client-side command deadline is NOT a
    /// <see cref="PostgresException"/>, so no amount of widening the SQLSTATE map above could ever
    /// classify it.
    ///
    /// <para>Npgsql raises an <c>NpgsqlException</c> wrapping a <c>TimeoutException</c> and carrying no
    /// SQLSTATE at all — the transport's "Exception while reading from stream". The provider already
    /// classifies that shape correctly; what could not reach it was <see cref="DarlingWorker"/>'s
    /// PostgreSQL arm, whose parameter type excludes it. Eleven consecutive <c>pg_index_bloat</c>
    /// failures were logged as raw transport text for exactly this reason, and two separate
    /// investigations read them as a connection dying at open.</para>
    /// </summary>
    [Fact]
    public void AClientSideDeadlineIsNotAPostgresException_SoTheSqlStateMapCannotReachIt()
    {
        var timeout = new NpgsqlException("Exception while reading from stream", new TimeoutException());

        Assert.IsNotType<PostgresException>(timeout);
        Assert.Equal(
            CollectorTargetFault.CommandTimeout,
            PostgresTargetProvider.Instance.Classify(timeout, yieldsOnLockTimeout: false));
    }

    /// <summary>
    /// The authored sentence carries the four things the raw seven words did not: which collector, which
    /// database, how long it actually ran, and that nothing was collected.
    /// </summary>
    [Fact]
    public void TheTimeoutExplanationNamesTheCollectorTheDatabaseAndTheMeasuredElapsedTime()
    {
        var explanation = DarlingWorker.PostgresTimeoutExplanation(
            "pg_index_bloat", "appdb", elapsedMs: 300_142, origin: OurDeadline);

        Assert.Contains("pg_index_bloat", explanation, StringComparison.Ordinal);
        Assert.Contains("appdb", explanation, StringComparison.Ordinal);
        Assert.Contains("300,142 ms", explanation, StringComparison.Ordinal);

        /* The house rule on honest empties: a run that read nothing must never be mistakable for a run
           that found nothing. */
        Assert.Contains("Nothing was collected this cycle", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The deadlines all classify as <see cref="CollectorTargetFault.CommandTimeout"/> and they are fixed
    /// in different places, so each origin renders its own sentence. A single sentence covering them would
    /// send an operator to the wrong knob.
    ///
    /// <para>This pins the RENDERING given an origin. Which origin a fault actually has is
    /// <see cref="CollectorFaultCancelOrigin"/>'s answer and is pinned in
    /// <see cref="PostgresCancelOriginTests"/> — the two are separate claims, and #3118 was a defect in the
    /// second while the first was already correct.</para>
    /// </summary>
    [Fact]
    public void TheTimeoutExplanationDistinguishesTheServersDeadlineFromOurs()
    {
        var client = DarlingWorker.PostgresTimeoutExplanation(
            "pg_index_bloat", "appdb", elapsedMs: 300_000, origin: OurDeadline);
        var server = DarlingWorker.PostgresTimeoutExplanation(
            "pg_index_bloat", "appdb", elapsedMs: 300_000, origin: TargetDeadline);

        Assert.Contains("CLIENT-SIDE", client, StringComparison.Ordinal);
        Assert.DoesNotContain("57014", client, StringComparison.Ordinal);

        /* And it names no KNOB. This arm fires for every PostgreSQL collector classified as
           CommandTimeout, but only two of them set CommandTimeoutSecondsOverride - the rest use
           DarlingCollectorRunner.CommandTimeoutSeconds - so naming the override would be false for most
           of the collectors that can reach here and would send an operator after a setting that
           collector does not have. The measured elapsed time is what the deadline actually was. */
        Assert.DoesNotContain("CommandTimeoutSecondsOverride", client, StringComparison.Ordinal);
        Assert.DoesNotContain("CommandTimeoutSecondsOverride", server, StringComparison.Ordinal);

        Assert.Contains("CANCELLED BY THE SERVER", server, StringComparison.Ordinal);
        Assert.Contains("57014", server, StringComparison.Ordinal);
        Assert.Contains("statement_timeout", server, StringComparison.Ordinal);
    }

    /// <summary>
    /// An unknown connected database degrades to a phrase rather than inventing a name — the same rule
    /// <see cref="DarlingWorker.PostgresFaultOutcome"/>'s ObjectMissing arm follows via WhereToCreateIt.
    /// </summary>
    [Fact]
    public void TheTimeoutExplanationDegradesWhenTheDatabaseIsUnknown()
    {
        var explanation = DarlingWorker.PostgresTimeoutExplanation(
            "pg_index_bloat", connectedDatabase: null, elapsedMs: 1, origin: OurDeadline);

        Assert.Contains("the connected database", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("''", explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The timeout arm must NOT force a reconnect. The provider classifies a deadline as
    /// <see cref="CollectorTargetFault.CommandTimeout"/> rather than
    /// <see cref="CollectorTargetFault.ConnectionFatal"/> specifically so a slow statement cannot turn a
    /// tuning problem into a reconnect storm, and an arm that nulled the runtime would undo that while
    /// also taking the reprobe away from the faults that genuinely need it.
    /// </summary>
    [Fact]
    public void TheTimeoutArmDoesNotStealTheReprobeFromConnectionFatal()
    {
        var timeout = new NpgsqlException("Exception while reading from stream", new TimeoutException());
        var dead = new NpgsqlException("connection was closed");

        Assert.Equal(
            CollectorTargetFault.CommandTimeout,
            PostgresTargetProvider.Instance.Classify(timeout, yieldsOnLockTimeout: false));
        Assert.Equal(
            CollectorTargetFault.ConnectionFatal,
            PostgresTargetProvider.Instance.Classify(dead, yieldsOnLockTimeout: false));
    }

    /// <summary>
    /// Reading is total, because most collectors never fan out and must behave exactly as they did: an
    /// unstamped exception, a non-string payload, or a blank name all fall back to the caller's value.
    /// </summary>
    [Fact]
    public void TheFaultDatabaseReadFallsBackRatherThanInventingAName()
    {
        Assert.Equal("probe-db", CollectorFaultDatabase.For(new InvalidOperationException(), "probe-db"));
        Assert.Null(CollectorFaultDatabase.For(new InvalidOperationException(), null));

        var stamped = new InvalidOperationException();
        CollectorFaultDatabase.Stamp(stamped, "appdb");
        Assert.Equal("appdb", CollectorFaultDatabase.For(stamped, "probe-db"));

        /* A blank name is not a name; stamping one must not shadow the fallback. */
        var blank = new InvalidOperationException();
        CollectorFaultDatabase.Stamp(blank, "   ");
        Assert.Equal("probe-db", CollectorFaultDatabase.For(blank, "probe-db"));

        var wrongType = new InvalidOperationException();
        wrongType.Data[CollectorFaultDatabase.DataKey] = 42;
        Assert.Equal("probe-db", CollectorFaultDatabase.For(wrongType, "probe-db"));
    }

    /// <summary>
    /// The stamp rides on <see cref="Exception.Data"/> and therefore cannot change what the classifier
    /// sees. That is the whole reason it is not a wrapper exception: every arm of
    /// <c>PostgresTargetProvider.Classify</c> keys on the exception's TYPE, so wrapping the failure would
    /// silently re-route the fault to a different handler in order to improve a sentence.
    /// </summary>
    [Fact]
    public void StampingDoesNotChangeHowTheFaultClassifies()
    {
        var timeout = new NpgsqlException("Exception while reading from stream", new TimeoutException());
        var before = PostgresTargetProvider.Instance.Classify(timeout, yieldsOnLockTimeout: false);

        CollectorFaultDatabase.Stamp(timeout, "appdb");

        Assert.Equal(before, PostgresTargetProvider.Instance.Classify(timeout, yieldsOnLockTimeout: false));
        Assert.Equal(CollectorTargetFault.CommandTimeout, before);
        Assert.IsType<NpgsqlException>(timeout);
    }
}
