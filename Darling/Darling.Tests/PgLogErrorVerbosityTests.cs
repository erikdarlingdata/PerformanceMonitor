/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12075: the stderr readers take the verbose entry format from the target's <c>log_error_verbosity</c> setting. Under
/// <c>verbose</c> the SQLSTATE front comes off every primary line, with or without its LOCATION line. Under
/// <c>default</c> and <c>terse</c> the message is stored whole and the SQLSTATE comes from the prefix only. An unread
/// setting keeps the rule of one entry's own LOCATION line. The setting is read once per target and cached with the
/// format answers. A read whose entries are in the other format than the setting names makes the host forget the cached
/// setting (#12078), and a target that routes to csvlog or jsonlog is not asked for it. The fixtures are made-up lines.
/// </summary>
[Collection("pg-log-format-capability-statics")]
public sealed class PgLogErrorVerbosityTests : IDisposable
{
    public PgLogErrorVerbosityTests()
    {
        PgLogFormatCapability.Reset();
        PgLogFormatCapability.CacheTtl = TimeSpan.FromHours(1);
    }

    public void Dispose()
    {
        PgLogFormatCapability.Reset();
        PgLogFormatCapability.CacheTtl = TimeSpan.FromHours(1);
    }

    /* ---- Fixtures: log_line_prefix '%m [%p] %e ' (SQLSTATE of the entry) and '%m [%p] %Q ' --------------------- */

    private const string ErrorFront = "2026-12-18 16:09:14.049 UTC [1176] 0 ERROR:  22012: division by zero\n"
        + "2026-12-18 16:09:14.049 UTC [1176] 0 STATEMENT:  SELECT 1 / 0;\n";

    private const string ErrorWhole = "2026-12-18 16:09:14.049 UTC [1176] 0 ERROR:  division by zero\n"
        + "2026-12-18 16:09:14.049 UTC [1176] 0 STATEMENT:  SELECT 1 / 0;\n";

    private const string ConnectionFront = "2026-12-18 16:09:14.049 UTC [1176] 0 LOG:  00000: connection received: host=[local]\n";

    private const string ConnectionWhole = "2026-12-18 16:09:14.049 UTC [1176] 0 LOG:  connection received: host=[local]\n";

    /* A prefix that carries %e: the entry's own SQLSTATE sits between the pid and the label. */
    private const string PrefixStateWithLocation = "2026-12-18 16:09:14.049 UTC [1176] 57014 ERROR:  22012: hello there\n"
        + "2026-12-18 16:09:14.049 UTC [1176] 57014 LOCATION:  exec_stmt_raise, pl_exec.c:3913\n";

    private const string PrefixStateWithoutLocation = "2026-12-18 16:09:14.049 UTC [1176] 57014 ERROR:  22012: hello there\n";

    private static List<PgLogEntry> Read(string raw, PgLogErrorVerbosity verbosity) =>
        PgLogEntryAssembler.Assemble(raw, false, null, null, verbosity, out _);

    private static PgLogEntry Only(string raw, PgLogErrorVerbosity verbosity) => Assert.Single(Read(raw, verbosity));

    /* The event the first parser of the default order claims the entry for. */
    private static PgLogEvent Claim(PgLogEntry entry)
    {
        foreach (var parser in PgLogEventClassifier.DefaultParsers)
        {
            if (parser.TryParse(entry, out var logEvent))
            {
                return logEvent;
            }
        }

        throw new Xunit.Sdk.XunitException("No family parser claims the entry: " + entry.Message);
    }

    /* ---- The assembler, per setting ------------------------------------------------------------------------- */

    [Theory]
    [InlineData(ErrorFront, ErrorWhole, "22012", PgLogFamilies.Error)]
    [InlineData(ConnectionFront, ConnectionWhole, "00000", PgLogFamilies.Connection)]
    public void VerboseTakesTheFrontOffAnEntryWithNoLocationLineAndKeepsItsFamily(
        string front, string whole, string state, string family)
    {
        var verbose = Only(front, PgLogErrorVerbosity.Verbose);
        var twin = Only(whole, PgLogErrorVerbosity.Unknown);

        Assert.Equal(twin.Message, verbose.Message);
        Assert.Equal(state, verbose.SqlState);
        Assert.Null(verbose.Location);

        var claimed = Claim(verbose);

        Assert.Equal(family, claimed.Family);
        Assert.Equal(Claim(twin).Family, claimed.Family);
    }

    [Fact]
    public void VerboseWithALocationLineTakesTheFrontOffAndFillsTheLocation()
    {
        var entry = Only(PrefixStateWithLocation, PgLogErrorVerbosity.Verbose);

        Assert.Equal("hello there", entry.Message);
        Assert.Equal("22012", entry.SqlState);
        Assert.Equal("exec_stmt_raise, pl_exec.c:3913", entry.Location);
    }

    [Fact]
    public void VerboseLeavesAMessageWithNoFrontWhole()
    {
        var entry = Only(
            "2026-12-18 16:09:14.049 UTC [1176] 0 LOG:  hello world\n"
            + "2026-12-18 16:09:14.049 UTC [1176] 0 LOCATION:  exec_stmt_raise, pl_exec.c:3913\n",
            PgLogErrorVerbosity.Verbose);

        Assert.Equal("hello world", entry.Message);
        Assert.Null(entry.SqlState);
        Assert.Equal("exec_stmt_raise, pl_exec.c:3913", entry.Location);
    }

    [Fact]
    public void AVerbosePlanReportCutBeforeItsLocationLineIsStoredWithItsPlanWithheld()
    {
        var entry = Only(
            "2026-12-18 16:09:14.049 UTC [1176] 0 WARNING:  01000: duration: 12.345 ms  plan:\n"
            + "\t{\n"
            + "\t  \"Query Text\": \"SELECT 1 FROM app.orders WHERE card = '4111111111111111'\",\n"
            + "\t  \"Plan\": { \"Node Type\": \"Seq Scan\" }\n"
            + "\t}\n",
            PgLogErrorVerbosity.Verbose);

        Assert.StartsWith("duration: 12.345 ms  plan:", entry.Message);
        Assert.Equal("01000", entry.SqlState);
        Assert.Null(entry.Location);

        var stored = PgLogEvent.From(entry, PgLogFamilies.Error);

        Assert.DoesNotContain("4111111111111111", stored.Message);
        Assert.DoesNotContain("Query Text", stored.Message);
        Assert.Contains(PgLogTextRedactor.WithheldPlan, stored.Message);
    }

    [Fact]
    public void DefaultStoresAFrontShapedMessageWholeAndTakesTheStateFromThePrefix()
    {
        var entry = Only(PrefixStateWithLocation, PgLogErrorVerbosity.Default);

        Assert.Equal("22012: hello there", entry.Message);
        Assert.Equal("57014", entry.SqlState);
        Assert.Equal("exec_stmt_raise, pl_exec.c:3913", entry.Location);

        /* The same text under an unread setting is taken apart, which is the difference the setting makes. */
        var unread = Only(PrefixStateWithLocation, PgLogErrorVerbosity.Unknown);

        Assert.Equal("hello there", unread.Message);
        Assert.Equal("22012", unread.SqlState);
    }

    [Fact]
    public void DefaultKeepsAFrontShapedMessageWholeWithNoLocationLineToo()
    {
        var entry = Only(PrefixStateWithoutLocation, PgLogErrorVerbosity.Default);

        Assert.Equal("22012: hello there", entry.Message);
        Assert.Equal("57014", entry.SqlState);
        Assert.Null(entry.Location);
    }

    [Fact]
    public void TerseStoresAFrontShapedMessageWholeAndTakesTheStateFromThePrefix()
    {
        var entry = Only(
            "2026-12-18 16:09:14.049 UTC [1176] 57014 ERROR:  23505: another there\n"
            + "2026-12-18 16:09:14.049 UTC [1176] 57014 LOCATION:  exec_stmt_raise, pl_exec.c:3913\n",
            PgLogErrorVerbosity.Terse);

        Assert.Equal("23505: another there", entry.Message);
        Assert.Equal("57014", entry.SqlState);
        Assert.Equal("exec_stmt_raise, pl_exec.c:3913", entry.Location);
    }

    [Fact]
    public void AnUnreadSettingStripsOnlyWhenTheEntryHasALocationLine()
    {
        var withLocation = Only(PrefixStateWithLocation, PgLogErrorVerbosity.Unknown);
        var withoutLocation = Only(PrefixStateWithoutLocation, PgLogErrorVerbosity.Unknown);

        Assert.Equal("hello there", withLocation.Message);
        Assert.Equal("22012", withLocation.SqlState);
        Assert.Equal("22012: hello there", withoutLocation.Message);
        Assert.Equal("57014", withoutLocation.SqlState);
    }

    [Fact]
    public void TheClassifierPassesTheSettingToTheAssembler()
    {
        var classifier = new PgLogEventClassifier(TestLogHashKeys.Fixed);

        var verbose = Assert.Single(classifier.Classify(ErrorFront, false, null, null, PgLogErrorVerbosity.Verbose, out _));

        Assert.Equal(PgLogFamilies.Error, verbose.Family);
        Assert.Equal("22012", verbose.SqlState);
        Assert.Equal("division by zero", verbose.Message);

        var normal = Assert.Single(classifier.Classify(ErrorFront, false, null, null, PgLogErrorVerbosity.Default, out _));

        Assert.Null(normal.SqlState);
        Assert.Contains("22012", normal.Message);
    }

    /* ---- The other format (#12078) ---------------------------------------------------------------------------- */

    [Theory]
    [InlineData(PgLogErrorVerbosity.Default, PrefixStateWithLocation, true)]
    [InlineData(PgLogErrorVerbosity.Default, PrefixStateWithoutLocation, false)]
    [InlineData(PgLogErrorVerbosity.Terse, PrefixStateWithLocation, true)]
    [InlineData(PgLogErrorVerbosity.Terse, PrefixStateWithoutLocation, false)]
    [InlineData(PgLogErrorVerbosity.Verbose, PrefixStateWithoutLocation, true)]
    [InlineData(PgLogErrorVerbosity.Verbose, PrefixStateWithLocation, false)]
    [InlineData(PgLogErrorVerbosity.Verbose, "", false)]
    [InlineData(PgLogErrorVerbosity.Unknown, PrefixStateWithLocation, false)]
    [InlineData(PgLogErrorVerbosity.Unknown, PrefixStateWithoutLocation, false)]
    public void TheOtherFormatIsWhatTheSettingDoesNotNameForTheEntriesOfOneRead(
        PgLogErrorVerbosity verbosity, string raw, bool expected)
    {
        var entries = Read(raw, verbosity);

        Assert.Equal(expected, PgLogEntryAssembler.SawTheOtherFormat(entries, verbosity));
    }

    [Fact]
    public void OneEntryWithALocationLineAmongManyIsTheOtherFormatUnderDefaultButNotUnderVerbose()
    {
        var mixed = Read(PrefixStateWithLocation + PrefixStateWithoutLocation.Replace("[1176]", "[1177]"), PgLogErrorVerbosity.Default);

        Assert.Equal(2, mixed.Count);
        Assert.True(PgLogEntryAssembler.SawTheOtherFormat(mixed, PgLogErrorVerbosity.Default));
        Assert.False(PgLogEntryAssembler.SawTheOtherFormat(mixed, PgLogErrorVerbosity.Verbose));
    }

    /* ---- Forgetting the cached setting (#12078) --------------------------------------------------------------- */

    [Fact]
    public async Task ForgettingTheSettingSendsItsStatementAgainAndLeavesTheFormatAnswers()
    {
        var current = "verbose:configuration file";
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? current : "true:false");

        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));

        current = "default:default";
        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.True(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.False(await PgLogFormatCapability.IsJsonlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(2, connection.VerbosityExecutions);
    }

    [Fact]
    public async Task ForgettingAKeyWithNoEntryOrNoSettingReadSendsNothingAndThrowsNothing()
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "verbose:configuration file" : "true:false");

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");

        Assert.Equal(0, connection.FormatExecutions);
        Assert.Equal(0, connection.VerbosityExecutions);

        Assert.True(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");

        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(0, connection.VerbosityExecutions);
        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.VerbosityExecutions);
    }

    [Theory]
    [InlineData(true, 2)]
    [InlineData(false, 1)]
    public async Task TheRunnerForgetsTheSettingOnlyWhenTheReadSawTheOtherFormat(bool reread, int expectedReads)
    {
        var server = PgReadBinaryFileCapabilityTests.Runtime("gate-target");
        var key = DarlingCollectorRunner.ReadBinaryFileCacheKey(server);
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "default:default" : "false:false");

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, key, CancellationToken.None));

        DarlingCollectorRunner.ForgetPgLogErrorVerbosityIfReread(reread, server);

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, key, CancellationToken.None));
        Assert.Equal(expectedReads, connection.VerbosityExecutions);
        Assert.Equal(1, connection.FormatExecutions);
    }

    /* #12078: an entry that was forgotten once keeps its answer until its lifetime ends. */
    [Fact]
    public async Task TheSettingIsForgottenOnceInALifetimeAndAskedAgainWhenTheLifetimeEnds()
    {
        var current = "verbose:configuration file";
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? current : "true:false");

        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.VerbosityExecutions);

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");
        current = "default:default";

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(2, connection.VerbosityExecutions);

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");
        current = "terse:configuration file";

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(2, connection.VerbosityExecutions);
        Assert.True(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.False(await PgLogFormatCapability.IsJsonlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.FormatExecutions);

        PgLogFormatCapability.Invalidate("target-a");

        Assert.Equal(PgLogErrorVerbosity.Terse, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(3, connection.VerbosityExecutions);

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");
        current = "verbose:command line";

        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(4, connection.VerbosityExecutions);
        Assert.Equal(2, connection.FormatExecutions);
    }

    /* #12078: a lifetime that ends by age is a new entry, so the setting can be forgotten once in it too. */
    [Fact]
    public async Task ALifetimeThatEndsByAgeLetsTheSettingBeForgottenAgain()
    {
        var current = "verbose:configuration file";
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? current : "true:false");

        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(1, connection.VerbosityExecutions);

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");
        current = "default:default";

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(2, connection.VerbosityExecutions);

        PgLogFormatCapability.ForgetErrorVerbosity("target-a");
        current = "terse:configuration file";

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(2, connection.VerbosityExecutions);

        PgLogFormatCapability.CacheTtl = TimeSpan.Zero;

        Assert.Equal(PgLogErrorVerbosity.Terse, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(2, connection.FormatExecutions);
        Assert.Equal(3, connection.VerbosityExecutions);

        PgLogFormatCapability.CacheTtl = TimeSpan.FromHours(1);
        PgLogFormatCapability.ForgetErrorVerbosity("target-a");
        current = "verbose:command line";

        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(2, connection.FormatExecutions);
        Assert.Equal(4, connection.VerbosityExecutions);
    }

    [Fact]
    public async Task TheCachedSettingIsWhatTheEntryHoldsAndSendsNothing()
    {
        var current = "verbose:configuration file";
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? current : "false:false");

        Assert.Equal(PgLogErrorVerbosity.Unknown, PgLogFormatCapability.CachedErrorVerbosity("target-a"));
        Assert.Equal(0, connection.FormatExecutions);
        Assert.Equal(0, connection.VerbosityExecutions);

        Assert.False(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));

        Assert.Equal(PgLogErrorVerbosity.Unknown, PgLogFormatCapability.CachedErrorVerbosity("target-a"));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(0, connection.VerbosityExecutions);

        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));

        Assert.Equal(PgLogErrorVerbosity.Verbose, PgLogFormatCapability.CachedErrorVerbosity("target-a"));
        Assert.Equal(PgLogErrorVerbosity.Unknown, PgLogFormatCapability.CachedErrorVerbosity("target-b"));

        PgLogFormatCapability.CacheTtl = TimeSpan.Zero;

        Assert.Equal(PgLogErrorVerbosity.Verbose, PgLogFormatCapability.CachedErrorVerbosity("target-a"));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(1, connection.VerbosityExecutions);

        PgLogFormatCapability.CacheTtl = TimeSpan.FromHours(1);
        PgLogFormatCapability.ForgetErrorVerbosity("target-a");

        Assert.Equal(PgLogErrorVerbosity.Unknown, PgLogFormatCapability.CachedErrorVerbosity("target-a"));
        Assert.Equal(1, connection.VerbosityExecutions);

        current = "default:default";

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(PgLogErrorVerbosity.Default, PgLogFormatCapability.CachedErrorVerbosity("target-a"));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(2, connection.VerbosityExecutions);
    }

    /* #12078: pins the helper's rule: a failed probe returns the cached setting to a stderr read that asked for it. */
    [Theory]
    [InlineData(true, false, true, PgLogErrorVerbosity.Verbose)]
    [InlineData(true, true, true, PgLogErrorVerbosity.Unknown)]
    [InlineData(false, false, true, PgLogErrorVerbosity.Unknown)]
    [InlineData(false, true, true, PgLogErrorVerbosity.Unknown)]
    [InlineData(true, false, false, PgLogErrorVerbosity.Unknown)]
    public async Task TheSettingForAFailedProbeIsTheCachedOneForAStderrAnswerThatAskedForIt(
        bool readErrorVerbosity, bool usesCsvlog, bool cached, PgLogErrorVerbosity expected)
    {
        var server = PgReadBinaryFileCapabilityTests.Runtime("gate-target");
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "verbose:configuration file" : "false:false");

        if (cached)
        {
            Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(
                connection, DarlingCollectorRunner.ReadBinaryFileCacheKey(server), CancellationToken.None));
        }

        var verbosity = DarlingCollectorRunner.PgLogErrorVerbosityWhenTheProbeFails(readErrorVerbosity, usesCsvlog, server);

        Assert.Equal(expected, verbosity);
        Assert.Equal(cached ? 1 : 0, connection.VerbosityExecutions);
        Assert.Equal(cached ? 1 : 0, connection.FormatExecutions);
    }

    /* ---- The probe ------------------------------------------------------------------------------------------ */

    [Theory]
    [InlineData("terse:configuration file", PgLogErrorVerbosity.Terse)]
    [InlineData("default:default", PgLogErrorVerbosity.Default)]
    [InlineData("verbose:command line", PgLogErrorVerbosity.Verbose)]
    [InlineData("verbose:environment variable", PgLogErrorVerbosity.Verbose)]
    [InlineData("Verbose:Configuration File", PgLogErrorVerbosity.Verbose)]
    public async Task AServerWideSettingMapsToItsValue(string scalar, PgLogErrorVerbosity expected)
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? scalar : "true:false");

        var verbosity = await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None);

        Assert.Equal(expected, verbosity);
    }

    [Theory]
    [InlineData("user")]
    [InlineData("database")]
    [InlineData("database user")]
    [InlineData("session")]
    [InlineData("client")]
    [InlineData("override")]
    [InlineData("interactive")]
    [InlineData("global")]
    [InlineData("test")]
    [InlineData("")]
    public async Task ASettingFromARoleOrSessionLevelSourceIsUnknown(string source)
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "verbose:" + source : "true:false");

        var verbosity = await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None);

        Assert.Equal(PgLogErrorVerbosity.Unknown, verbosity);
    }

    [Theory]
    [InlineData("debug:configuration file")]
    [InlineData(":configuration file")]
    [InlineData("verbose")]
    [InlineData("")]
    public async Task AValueOutsideTheThreeIsUnknown(string scalar)
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? scalar : "true:false");

        var verbosity = await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None);

        Assert.Equal(PgLogErrorVerbosity.Unknown, verbosity);
    }

    [Fact]
    public async Task AMissingRowIsUnknownAndLeavesTheFormatAnswers()
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? null : "true:false");

        var verbosity = await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None);

        Assert.Equal(PgLogErrorVerbosity.Unknown, verbosity);
        Assert.True(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.False(await PgLogFormatCapability.IsJsonlogEnabledAsync(connection, "target-a", CancellationToken.None));
    }

    [Fact]
    public async Task AFailedReadIsUnknownAndLeavesTheCsvlogAndJsonlogAnswers()
    {
        using var connection = new ScriptedConnection(statement =>
            statement == Statement.Verbosity ? throw new InvalidOperationException("permission denied") : "true:true");

        var verbosity = await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None);

        Assert.Equal(PgLogErrorVerbosity.Unknown, verbosity);
        Assert.True(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.True(await PgLogFormatCapability.IsJsonlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.FormatExecutions);
    }

    [Fact]
    public async Task AFailedReadIsNotKeptSoTheNextAskSendsTheStatementAgain()
    {
        var asks = 0;
        using var connection = new ScriptedConnection(statement =>
        {
            if (statement != Statement.Verbosity)
            {
                return "false:true";
            }

            return ++asks == 1 ? throw new InvalidOperationException("permission denied") : "verbose:configuration file";
        });

        Assert.Equal(PgLogErrorVerbosity.Unknown, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));

        Assert.False(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.True(await PgLogFormatCapability.IsJsonlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(2, connection.VerbosityExecutions);
    }

    [Fact]
    public async Task ACancelledReadIsNotSwallowed()
    {
        using var connection = new ScriptedConnection(statement =>
            statement == Statement.Verbosity ? throw new OperationCanceledException() : "false:false");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
    }

    [Fact]
    public async Task TheSettingRidesTheFormatEntryAndIsReadOncePerEntry()
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "verbose:configuration file" : "false:true");

        Assert.False(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.True(await PgLogFormatCapability.IsJsonlogEnabledAsync(connection, "target-a", CancellationToken.None));

        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(1, connection.VerbosityExecutions);
    }

    [Fact]
    public async Task AnAskForTheSettingFirstReadsTheFormatAnswersOnTheSameConnection()
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "default:default" : "true:false");

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.True(await PgLogFormatCapability.IsCsvlogEnabledAsync(connection, "target-a", CancellationToken.None));

        Assert.Equal(1, connection.FormatExecutions);
        Assert.Equal(1, connection.VerbosityExecutions);
    }

    [Fact]
    public async Task InvalidateDropsTheSettingWithTheFormatAnswers()
    {
        var current = "default:default";
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? current : "true:false");

        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));

        current = "verbose:configuration file";
        Assert.Equal(PgLogErrorVerbosity.Default, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));

        PgLogFormatCapability.Invalidate("target-a");

        Assert.Equal(PgLogErrorVerbosity.Verbose, await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None));
        Assert.Equal(2, connection.FormatExecutions);
        Assert.Equal(2, connection.VerbosityExecutions);
    }

    [Fact]
    public async Task TheSettingIsCachedPerTarget()
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "terse:configuration file" : "true:false");

        await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-a", CancellationToken.None);
        await PgLogFormatCapability.ErrorVerbosityAsync(connection, "target-b", CancellationToken.None);

        Assert.Equal(2, connection.VerbosityExecutions);
    }

    /* ---- The runner step ------------------------------------------------------------------------------------ */

    [Theory]
    [InlineData("pg_log_events", PgLogErrorVerbosity.Verbose, 1)]
    [InlineData("pg_deadlocks", PgLogErrorVerbosity.Unknown, 0)]
    public async Task TheRunnerStepSetsTheContextSettingForPgLogEventsOnly(
        string collectorName, PgLogErrorVerbosity expected, int expectedReads)
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "verbose:configuration file" : "true:false");
        var context = new CollectorContext
        {
            ServerId = 1, ServerName = "gate-target", CollectionTime = new DateTime(2026, 12, 18, 0, 0, 0, DateTimeKind.Utc),
            Deltas = new CollectorDeltaCalculator(),
        };

        await DarlingCollectorRunner.ResolvePgLogErrorVerbosityAsync(
            context, collectorName, connection, PgReadBinaryFileCapabilityTests.Runtime("gate-target"), CancellationToken.None);

        Assert.Equal(expected, context.PgLogErrorVerbosity);
        Assert.Equal(expectedReads, connection.VerbosityExecutions);
    }

    /* #12078: a target that routes to csvlog or jsonlog has no stderr reader to read the setting, so nothing is sent. */
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task TheRunnerStepSendsNothingForATargetThatRoutesToCsvlogOrJsonlog(bool usesCsvlog, bool usesJsonlog)
    {
        using var connection = new ScriptedConnection(statement => statement == Statement.Verbosity ? "verbose:configuration file" : "true:false");
        var context = new CollectorContext
        {
            ServerId = 1, ServerName = "gate-target", CollectionTime = new DateTime(2026, 12, 18, 0, 0, 0, DateTimeKind.Utc),
            Deltas = new CollectorDeltaCalculator(),
            PgLogUsesCsvlog = usesCsvlog, PgLogUsesJsonlog = usesJsonlog,
        };

        await DarlingCollectorRunner.ResolvePgLogErrorVerbosityAsync(
            context, "pg_log_events", connection, PgReadBinaryFileCapabilityTests.Runtime("gate-target"), CancellationToken.None);

        Assert.Equal(PgLogErrorVerbosity.Unknown, context.PgLogErrorVerbosity);
        Assert.Equal(0, connection.VerbosityExecutions);
        Assert.Equal(0, connection.FormatExecutions);
    }

    /* ---- A scripted connection: one scalar per statement, counted per statement ------------------------------ */

    private enum Statement
    {
        Format,
        Verbosity,
    }

    private sealed class ScriptedConnection : DbConnection
    {
        private readonly Func<Statement, object?> _scalar;

        public ScriptedConnection(Func<Statement, object?> scalar) => _scalar = scalar;

        public int FormatExecutions;
        public int VerbosityExecutions;

        internal object? Run(string commandText)
        {
            var statement = commandText.Contains(PgLogFormatCapability.ErrorVerbositySql, StringComparison.Ordinal)
                ? Statement.Verbosity
                : Statement.Format;

            if (statement == Statement.Verbosity)
            {
                VerbosityExecutions++;
            }
            else
            {
                FormatExecutions++;
            }

            return _scalar(statement);
        }

        [AllowNull]
        public override string ConnectionString { get; set; } = string.Empty;
        public override string Database => string.Empty;
        public override string DataSource => string.Empty;
        public override string ServerVersion => string.Empty;
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() => new ScriptedCommand(this);

        private sealed class ScriptedCommand : DbCommand
        {
            private readonly ScriptedConnection _owner;

            public ScriptedCommand(ScriptedConnection owner) => _owner = owner;

            [AllowNull]
            public override string CommandText { get; set; } = string.Empty;
            public override int CommandTimeout { get; set; }
            public override CommandType CommandType { get; set; }
            public override UpdateRowSource UpdatedRowSource { get; set; }
            protected override DbConnection? DbConnection { get; set; }
            protected override DbParameterCollection DbParameterCollection => throw new NotSupportedException();
            protected override DbTransaction? DbTransaction { get; set; }
            public override bool DesignTimeVisible { get; set; }
            public override void Cancel() { }
            public override int ExecuteNonQuery() => throw new NotSupportedException();
            public override object? ExecuteScalar() => _owner.Run(CommandText);
            public override void Prepare() { }
            protected override DbParameter CreateDbParameter() => throw new NotSupportedException();
            protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => throw new NotSupportedException();
        }
    }
}
