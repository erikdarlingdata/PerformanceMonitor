/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The <c>slow_statement</c> family (#12049): real-format <c>log_min_duration_statement</c> lines under the managed (Aurora and RDS)
/// prefix and a plain stderr prefix, simple and extended protocol, and what is and is not stored of the SQL.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PgSlowStatementEventTests
{
    private const string Aurora = "2026-09-18 03:07:12 UTC:192.0.2.10(52345):app_rw@app_db:[4102]:";
    private const string Stderr = "2026-09-18 03:07:12.345 UTC [4102] ";

    private static System.Collections.Generic.List<PgLogEvent> Classify(string text)
        => new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(text);

    [Fact]
    public void SimpleProtocolLine_UnderTheManagedPrefix_LiftsDurationUserAndDatabase_AndMasksTheLiterals()
    {
        var events = Classify(Aurora + "LOG:  duration: 5012.345 ms  statement: SELECT * FROM orders WHERE customer_id = 1007 AND note = 'gift for O''Brien'\n");

        var e = Assert.Single(events);
        Assert.Equal(PgLogFamilies.SlowStatement, e.Family);
        Assert.Equal(5012L, e.Metrics.DurationMs);
        Assert.Equal("app_rw", e.UserName);
        Assert.Equal("app_db", e.DatabaseName);
        Assert.Equal(4102, e.Pid);
        Assert.StartsWith("duration: 5012.345 ms  statement: SELECT * FROM orders WHERE customer_id = ?", e.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("1007", e.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("Brien", e.Message, StringComparison.Ordinal);
        Assert.NotNull(e.StatementFingerprint);
    }

    [Fact]
    public void ExtendedProtocolForms_UnderThePlainPrefix_AreClaimed_AndTheParametersLineIsNeverStored()
    {
        var events = Classify(
            Stderr + "LOG:  duration: 1.500 ms  parse S_1: SELECT id FROM users WHERE email = $1\n"
            + Stderr + "LOG:  duration: 2.250 ms  bind <unnamed>: SELECT id FROM users WHERE email = $1\n"
            + Stderr + "DETAIL:  parameters: $1 = 'alice@example.com'\n"
            + Stderr + "LOG:  duration: 40123.000 ms  execute S_1: SELECT id FROM users WHERE email = $1\n"
            + Stderr + "DETAIL:  parameters: $1 = 'bob@example.com'\n");

        Assert.Equal(3, events.Count);
        Assert.All(events, e => Assert.Equal(PgLogFamilies.SlowStatement, e.Family));
        Assert.Equal(new long?[] { 2, 2, 40123 }, events.Select(e => e.Metrics.DurationMs).ToArray());
        Assert.Contains("parse S_1:", events[0].Message, StringComparison.Ordinal);
        Assert.Contains("bind <unnamed>:", events[1].Message, StringComparison.Ordinal);
        Assert.Contains("execute S_1: SELECT id FROM users WHERE email = $1", events[2].Message, StringComparison.Ordinal);
        Assert.All(events, e => Assert.Null(e.Detail));
        Assert.All(events, e => Assert.DoesNotContain("example.com", e.Message, StringComparison.Ordinal));

        /* One statement shape recurs to one fingerprint whatever the values. */
        Assert.Equal(events[0].StatementFingerprint, events[2].StatementFingerprint);
    }

    private const string Monitor = "pgmonitor";

    /// <summary>One slow-statement line under the managed prefix for <paramref name="who"/>. A newline in the SQL is written the way the
    /// server writes it, as a tab-indented continuation line.</summary>
    private static string SlowLine(string who, int pid, string head, string sql)
        => "2026-09-18 03:07:12 UTC:192.0.2.10(52345):" + who + "@app_db:[" + pid + "]:LOG:  duration: 1001.234 ms  " + head + ": "
            + sql.Replace("\n", "\n\t", StringComparison.Ordinal) + "\n";

    /// <summary>
    /// #12086: the wait sampler's one-second sleeps, logged by a target whose <c>log_min_duration_statement</c> is a second or lower,
    /// are not the target's slow statements. The text is the sampler's own (<see cref="PgWaitSamplingCollector.SamplerSleepLoggedText"/>),
    /// in the simple and the extended protocol form, from the monitoring login. The same text from another login, a user's own
    /// <c>pg_sleep</c>, and the sampler's statement without the service's marker are still stored.
    /// </summary>
    [Fact]
    public void TheSamplersOwnSleepStatements_FromTheMonitoringLogin_AreNotStored_AndEveryOtherPgSleepIs()
    {
        var sleep = PgWaitSamplingCollector.SamplerSleepLoggedText;
        var log =
            SlowLine(Monitor, 5001, "statement", sleep)
            + SlowLine(Monitor, 5002, "execute <unnamed>", sleep)
            + SlowLine(Monitor, 5003, "execute S_1", sleep)
            + SlowLine("app_rw", 5004, "statement", sleep)
            + SlowLine(Monitor, 5005, "statement", "SELECT pg_sleep(1)")
            + SlowLine("app_rw", 5006, "statement", "SELECT pg_sleep(30)")
            + SlowLine(Monitor, 5007, "statement", "SELECT pg_sleep(5)\n" + PgOwnStatement.Marker);

        var stored = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(PgLogEntryAssembler.Assemble(log), Monitor);

        Assert.Equal(new[] { 5004, 5005, 5006, 5007 }, stored.Select(e => e.Pid).ToArray());
        Assert.All(stored, e => Assert.Equal(PgLogFamilies.SlowStatement, e.Family));

        /* A host that does not know the login keeps every line that names a user. */
        var unknownLogin = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(PgLogEntryAssembler.Assemble(log));
        Assert.Equal(7, unknownLogin.Count);

        /* A prefix with no %u names no user, so the service's own text decides. */
        var noUser = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(
            PgLogEntryAssembler.Assemble(Stderr + "LOG:  duration: 1001.234 ms  statement: " + sleep.Replace("\n", "\n\t", StringComparison.Ordinal) + "\n"), Monitor);
        Assert.Empty(noUser);
    }

    [Fact]
    public void LinesThatAreNotStatementDurations_AreNotClaimed()
    {
        var events = Classify(
            Aurora + "LOG:  duration: 3.000 ms\n"
            + Aurora + "LOG:  duration: 5000.000 ms  plan:\n\tQuery Text: select 1\n\tResult  (cost=0.00..0.01 rows=1 width=4)\n");

        Assert.DoesNotContain(events, e => e.Family == PgLogFamilies.SlowStatement);
    }

    [Fact]
    public void AStatementThatCannotBeReadToItsEnd_IsWithheldWholeRatherThanStoredWithItsLiteral()
    {
        var events = Classify(Aurora + "LOG:  duration: 9000.000 ms  statement: SELECT 'secret-pin-4821 FROM orders\n");

        var e = Assert.Single(events);
        Assert.DoesNotContain("4821", e.Message, StringComparison.Ordinal);
        Assert.Contains(PgLogTextRedactor.WithheldStatement, e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ReasonOf_NamesTheFourStoredShapes_AndNothingElse()
    {
        Assert.Equal("statement_timeout", DarlingPgSlowStatementReader.ReasonOf("canceling statement due to statement timeout"));
        Assert.Equal("lock_timeout", DarlingPgSlowStatementReader.ReasonOf("canceling statement due to lock timeout"));
        Assert.Equal("user_request", DarlingPgSlowStatementReader.ReasonOf("canceling statement due to user request"));
        Assert.Equal("idle_in_transaction_timeout", DarlingPgSlowStatementReader.ReasonOf("terminating connection due to idle-in-transaction timeout"));
        Assert.Null(DarlingPgSlowStatementReader.ReasonOf("duplicate key value violates unique constraint \"x\""));
    }
}
