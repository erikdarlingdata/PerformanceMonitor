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
    public void CancelReasonSql_AndReasonOf_AgreeOnTheFourStoredShapes()
    {
        Assert.Equal("statement_timeout", DarlingPgSlowStatementReader.ReasonOf("canceling statement due to statement timeout"));
        Assert.Equal("lock_timeout", DarlingPgSlowStatementReader.ReasonOf("canceling statement due to lock timeout"));
        Assert.Equal("user_request", DarlingPgSlowStatementReader.ReasonOf("canceling statement due to user request"));
        Assert.Equal("idle_in_transaction_timeout", DarlingPgSlowStatementReader.ReasonOf("terminating connection due to idle-in-transaction timeout"));
        Assert.Null(DarlingPgSlowStatementReader.ReasonOf("duplicate key value violates unique constraint \"x\""));
    }
}
