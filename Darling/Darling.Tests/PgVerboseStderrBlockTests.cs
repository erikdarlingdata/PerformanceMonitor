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
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12065: under <c>log_error_verbosity = verbose</c> every primary stderr line carries the SQLSTATE and ': ' between the
/// severity and the message (<c>LOG:  00000: duration: ...</c>, <c>ERROR:  40P01: deadlock detected</c>). The stderr
/// plan and deadlock block patterns accept that token as a FIXED literal (<c>00000: </c> for a plan, <c>40P01: </c> for
/// a deadlock) and nothing wider. The fixtures are PostgreSQL 16 and 17 samples with made-up names; each verbose sample
/// is read beside its default twin, which is the same text with the token and the LOCATION lines taken out. The forged
/// twins carry the token in the forged text and still yield nothing, on a default server and on a verbose one. The live
/// cases run both SQL spellings on a real server through <c>regexp_matches</c>, with the settings the server already has.
/// </summary>
[Collection("live-postgres")]
public sealed class PgVerboseStderrBlockTests
{
    /* auto_explain's JSON, as the K1 samples carry it, without the tab PostgreSQL puts in front of each line. */
    private const string K1PlanJson = """
        {
          "Query Text": "SELECT order_id, customer_id, total FROM app.orders WHERE customer_id = 17;",
          "Plan": {
            "Node Type": "Bitmap Heap Scan",
            "Parallel Aware": false,
            "Async Capable": false,
            "Relation Name": "orders",
            "Alias": "orders",
            "Startup Cost": 4.19,
            "Total Cost": 7.25,
            "Plan Rows": 5,
            "Plan Width": 14,
            "Recheck Cond": "(customer_id = 17)",
            "Plans": [
              {
                "Node Type": "Bitmap Index Scan",
                "Parent Relationship": "Outer",
                "Parallel Aware": false,
                "Async Capable": false,
                "Index Name": "orders_customer_idx",
                "Startup Cost": 0.00,
                "Total Cost": 4.18,
                "Plan Rows": 5,
                "Plan Width": 0,
                "Index Cond": "(customer_id = 17)"
              }
            ]
          }
        }
        """;

    private const string K1Header16 = "2026-12-18 16:09:01.179 UTC [855] -1054052726095886344 LOG:  00000: duration: 0.024 ms  plan:";
    private const string K1Location16 = "2026-12-18 16:09:01.179 UTC [855] -1054052726095886344 LOCATION:  explain_ExecutorEnd, auto_explain.c:429";
    private const string K1Header17 = "2026-12-18 16:09:01.525 UTC [855] 7028414536849372058 LOG:  00000: duration: 0.021 ms  plan:";
    private const string K1Location17 = "2026-12-18 16:09:01.525 UTC [855] 7028414536849372058 LOCATION:  explain_ExecutorEnd, auto_explain.c:431";

    /* The managed prefix '%t:%r:%u@%d:[%p]:' has no %Q, so no query id sits between the pid and the label. */
    private const string K1HeaderManaged = "2026-12-18 16:13:06 UTC:[local]:app_user@postgres:[146]:LOG:  00000: duration: 0.029 ms  plan:";
    private const string K1LocationManaged = "2026-12-18 16:13:06 UTC:[local]:app_user@postgres:[146]:LOCATION:  explain_ExecutorEnd, auto_explain.c:429";

    /* The same managed prefix with %Q added, the shape plan_attribution asks for: the id sits between the pid and the label. */
    private const string K1HeaderManagedWithQueryId = "2026-12-18 16:13:06 UTC:[local]:app_user@postgres:[146]:-1054052726095886344 LOG:  00000: duration: 0.029 ms  plan:";

    /* The K2 deadlock entries, header to STATEMENT. A continuation line starts with the tab marker. */
    private const string K2Space16 = """
        2026-12-18 16:09:04.730 UTC [898] -8367725318678152245 ERROR:  40P01: deadlock detected
        2026-12-18 16:09:04.730 UTC [898] -8367725318678152245 DETAIL:  Process 898 waits for ShareLock on transaction 812; blocked by process 907.
        <TAB>Process 907 waits for ShareLock on transaction 811; blocked by process 898.
        <TAB>Process 898: UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        <TAB>Process 907: UPDATE app.orders SET total = total + 2 WHERE order_id = 1;
        2026-12-18 16:09:04.730 UTC [898] -8367725318678152245 HINT:  See server log for query details.
        2026-12-18 16:09:04.730 UTC [898] -8367725318678152245 CONTEXT:  while updating tuple (2,132) in relation "orders"
        2026-12-18 16:09:04.730 UTC [898] -8367725318678152245 LOCATION:  DeadLockReport, deadlock.c:1130
        2026-12-18 16:09:04.730 UTC [898] -8367725318678152245 STATEMENT:  UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        """;

    private const string K2Space17 = """
        2026-12-18 16:09:05.074 UTC [898] 1553720027812881586 ERROR:  40P01: deadlock detected
        2026-12-18 16:09:05.074 UTC [898] 1553720027812881586 DETAIL:  Process 898 waits for ShareLock on transaction 821; blocked by process 907.
        <TAB>Process 907 waits for ShareLock on transaction 820; blocked by process 898.
        <TAB>Process 898: UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        <TAB>Process 907: UPDATE app.orders SET total = total + 2 WHERE order_id = 1;
        2026-12-18 16:09:05.074 UTC [898] 1553720027812881586 HINT:  See server log for query details.
        2026-12-18 16:09:05.074 UTC [898] 1553720027812881586 CONTEXT:  while updating tuple (2,132) in relation "orders"
        2026-12-18 16:09:05.074 UTC [898] 1553720027812881586 LOCATION:  DeadLockReport, deadlock.c:1130
        2026-12-18 16:09:05.074 UTC [898] 1553720027812881586 STATEMENT:  UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        """;

    private const string K2Managed16 = """
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[189]:ERROR:  40P01: deadlock detected
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[189]:DETAIL:  Process 189 waits for ShareLock on transaction 790; blocked by process 198.
        <TAB>Process 198 waits for ShareLock on transaction 789; blocked by process 189.
        <TAB>Process 189: UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        <TAB>Process 198: UPDATE app.orders SET total = total + 2 WHERE order_id = 1;
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[189]:HINT:  See server log for query details.
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[189]:CONTEXT:  while updating tuple (0,2) in relation "orders"
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[189]:LOCATION:  DeadLockReport, deadlock.c:1130
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[189]:STATEMENT:  UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        """;

    private const string K2Managed17 = """
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[190]:ERROR:  40P01: deadlock detected
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[190]:DETAIL:  Process 190 waits for ShareLock on transaction 798; blocked by process 199.
        <TAB>Process 199 waits for ShareLock on transaction 797; blocked by process 190.
        <TAB>Process 190: UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        <TAB>Process 199: UPDATE app.orders SET total = total + 2 WHERE order_id = 1;
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[190]:HINT:  See server log for query details.
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[190]:CONTEXT:  while updating tuple (0,2) in relation "orders"
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[190]:LOCATION:  DeadLockReport, deadlock.c:1130
        2026-12-18 16:13:10 UTC:[local]:app_user@postgres:[190]:STATEMENT:  UPDATE app.orders SET total = total + 1 WHERE order_id = 2;
        """;

    private static string Wire(string raw) =>
        raw.Replace("\r\n", "\n", StringComparison.Ordinal).Replace("<TAB>", "\t", StringComparison.Ordinal) + "\n";

    private static string PlanBlock(string header, string location) =>
        header + "\n"
        + string.Concat(K1PlanJson.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n').Select(line => "\t" + line + "\n"))
        + location + "\n";

    /// <summary>What a default server writes for the same event: no SQLSTATE token and no LOCATION line.</summary>
    private static string DefaultTwin(string verbose) =>
        Regex.Replace(
            verbose
                .Replace("LOG:  00000: ", "LOG:  ", StringComparison.Ordinal)
                .Replace("ERROR:  40P01: ", "ERROR:  ", StringComparison.Ordinal),
            @"^[^\n]*LOCATION:  [^\n]*\n",
            string.Empty,
            RegexOptions.Multiline,
            TimeSpan.FromSeconds(5));

    private static string K1(int major) =>
        major == 16 ? PlanBlock(K1Header16, K1Location16) : PlanBlock(K1Header17, K1Location17);

    private static string K2(string which) => Wire(which switch
    {
        "space16" => K2Space16,
        "space17" => K2Space17,
        "managed16" => K2Managed16,
        _ => K2Managed17,
    });

    // ---------------------------------------------------------------- plans, verbose beside default

    [Theory]
    [InlineData(16, -1054052726095886344L, 0.024)]
    [InlineData(17, 7028414536849372058L, 0.021)]
    public void AVerboseK1Plan_IsReadLikeItsDefaultTwin(int major, long queryId, double durationMs)
    {
        var verbose = K1(major);

        var plan = Assert.Single(PgPlanLogParser.Extract(verbose, "%m [%p] %Q "));
        var twin = Assert.Single(PgPlanLogParser.Extract(DefaultTwin(verbose), "%m [%p] %Q "));

        Assert.Equal(twin, plan);
        Assert.Equal(queryId, plan.QueryId);
        Assert.Equal(durationMs, plan.DurationMs, 3);
        Assert.True(plan.NodeCount > 0);
        Assert.False(string.IsNullOrEmpty(plan.PlanHash));
    }

    /// <summary>The managed prefix has no %Q, so neither the verbose text nor its default twin carries a query id for the
    /// pattern to read: both yield no plan. The token changes nothing about that rule.</summary>
    [Fact]
    public void AVerboseK1Plan_UnderTheManagedPrefixWithNoQueryId_YieldsWhatItsDefaultTwinYields()
    {
        var verbose = PlanBlock(K1HeaderManaged, K1LocationManaged);

        var plans = PgPlanLogParser.Extract(verbose);
        var twinPlans = PgPlanLogParser.Extract(DefaultTwin(verbose));

        Assert.Equal(twinPlans.Count, plans.Count);
        Assert.Empty(plans);
    }

    [Fact]
    public void AVerboseK1Plan_UnderTheManagedPrefixWithTheQueryId_IsReadLikeItsDefaultTwin()
    {
        var verbose = PlanBlock(K1HeaderManagedWithQueryId, K1LocationManaged);

        var plan = Assert.Single(PgPlanLogParser.Extract(verbose, "%t:%r:%u@%d:[%p]:%Q "));
        var twin = Assert.Single(PgPlanLogParser.Extract(DefaultTwin(verbose), "%t:%r:%u@%d:[%p]:%Q "));

        Assert.Equal(twin, plan);
        Assert.Equal(-1054052726095886344L, plan.QueryId);
    }

    /// <summary>A verbose plan, its LOCATION line, and a second verbose plan: two plans, each with its own id.</summary>
    [Fact]
    public void TwoVerbosePlansWithALocationLineBetweenThem_YieldTwoPlans()
    {
        var plans = PgPlanLogParser.Extract(K1(16) + K1(17), "%m [%p] %Q ");

        Assert.Equal(2, plans.Count);
        Assert.Equal(-1054052726095886344L, plans[0].QueryId);
        Assert.Equal(7028414536849372058L, plans[1].QueryId);
    }

    // ---------------------------------------------------------------- the fixed literal

    /// <summary>The token is the literal 00000 and one space, never "any five characters": a different state, a repeated
    /// token, a missing or a doubled space, and a token that is not the one the severity belongs to all yield no plan.</summary>
    [Theory]
    [InlineData("00001: ")]
    [InlineData("40P01: ")]
    [InlineData("XXXXX: ")]
    [InlineData("00000:")]
    [InlineData("00000:  ")]
    [InlineData("00000: 00000: ")]
    [InlineData(" 00000: ")]
    [InlineData("0000: ")]
    public void ATokenThatIsNotExactlyTheFixedLiteral_YieldsNoPlan(string token)
    {
        var log = "2026-12-18 16:09:01.179 UTC [855] 424242 LOG:  " + token + "duration: 0.024 ms  plan:\n"
            + "\t{\"Plan\": {\"Node Type\": \"Result\"}}\n";

        Assert.Empty(PgPlanLogParser.Extract(log));
        Assert.Equal(-1, PgPlanLogParser.UnfinishedTailStart(log + "2026-12-18 16:09:02.000 UTC [855] 0 LOG:  00000: ready\n"));
    }

    [Theory]
    [InlineData("40001: ")]
    [InlineData("00000: ")]
    [InlineData("XXXXX: ")]
    [InlineData("40P01:")]
    [InlineData("40P01:  ")]
    [InlineData("40P01: 40P01: ")]
    [InlineData(" 40P01: ")]
    public void ATokenThatIsNotExactlyTheFixedLiteral_YieldsNoDeadlock(string token)
    {
        var log = "2026-12-18 16:09:04.730 UTC [898] 1 ERROR:  " + token + "deadlock detected\n"
            + "2026-12-18 16:09:04.730 UTC [898] 1 DETAIL:  Process 898 waits for ShareLock on transaction 812; blocked by process 907.\n"
            + "\tProcess 907 waits for ShareLock on transaction 811; blocked by process 898.\n"
            + "2026-12-18 16:09:04.730 UTC [898] 1 HINT:  See server log for query details.\n";

        Assert.Empty(PgDeadlockLogParser.Extract(log));
    }

    // ---------------------------------------------------------------- unfinished tails

    [Fact]
    public void AVerbosePlanCutInsideItsJson_IsFoundAsAnUnfinishedTail_LikeItsDefaultTwin()
    {
        var whole = K1(16);
        var cut = K1Header17 + "\n\t{\n\t  \"Query Text\": \"SELECT 1;\",\n\t  \"Plan\": {\n\t    \"Node Type\": \"Seq";

        Assert.Equal(whole.Length, PgPlanLogParser.UnfinishedTailStart(whole + cut));

        var twinWhole = DefaultTwin(whole);
        Assert.Equal(twinWhole.Length, PgPlanLogParser.UnfinishedTailStart(twinWhole + DefaultTwin(cut)));

        var cutAtALineEnd = K1Header17 + "\n\t{\n\t  \"Query Text\": \"SELECT 1;\",\n";

        Assert.Equal(whole.Length, PgPlanLogParser.UnfinishedTailStart(whole + cutAtALineEnd));
    }

    [Fact]
    public void AVerbosePlanCutRightAfterItsHeader_IsFoundAsAnUnfinishedTail_LikeItsDefaultTwin()
    {
        var whole = K1(16);

        Assert.Equal(whole.Length, PgPlanLogParser.UnfinishedTailStart(whole + K1Header17 + "\n"));
        Assert.Equal(whole.Length, PgPlanLogParser.UnfinishedTailStart(whole + K1Header17));

        var twinWhole = DefaultTwin(whole);
        Assert.Equal(twinWhole.Length, PgPlanLogParser.UnfinishedTailStart(twinWhole + DefaultTwin(K1Header17) + "\n"));
    }

    [Fact]
    public void AWholeVerbosePlan_IsNotAnUnfinishedTail()
    {
        Assert.Equal(-1, PgPlanLogParser.UnfinishedTailStart(K1(16)));
        Assert.Equal(-1, PgPlanLogParser.UnfinishedTailStart(K1(16) + K1(17)));
    }

    // ---------------------------------------------------------------- deadlocks, verbose beside default

    [Theory]
    [InlineData("space16", 898, 812)]
    [InlineData("space17", 898, 821)]
    [InlineData("managed16", 189, 790)]
    [InlineData("managed17", 190, 798)]
    public void AVerboseK2Deadlock_IsReadLikeItsDefaultTwin(string which, int victimPid, int transaction)
    {
        var verbose = K2(which);

        var deadlock = Assert.Single(PgDeadlockLogParser.Extract(verbose));
        var twin = Assert.Single(PgDeadlockLogParser.Extract(DefaultTwin(verbose)));

        Assert.Equal(twin, deadlock);
        Assert.Equal(victimPid, deadlock.VictimPid);
        Assert.Equal(2, deadlock.ParticipantCount);
        Assert.Equal("ShareLock", deadlock.LockModes);
        Assert.Contains("transaction " + transaction, deadlock.Resources, StringComparison.Ordinal);
    }

    /// <summary>The route that hands the assembler one candidate (the SQL routes): the entry's message reads
    /// <c>40P01: deadlock detected</c> there, and the report is still read.</summary>
    [Fact]
    public void FromReport_ReadsAVerboseCandidate_LikeItsDefaultTwin()
    {
        const string header = "2026-12-18 16:09:04.730 UTC [898] 1 ERROR:  ";
        const string detail = "2026-12-18 16:09:04.730 UTC [898] 1 DETAIL:  Process 898 waits for ShareLock on transaction 812; blocked by process 907.\n"
            + "\tProcess 907 waits for ShareLock on transaction 811; blocked by process 898.\n"
            + "2026-12-18 16:09:04.730 UTC [898] 1 HINT:  See server log for query details.\n";

        var verbose = PgDeadlockLogParser.FromReport(header + "40P01: deadlock detected\n" + detail);
        var plain = PgDeadlockLogParser.FromReport(header + "deadlock detected\n" + detail);

        Assert.NotNull(verbose);
        Assert.Equal(plain, verbose);
    }

    // ---------------------------------------------------------------- forged twins: plans

    private const string RealPlanLines = "\t{\n\t  \"Plan\": { \"Node Type\": \"Result\" }\n\t}\n";

    private static string Tok(bool verboseServer) => verboseServer ? "00000: " : string.Empty;

    /* The genuine block the forged text sits beside: written by a verbose server with the token, by a default one without. */
    private static string RealPlan(bool verboseServer) =>
        "2026-08-25 14:50:11.111 UTC [81] 510393640047350727 LOG:  " + Tok(verboseServer) + "duration: 11.877 ms  plan:\n" + RealPlanLines;

    /// <summary>#4008: the forged header inside a STATEMENT echo, now carrying the token, is not read. The line-start anchor
    /// refuses it: the forged text is never the first character of a raw physical line.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AForgedHeaderInsideAStatementEcho_CarryingTheToken_YieldsNoPlan(bool verboseServer)
    {
        var log =
            "2026-08-25 14:50:05.299 UTC [58] 0 ERROR:  " + (verboseServer ? "42601: " : string.Empty) + "syntax error at or near \"{\" at character 60\n"
            + "2026-08-25 14:50:05.299 UTC [58] 0 STATEMENT:  SELECT 1 -- [1] 7 LOG:  00000: duration: 1.0 ms  plan:\n"
            + "\t{\"Plan\": {\"Node Type\": \"Seq Scan\", \"Relation Name\": \"HUNTER2_LEAK\", \"Alias\": \"card 4111111111111111\"}}\n"
            + RealPlan(verboseServer);

        var plan = Assert.Single(PgPlanLogParser.Extract(log));
        Assert.Equal(510393640047350727, plan.QueryId);
        Assert.DoesNotContain("HUNTER2_LEAK", plan.PlanJson, StringComparison.Ordinal);
    }

    /// <summary>#4008, the managed prefix: the gap before the pid bracket excludes '[', so the first bracket is the only one
    /// reachable and the forged one behind it stays out of reach, token or not.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AForgedHeaderBehindARealColonPrefixedBracket_CarryingTheToken_YieldsNoPlan(bool verboseServer)
    {
        var log =
            "2026-08-25 14:50:05 UTC:192.0.2.10(52345):app_user@app_db:[58]:0 STATEMENT:  SELECT 1 -- [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n"
            + "\t{\"Plan\": {\"Node Type\": \"Seq Scan\", \"Relation Name\": \"HUNTER2_LEAK_COLON\"}}\n"
            + RealPlan(verboseServer);

        var plan = Assert.Single(PgPlanLogParser.Extract(log));
        Assert.Equal(510393640047350727, plan.QueryId);
        Assert.DoesNotContain("HUNTER2_LEAK_COLON", plan.PlanJson, StringComparison.Ordinal);
    }

    /// <summary>#7182: a pid bracket right after the time zone is not a header the pattern reads, with the token too.</summary>
    [Theory]
    [InlineData("2026-11-03 13:00:00 UTC[123] 456 LOG:  00000: duration: 11.877 ms  plan:\n")]
    [InlineData("2026-11-03 13:00:00.123 UTC[123] 456 LOG:  00000: duration: 11.877 ms  plan:\n")]
    public void APidBracketRightAfterTheTimeZone_CarryingTheToken_YieldsNoPlan(string header)
    {
        Assert.Empty(PgPlanLogParser.Extract(header + RealPlanLines));
    }

    /// <summary>#4008: the gap passes the exact text [local] and never the real pid bracket, so a forged header behind both
    /// stays out of reach with the token too.</summary>
    [Theory]
    [InlineData("2026-08-25 14:50:05 UTC:[local]:app_user@app_db:[58]:0 STATEMENT:  SELECT 1 -- [local] [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n", false)]
    [InlineData("2026-08-25 14:50:05.299 UTC [local] [58] 0 STATEMENT:  SELECT 1 -- [local] [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n", false)]
    [InlineData("2026-08-25 14:50:05 UTC:[local]:app_user@app_db:[58]:0 STATEMENT:  SELECT 1 -- [local] [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n", true)]
    [InlineData("2026-08-25 14:50:05.299 UTC [local] [58] 0 STATEMENT:  SELECT 1 -- [local] [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n", true)]
    public void AForgedHeaderBehindARealBracketAndALocalBracket_CarryingTheToken_YieldsNoPlan(string forgedLine, bool verboseServer)
    {
        var log = forgedLine
            + "\t{\"Plan\": {\"Node Type\": \"Seq Scan\", \"Relation Name\": \"HUNTER2_LEAK_LOCAL\"}}\n"
            + RealPlan(verboseServer);

        var plan = Assert.Single(PgPlanLogParser.Extract(log));
        Assert.Equal(510393640047350727, plan.QueryId);
        Assert.DoesNotContain("HUNTER2_LEAK_LOCAL", plan.PlanJson, StringComparison.Ordinal);
    }

    /// <summary>#4008: a custom prefix with fields before the pid reaches only the first bracket.</summary>
    [Fact]
    public void AForgedHeaderBehindARealBracketUnderACustomPrefix_CarryingTheToken_YieldsNoPlan()
    {
        var log =
            "2026-08-25 14:50:05 UTC app_user@app_db [58] 0 STATEMENT:  SELECT 1 -- [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n"
            + "\t{\"Plan\": {\"Node Type\": \"Seq Scan\", \"Relation Name\": \"HUNTER2_LEAK_CUSTOM\"}}\n";

        Assert.Empty(PgPlanLogParser.Extract(log));
    }

    /// <summary>#4501: an all-digit application name under '%m [%p] %a ' is not a query id, with the token too. The id is
    /// trusted from the target's own prefix, and the token changes nothing about which escape renders there.</summary>
    [Fact]
    public void AnAllDigitApplicationName_UnderTheV17Prefix_WithTheToken_AttachesNoQueryId()
    {
        var body = "2026-09-27 00:00:00.000 UTC [1234] 987654321 LOG:  00000: duration: 1.234 ms  plan:\n"
            + "\t{\n\t  \"Plan\": {\n\t    \"Node Type\": \"Seq Scan\",\n\t    \"Relation Name\": \"t\"\n\t  }\n\t}\n";

        Assert.Equal(0, Assert.Single(PgPlanLogParser.Extract(body, "%m [%p] %a ")).QueryId);
        Assert.Equal(987654321, Assert.Single(PgPlanLogParser.Extract(body, "%m [%p] %Q ")).QueryId);
    }

    // ---------------------------------------------------------------- forged twins: deadlocks

    private static string Dead(bool token) => "ERROR:  " + (token ? "40P01: " : string.Empty) + "deadlock detected";

    private static string RealDeadlock(bool verboseServer) =>
        "2026-08-26 22:25:24.100 UTC [1549] 322048460535975151 " + Dead(verboseServer) + "\n"
        + "2026-08-26 22:25:24.100 UTC [1549] 322048460535975151 DETAIL:  Process 1549 waits for ShareLock on transaction 809; blocked by process 1556.\n"
        + "\tProcess 1556 waits for ShareLock on transaction 808; blocked by process 1549.\n"
        + "2026-08-26 22:25:24.100 UTC [1549] 322048460535975151 HINT:  See server log for query details.\n";

    /// <summary>#4005: a statement's literal holding a report's words, now with the token, is not a report. The label rule
    /// refuses it: the assembler reads the label the line itself carries, never one inside the text.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AStatementLiteralHoldingAReport_CarryingTheToken_IsNotReadAsOne(bool verboseServer)
    {
        var forged =
            "2026-08-26 22:25:24.100 UTC [1600] LOG:  statement: SELECT 'x ERROR:  40P01: deadlock detected\n"
            + "\tDETAIL:  Process 1 waits for ShareLock on transaction 5; blocked by process 2.\n"
            + "\tProcess 2 waits for ShareLock on transaction 6; blocked by process 1.\n"
            + "\t'\n"
            + "2026-08-26 22:25:24.200 UTC [1601] FEHLER:  Verklemmung entdeckt: SELECT 'ERROR:  40P01: deadlock detected\n"
            + "2026-08-26 22:25:24.200 UTC [1601] DETAIL:  Process 3 waits for ShareLock on transaction 7; blocked by process 4.\n"
            + "\tProcess 4 waits for ShareLock on transaction 8; blocked by process 3.\n";

        Assert.Empty(PgDeadlockLogParser.Extract(forged));
        Assert.Equal(1549, Assert.Single(PgDeadlockLogParser.Extract(forged + RealDeadlock(verboseServer))).VictimPid);
    }

    /// <summary>#4014: a STATEMENT companion echoing a report's header, with the token. The gap before the label may not
    /// cross a field label's ':  ', so the echoed header is out of reach.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AStatementCompanionEchoingAReport_CarryingTheToken_IsNotReadAsOne(bool verboseServer)
    {
        var forged =
            "2026-09-23 10:00:02.000 UTC [7777] STATEMENT:  SELECT 1 -- ERROR:  40P01: deadlock detected\n"
            + "\tDETAIL:  Process 1 waits for ShareLock on transaction 5; blocked by process 2.\n"
            + "\tProcess 2 waits for ShareLock on transaction 6; blocked by process 1.\n";

        Assert.Empty(PgDeadlockLogParser.Extract(forged));
        Assert.Equal(1549, Assert.Single(PgDeadlockLogParser.Extract(forged + RealDeadlock(verboseServer))).VictimPid);
    }

    /// <summary>#4014, the managed prefix: the gap before the pid bracket excludes '[', so a forged header behind the real
    /// bracket is not reached, with the token too.</summary>
    [Fact]
    public void AForgedHeaderBehindARealColonPrefixedBracket_CarryingTheToken_IsNotReadAsOne()
    {
        var forged =
            "2026-08-25 14:50:05 UTC:192.0.2.10(52345):app_user@app_db:[58]:STATEMENT:  SELECT 1 -- [1] ERROR:  40P01: deadlock detected\n"
            + "\tDETAIL:  Process 11 waits for ShareLock on transaction 5; blocked by process 12.\n"
            + "\tProcess 12 waits for ShareLock on transaction 6; blocked by process 11.\n";

        Assert.Empty(PgDeadlockLogParser.Extract(forged));
    }

    /// <summary>#4041: under a custom prefix the gap stops at the first bracket and at a field label, with the token too.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AForgedHeaderUnderACustomPrefix_CarryingTheToken_IsNotReadAsOne(bool verboseServer)
    {
        var forged =
            "2026-08-25 14:50:05.000 UTC app_user@app_db [58] STATEMENT:  SELECT 1 -- [1] ERROR:  40P01: deadlock detected\n"
            + "\tDETAIL:  Process 11 waits for ShareLock on transaction 5; blocked by process 12.\n"
            + "\tProcess 12 waits for ShareLock on transaction 6; blocked by process 11.\n"
            + "2026-08-25 14:50:05.000 UTC app_user@app_db LOG:  statement: SELECT 'x [2] ERROR:  40P01: deadlock detected\n"
            + "\tDETAIL:  Process 21 waits for ShareLock on transaction 7; blocked by process 22.\n"
            + "\tProcess 22 waits for ShareLock on transaction 8; blocked by process 21.\n";
        var real = RealDeadlock(verboseServer).Replace("2026-08-26 22:25:24.100 UTC [1549] ", "2026-08-26 22:25:24.100 UTC app_user@app_db [1549] ", StringComparison.Ordinal);

        Assert.Empty(PgDeadlockLogParser.Extract(forged));
        Assert.Equal(1549, Assert.Single(PgDeadlockLogParser.Extract(forged + real)).VictimPid);
    }

    /// <summary>#4058: <c>IsRaiseShaped</c> still runs on the stderr route's entry. A verbose report whose CONTEXT is a
    /// PL/pgSQL RAISE frame is refused, and the same report with a lock-wait frame is read.</summary>
    [Fact]
    public void ARaiseShapedVerboseReport_IsRefused_AndARealOneIsRead()
    {
        const string head = "2026-12-18 16:09:04.730 UTC [898] 1 ERROR:  40P01: deadlock detected\n"
            + "2026-12-18 16:09:04.730 UTC [898] 1 DETAIL:  Process 898 waits for ShareLock on transaction 812; blocked by process 907.\n"
            + "\tProcess 907 waits for ShareLock on transaction 811; blocked by process 898.\n"
            + "2026-12-18 16:09:04.730 UTC [898] 1 HINT:  See server log for query details.\n";

        Assert.NotNull(PgDeadlockLogParser.FromReport(head));
        Assert.NotNull(PgDeadlockLogParser.FromReport(
            head + "2026-12-18 16:09:04.730 UTC [898] 1 CONTEXT:  while updating tuple (2,132) in relation \"orders\"\n"));
        Assert.Null(PgDeadlockLogParser.FromReport(
            head + "2026-12-18 16:09:04.730 UTC [898] 1 CONTEXT:  PL/pgSQL function forge_deadlock() line 3 at RAISE\n"));
    }

    // ---------------------------------------------------------------- the SQL spellings, on a live server

    private static async Task<List<string[]>> MatchesAsync(string text, string pattern)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a throwaway PostgreSQL to run the live verbose-block test.");

        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand("SELECT m FROM regexp_matches(@text, @pattern, 'gn') AS mm(m)", connection);
        command.Parameters.AddWithValue("text", text);
        command.Parameters.AddWithValue("pattern", pattern);
        await using var reader = await command.ExecuteReaderAsync(ct);

        var matches = new List<string[]>();
        while (await reader.ReadAsync(ct))
        {
            matches.Add(reader.GetFieldValue<string[]>(0));
        }

        return matches;
    }

    private static Task<List<string[]>> PlanMatchesAsync(string text) =>
        MatchesAsync(text, PgPlanCaptureCollector.PlanBlockPatternSql);

    /// <summary>The K1 verbose text through the plan pattern the pg_read_file routes ship: one match, the same three groups
    /// as the default twin (query id, duration, plan lines).</summary>
    [Theory]
    [InlineData(16)]
    [InlineData(17)]
    public async Task TheSqlPlanPattern_ReadsAVerboseK1Plan_LikeItsDefaultTwin(int major)
    {
        var verbose = K1(major);

        var m = Assert.Single(await PlanMatchesAsync(verbose));
        var twin = Assert.Single(await PlanMatchesAsync(DefaultTwin(verbose)));

        Assert.Equal(3, m.Length);
        Assert.Equal(twin, m);
        Assert.Equal(major == 16 ? "-1054052726095886344" : "7028414536849372058", m[0]);
        Assert.Equal(major == 16 ? "0.024" : "0.021", m[1]);
        Assert.Contains("Bitmap Heap Scan", m[2], StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheSqlPlanPattern_ReadsAVerboseManagedPrefixPlanWithAQueryId_AndNoneWithout()
    {
        var withId = PlanBlock(K1HeaderManagedWithQueryId, K1LocationManaged);
        var withoutId = PlanBlock(K1HeaderManaged, K1LocationManaged);

        var m = Assert.Single(await PlanMatchesAsync(withId));
        Assert.Equal("-1054052726095886344", m[0]);
        Assert.Equal(m, Assert.Single(await PlanMatchesAsync(DefaultTwin(withId))));

        Assert.Empty(await PlanMatchesAsync(withoutId));
        Assert.Empty(await PlanMatchesAsync(DefaultTwin(withoutId)));
    }

    [Theory]
    [InlineData("00001: ")]
    [InlineData("40P01: ")]
    [InlineData("00000:")]
    [InlineData("00000: 00000: ")]
    public async Task TheSqlPlanPattern_RefusesATokenThatIsNotTheFixedLiteral(string token)
    {
        var text = "2026-12-18 16:09:01.179 UTC [855] 424242 LOG:  " + token + "duration: 0.024 ms  plan:\n" + RealPlanLines;

        Assert.Empty(await PlanMatchesAsync(text));
    }

    /// <summary>The #7182 forged shapes of the plan pattern, each carrying the token, still match nothing.</summary>
    [Theory]
    [InlineData("2026-08-25 14:50:05 UTC:[local]:app_user@app_db:[58]:0 STATEMENT:  SELECT 1 -- [local] [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n")]
    [InlineData("2026-08-25 14:50:05.299 UTC [local] [58] 0 STATEMENT:  SELECT 1 -- [local] [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n")]
    [InlineData("2026-08-25 14:50:05 UTC:192.0.2.10(52345):app_user@app_db:[58]:0 STATEMENT:  SELECT 1 -- [1] 424242 LOG:  00000: duration: 1.0 ms  plan:\n")]
    [InlineData("2026-11-03 13:00:00 UTC[123] 456 LOG:  00000: duration: 11.877 ms  plan:\n")]
    [InlineData("2026-11-03 13:00:00.123 UTC[123] 456 LOG:  00000: duration: 11.877 ms  plan:\n")]
    public async Task TheSqlPlanPattern_RefusesAForgedHeaderCarryingTheToken(string forgedLine)
    {
        Assert.Empty(await PlanMatchesAsync(forgedLine + "\t{\"Plan\": {\"Node Type\": \"Seq Scan\", \"Relation Name\": \"HUNTER2_LEAK_SQL\"}}\n"));
    }

    /// <summary>The deadlock pattern as the collector ships it, lifted out of its own SQL for the text or the binary route.</summary>
    private static string ShippedDeadlockPattern(bool binaryRoute)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "verbose-block",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            LogHashKey = TestLogHashKeys.Fixed,
            PgReadBinaryFileGranted = binaryRoute,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 18,
                PostgresVersionNum = 180000,
            },
        };
        var sql = PgDeadlocksCollector.Instance.BuildQuery(context).Text;
        var match = Regex.Match(sql, binaryRoute
            ? @"regexp_matches\(\s*pg_catalog\.encode\(tail\.body, 'escape'\),\s*'(?<pattern>[^']*)',\s*'gn'\)"
            : @"regexp_matches\(\s*tail\.body,\s*'(?<pattern>[^']*)',\s*'gn'\)");
        Assert.True(match.Success, "PgDeadlocksCollector's SQL no longer carries the regexp_matches over the log body for this route");
        return match.Groups["pattern"].Value;
    }

    private static async Task<List<string>> DeadlockCandidatesAsync(string text, bool binaryRoute)
    {
        var matches = await MatchesAsync(text, ShippedDeadlockPattern(binaryRoute));

        return matches.Select(m => m[0]).ToList();
    }

    /// <summary>The K2 verbose text through the deadlock pattern of each pg_read_file route: one candidate, and the report it
    /// gives is the one the default twin gives.</summary>
    [Theory]
    [InlineData("space16", false)]
    [InlineData("space17", false)]
    [InlineData("managed16", false)]
    [InlineData("managed17", false)]
    [InlineData("space16", true)]
    [InlineData("space17", true)]
    [InlineData("managed16", true)]
    [InlineData("managed17", true)]
    public async Task TheSqlDeadlockPattern_OffersAVerboseK2Report_LikeItsDefaultTwin(string which, bool binaryRoute)
    {
        var verbose = K2(which);

        var candidate = Assert.Single(await DeadlockCandidatesAsync(verbose, binaryRoute));
        var twinCandidate = Assert.Single(await DeadlockCandidatesAsync(DefaultTwin(verbose), binaryRoute));

        var deadlock = PgDeadlockLogParser.FromReport(candidate);
        Assert.NotNull(deadlock);
        Assert.Equal(PgDeadlockLogParser.FromReport(twinCandidate), deadlock);
        Assert.Equal(Assert.Single(PgDeadlockLogParser.Extract(verbose)), deadlock.Value);
    }

    [Theory]
    [InlineData("40001: ", false)]
    [InlineData("00000: ", false)]
    [InlineData("40P01:", false)]
    [InlineData("40P01: 40P01: ", false)]
    [InlineData("40001: ", true)]
    [InlineData("40P01:", true)]
    public async Task TheSqlDeadlockPattern_RefusesATokenThatIsNotTheFixedLiteral(string token, bool binaryRoute)
    {
        var text = "2026-12-18 16:09:04.730 UTC [898] 1 ERROR:  " + token + "deadlock detected\n"
            + "2026-12-18 16:09:04.730 UTC [898] 1 DETAIL:  Process 898 waits for ShareLock on transaction 812; blocked by process 907.\n"
            + "\tProcess 907 waits for ShareLock on transaction 811; blocked by process 898.\n"
            + "2026-12-18 16:09:04.730 UTC [898] 1 HINT:  See server log for query details.\n";

        Assert.Empty(await DeadlockCandidatesAsync(text, binaryRoute));
    }

    /// <summary>The forged shapes of the candidate pattern, each carrying the token, are not offered as candidates, and a
    /// genuine verbose report after them still is.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheSqlDeadlockPattern_RefusesAForgedHeaderCarryingTheToken_AndStillOffersARealReport(bool binaryRoute)
    {
        const string forgedTail = "ERROR:  40P01: deadlock detected\n"
            + "\tDETAIL:  Process 1 waits for ShareLock on transaction 5; blocked by process 2.\n"
            + "\tProcess 2 waits for ShareLock on transaction 6; blocked by process 1.\n";

        Assert.Empty(await DeadlockCandidatesAsync("2026-09-23 10:00:02.000 UTC [7777] STATEMENT:  SELECT 1 -- " + forgedTail, binaryRoute));
        Assert.Empty(await DeadlockCandidatesAsync("2026-08-26 22:25:24.100 UTC [1600] LOG:  statement: SELECT 'x " + forgedTail, binaryRoute));
        Assert.Empty(await DeadlockCandidatesAsync(
            "2026-09-23 10:00:02.000 UTC app_user@app_db [7777] STATEMENT:  SELECT 1 -- [1] " + forgedTail, binaryRoute));
        Assert.Empty(await DeadlockCandidatesAsync(
            "2026-09-23 10:00:02.000 UTC app_user@app_db LOG:  statement: SELECT 'x [1] " + forgedTail, binaryRoute));
        Assert.Empty(await DeadlockCandidatesAsync(
            "2026-09-23 10:00:02.000 UTC [local] [7777] STATEMENT:  SELECT 1 -- [local] [1] " + forgedTail, binaryRoute));

        Assert.Single(await DeadlockCandidatesAsync(
            "2026-09-23 10:00:02.000 UTC [7777] STATEMENT:  SELECT 1 -- " + forgedTail + RealDeadlock(verboseServer: true), binaryRoute));
    }
}
