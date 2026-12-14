/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The CI quarantine (#5942, #10400): <c>ci-select.py quarantine</c> decides which live entries of .github/ci-quarantine.txt a
/// run honors, <c>quarantine-args</c> turns a pull request's decision into the runner arguments that leave them out, and
/// <c>quarantine-verdict</c> tells a dev run's failing shard whether only honored tests failed.
///
/// <para><b>Why.</b> A test that fails intermittently, or that dev's own push broke, fails unrelated pull requests and turns
/// dev red until a fix merges. A live entry sets it aside, but a wrong entry hides a real regression, so every doubt must
/// fail open: the test runs. These cases pin that rule on fixture files and a fixed clock: a live entry leaves its test out of
/// a pull request whether or not dev failed it, and an expired entry, an entry the pull request reaches, an unusable
/// selection and a malformed line each leave it in. A dev run runs the test and tolerates a failure of honored tests alone,
/// and nothing else. One case chains the real <c>map-select</c> into <c>quarantine</c>, so a rename of a selection reason
/// cannot quietly turn the reach check off.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class CiSelectQuarantineGuardTests : IDisposable
{
    private const string Test = "Lite.Tests.OwnTests.Runs";
    private static readonly DateTime Now = new(2026, 10, 16, 12, 0, 0, DateTimeKind.Utc);

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "ci-quarantine-" + Guid.NewGuid().ToString("N"));

    public CiSelectQuarantineGuardTests()
    {
        Directory.CreateDirectory(_dir);
    }

    public void Dispose()
    {
        try
        {
            Directory.Delete(_dir, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    private static string Script() => Path.Combine(ParitySource.RepoRoot(), ".github", "scripts", "ci-select.py");

    private static string Line(string name, DateTime at, string issue = "#5999") =>
        $"{name} | 38903116863 | {at.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)} | {issue}";

    private string Write(string name, params string[] lines)
    {
        var path = Path.Combine(_dir, name);
        File.WriteAllLines(path, lines);
        return path;
    }

    private string Selection(string? reason, bool full = false)
    {
        var why = reason is null ? "{}" : "{\"lite\": {\"OwnTests\": \"" + reason + "\", \"OtherTests\": \"covers a changed file\"}}";
        return Write("selection-" + Guid.NewGuid().ToString("N") + ".json",
            "{\"full\": " + (full ? "true" : "false") + ", \"why\": " + why + "}");
    }

    private (int ExitCode, string Output) Python(params string[] args)
    {
        var psi = new ProcessStartInfo("python")
        {
            WorkingDirectory = ParitySource.RepoRoot(),
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add("-I");
        psi.ArgumentList.Add(Script());
        foreach (var a in args)
        {
            psi.ArgumentList.Add(a);
        }

        using var p = Process.Start(psi) ?? throw new InvalidOperationException("python did not start");
        var stdout = p.StandardOutput.ReadToEndAsync();
        var stderr = p.StandardError.ReadToEndAsync();
        Assert.True(p.WaitForExit(120_000), "ci-select.py did not finish in two minutes");
        return (p.ExitCode, stdout.Result + stderr.Result);
    }

    /// <summary>Runs <c>quarantine</c> at the fixed clock and returns the honored test names and the ignored ones with their reasons.</summary>
    private (List<string> Honored, Dictionary<string, string> Ignored, string Out) Decide(
        string file, string? selection, string mode = "pull_request")
    {
        var outPath = Path.Combine(_dir, "decided-" + Guid.NewGuid().ToString("N") + ".json");
        var args = new List<string> { "quarantine", "--file", file, "--mode", mode, "--now", Now.ToString("o", CultureInfo.InvariantCulture), "--out", outPath };

        if (selection is not null)
        {
            args.Add("--selection");
            args.Add(selection);
        }

        var (exit, output) = Python([.. args]);
        Assert.True(exit == 0, "quarantine failed:\n" + output);
        using var doc = JsonDocument.Parse(File.ReadAllText(outPath));
        var honored = doc.RootElement.GetProperty("honored").EnumerateArray().Select(h => h.GetProperty("name").GetString() ?? "").ToList();
        var ignored = doc.RootElement.GetProperty("ignored").EnumerateArray()
            .ToDictionary(i => i.GetProperty("name").GetString() ?? "", i => i.GetProperty("reason").GetString() ?? "", StringComparer.Ordinal);
        return (honored, ignored, outPath);
    }

    [Fact]
    public void HonoredEntry_LeavesItsTestOut_OfTheRunnerArguments()
    {
        var file = Write("q.txt", "# a comment", "", Line(Test, Now.AddHours(-5)));
        var (honored, ignored, outPath) = Decide(file, Selection(null));

        Assert.Equal([Test], honored);
        Assert.Empty(ignored);
        var (exit, args) = Python("quarantine-args", "--quarantine", outPath, "--suite", "lite");
        Assert.Equal(0, exit);
        Assert.Equal(["-method-", Test], args.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(s => s.Trim()).ToArray());
        Assert.Equal(string.Empty, Python("quarantine-args", "--quarantine", outPath, "--suite", "darling").Output.Trim());
    }

    [Fact]
    public void AnEntryRunsWhenItIsOlderThanSeventyTwoHours_AndNotBefore()
    {
        var file = Write("q.txt", Line(Test, Now.AddHours(-73)), Line("Lite.Tests.OtherTests.Runs", Now.AddHours(-71)));
        var (honored, ignored, _) = Decide(file, Selection(null));

        Assert.Equal(["Lite.Tests.OtherTests.Runs"], honored);
        Assert.Contains("expired", ignored[Test], StringComparison.Ordinal);
    }

    [Fact]
    public void ALiveEntry_LeavesTheTestOutOfAPullRequest_WhileDevIsGreen()
    {
        // #10400: nothing about dev's latest push is read any more. The entry alone, live and unreached, leaves the test out.
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)));
        var (honored, ignored, outPath) = Decide(file, Selection(null));

        Assert.Equal([Test], honored);
        Assert.Empty(ignored);
        Assert.Equal(["-method-", Test], Python("quarantine-args", "--quarantine", outPath, "--suite", "lite").Output
            .Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(x => x.Trim()).ToArray());
    }

    [Fact]
    public void ALineWithNoIssue_AMalformedLine_AndAnExpiredEntry_AreNeverHonored()
    {
        var file = Write("q.txt",
            Test + " | 38903116863 | " + Now.AddHours(-1).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
            "Lite.Tests.OtherTests.Runs | 38903116863 | not a time | #5999",
            Line("Lite.Tests.ThirdTests.Runs", Now.AddHours(-80)));
        var (honored, ignored, _) = Decide(file, Selection(null));

        Assert.Empty(honored);
        Assert.Equal(3, ignored.Count);
        Assert.Equal(2, ignored.Keys.Count(k => k.Contains(" | ", StringComparison.Ordinal)));
        Assert.Contains("expired", ignored["Lite.Tests.ThirdTests.Runs"], StringComparison.Ordinal);
    }

    [Fact]
    public void ADevRun_HonorsALiveEntryWithNoSelection_AndLeavesNothingOut()
    {
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)), Line("Lite.Tests.OtherTests.Runs", Now.AddHours(-73)));
        var (honored, ignored, outPath) = Decide(file, null, "dev");

        Assert.Equal([Test], honored);
        Assert.Contains("expired", ignored["Lite.Tests.OtherTests.Runs"], StringComparison.Ordinal);
        // A dev run runs the test: no `-method-` argument is made for it.
        Assert.Equal(string.Empty, Python("quarantine-args", "--quarantine", outPath, "--suite", "lite").Output.Trim());
    }

    // The runner's own log, as run-ci-leg.ps1 and run-darling-pg-shard.ps1 Tee it (copied from the TestResults/darling-runner log of the
    // failed pull request run 47199220331, leg 7 of 16): no time stamp, a test result indented 4 spaces, its message and trace 6.
    private static string[] Host(string[]? failed = null, int? failedCount = null, int errors = 0, bool summary = true, string[]? passed = null)
    {
        failed ??= [];
        var lines = new List<string>
        {
            "xUnit.net v3 In-Process Runner v4.0.3+384aa7f0b4 (64-bit .NET 10.0.15)",
            "  Discovering: Lite.Tests (method display = ClassAndMethod, method display options = None)",
            "  Discovered:  Lite.Tests (262 test cases to be run)",
            "  Starting:    Lite.Tests (parallel mode = collections [4 threads], stop on fail = off, explicit = off, seed = 1745421034)",
            "StaTestThread: WPF's render engine started, with a first window shown and closed, in 328 ms before the first test body (#7600).",
        };
        foreach (var f in failed)
        {
            lines.Add("    " + f + " [FAIL]");
            lines.Add("      Assert.True() Failure");
            lines.Add("      Stack Trace:");
            lines.Add("        Lite.Tests\\SomeTests.cs(121,0): at " + f + "()");
            lines.Add("        --- End of stack trace from previous location ---");
        }

        foreach (var p in passed ?? [])
        {
            lines.Add("    " + p + " [PASS]");
            lines.Add("      Output:");
            lines.Add("        get_blocking default call: 29,584 bytes (budget 32,768), 30 planted rows.");
        }

        lines.Add("  Finished:    Lite.Tests (ID = '34d7a7c45b5667c6e65b128a4d2d2b03ad0a3b88909c9a5eed0bc38c6ba63edd')");
        if (summary)
        {
            lines.Add("=== TEST EXECUTION SUMMARY ===");
            lines.Add("   Lite.Tests  Total: 548, Errors: " + errors + ", Failed: " + (failedCount ?? failed.Length) + ", Skipped: 0, Not Run: 0, Time: 85.269s");
        }

        return [.. lines];
    }

    // One log per shard, one runner host after another, as the shard scripts' Tee-Object -Append writes it.
    private string Log(params string[][] hosts)
    {
        var lines = new List<string> { "The '-xml' switch has been deprecated in favor of '-result-xml' and will be removed in the next major version", string.Empty };
        foreach (var h in hosts)
        {
            lines.AddRange(h);
        }

        return Write("runner-" + Guid.NewGuid().ToString("N") + ".log", [.. lines]);
    }

    // The runner's exit code for a plain test failure (xUnit.net v3 in-process runner, as real failed CI legs print it).
    private const int TestFailureExit = 1;

    private (int ExitCode, string Output) Verdict(string decision, string log, int chunks, params int[] failedChunks) =>
        VerdictWithExits(decision, log, chunks, [.. failedChunks.Select(n => (n, TestFailureExit))]);

    private (int ExitCode, string Output) VerdictWithExits(string decision, string log, int chunks, params (int Chunk, int Exit)[] failed) =>
        Python("quarantine-verdict", "--quarantine", decision, "--suite", "lite", "--log", log, "--chunks", chunks.ToString(CultureInfo.InvariantCulture),
            "--failed-chunks", string.Join(',', failed.Select(f => f.Chunk.ToString(CultureInfo.InvariantCulture) + ":" + f.Exit.ToString(CultureInfo.InvariantCulture))));

    private string DevDecision(params string[] lines)
    {
        var (_, _, devDecision) = Decide(Write("q-" + Guid.NewGuid().ToString("N") + ".txt", lines), null, "dev");
        return devDecision;
    }

    [Fact]
    public void ADevRunWhoseOnlyFailureIsAQuarantinedTest_IsTolerated_AndPrintsTheFailure()
    {
        var decision = DevDecision(Line(Test, Now.AddHours(-1)));

        var (exit, output) = Verdict(decision, Log(Host([Test]), Host()), 2, 1);

        Assert.Equal(0, exit);
        Assert.Contains(Test, output, StringComparison.Ordinal);
        Assert.Contains("#5999", output, StringComparison.Ordinal);
    }

    [Fact]
    public void ARealRunnerLog_IsReadAsItIsPrinted_NotAsTheActionsApiPrintsIt()
    {
        // #10400 review: the verdict reads the runner's Tee'd log, which has no time stamp. These are the lines of a real failed leg
        // (run 47199220331, leg 7 of 16, trimmed to the failed test, a passing test with output, two skips and the summary).
        const string failing = "Darling.Tests.TrendPayloadBudgetLiveTests.EveryDefaultAnswer_StaysNearTheBudget_AndTheLargestAnswerStaysUnderTheCap";
        var log = Write("real-runner.log",
            "The '-trx' switch has been deprecated in favor of '-result-trx' and will be removed in the next major version",
            "The '-xml' switch has been deprecated in favor of '-result-xml' and will be removed in the next major version",
            "",
            "xUnit.net v3 In-Process Runner v4.0.3+384aa7f0b4 (64-bit .NET 10.0.15)",
            "  Discovering: Darling.Tests (method display = ClassAndMethod, method display options = None)",
            "  Discovered:  Darling.Tests (986 test cases to be run)",
            "  Starting:    Darling.Tests (parallel mode = collections [4 threads], stop on fail = off, explicit = off, seed = 892122843)",
            "StaTestThread: WPF's render engine started, with a first window shown and closed, in 1500 ms before the first test body (#7600).",
            "    " + failing + " [FAIL]",
            "      over the 32,768-byte response budget at default arguments: get_tempdb_trend over 168h is 32,877 bytes (85 points)",
            "      Stack Trace:",
            "        Darling\\Darling.Tests\\TrendPayloadBudgetLiveTests.cs(121,0): at Darling.Tests.TrendPayloadBudgetLiveTests.EveryDefaultAnswer_StaysNearTheBudget_AndTheLargestAnswerStaysUnderTheCap()",
            "        --- End of stack trace from previous location ---",
            "    Darling.Tests.DarlingMcpBlockingBudgetLiveTests.GetBlocking_Default_StaysUnderResponseBudget_WithThirtyRealisticRows [PASS]",
            "      Output:",
            "        get_blocking default call: 29,584 bytes (budget 32,768), 30 planted rows, blocked/blocking SQL text 701/872 chars.",
            "    Darling.Tests.DefaultTraceEventsMemoryGrantLiveSqlTests.CollectorBatch_RequestsASmallMemoryGrant_WholeRolloverSet [SKIP]",
            "      Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live default trace grant test.",
            "  Finished:    Darling.Tests (ID = '9dc5ff56f7ed661231f3d9d83dd6700be6b4a0037974c25945c44d0411c96b24')",
            "=== TEST EXECUTION SUMMARY ===",
            "   Darling.Tests  Total: 1699, Errors: 0, Failed: 1, Skipped: 2, Not Run: 0, Time: 521.384s");
        var decision = DevDecision(Line(failing, Now.AddHours(-1)));

        var (exit, output) = Python("quarantine-verdict", "--quarantine", decision, "--suite", "darling", "--log", log, "--chunks", "1", "--failed-chunks", "1:1");

        Assert.Equal(0, exit);
        Assert.Contains(failing, output, StringComparison.Ordinal);
        // The same real log with a different test quarantined: the failure is not an honored entry, so the run stays red.
        var other = DevDecision(Line("Darling.Tests.SomeOtherTests.Runs", Now.AddHours(-1)));
        Assert.Equal(1, Python("quarantine-verdict", "--quarantine", other, "--suite", "darling", "--log", log, "--chunks", "1", "--failed-chunks", "1:1").ExitCode);
    }

    [Fact]
    public void ADevRun_StillFails_OnAnyFailureThatIsNotAHonoredQuarantinedTest()
    {
        var decision = DevDecision(Line(Test, Now.AddHours(-1)), Line("Lite.Tests.OtherTests.Runs", Now.AddHours(-80)));

        // A live failure beside the quarantined one, a failure whose entry expired, and a failure of no entry at all.
        Assert.Equal(1, Verdict(decision, Log(Host([Test, "Lite.Tests.Real.Broken"])), 1, 1).ExitCode);
        Assert.Equal(1, Verdict(decision, Log(Host(["Lite.Tests.OtherTests.Runs"])), 1, 1).ExitCode);
        // No test failed by name (a crash or a runner fault), and a chunk that never summarized: the failure may be hidden.
        Assert.Equal(1, Verdict(decision, Log(Host()), 1, 1).ExitCode);
        Assert.Equal(1, Verdict(decision, Log(Host([Test], summary: false)), 1, 1).ExitCode);
        Assert.Equal(1, Verdict(decision, Log(Host([Test])), 2, 1).ExitCode);
        // A runner summary that reports errors.
        Assert.Equal(1, Verdict(decision, Log(Host([Test], errors: 1)), 1, 1).ExitCode);
        // The other suite's entry says nothing about a Lite failure, a missing decision tolerates nothing, and so does no failed chunk.
        Assert.Equal(1, Python("quarantine-verdict", "--quarantine", decision, "--suite", "darling", "--log", Log(Host([Test])), "--chunks", "1", "--failed-chunks", "1:1").ExitCode);
        Assert.Equal(1, Verdict(Path.Combine(_dir, "no-decision.json"), Log(Host([Test])), 1, 1).ExitCode);
        Assert.Equal(1, Verdict(decision, Log(Host([Test])), 1).ExitCode);
        Assert.Equal(1, Verdict(decision, Log(Host([Test])), 1, 2).ExitCode);
    }

    [Fact]
    public void EveryChunk_IsJudged_NotOnlyTheOnesTheCallerNamed()
    {
        // #10406 review: chunk 2 holds a real failure but the caller named only chunk 1, so the verdict must still be red.
        var decision = DevDecision(Line(Test, Now.AddHours(-1)));

        Assert.Equal(1, Verdict(decision, Log(Host([Test]), Host(["Lite.Tests.Real.Broken"])), 2, 1).ExitCode);
        // An unnamed chunk that never summarized, or whose summary reports errors, is not known to be clean.
        Assert.Equal(1, Verdict(decision, Log(Host([Test]), Host(summary: false)), 2, 1).ExitCode);
        Assert.Equal(1, Verdict(decision, Log(Host([Test]), Host(errors: 1)), 2, 1).ExitCode);
        // Even a quarantined failure in an unnamed chunk is a failure its exit code did not report, so it is not excused.
        Assert.Equal(1, Verdict(decision, Log(Host([Test]), Host([Test])), 2, 1).ExitCode);
        // A clean unnamed chunk, before or after the failed one, is the tolerated case.
        Assert.Equal(0, Verdict(decision, Log(Host(), Host([Test]), Host()), 3, 2).ExitCode);
    }

    [Fact]
    public void AChunkThatExitedWithAnythingButThePlainTestFailureCode_IsNeverTolerated()
    {
        // #10406 review: a host that printed a clean summary naming a quarantined test and then crashed natively on shutdown.
        var decision = DevDecision(Line(Test, Now.AddHours(-1)));
        var log = Log(Host([Test]), Host());

        Assert.Equal(0, VerdictWithExits(decision, log, 2, (1, TestFailureExit)).ExitCode);
        Assert.Equal(1, VerdictWithExits(decision, log, 2, (1, -1073741819)).ExitCode);
        Assert.Equal(1, VerdictWithExits(decision, log, 2, (1, 134)).ExitCode);
        Assert.Equal(1, VerdictWithExits(decision, log, 2, (1, 2)).ExitCode);
        // Another chunk's plain failure code does not excuse a crashed one.
        var both = Log(Host([Test]), Host([Test]));
        Assert.Equal(1, VerdictWithExits(decision, both, 2, (1, TestFailureExit), (2, -1073741819)).ExitCode);
        Assert.Equal(0, VerdictWithExits(decision, both, 2, (1, TestFailureExit), (2, TestFailureExit)).ExitCode);
    }

    [Fact]
    public void ABareChunkNumber_IsNotAPair_AndToleratesNothing()
    {
        var decision = DevDecision(Line(Test, Now.AddHours(-1)));

        Assert.Equal(1, Python("quarantine-verdict", "--quarantine", decision, "--suite", "lite", "--log", Log(Host([Test])), "--chunks", "1", "--failed-chunks", "1").ExitCode);
    }

    [Fact]
    public void EachFailedChunk_IsJudgedByItself()
    {
        var decision = DevDecision(Line(Test, Now.AddHours(-1)));

        // Chunk 1 failed only on the quarantined test. Chunk 2 exited non-zero but its summary is clean, so something other than a
        // test failed it: the quarantined failure beside it must not excuse it.
        Assert.Equal(1, Verdict(decision, Log(Host([Test]), Host()), 2, 1, 2).ExitCode);
        // A Failed count the [FAIL] lines do not explain is a failure the log does not name.
        Assert.Equal(1, Verdict(decision, Log(Host([Test], failedCount: 2)), 1, 1).ExitCode);
        // Both chunks failed, each only on a quarantined test.
        var two = DevDecision(Line(Test, Now.AddHours(-1)), Line("Lite.Tests.OtherTests.Runs", Now.AddHours(-1)));
        Assert.Equal(0, Verdict(two, Log(Host([Test]), Host(["Lite.Tests.OtherTests.Runs"])), 2, 1, 2).ExitCode);
    }

    [Fact]
    public void TextInsideAFailedTestsOutput_IsNotAResultOrASummary()
    {
        var decision = DevDecision(Line(Test, Now.AddHours(-1)));

        // The quarantined test's own output prints a [FAIL] line and the runner's summary wording. Output is indented deeper than a
        // result, so the first is not a result line and the failure stays the one the summary counts.
        var withNoise = Host([Test]).ToList();
        withNoise.Insert(withNoise.FindIndex(l => l.Contains("Assert.True()", StringComparison.Ordinal)) + 1, "      Lite.Tests.Real.Broken [FAIL]");
        Assert.Equal(0, Verdict(decision, Log(withNoise.ToArray()), 1, 1).ExitCode);

        // A host that died before its summary, whose test output printed a summary-looking line, has no summary of its own.
        var forged = Host([Test], summary: false).ToList();
        forged.Insert(forged.FindIndex(l => l.Contains("Assert.True()", StringComparison.Ordinal)) + 1, "   Lite.Tests  Total: 1, Errors: 0, Failed: 1, Skipped: 0, Not Run: 0, Time: 1s");
        Assert.Equal(1, Verdict(decision, Log(forged.ToArray()), 1, 1).ExitCode);
    }

    [Fact]
    public void AQuarantinedTestThatPasses_IsSaidToHavePassed()
    {
        // A line that never changes is how a fixed test stays quarantined, so a tolerated run names a quarantined test that passed.
        const string other = "Lite.Tests.OtherTests.Runs";
        var decision = DevDecision(Line(Test, Now.AddHours(-1)), Line(other, Now.AddHours(-1)));

        var (exit, output) = Verdict(decision, Log(Host([other], passed: [Test])), 1, 1);

        Assert.Equal(0, exit);
        Assert.Contains("passed on this dev run: " + Test, output, StringComparison.Ordinal);
        Assert.Contains("tolerated on this dev run: " + other, output, StringComparison.Ordinal);
    }

    [Fact]
    public void AWildcardOrASwitch_IsNotATestName()
    {
        // The name becomes `-method- <name>` on a pull request's runner command line, and a runner may take a wildcard there.
        const string nested = "Lite.Tests.OuterTests+InnerTests.Runs";
        var file = Write("q.txt",
            Line("Lite.Tests.*", Now.AddHours(-1)),
            Line("Lite.Tests.OwnTests.*", Now.AddHours(-1)),
            Line("Lite.Tests.OwnTests.Ru?s", Now.AddHours(-1)),
            Line("Lite.Tests.OwnTests.Runs -class Lite.Tests.Other", Now.AddHours(-1)),
            Line("Other.Tests.OwnTests.Runs", Now.AddHours(-1)),
            Line(nested, Now.AddHours(-1)));
        var (honored, ignored, outPath) = Decide(file, Selection(null));

        Assert.Equal([nested], honored);
        Assert.Equal(4, ignored.Keys.Count(k => k.Contains(" | ", StringComparison.Ordinal)));
        Assert.Contains("does not start with", ignored["Other.Tests.OwnTests.Runs"], StringComparison.Ordinal);
        Assert.Equal(["-method-", nested], Python("quarantine-args", "--quarantine", outPath, "--suite", "lite").Output
            .Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(x => x.Trim()).ToArray());
    }

    [Fact]
    public void AClassOnlyName_IsMalformed_AndNeverHonored()
    {
        // #10406 review: the runner's -method filter needs the method, so `Lite.Tests.OwnTests` would be honored and match nothing.
        const string method = "Lite.Tests.OwnTests.Runs";
        var file = Write("q.txt",
            Line("Lite.Tests.OwnTests", Now.AddHours(-1)),
            Line("Lite.Tests", Now.AddHours(-1)),
            Line("Lite.Tests.OuterTests+InnerTests", Now.AddHours(-1)),
            Line(method, Now.AddHours(-1)));
        var (honored, ignored, outPath) = Decide(file, Selection(null));

        Assert.Equal([method], honored);
        Assert.Equal(3, ignored.Keys.Count(k => k.Contains(" | ", StringComparison.Ordinal)));
        Assert.Equal(["-method-", method], Python("quarantine-args", "--quarantine", outPath, "--suite", "lite").Output
            .Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(x => x.Trim()).ToArray());
    }

    [Fact]
    public void APullRequestDecision_ToleratesNoFailure()
    {
        // The test was left out of the pull request's run, so a failure of it there is a contradiction, never a pass.
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)));
        var (_, _, prDecision) = Decide(file, Selection(null));

        Assert.Equal(1, Verdict(prDecision, Log(Host([Test])), 1, 1).ExitCode);
    }

    [Theory]
    [InlineData("own file changed")]
    [InlineData("covers a changed file")]
    [InlineData("text pattern")]
    [InlineData("names a changed symbol")]
    [InlineData("shares a collection with a changed class")]
    public void APullRequestThatReachesTheTest_RunsIt(string reason)
    {
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)));
        var (honored, ignored, _) = Decide(file, Selection(reason));

        Assert.Empty(honored);
        Assert.Contains("reaches it", ignored[Test], StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("reads the tree")]
    [InlineData("guard stage")]
    public void ATestSelectedForEveryChange_IsStillQuarantinedOnAnUnrelatedPullRequest(string reason)
    {
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)));
        var (honored, _, _) = Decide(file, Selection(reason));

        Assert.Equal([Test], honored);
    }

    [Fact]
    public void WhenAnythingIsUnknown_TheTestRuns()
    {
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)), "this line is not an entry");
        Assert.Contains(Decide(file, Selection(null)).Ignored.Keys, k => k.StartsWith("this line", StringComparison.Ordinal));

        // No selection, an unreadable one, and a FULL one say nothing about what the pull request reaches.
        foreach (var selection in new string?[] { null, Write("bad.json", "not json"), Selection(null, full: true) })
        {
            var (h, i, _) = Decide(file, selection);
            Assert.Empty(h);
            Assert.Contains("no usable test map selection", i[Test], StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AnEmptyOrMissingFile_HonorsNothing_AndNeverFails()
    {
        Assert.Empty(Decide(Write("empty.txt"), null).Honored);
        Assert.Empty(Decide(Path.Combine(_dir, "missing.txt"), null).Honored);
    }

    [Fact]
    public void TheRealMapSelection_NamesTheReason_ThatTheReachCheckReads()
    {
        // A tree of two test classes and a map: Other.cs covers Lite/B.cs, Own.cs covers Lite/A.cs.
        var tests = Path.Combine(_dir, "tree", "Lite.Tests");
        Directory.CreateDirectory(tests);
        const string fact = "\n{\n    [Fact]\n    public void Runs() { }\n}\n";
        File.WriteAllText(Path.Combine(tests, "Own.cs"), "public class OwnTests" + fact);
        File.WriteAllText(Path.Combine(tests, "Other.cs"), "public class OtherTests" + fact);
        var map = Write("map.json", "{\"schema\": 1, \"sha\": \"0000000\", \"built_at\": \"" + DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture) + "\", \"tool\": \"synthetic\",",
            " \"files\": [\"Lite.Tests/Own.cs\", \"Lite/A.cs\", \"Lite.Tests/Other.cs\", \"Lite/B.cs\"],",
            " \"classes\": {\"lite\": {\"OwnTests\": {\"own\": 0, \"files\": [1], \"seconds\": 1.0},",
            "                       \"OtherTests\": {\"own\": 2, \"files\": [3], \"seconds\": 1.0}}},",
            " \"text_patterns\": {}}");
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)));

        string SelectionFor(string changed)
        {
            var path = Path.Combine(_dir, "sel-" + Guid.NewGuid().ToString("N") + ".json");
            var (exit, output) = Python("map-select", "--map", map, "--root", Path.Combine(_dir, "tree"), "--drift-file", "-", "--out", path, changed);
            Assert.True(exit == 0, output);
            using var doc = JsonDocument.Parse(File.ReadAllText(path));
            Assert.False(doc.RootElement.GetProperty("full").GetBoolean(), "map-select answered FULL:\n" + output);
            return path;
        }

        // Lite/B.cs reaches OtherTests only: the unrelated pull request leaves the quarantined test out.
        Assert.Equal([Test], Decide(file, SelectionFor("Lite/B.cs")).Honored);
        // Lite/A.cs is covered by OwnTests, and the test's own file is OwnTests: both pull requests run it.
        Assert.Empty(Decide(file, SelectionFor("Lite/A.cs")).Honored);
        Assert.Empty(Decide(file, SelectionFor("Lite.Tests/Own.cs")).Honored);
    }

    [Fact]
    public void TheDevLogReader_TakesTheFailedTestsAndLeavesTheArgumentsOff()
    {
        // The runner prints `    Namespace.Class.Method [FAIL]` (4 spaces, no time stamp); a theory case adds its arguments in parentheses.
        // Output and messages are indented 6, so a [FAIL] in one is not a result.
        var log = Write("job.log",
            "    Lite.Tests.OwnTests.Runs [FAIL]",
            "    Lite.Tests.OwnTests.Theory(a: 1, b: \"x [FAIL]\") [FAIL]",
            "      Assert.Equal() Failure [FAIL] in the middle of a message",
            "      Lite.Tests.OwnTests.FromOutput [FAIL]",
            "    Lite.Tests.OwnTests.Passes [PASS]");
        var psi = new ProcessStartInfo("python")
        {
            WorkingDirectory = ParitySource.RepoRoot(),
            RedirectStandardOutput = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add("-I");
        psi.ArgumentList.Add("-c");
        psi.ArgumentList.Add("import importlib.util, sys; s = importlib.util.spec_from_file_location('cs', sys.argv[1]); m = importlib.util.module_from_spec(s); "
            + "s.loader.exec_module(m); print('\\n'.join(sorted(m.failed_tests_of_log(open(sys.argv[2], encoding='utf-8').read()))))");
        psi.ArgumentList.Add(Script());
        psi.ArgumentList.Add(log);
        using var p = Process.Start(psi) ?? throw new InvalidOperationException("python did not start");
        var stdout = p.StandardOutput.ReadToEnd();
        Assert.True(p.WaitForExit(120_000));
        Assert.Equal(["Lite.Tests.OwnTests.Runs", "Lite.Tests.OwnTests.Theory"],
            stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(s => s.Trim()).ToArray());
    }
}
