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

    private string RunnerLog(int chunks, params string[] failed)
    {
        var lines = new List<string>();
        foreach (var f in failed)
        {
            lines.Add("2026-12-04T03:00:00.1000000Z     " + f + " [FAIL]");
            lines.Add("2026-12-04T03:00:00.1000001Z       Assert.True() Failure");
            lines.Add("2026-12-04T03:00:00.1000002Z     " + f + " [FAIL]");
        }

        for (var i = 0; i < chunks; i++)
        {
            lines.Add("2026-12-04T03:00:01.0000000Z    Lite.Tests  Total: 40, Errors: 0, Failed: " + (i == 0 ? failed.Length : 0)
                + ", Skipped: 0, Not Run: 0, Time: 4.2s");
        }

        return Write("runner-" + Guid.NewGuid().ToString("N") + ".log", [.. lines]);
    }

    private (int ExitCode, string Output) Verdict(string decision, string log, int chunks) =>
        Python("quarantine-verdict", "--quarantine", decision, "--suite", "lite", "--log", log, "--chunks", chunks.ToString(CultureInfo.InvariantCulture));

    [Fact]
    public void ADevRunWhoseOnlyFailureIsAQuarantinedTest_IsTolerated_AndPrintsTheFailure()
    {
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)));
        var (_, _, devDecision) = Decide(file, null, "dev");

        var (exit, output) = Verdict(devDecision, RunnerLog(2, Test), 2);

        Assert.Equal(0, exit);
        Assert.Contains(Test, output, StringComparison.Ordinal);
        Assert.Contains("#5999", output, StringComparison.Ordinal);
    }

    [Fact]
    public void ADevRun_StillFails_OnAnyFailureThatIsNotAHonoredQuarantinedTest()
    {
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)), Line("Lite.Tests.OtherTests.Runs", Now.AddHours(-80)));
        var (_, _, devDecision) = Decide(file, null, "dev");

        // A live failure beside the quarantined one, a failure whose entry expired, and a failure of no entry at all.
        Assert.Equal(1, Verdict(devDecision, RunnerLog(1, Test, "Lite.Tests.Real.Broken"), 1).ExitCode);
        Assert.Equal(1, Verdict(devDecision, RunnerLog(1, "Lite.Tests.OtherTests.Runs"), 1).ExitCode);
        // No test failed by name (a crash or a runner fault) and a chunk that never summarized: the failure may be hidden.
        Assert.Equal(1, Verdict(devDecision, RunnerLog(1), 1).ExitCode);
        Assert.Equal(1, Verdict(devDecision, RunnerLog(1, Test), 2).ExitCode);
        // A runner summary that reports errors.
        var errors = Write("errors.log", "2026-12-04T03:00:00.1000000Z     " + Test + " [FAIL]",
            "2026-12-04T03:00:01.0000000Z    Lite.Tests  Total: 40, Errors: 1, Failed: 1, Skipped: 0, Not Run: 0, Time: 4.2s");
        Assert.Equal(1, Verdict(devDecision, errors, 1).ExitCode);
        // The other suite's entry says nothing about a Lite failure, and a missing decision tolerates nothing.
        Assert.Equal(1, Python("quarantine-verdict", "--quarantine", devDecision, "--suite", "darling", "--log", RunnerLog(1, Test), "--chunks", "1").ExitCode);
        Assert.Equal(1, Verdict(Path.Combine(_dir, "no-decision.json"), RunnerLog(1, Test), 1).ExitCode);
    }

    [Fact]
    public void APullRequestDecision_ToleratesNoFailure()
    {
        // The test was left out of the pull request's run, so a failure of it there is a contradiction, never a pass.
        var file = Write("q.txt", Line(Test, Now.AddHours(-1)));
        var (_, _, prDecision) = Decide(file, Selection(null));

        Assert.Equal(1, Verdict(prDecision, RunnerLog(1, Test), 1).ExitCode);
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
        // The runner prints `<time>Z     Namespace.Class.Method [FAIL]`; a theory case adds its arguments in parentheses.
        var log = Write("job.log",
            "2026-10-16T13:00:00.3819926Z     Lite.Tests.OwnTests.Runs [FAIL]",
            "2026-10-16T13:00:00.3819927Z     Lite.Tests.OwnTests.Theory(a: 1, b: \"x [FAIL]\") [FAIL]",
            "2026-10-16T13:00:00.3819928Z       Assert.Equal() Failure [FAIL] in the middle of a message",
            "2026-10-16T13:00:00.3819929Z     Lite.Tests.OwnTests.Passes [PASS]");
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
