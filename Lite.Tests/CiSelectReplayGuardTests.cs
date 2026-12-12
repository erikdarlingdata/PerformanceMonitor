/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Text.RegularExpressions;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Replays the CI failure corpus against the test-selection rules (#5459).
///
/// <para><b>Why.</b> .github/scripts/ci-select.py is the one place the rules for "which test jobs run for these
/// changed files" are kept. .github/ci-history/failures.jsonl holds every run in a month that failed a real test,
/// with its changed files and failing classes. A change to the rules is safe only while each of those failing
/// classes would still have been selected for its run's changed files (a class that is gone from the tree is
/// exempt); the script's <c>--replay</c> checks exactly that and exits non-zero on a miss. A cut that stops selecting a class that has failed
/// before is red before the shards start.</para>
///
/// <para>The few rows the rules miss for a reason that is not a selection gap are listed with the reason in
/// .github/ci-history/replay-accepted.txt; a miss that is not listed there fails this test.</para>
///
/// <para><b>Runs when an input changes (#11437).</b> The class is not in the Guard stage. Its inputs are the selection script and the
/// files the script reads, so a pull request runs it only when one of them changes, through the test map's text patterns (the
/// paths named in this comment count, as the map's rules say): .github/scripts/ci-select.py, .github/workflows/build.yml,
/// .github/darling-paths-filter.yml, .github/lite-paths-filter.yml, .github/darling-tree-paths-filter.yml,
/// .github/ci-history/failures.jsonl, .github/ci-history/replay-accepted.txt, Lite.Tests/Lite.Tests.csproj and
/// Darling/Darling.Tests/Darling.Tests.csproj. A product file cannot change its result. The nightly run runs it whatever changed.</para>
/// </summary>
public sealed class CiSelectReplayGuardTests
{
    private static string Script() => Path.Combine(ParitySource.RepoRoot(), ".github", "scripts", "ci-select.py");

    /// <summary>The longest one run of the script may take. Each run reads every test source in both suites, so its time is the
    /// disk's: 7 to 10 s on a local disk, and 29 to 41 s from a network share in a virtual machine (#9789, measured on an otherwise
    /// idle machine). Under a profiler there, 53 percent of a run is the character walk over the sources and 18 percent is file-status
    /// calls on the share. Four minutes is about six times the slowest run measured, so a machine running several suites at once still
    /// finishes, and a script that hangs still fails.</summary>
    private static readonly TimeSpan s_runLimit = TimeSpan.FromMinutes(4);

    private static (int ExitCode, string Output) RunScript(params string[] args)
    {
        // The script finds the repository from its own path and reads nothing relative to the working folder, so it starts in the
        // temp folder: a working folder on a network share is one a child process can refuse (#9789).
        var psi = new ProcessStartInfo("python")
        {
            WorkingDirectory = Path.GetTempPath(),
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
        Assert.True(p.WaitForExit((int)s_runLimit.TotalMilliseconds), $"ci-select.py did not finish in {s_runLimit.TotalMinutes} minutes");
        return (p.ExitCode, stdout.Result + stderr.Result);
    }

    [Fact]
    public void TheFailureCorpus_ReplaysAgainstTodaysRules_WithNoMiss()
    {
        var (code, output) = RunScript("--replay");

        var summary = Regex.Match(output, @"replay: (\d+) rows, (\d+) failing classes checked");
        Assert.True(summary.Success, "ci-select.py --replay printed no summary:\n" + output);
        Assert.True(int.Parse(summary.Groups[1].Value) >= 700, "the replay read too few corpus rows:\n" + output);
        Assert.True(int.Parse(summary.Groups[2].Value) >= 1500, "the replay checked too few failing classes:\n" + output);
        Assert.True(code == 0, "A failing class would not be selected for its run's changed files under the current rules. "
            + "Narrow the cut, or list the row in .github/ci-history/replay-accepted.txt with the reason it is not a selection gap:\n" + output);
    }

    /// <summary>
    /// A nested test class is reported as <c>Ns.Outer+Inner</c> (some runners write <c>Ns.Outer/Inner</c>). The replay
    /// used to split the name at its last '.', so the "simple name" was <c>Outer+Inner</c>, found no class in the
    /// tree and skipped the failure: a nested class could never be counted as a miss (#5459). It must take the
    /// innermost name, and look the namespace up from the text before the first '+'. The corpus here is one row whose
    /// failures name a real class (this one) behind a nested path; the third failure sits in a namespace no suite owns
    /// and must still be skipped.
    /// </summary>
    [Fact]
    public void ANestedClassFailure_IsCheckedByItsInnermostName_NotSkipped()
    {
        var dir = Path.Combine(Path.GetTempPath(), "ci-replay-nested-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var corpus = Path.Combine(dir, "failures.jsonl");
            File.WriteAllText(corpus,
                "{\"date\":\"2026-10-01\",\"head_sha\":\"0123456789abcdef\",\"event\":\"pull_request\","
                + "\"changed_files\":[\"Lite.Tests/CiSelectReplayGuardTests.cs\"],\"failed_classes\":["
                + "\"Lite.Tests.SomeOuter+CiSelectReplayGuardTests\","
                + "\"Lite.Tests.SomeOuter/CiSelectReplayGuardTests\","
                + "\"Elsewhere.Ns.SomeOuter+CiSelectReplayGuardTests\"]}\n");

            var (_, output) = RunScript("--replay", "--corpus", corpus);

            var summary = Regex.Match(output, @"replay: (\d+) rows, (\d+) failing classes checked, (\d+) exempt");
            Assert.True(summary.Success, "ci-select.py --replay printed no summary:\n" + output);
            Assert.Equal("2", summary.Groups[2].Value);
            Assert.Equal("0", summary.Groups[3].Value);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public void TheDecisions_ForKnownChanges_AreWhatTheWorkflowDocuments()
    {
        var (docsCode, docs) = RunScript("decide", "--event", "pull_request", "README.md");
        Assert.Equal(0, docsCode);
        Assert.Contains("\"docs_fastpath\": true", docs, StringComparison.Ordinal);
        Assert.Contains("\"guard_run\": false", docs, StringComparison.Ordinal);

        var (darlingCode, darling) = RunScript("decide", "--event", "pull_request", "Darling/Darling.Tests/CiSelectProbeTests.cs");
        Assert.Equal(0, darlingCode);
        Assert.Contains("\"darling_pg\": true", darling, StringComparison.Ordinal);
        Assert.Contains("\"lite_mode\": \"reads\"", darling, StringComparison.Ordinal);

        var (liteCode, lite) = RunScript("decide", "--event", "pull_request", "Lite/Services/ProbeService.cs");
        Assert.Equal(0, liteCode);
        Assert.Contains("\"lite_mode\": \"full\"", lite, StringComparison.Ordinal);
        Assert.Contains("\"darling_pg\": false", lite, StringComparison.Ordinal);
    }

    [Fact]
    public void TheCorpus_StaysUnderOneMegabyte_AndCarriesNoRunOrHostIdentifiers()
    {
        var path = Path.Combine(ParitySource.RepoRoot(), ".github", "ci-history", "failures.jsonl");
        Assert.True(new FileInfo(path).Length < 1_000_000, "the committed corpus grew past 1 MB; trim it");

        foreach (var line in File.ReadLines(path))
        {
            Assert.DoesNotContain("\"run_id\"", line, StringComparison.Ordinal);
            Assert.DoesNotContain("\"run_attempt\"", line, StringComparison.Ordinal);
            break;
        }
    }
}
