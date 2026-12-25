/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The scenarios of one Node harness, run once in one Node process and read by each test (#13088). <c>run-scenarios.mjs</c> gives every
/// scenario its own worker, so none sees another's globals or modules. A test is skipped when Node is not installed.
/// </summary>
internal sealed class NodeScenarios
{
    private readonly string _harness;
    private readonly Lazy<Dictionary<string, Result>?> _results;

    public NodeScenarios(string harness, params string[] scenarios)
    {
        _harness = harness;
        _results = new(() => RunAll(harness, scenarios));
    }

    private sealed record Result(int Code, string Stdout, string Stderr, bool TimedOut);

    /// <summary>What <paramref name="scenario"/> printed, trimmed. Fails when it timed out or ended with an error.</summary>
    public string Output(string scenario)
    {
        var results = _results.Value;
        Assert.SkipWhen(results is null, "Node is not installed, so the shipped page script cannot be run.");
        Assert.True(results!.TryGetValue(scenario, out var result), scenario + " is not in the list of scenarios to run for " + _harness);
        Assert.False(result!.TimedOut, _harness + " did not finish in 20 s for scenario " + scenario);
        Assert.True(result.Code == 0, _harness + " failed for scenario " + scenario + ": " + result.Stderr);
        return result.Stdout.Trim();
    }

    private static Dictionary<string, Result>? RunAll(string harness, string[] scenarios)
    {
        var psi = new ProcessStartInfo("node")
        {
            RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false,
            StandardOutputEncoding = Encoding.UTF8, StandardErrorEncoding = Encoding.UTF8,
        };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "run-scenarios.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", harness));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        foreach (var scenario in scenarios)
        {
            psi.ArgumentList.Add(scenario);
        }

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception ex) when (ex.NativeErrorCode == 2) // no such file: any other start failure must fail the class
        {
            return null;
        }

        using (proc)
        {
            /* The runner ends each scenario at its own limit, so this one is only for a runner that hangs. */
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEndAsync();
            if (!proc.WaitForExit(120000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("run-scenarios.mjs did not finish in 120 s for " + harness);
            }

            Assert.True(proc.ExitCode == 0, "run-scenarios.mjs failed for " + harness + ": " + error.Result);
            return JsonSerializer.Deserialize<Dictionary<string, Result>>(output.Result, JsonSerializerOptions.Web);
        }
    }
}
