/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12001: command line words that named something the command line does not have or left something out. A frequency that is not a
/// number is refused in the verb's own words (the executor's answer names an MCP argument), <c>--help</c> lists
/// <c>--reset-password-key</c>, a server that is skipped as already monitored says nothing was changed and where to go, and
/// <c>--validate-config</c> takes <c>--config &lt;path&gt;</c> as well as a bare path.
/// </summary>
public sealed class CliMessageWordingTests
{
    [Fact]
    public async Task TheCommandLineWords_NameNothingItDoesNotHave_ListTheResetVerb_AndSayWhatASkippedServerWasNotGiven()
    {
        /* A frequency that is not a number: the executor's answer names args_json, which a command line does not have. */
        var output = new StringWriter();
        var error = new StringWriter();
        var code = await DarlingCliCommands.SetCollectorColumnAsync(
            CollectorScheduleColumn.FrequencyMinutes, new[] { "wait_stats", "abc" }, output, error, TestContext.Current.CancellationToken);

        Assert.Equal(DarlingCliCommands.CollectorToggleExitCode.UsageOrConfig, code);
        Assert.Contains("--set-collector-frequency", error.ToString(), StringComparison.Ordinal);
        Assert.Contains("'abc'", error.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("args_json", error.ToString() + output.ToString(), StringComparison.Ordinal);

        Assert.Contains("--reset-password-key", DarlingCliCommands.UsageText(), StringComparison.Ordinal);

        /* A server skipped as already monitored: the exit code stays 0, and the line says nothing was changed and the password was not checked. */
        var (lines, exit) = DarlingCliCommands.FormatAddServerOutcome(
            """{"added":0,"skipped":1,"failed":0,"results":[{"server":"sql01","status":"duplicate","detail":"Already monitored; skipped."}]}""");
        Assert.Equal(0, exit);
        var advice = Assert.Single(lines, l => l.Contains("--edit-server", StringComparison.Ordinal));
        Assert.Contains("nothing was changed", advice, StringComparison.Ordinal);
        Assert.Contains("password given for it was not checked", advice, StringComparison.Ordinal);
        Assert.Contains("--set-login-password", advice, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateConfig_TakesABarePath_OrConfigAndAPath_AndRefusesAConfigWithNoPath()
    {
        foreach (var (argsAfterVerb, expected) in new (string[], string?)[]
        {
            (Array.Empty<string>(), null),
            (new[] { "C:\\cfg\\darling.json" }, "C:\\cfg\\darling.json"),
            (new[] { "--config", "C:\\cfg\\darling.json" }, "C:\\cfg\\darling.json"),
            (new[] { "--CONFIG", "/etc/darling.json" }, "/etc/darling.json"),
        })
        {
            Assert.True(DarlingCliCommands.TryReadValidateConfigPath(argsAfterVerb, out var path, out var error));
            Assert.Equal(expected, path);
            Assert.Null(error);
        }

        foreach (var missing in new[] { new[] { "--config" }, new[] { "--config", "--json" } })
        {
            Assert.False(DarlingCliCommands.TryReadValidateConfigPath(missing, out var path, out var error));
            Assert.Null(path);
            Assert.Contains("--config needs a path", error, StringComparison.Ordinal);
        }
    }
}
