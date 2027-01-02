/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>The arguments of <c>--recompress-plan-dim</c> (#2076).</summary>
public sealed class PlanDimRecompressionTests
{
    [Theory]
    [InlineData(new string[0], null, false, DarlingCliCommands.RecompressVacuumMode.Auto, false)]
    [InlineData(new[] { "--dry-run" }, null, true, DarlingCliCommands.RecompressVacuumMode.Auto, false)]
    [InlineData(new[] { "--no-vacuum-full" }, null, false, DarlingCliCommands.RecompressVacuumMode.Skip, false)]
    [InlineData(new[] { "--vacuum-full" }, null, false, DarlingCliCommands.RecompressVacuumMode.Force, false)]
    [InlineData(new[] { "C:\\x\\darling.json", "--dry-run" }, "C:\\x\\darling.json", true, DarlingCliCommands.RecompressVacuumMode.Auto, false)]
    [InlineData(new[] { "--DRY-RUN", "--VACUUM-FULL" }, null, true, DarlingCliCommands.RecompressVacuumMode.Force, false)]
    [InlineData(new[] { "--vaccum-full" }, null, false, DarlingCliCommands.RecompressVacuumMode.Auto, true)]
    public void ParseRecompressArgs_PinsTheFlagGrammar_AndRefusesTypos(
        string[] rest, string? configPath, bool dryRun, DarlingCliCommands.RecompressVacuumMode mode, bool errors)
    {
        /* The typo case is the point of refusing unknown --flags: '--vaccum-full' silently treated as a
           CONFIG PATH would fail config load with a misleading message — or worse, load a default config
           and run against the wrong store. */
        var parsed = DarlingCliCommands.ParseRecompressArgs(rest);
        if (errors)
        {
            Assert.NotNull(parsed.Error);
            return;
        }

        Assert.Null(parsed.Error);
        Assert.Equal(configPath, parsed.ConfigPath);
        Assert.Equal(dryRun, parsed.DryRun);
        Assert.Equal(mode, parsed.Mode);
    }
}
