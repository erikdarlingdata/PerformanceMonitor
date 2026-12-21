/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12514: a failed vacuum-advice read reaches the service log as a warning at most once per server per gap, and a skipped source the store simply
/// does not have stays a debug line. The clock is passed in, so nothing here waits.
/// </summary>
public sealed class VacuumReadFailureLogTests
{
    private static readonly DateTime Start = new(2026, 12, 21, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void TheGate_LetsOneFailurePerServerThrough_UntilTheGapPasses_AndWhenTheClockStepsBack()
    {
        var gate = new VacuumReadFailureLogGate();
        var justInside = VacuumReadFailureLogGate.MinGap - TimeSpan.FromMinutes(1);

        Assert.True(gate.IsDue(1, Start));
        Assert.False(gate.IsDue(1, Start + justInside));
        Assert.True(gate.IsDue(2, Start + justInside));
        Assert.True(gate.IsDue(1, Start + VacuumReadFailureLogGate.MinGap));
        Assert.False(gate.IsDue(1, Start + VacuumReadFailureLogGate.MinGap + justInside));
        Assert.True(gate.IsDue(1, Start));
    }

    [Fact]
    public void AFailedRead_IsOneWarningPerServer_AndAnExpectedSkipIsOnlyDebug()
    {
        var gate = new VacuumReadFailureLogGate();
        var logger = new CapturingTestLogger();
        var failure = new InvalidOperationException("the read failed");

        DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 1, Start, "source", new InvalidOperationException("no table"), readFailed: false);
        Assert.Equal(0, logger.CountAtLevel(LogLevel.Warning));
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Debug));

        DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 1, Start, "source", failure, readFailed: true);
        DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 1, Start.AddMinutes(1), "source", failure, readFailed: true);
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Same(failure, Assert.Single(logger.ExceptionsAtLevel(LogLevel.Warning)));

        DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 2, Start.AddMinutes(1), "source", failure, readFailed: true);
        Assert.Equal(2, logger.CountAtLevel(LogLevel.Warning));
    }
}
