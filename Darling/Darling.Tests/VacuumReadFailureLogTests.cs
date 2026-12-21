/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12514: a failed vacuum-advice read reaches the service log as a warning at most once per server per gap and as a debug line in between, and a
/// skipped source the store simply does not have is a debug line. The clock is passed in, so nothing here waits.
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
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Debug));

        DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 1, Start.AddMinutes(1), "source", failure, readFailed: true);
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Equal(2, logger.CountAtLevel(LogLevel.Debug));
        Assert.Same(failure, Assert.Single(logger.ExceptionsAtLevel(LogLevel.Warning)));
        Assert.Same(failure, logger.ExceptionsAtLevel(LogLevel.Debug)[1]);

        DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 2, Start.AddMinutes(1), "source", failure, readFailed: true);
        Assert.Equal(2, logger.CountAtLevel(LogLevel.Warning));
        Assert.Equal(2, logger.CountAtLevel(LogLevel.Debug));
    }

    /* Covers IsFailedRead. Each catch in ReadAsync passes it the call's token; ReadAsync cannot be driven here, as a
       cancelled token stops ReadTablesAsync before any catch. */
    [Fact]
    public void AReadThatFaultsOnACancelledCall_IsAnExpectedSkip_AndLogsNoWarning()
    {
        var faults = new Exception[]
        {
            new ObjectDisposedException("data source"),
            new NpgsqlException("Exception while reading from stream", new IOException("closed")),
            new PostgresException("terminating connection due to administrator command", "FATAL", "FATAL", "57P01"),
        };
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        foreach (var fault in faults)
        {
            var gate = new VacuumReadFailureLogGate();
            var logger = new CapturingTestLogger();

            var failedWhileCancelled = DarlingPgVacuumAdvice.IsFailedRead(fault, missingTableIsExpected: false, cancelled.Token);
            DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 1, Start, "source", fault, failedWhileCancelled);
            Assert.Equal(0, logger.CountAtLevel(LogLevel.Warning));
            Assert.Equal(1, logger.CountAtLevel(LogLevel.Debug));

            var failedWhileLive = DarlingPgVacuumAdvice.IsFailedRead(fault, missingTableIsExpected: false, CancellationToken.None);
            DarlingMcpPgAutovacuumTools.LogSkippedSource(logger, gate, 1, Start, "source", fault, failedWhileLive);
            Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        }
    }

    [Fact]
    public void AMissingTable_IsAnExpectedSkip_OnlyWhereTheCallerSaysTheStoreMayBeBelowTheRung()
    {
        var missing = new PostgresException("relation does not exist", "ERROR", "ERROR", PostgresErrorCodes.UndefinedTable);
        var otherFault = new PostgresException("column does not exist", "ERROR", "ERROR", PostgresErrorCodes.UndefinedColumn);

        Assert.False(DarlingPgVacuumAdvice.IsFailedRead(missing, missingTableIsExpected: true, CancellationToken.None));
        Assert.True(DarlingPgVacuumAdvice.IsFailedRead(missing, missingTableIsExpected: false, CancellationToken.None));
        Assert.True(DarlingPgVacuumAdvice.IsFailedRead(otherFault, missingTableIsExpected: true, CancellationToken.None));
    }
}
