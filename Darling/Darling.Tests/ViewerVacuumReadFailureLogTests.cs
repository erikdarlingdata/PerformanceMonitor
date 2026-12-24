/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12514: the Viewer logs a failed vacuum-advice read as a warning with its inner cause, at most once per server per gap and as debug in between, and an expected skip as debug.</summary>
public sealed class ViewerVacuumReadFailureLogTests
{
    private static readonly DateTime Start = new(2026, 12, 21, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void AFailedRead_IsOneViewerWarningPerServer_AndAnExpectedSkipIsOnlyDebug()
    {
        var gate = new VacuumReadFailureLogGate();
        var warnings = new List<string>();
        var debugs = new List<string>();
        void Warn(string source, string message) => warnings.Add(message);
        void Debug(string source, string message) => debugs.Add(message);
        var failure = new InvalidOperationException("the read failed", new TimeoutException("the inner cause"));

        ViewerDataService.LogSkippedVacuumSource(gate, 1, Start, "source", failure, readFailed: false, Warn, Debug);
        Assert.Empty(warnings);
        Assert.Single(debugs);

        ViewerDataService.LogSkippedVacuumSource(gate, 1, Start, "source", failure, readFailed: true, Warn, Debug);
        Assert.Single(warnings);
        Assert.Contains("the inner cause", warnings[0]);
        Assert.Single(debugs);

        ViewerDataService.LogSkippedVacuumSource(gate, 1, Start.AddMinutes(1), "source", failure, readFailed: true, Warn, Debug);
        Assert.Single(warnings);
        Assert.Equal(2, debugs.Count);
        Assert.Contains("the inner cause", debugs[1]);

        ViewerDataService.LogSkippedVacuumSource(gate, 2, Start.AddMinutes(1), "source", failure, readFailed: true, Warn, Debug);
        Assert.Equal(2, warnings.Count);
        Assert.Equal(2, debugs.Count);
    }
}
