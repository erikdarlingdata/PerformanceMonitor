// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>#4605: the hourly-raw-edges count guard runs under its own statement timeout, shorter than the panel's.</summary>
public class ComposeHourlyEdgesRunnerTests
{
    [Fact]
    public void TheGuardTimeout_IsTheSmallerOf15sAndTheComposeDeadline_FromAnIntegerCount()
    {
        Assert.Equal(15, ComposePanelRunner.HourlyEdgesGuardSeconds(60));
        Assert.Equal(15, ComposePanelRunner.HourlyEdgesGuardSeconds(15));
        Assert.Equal(8, ComposePanelRunner.HourlyEdgesGuardSeconds(8));
        Assert.Equal(1, ComposePanelRunner.HourlyEdgesGuardSeconds(0));
        Assert.Equal("SET LOCAL statement_timeout = '8s'", ComposePanelRunner.HourlyEdgesGuardTimeoutSql(8));
    }
}
