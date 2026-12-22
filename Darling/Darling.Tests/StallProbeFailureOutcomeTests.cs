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

/// <summary>#12597: the stored outcome of a stall probe that threw.</summary>
public sealed class StallProbeFailureOutcomeTests
{
    /// <summary>SqlClient's error -2 is its own command or connect timeout, shorter than the probe's budget; 4060 is a refused
    /// database; 0 stands for the cancellation a spent token raises. A service stop is never a timeout.</summary>
    [Theory]
    [InlineData(-2, true, false, false, "QUERY_TIMED_OUT")]
    [InlineData(-2, false, false, false, "CONNECT_TIMED_OUT")]
    [InlineData(4060, true, false, false, "QUERY_FAILED")]
    [InlineData(4060, false, false, false, "CONNECT_FAILED")]
    [InlineData(0, true, true, false, "QUERY_TIMED_OUT")]
    [InlineData(0, false, true, false, "CONNECT_TIMED_OUT")]
    [InlineData(-2, true, true, true, "QUERY_FAILED")]
    [InlineData(0, false, true, true, "CONNECT_FAILED")]
    public void AFailedProbe_IsStoredByPhaseAndCause(int sqlError, bool connected, bool budgetExpired, bool serviceStopping, string outcome)
    {
        Exception exception = sqlError == 0
            ? new OperationCanceledException()
            : LongQueryTraceReadOnlyIntentTests.SqlExceptionFactory.Create(sqlError, 11, "probe failed");

        Assert.Equal(outcome, StallWaitProbeRunner.FailureOutcome(exception, connected, budgetExpired, serviceStopping));
    }
}
