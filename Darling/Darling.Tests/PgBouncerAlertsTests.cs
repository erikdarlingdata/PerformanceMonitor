/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#12844: the judge of the PgBouncer clients waiting alert.</summary>
public sealed class PgBouncerAlertsTests
{
    [Theory]
    [InlineData(2L, 9_999_999L, false, null, null)]
    [InlineData(0L, 20_000_000L, false, null, null)]
    [InlineData(null, 20_000_000L, false, null, null)]
    [InlineData(2L, null, false, null, null)]
    [InlineData(1L, 10_000_000L, false, AlertSeverityLevel.Warning, "1 client waits for a server connection in pool app for web, the longest for 10 s. 20 of 20")]
    [InlineData(3L, 59_999_999L, false, AlertSeverityLevel.Warning, "3 clients wait for a server connection in pool app for web, the longest for 59 s.")]
    [InlineData(3L, 60_000_000L, true, AlertSeverityLevel.Critical, "The database is paused, so no query runs until RESUME.")]
    public void Judge(long? waiting, long? waitUs, bool paused, AlertSeverityLevel? severity, string? text)
    {
        var findings = Evaluate(new PostgresPgBouncerPool("a:6432", "app", "web", waiting, waitUs, 20, 20, paused));

        if (severity is null)
        {
            Assert.Empty(findings);
            return;
        }

        var finding = Assert.Single(findings);
        Assert.Equal(severity, finding.Severity);
        Assert.Equal("app for web", finding.Subject);
        Assert.Contains(text!, finding.ShortMessage);
        Assert.Equal(paused, finding.ShortMessage.Contains("paused"));
    }

    [Fact]
    public void NullServerFigures_LeaveTheUseSentenceOut()
    {
        var finding = Assert.Single(Evaluate(new PostgresPgBouncerPool("a:6432", "app", "web", 1, 20_000_000, null, 20, null)));
        Assert.DoesNotContain("in use", finding.ShortMessage);
        Assert.DoesNotContain("so_reuseport", finding.ShortMessage);
        var shared = Assert.Single(Evaluate(new PostgresPgBouncerPool("a:6432", "app", "web", 1, 20_000_000, null, 20, null, SharesPort: true)));
        Assert.Contains("so_reuseport", shared.ShortMessage);
    }

    private static List<PostgresAlertEvaluator.Finding> Evaluate(PostgresPgBouncerPool pool) =>
        PostgresAlertEvaluator.EvaluatePgBouncerWaiting(new PostgresPgBouncerRead(
            PostgresReadStatus.Ok, DateTime.UtcNow, false, [pool], new Dictionary<string, DateTime>()));
}
