/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13667: a run of the blocking snapshot on an Azure SQL Database server can stop before it has read every database. The Blocking Wait Time
/// streak then waits for the database that was blocked.
/// </summary>
public sealed class AlertEngineRotatingPassTests
{
    private const string Collector = "dmv_blocking_snapshot";

    private static int s_serverId = 1_366_700;

    /// <summary>
    /// One run each minute, by the databases it read: A is Billing, B is Crm. "+" is a wait over the bar in the first of them, "-" a small
    /// wait in the last one, nothing is no blocking. "B*29" is 29 such runs.
    /// </summary>
    [Theory]
    [InlineData("A+ B A+ B A+", true, 1)]
    [InlineData("A+ B- A+ B- A+", true, 1)]
    [InlineData("A+ B*5 A+ B A+", true, 1)]             /* The stored snapshot goes stale while only Crm is read. */
    [InlineData("A+ B A+ B*29 A+", true, 1)]            /* 30 minutes apart. */
    [InlineData("A+ B A+ B*30 A+", true, 0)]
    [InlineData("A+ B- A+ B-*30 A+", true, 0)]
    [InlineData("A+ B A+ A B A+", true, 0)]             /* Billing was read and quiet in between. */
    [InlineData("A+ B A+ AB- A+", true, 0)]
    [InlineData("A+ B A+ B A+", false, 0)]              /* On any other engine every run reads the whole server. */
    [InlineData("A+ B- A+ B- A+", false, 0)]
    public async Task BlockingWait_CountsOnlyTheRunsThatReadTheBlockedDatabase(string runs, bool azure, int alerts)
    {
        var h = new AlertEngineTests.Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        var serverId = Interlocked.Increment(ref s_serverId);
        var reach = SnapshotPassReach.For(Collector)!;
        h.Adapter.CollectorReadsOf = c => CollectorReads.Of(serverId, [c], (_, _) => 1)[0];
        var engine = h.Build();

        /* The process-wide record drops a server that is days older than another one's newest run, so the times are near the clock. */
        var clock = DateTime.UtcNow;
        var run = new DateTime(clock.Year, clock.Month, clock.Day, clock.Hour, clock.Minute, 0, DateTimeKind.Unspecified);
        foreach (var token in runs.Split(' ').SelectMany(Repeated))
        {
            run = run.AddMinutes(1);
            string[] read = [.. token.Where(char.IsLetter).Select(c => c == 'A' ? "Billing" : "Crm")];
            var waitMs = token.EndsWith('+') ? 70_000 : token.EndsWith('-') ? 1_000 : 0;
            if (waitMs > 0)
            {
                h.Adapter.BlockingWait = new CurrentBlockingWaitResult(run, waitMs, 1, true, 1)
                {
                    BlockedDatabases = azure ? [waitMs == 1_000 ? read[^1] : read[0]] : [],
                };
            }

            reach.PassEnded(serverId, azure ? ["Billing", "Crm"] : [], azure ? read : [], run, storedRows: waitMs > 0);
            h.Now = DateTime.SpecifyKind(run.AddSeconds(5), DateTimeKind.Utc);
            h.Adapter.BlockingWait = h.Adapter.BlockingWait! with
            {
                SnapshotIsFresh = h.Now - h.Adapter.BlockingWait.SnapshotTime <= CurrentBlockingWaitResult.MaxSnapshotAge(1),
            };
            await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(isAzureSqlDb: azure));
        }

        Assert.Equal(alerts, h.Deliverer.Outcomes.Count(o => o.MetricName == AlertEngine.BlockingWaitPersistenceMetric));
    }

    private static string[] Repeated(string token)
    {
        var parts = token.Split('*');
        return [.. Enumerable.Repeat(parts[0], parts.Length > 1 ? int.Parse(parts[1], CultureInfo.InvariantCulture) : 1)];
    }
}
