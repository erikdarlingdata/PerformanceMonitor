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
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>#14637: a mute made from a PostgreSQL alert's row covers the alert's own slot, holder, job or statement only.</summary>
public sealed class PgAlertRowSubjectTests
{
    private static readonly DateTime Now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static PostgresAlertEvaluator.Finding[] Findings(string name, int jobId) =>
    [
        PostgresAlertEvaluator.EvaluateSlot(new PostgresSlotAlertInfo(name, "lost", IsActive: true, RetainedWalBytes: 1024, RetainedWalGrowthBytes: 0, InactiveSince: null))!,
        PostgresAlertEvaluator.EvaluateXmin(new PostgresXminHorizonAlertInfo("prepared_transaction", name, 100_000_000, 10, 10, null))!,
        PostgresAlertEvaluator.EvaluateCronFailure(new PostgresCronFailureAlertInfo(jobId, "app", name, 2, Now, "ERROR: out of shared memory")),
    ];

    private static AlertMuteContext Parse(string? detailText, string metricName)
    {
        var row = new AlertMuteContext { ServerName = "pg1", ServerId = 7, MetricName = metricName };
        row.PopulateFromDetailText(detailText, metricName);
        return row;
    }

    [Fact]
    public void AMuteFromASlotHorizonOrJobRow_CoversThatSubjectOnly()
    {
        foreach (var (muted, other) in Findings("north_feed", 4).Zip(Findings("south_feed", 5)))
        {
            var row = Parse(muted.DetailText, muted.MetricName);
            var rule = new MuteRule { ServerName = row.ServerName, ServerId = row.ServerId, MetricName = row.MetricName, DatabasePattern = row.DatabaseName };
            AlertMuteContext Fire(PostgresAlertEvaluator.Finding f) =>
                new() { ServerName = "pg1", ServerId = 7, MetricName = f.MetricName, DatabaseName = f.Database ?? f.Subject };

            Assert.Equal(muted.Subject, row.DatabaseName);
            Assert.True(rule.MatchesAt(Fire(muted), Now), muted.MetricName);
            Assert.False(rule.MatchesAt(Fire(other), Now), muted.MetricName);
        }
    }

    [Fact]
    public void TheWebForm_TakesTheSameSubject_AndReadsNoSubjectLineOfAnotherAlert()
    {
        var findings = Findings("north_feed", 4);
        var rows = findings.Select(f => new { metric_name = f.MetricName, detail_text = f.DetailText })
            .Append(new { metric_name = "Database State", detail_text = "Alert\n  Subject: north_feed" });

        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "mute-rules-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "mute-rules.js"));
        psi.ArgumentList.Add("rowDatabases");
        psi.Environment["MUTE_ROWS"] = JsonSerializer.Serialize(rows);

        Process node;
        try
        {
            node = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            throw;
        }

        using (node)
        {
            var output = node.StandardOutput.ReadToEnd();
            node.WaitForExit();
            Assert.Equal(0, node.ExitCode);
            Assert.Equal(findings.Select(f => (string?)f.Subject).Append(null), JsonSerializer.Deserialize<string?[]>(output)!);
        }
    }

    [Fact]
    public void AMuteFromADeadlockRow_CoversTheNewestReportOfTheTopPairOnly()
    {
        const string updateStock = "UPDATE stock SET qty = ? WHERE id = ?";
        const string updateLedger = "UPDATE ledger SET total = ? WHERE id = ?";
        var updateOrders = "UPDATE orders\n  SET qty = ?\nWHERE id IN (" + string.Join(", ", Enumerable.Repeat("?", 150)) + ")";
        var patterns = new DarlingWorker.PgDeadlockPatterns();

        DarlingPgDeadlockReader.PgDeadlockRow Report(string hash, int minutesAgo, string victim, string first, string second)
        {
            var graph = "Process 3101 waits for ShareLock on transaction 5501; blocked by process 3102.\n"
                + "Process 3102 waits for ShareLock on transaction 5500; blocked by process 3101.\n"
                + $"Process 3101: {first}\nProcess 3102: {second}";
            patterns.ByReport[hash] = PgDeadlockSignature.For(graph, 2, null, null);
            return new(Now.AddMinutes(-minutesAgo), 3101, 2, hash, null, null, victim, 1, graph);
        }

        var ledger = Report("H1", 1, updateLedger, updateLedger, updateStock);
        var newest = Report("H2", 5, updateOrders, updateOrders, updateStock);
        var older = Report("H3", 9, updateStock, updateOrders, updateStock);
        var text = DarlingWorker.BuildPgDeadlockDetailText(new[] { older, ledger, newest }, patterns);

        var row = Parse(text, "Deadlocks Detected");
        var rule = new MuteRule { ServerName = "pg1", MetricName = row.MetricName, QueryTextPattern = row.SeedQueryTextPattern(t => t) };
        AlertMuteContext Fire(DarlingPgDeadlockReader.PgDeadlockRow r) => new()
        {
            ServerName = "pg1", ServerId = 7, MetricName = "Deadlocks Detected",
            Events = new List<AlertMuteEvent> { new(Queries: new[] { r.VictimStatement }) },
        };

        Assert.False(string.IsNullOrEmpty(rule.QueryTextPattern));
        Assert.True(rule.MatchesAt(Fire(newest), Now));
        Assert.False(rule.MatchesAt(Fire(older), Now));
        Assert.False(rule.MatchesAt(Fire(ledger), Now));
        /* The clear and the toast are judged against the row. Its third item counts the older report, whose victim is not shown. */
        Assert.Equal(3, row.Events!.Count);
        var pair = Parse(DarlingWorker.BuildPgDeadlockDetailText(new[] { older, newest }, patterns), row.MetricName!);
        Assert.Equal(rule.QueryTextPattern, pair.SeedQueryTextPattern(t => t));
        Assert.False(rule.MatchesAt(pair, Now));
        Assert.True(rule.MatchesAt(Parse(DarlingWorker.BuildPgDeadlockDetailText(new[] { newest }, patterns), row.MetricName!), Now));
    }

    [Fact]
    public void WithOneAlertPerEvent_EachDeadlockRowNamesItsOwnVictim()
    {
        static DarlingPgDeadlockReader.PgDeadlockRow Report(string hash, string? victim) => new(Now, 3101, 2, hash, null, null, victim, 1);
        const string updateStock = "UPDATE stock SET qty = ? WHERE id = ?";
        const string updateOrders = "UPDATE orders SET qty = ? WHERE id = ?";
        const string updateLedger = "UPDATE ledger SET total = ? WHERE id = ?";
        var context = new AlertContext
        {
            Incidents = new[] { Report("H1", updateStock), Report("H2", updateOrders), Report("H3", updateLedger) }
                .Select(row => DarlingWorker.BuildPgDeadlockIncident(row)).ToList(),
        };

        var rows = PerEventNotification.Split(context, maxPerCycle: 1)
            .Select(m => Parse(PerEventNotification.DetailText(context, "the alert's text", m), "Deadlocks Detected"))
            .ToList();

        Assert.Equal(
            new[] { new[] { updateStock }, new[] { updateOrders, updateLedger } },
            rows.Select(r => r.Events!.SelectMany(e => e.QueryTexts).Select(q => q!).ToArray()));

        /* The last message holds two reports. One has no victim statement, so a rule for the other does not cover the message. */
        context.Incidents = new[] { Report("H1", updateStock), Report("H2", updateOrders), Report("H3", null) }
            .Select(row => DarlingWorker.BuildPgDeadlockIncident(row)).ToList();
        var rest = PerEventNotification.Split(context, maxPerCycle: 1).Last();
        var rule = new MuteRule { ServerName = "pg1", MetricName = "Deadlocks Detected", QueryTextPattern = updateOrders };
        Assert.False(rule.MatchesAt(Parse(PerEventNotification.DetailText(context, "the alert's text", rest), "Deadlocks Detected"), Now));
    }
}
