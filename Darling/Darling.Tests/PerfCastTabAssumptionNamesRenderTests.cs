/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Automation.Peers;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11224: what UI Automation reads for the PerfCast tab's lists, rendered in a window on an STA thread with the Viewer's accessible name
/// handlers on (<see cref="AccessibleNames.Register"/>, as App does). Each assumption reads as its sentence, and the limits and plan risk
/// rows as their columns' text, none of them as a record's type name, key and braces.
/// </summary>
public sealed class PerfCastTabAssumptionNamesRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static readonly PerfCastAssumption[] Assumptions =
    {
        new("counted_hours", "An hour counts when at least 30 of its minutes were sampled."),
        new("weekly_shape", "The workload keeps its weekly shape over the lookahead."),
    };

    private static CpuProjection Seed()
    {
        var hours = Enumerable.Range(0, 24)
            .Select(i => new CpuProjectionHour(AsOf.AddHours(i), 40, 30, 35, 45, 30, 50))
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "srv-a"),
            40,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(PerfCastHeadroomState.NotReached, "queries", null, 1, null, "Headroom sentence."),
            Assumptions,
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 50, hours, Array.Empty<CpuCountChange>(), null, null, null, summary, true);
    }

    private static PlanRiskResult OneListed() => new(
        PlanRiskEngine.StatePlanRisk, "One query's grant would pass its line.", 3, 3, 0, 0,
        [new PlanRiskEntry("0xE01", "db", 50000, 1, PlanRiskEngine.SignalGrant, PlanRiskEngine.EntryCrossesWithGrowth, 1.3m,
            PlanRiskEngine.LinePerQueryGrantCap, 52428, PlanRiskEngine.LineSourcePlan, 40960, 52941, null, null, "estimated", ["Sort"],
            "At 1.3x data, this query's estimated memory grant would pass its line. " + PlanRiskEngine.NotAForecastClause)],
        0, [], [], 2048, null);

    private static void Walk(AutomationPeer peer, List<AutomationPeer> into)
    {
        into.Add(peer);
        foreach (var child in peer.GetChildren() ?? new List<AutomationPeer>())
        {
            Walk(child, into);
        }
    }

    /// <summary>The names UI Automation gives the items of the tab's list <paramref name="name"/>, walked from the list's own peer.</summary>
    private static List<string> ItemNames(PerfCastTab tab, string name, Func<AutomationPeer, bool> isItem)
    {
        var peers = new List<AutomationPeer>();
        Walk(UIElementAutomationPeer.CreatePeerForElement((UIElement)tab.FindName(name)), peers);
        return peers.Where(isItem).Select(p => p.GetName()).ToList();
    }

    [Fact]
    public void EachAssumption_ReadsAsItsSentence_AndTheLimitsAndPlanRiskRows_ReadAsTheirColumns_NotAsRecordText()
    {
        var (assumptions, limits, planRisk) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            var risk = OneListed();
            var tab = new PerfCastTab();
            var window = new Window { Content = tab, Width = 1600, Height = 1000 };
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(), PlanRisk: new ViewerPerfCastPlanRisk(risk.State, risk.Sentence, risk)));
            StaTestThread.Settle(window);
            var found = (
                ItemNames(tab, "AssumptionsList", p => p is ItemAutomationPeer),
                ItemNames(tab, "LimitsDataGrid", p => p.GetType().Name == "DataGridItemAutomationPeer"),
                ItemNames(tab, "PlanRiskDataGrid", p => p.GetType().Name == "DataGridItemAutomationPeer"));
            window.Close();
            return found;
        });

        /* The sentence on screen is the item's name, in the list's order. */
        Assert.Equal(Assumptions.Select(a => a.Sentence), assumptions);
        Assert.True(limits.Count > 0, "the limits table gave no row peers, so its rows were not checked");
        Assert.True(planRisk.Count > 0, "the plan risk table gave no row peers, so its rows were not checked");

        foreach (var name in assumptions.Concat(limits).Concat(planRisk))
        {
            Assert.False(string.IsNullOrEmpty(name), "an item has no name");
            Assert.True(!name.Contains('{') && !name.Contains("Key =", StringComparison.Ordinal) && !name.Contains("PerfCast", StringComparison.Ordinal),
                "an item reads as record text: '" + name + "'");
        }
    }
}
