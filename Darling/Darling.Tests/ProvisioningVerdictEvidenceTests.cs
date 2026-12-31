/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>#6139: no verdict from too few samples, and high stolen memory is memory pressure, never spare memory.</summary>
public sealed class ProvisioningVerdictEvidenceTests
{
    private static string Idle(long? samples, StolenMemory? stolen = null) => ProvisioningVerdict.Evaluate(
        avgCpuPercent: 2m, maxCpuPercent: 10m, p95CpuPercent: 5m,
        maxGrantWaiters: 0, grantTimeouts: 0, forcedGrants: 0, grantUtilizationPercent: 1m,
        maxWorkers: 512, currentWorkers: 20, cpuSamples: samples, stolenMemory: stolen);

    /* 1,000 MB held, with the given share of it outside the buffer pool. */
    private static StolenMemory Stolen(double percent, double? targetMb = 1000) => new(1000, targetMb, 1000 - percent * 10);

    [Fact]
    public void SixSamples_AfterALongGap_IsNotAVerdict()
    {
        Assert.Equal(ProvisioningVerdict.NotEnoughData, Idle(6));
        Assert.Equal("not enough data yet (6 samples)", ProvisioningVerdict.NotEnoughDataLabel(6));
    }

    [Fact]
    public void AtTheMinimum_TheIdleServerIsOverProvisioned_AsBefore()
    {
        Assert.Equal(ProvisioningVerdict.NotEnoughData, Idle(ProvisioningVerdict.MinSamples - 1));
        Assert.Equal(ProvisioningVerdict.OverProvisioned, Idle(ProvisioningVerdict.MinSamples));
        Assert.Equal(ProvisioningVerdict.OverProvisioned, Idle(null));
    }

    [Fact]
    public void HighStolenMemory_IsMemoryPressure_NotOverProvisioned_AndTheReasonSaysSo()
    {
        // The web case: 1 GB physical, buffer pool 14% of it, stolen memory 72.5%.
        var verdict = Idle(500, stolen: Stolen(72.5));

        Assert.Equal(ProvisioningVerdict.UnderProvisioned, verdict);
        var reason = ProvisioningVerdict.UnderProvisionedReason(5m, 0, 0, 0, 512, 20, stolenMemory: Stolen(72.5));
        Assert.Contains("Memory is under pressure", reason);
        Assert.DoesNotContain("more resources than it needs", reason);
    }

    /// <summary>#13260: a high stolen share is pressure only on a server that holds at least 90% of its target; an unknown target counts as before.</summary>
    [Theory]
    [InlineData(8000d, false)]
    [InlineData(1112d, false)]
    [InlineData(1111d, true)]
    [InlineData(1000d, true)]
    [InlineData(0d, true)]
    [InlineData(null, true)]
    public void HighStolenMemory_IsPressureOnlyNearTheTarget(double? targetMb, bool pressure)
    {
        var stolen = Stolen(80, targetMb);

        Assert.Equal(pressure ? ProvisioningVerdict.UnderProvisioned : ProvisioningVerdict.OverProvisioned, Idle(500, stolen));
        Assert.Equal(pressure, ProvisioningVerdict.StolenMemoryNote(stolen, null, System.Globalization.CultureInfo.InvariantCulture).Length > 0);
        Assert.Equal(pressure, ProvisioningVerdict.UnderProvisionedReason(5m, 0, 0, 0, 512, 20, stolen).Contains("80%", System.StringComparison.Ordinal));
    }

    [Fact]
    public void LowStolenMemory_LeavesTheIdleServerOverProvisioned()
    {
        Assert.Equal(ProvisioningVerdict.OverProvisioned, Idle(500, stolen: Stolen(20)));
    }

    [Fact]
    public void StolenMemoryNote_ExplainsAnAmberOrRedFigure_AndIsSilentOtherwise()
    {
        Assert.Equal("", ProvisioningVerdict.StolenMemoryNote(Stolen(40), null, System.Globalization.CultureInfo.InvariantCulture));
        Assert.Contains("88%", ProvisioningVerdict.StolenMemoryNote(Stolen(88), null, System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void StolenMemoryNote_KeepsOneDecimal_SoAFigureUnderTheRedLineDoesNotReadAsOnTheLine()
    {
        // 84.8 rounded to a whole number reads "85%", the red line, while the figure is under it (#7562).
        var note = ProvisioningVerdict.StolenMemoryNote(Stolen(84.8), null, System.Globalization.CultureInfo.InvariantCulture);
        Assert.StartsWith("84.8% of the memory", note, System.StringComparison.Ordinal);
        Assert.Contains("red above 85%", note, System.StringComparison.Ordinal);
        Assert.DoesNotContain("red from 85%", note, System.StringComparison.Ordinal);
    }

    [Fact]
    public void StolenMemoryNote_AtExactlyTheRedLine_DoesNotPromiseRed_BecauseRedIsStrictlyAbove()
    {
        // Both desktop bars and the web tile turn red strictly above 85, so a host at exactly 85.0 is amber (#7562).
        // The note must say "above 85%", never "from 85%", or it would tell the reader a red figure sits on an amber bar.
        var atLine = ProvisioningVerdict.StolenMemoryNote(Stolen(85.0), null, System.Globalization.CultureInfo.InvariantCulture);
        Assert.StartsWith("85% of the memory", atLine, System.StringComparison.Ordinal);
        Assert.Contains("red above 85%", atLine, System.StringComparison.Ordinal);
        Assert.DoesNotContain("from 85", atLine, System.StringComparison.Ordinal);
        Assert.Contains("Amber from 60%", atLine, System.StringComparison.Ordinal);
    }

    [Fact]
    public void StolenMemoryNote_UsesTheInvariantDecimalPoint_OnAHostWithACommaDecimalCulture()
    {
        // The MCP tool promises invariant-culture text numbers: a comma-decimal host must still send "84.8%" (#7562).
        var before = System.Globalization.CultureInfo.CurrentCulture;
        try
        {
            System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("de-DE");
            var note = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpFinOpsTools.StolenMemoryNoteOrNull(Stolen(84.8), null);
            Assert.StartsWith("84.8% of the memory", note, System.StringComparison.Ordinal);
        }
        finally
        {
            System.Globalization.CultureInfo.CurrentCulture = before;
        }
    }

    [Fact]
    public void StolenMemoryNote_WritesTheFigureInTheCultureItIsGiven_SoADesktopTooltipMatchesItsTile()
    {
        // The desktop tile prints N1 in the current culture ("84,8%" on de-DE), so the tooltip beside it must too (#7562).
        var de = new System.Globalization.CultureInfo("de-DE");
        Assert.StartsWith("84,8% of the memory", ProvisioningVerdict.StolenMemoryNote(Stolen(84.8), null, de), System.StringComparison.Ordinal);
        Assert.StartsWith("84.8% of the memory", ProvisioningVerdict.StolenMemoryNote(Stolen(84.8), null, System.Globalization.CultureInfo.InvariantCulture), System.StringComparison.Ordinal);
    }
}
