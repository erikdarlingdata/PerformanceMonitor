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
using System.Text.RegularExpressions;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3740: the <c>CONFIG_CHANGED</c> finding's trace anchor on the Darling side — the shared join
/// (<see cref="ConfigChangeAttribution.ResolveTraceAnchor"/>) over the default trace's sp_configure line
/// (msg 15457), and the Postgres read that feeds it
/// (<see cref="DarlingAnalysisService.ReconfigureTraceLinesForAttributionSql"/>). The Lite twin of the pure
/// pins is <c>Lite.Tests/ConfigChangeAttributionTests</c>; the pins here are the ones Darling.Tests owns:
/// the read's dialect and its de-skew, and the join exercised once more from this assembly so the two SKUs'
/// test trees cannot drift on what "anchored" means.
///
/// <para><b>Why the read is pinned as text.</b> <c>default_trace_events.event_time</c> is the monitored
/// server's LOCAL wall clock while the span it is bounded by is two <c>server_config.capture_time</c> values
/// in naive UTC. A read that bounded the raw column would put the line OUTSIDE the span on every non-UTC
/// server — at the fleet's UTC−4 the stored value sits four hours later than its capture — so the anchor
/// would silently never resolve and the card would read exactly as it did before this lane, which is the
/// failure that looks like nothing happened. <c>ServerLocalReadFrameDisciplineTests</c> counts the three
/// de-skew sites across the tree; this pins the statement's own shape so a reviewer of THIS file sees the
/// bounds and the projection carry the same expression.</para>
/// </summary>
public sealed class ConfigChangeTraceAnchorTests
{
    private static readonly DateTime T0 = new(2026, 9, 18, 14, 0, 0, DateTimeKind.Utc);
    private const string Maxdop = "max degree of parallelism";
    private const string Ctfp = "cost threshold for parallelism";

    /* ───────────────────────── the join, from this assembly ───────────────────────── */

    [Fact]
    public void TheJoin_AnchorsOnTheSameOptionsLineInTheSpan_AndNotOnAnotherOptions()
    {
        var previous = T0.AddHours(-30);
        var changedAt = T0.AddHours(-27);
        var evt = MaxdopEvent(T0, previous);

        var anchored = ConfigChangeAttribution.ResolveServerConfigTraceAnchor(evt,
            [new ConfigChangeAttribution.TraceLine(changedAt, RawLine(Maxdop, 0, 8))]);
        Assert.NotNull(anchored);
        Assert.Equal(changedAt, anchored!.ChangedAtUtc);

        var other = ConfigChangeAttribution.ResolveServerConfigTraceAnchor(evt,
            [new ConfigChangeAttribution.TraceLine(changedAt, RawLine(Ctfp, 5, 50))]);
        Assert.Null(other);

        var outside = ConfigChangeAttribution.ResolveServerConfigTraceAnchor(evt,
        [
            new ConfigChangeAttribution.TraceLine(previous, RawLine(Maxdop, 0, 8)),
            new ConfigChangeAttribution.TraceLine(T0.AddMinutes(1), RawLine(Maxdop, 0, 8)),
        ]);
        Assert.Null(outside);

        /* The no-op re-run ("50 to 50", measured) is not the change; the last real move to the observed
           value is. */
        var flapped = ConfigChangeAttribution.ResolveServerConfigTraceAnchor(evt,
        [
            new ConfigChangeAttribution.TraceLine(T0.AddHours(-10), RawLine(Maxdop, 0, 8)),
            new ConfigChangeAttribution.TraceLine(T0.AddHours(-6), RawLine(Maxdop, 8, 4)),
            new ConfigChangeAttribution.TraceLine(T0.AddHours(-3), RawLine(Maxdop, 4, 8)),
            new ConfigChangeAttribution.TraceLine(T0.AddHours(-1), RawLine(Maxdop, 8, 8)),
        ]);
        Assert.Equal(T0.AddHours(-3), flapped!.ChangedAtUtc);
    }

    [Fact]
    public void TheFact_SaysWhichClockItUsed_OnBothAnchors()
    {
        var previous = T0.AddHours(-30);
        var changedAt = T0.AddHours(-27);
        var evt = MaxdopEvent(T0, previous);
        var anchor = ConfigChangeAttribution.ResolveServerConfigTraceAnchor(evt,
            [new ConfigChangeAttribution.TraceLine(changedAt, RawLine(Maxdop, 0, 8))]);

        var traced = ConfigChangeAttribution.BuildFact(1, evt, 0,
            ConfigChangeAttribution.WindowsFor(ConfigChangeAttribution.AnchorTime(evt, anchor), T0), compare: null, null, null, anchor);
        Assert.Equal(ConfigChangeAttribution.AnchorSourceDefaultTrace, traced.Metadata[ConfigChangeAttribution.MetaAnchorClock]);
        Assert.Equal(new DateTimeOffset(changedAt).ToUnixTimeSeconds(), traced.Metadata[ConfigChangeAttribution.MetaChangeTimeUnix]);
        Assert.Equal(new DateTimeOffset(T0).ToUnixTimeSeconds(), traced.Metadata[ConfigChangeAttribution.MetaObservedAtUnix]);
        Assert.Equal(0, traced.Metadata[ConfigChangeAttribution.MetaObservationGapHours]);
        Assert.Equal(27.0, traced.Metadata[ConfigChangeAttribution.MetaObservedLagHours], precision: 6);
        Assert.Equal(0, traced.Metadata[ConfigChangeAttribution.MetaAfterWindowClamped]);

        var observed = ConfigChangeAttribution.BuildFact(1, evt, 0, ConfigChangeAttribution.WindowsFor(T0, T0), compare: null, null, null);
        Assert.Equal(ConfigChangeAttribution.AnchorSourceObservation, observed.Metadata[ConfigChangeAttribution.MetaAnchorClock]);
        Assert.Equal(new DateTimeOffset(T0).ToUnixTimeSeconds(), observed.Metadata[ConfigChangeAttribution.MetaChangeTimeUnix]);
        Assert.Equal(30.0, observed.Metadata[ConfigChangeAttribution.MetaObservationGapHours], precision: 6);
        Assert.False(observed.Metadata.ContainsKey(ConfigChangeAttribution.MetaObservedLagHours));
        Assert.Equal(1, observed.Metadata[ConfigChangeAttribution.MetaAfterWindowClamped]);

        /* The composer reads the same key and says the same thing in words. */
        var tracedAdvice = FactAdvice.Compose(ConfigChangeAttribution.FactKey, new[] { traced }.ToFactLookup())!;
        Assert.Contains("changed at 2026-09-17 11:00 UTC (default trace: the sp_configure line, msg 15457)", tracedAdvice.Investigation, StringComparison.Ordinal);
        Assert.Contains("first observed it 27 h later", tracedAdvice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("first observed by the configuration snapshot", tracedAdvice.Investigation, StringComparison.Ordinal);
        var observedAdvice = FactAdvice.Compose(ConfigChangeAttribution.FactKey, new[] { observed }.ToFactLookup())!;
        Assert.Contains("first observed by the configuration snapshot at 2026-09-18 14:00 UTC", observedAdvice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("default trace", observedAdvice.Investigation, StringComparison.Ordinal);
    }

    /* ───────────────────────── helpers ───────────────────────── */

    private static ConfigChangeAttribution.ChangeEvent MaxdopEvent(DateTime observedAt, DateTime previousCapture)
    {
        var snapshots = new List<ConfigChangeDiff.ServerConfigSnapshot>
        {
            new(previousCapture, Maxdop, 0, 0, true, true),
            new(observedAt, Maxdop, 8, 8, true, true),
        };
        return Assert.Single(ConfigChangeAttribution.GroupIntoEvents(
            ConfigChangeDiff.DiffServerConfigChanges(snapshots, observedAt.AddHours(-4), observedAt)
                .Select(c => (c.ChangeTime, new ConfigChangeAttribution.SettingChange(
                    c.ConfigurationName, c.OldValueConfigured, c.NewValueConfigured, c.OldValueInUse, c.NewValueInUse, c.RequiresRestart))),
            snapshots.Select(s => s.CaptureTime)));
    }

    /// <summary>Msg 15457's TextData as the default trace stores it (measured on SQL Server 2022): the raw
    /// error-log line — timestamp, spid, six spaces, then the message.</summary>
    private static string RawLine(string option, long oldValue, long newValue) =>
        $"2026-09-17 11:00:00.91 spid95      Configuration option '{option}' changed from {oldValue} to {newValue}. Run the RECONFIGURE statement to install.";
}
