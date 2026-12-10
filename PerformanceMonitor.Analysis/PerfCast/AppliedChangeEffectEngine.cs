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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// The fixed rules of the PerfCast applied-change effect (#10536): the measured effect of a change a user says they applied, in mean
/// cores used, against a control set of other servers on the same store. Every value here is a rule, not a setting.
/// </summary>
public static class AppliedChangeRules
{
    /// <summary>Hours in the before window and in the after window: one whole week each, so the weekly cycle cancels.</summary>
    public const int WindowHours = 168;

    /// <summary>Hours with a value a window needs, and paired hours of the week a measurement needs.</summary>
    public const int CoverageHours = 152;

    /// <summary>The fewest controls an effect is measured against. The band is an 80% band, and the chance that a server the change did
    /// nothing to falls outside all n controls by luck is 2/(n+1), which is at most 20% from n = 9.</summary>
    public const int MinimumControls = 9;

    /// <summary>The servers of the changed server's engine and Azure SQL Database flag a store needs for a measured effect, the changed
    /// server included: <see cref="MinimumControls"/> controls and the changed server. A too_few_controls reply compares it with
    /// <see cref="AppliedChangeControlSet.SameEngineCandidates"/> + 1 (the store's servers of that engine and flag, the changed one included), and
    /// compares the control count with <see cref="MinimumControls"/>, so a small site sees why it gets none.</summary>
    public const int ServersNeeded = MinimumControls + 1;

    /// <summary>The most controls chosen, the lowest qualifying server ids.</summary>
    public const int ControlCap = 40;

    /// <summary>The lowest before-window mean cores used a measured server holds. A server idling near zero gives an unstable ratio.</summary>
    public const double CoreFloor = 0.1;

    /// <summary>The fraction of <see cref="CoreFloor"/> a mean may fall below it and still hold the floor, at every floor site. The
    /// division in a compensated mean leaves a flat series at the floor one unit in the last place below it at some hour counts, and that
    /// is rounding, not idling.</summary>
    public const double FloorTolerance = 1e-9;

    /// <summary>The fraction of the changed server's before mean under which a band end is rounding, not a change: the band holds 0
    /// when its low end is at most this much above 0 and its high end at most this much below it.</summary>
    public const double ZeroTolerance = 1e-9;

    /// <summary>Hours after the after window ends before the answer is measured: the rollup's ring-buffer collection lag and its refresh.</summary>
    public const int SettleHours = 6;

    /// <summary>The most days before now an applied time may be, so a record is never written after its after window has closed. The
    /// engine does not read it: the record tool (record_perfcast_applied_change) enforces it when it writes the record.</summary>
    public const int BackdateDays = 7;

    /// <summary>The band's low and high fractions of the control ratios: the 80% band, as v1's inner band.</summary>
    public const double BandLowFraction = 0.1;

    /// <summary>See <see cref="BandLowFraction"/>.</summary>
    public const double BandHighFraction = 0.9;

    /// <summary>The metric every applied change is measured on.</summary>
    public const string Metric = "mean_cores_used";

    /// <summary>The one engine measured: a PostgreSQL target has no CPU count, so it has no cores used.</summary>
    public const string EngineSqlServer = "sqlserver";

    public const string ClassIndex = "index";
    public const string ClassPlanForce = "plan_force";
    public const string ClassQueryChange = "query_change";
    public const string ClassConfig = "config";

    /// <summary>Counted but never ranked.</summary>
    public const string ClassOther = "other";

    /// <summary>The change classes, in this order.</summary>
    public static readonly IReadOnlyList<string> Classes = [ClassIndex, ClassPlanForce, ClassQueryChange, ClassConfig, ClassOther];

    /// <summary>The fewest measured changes of a class with a ceiling that its record judges far below.</summary>
    public const int FarBelowMinimumMeasured = 3;

    /// <summary>The median delivered fraction (cores saved over the ceiling) under which a class delivers far below its ceilings.</summary>
    public const double FarBelowFraction = 0.25;

    /// <summary>
    /// #10536: whether a class's changes on a store deliver far below their ceilings: at least <see cref="FarBelowMinimumMeasured"/>
    /// measured changes with a ceiling and a finite median delivered fraction under <see cref="FarBelowFraction"/>. A class
    /// <see cref="IsJudged"/> leaves out is never far below, whatever this answers.
    /// </summary>
    public static bool IsFarBelow(int measuredWithCeiling, double? medianDeliveredFraction) =>
        measuredWithCeiling >= FarBelowMinimumMeasured
        && medianDeliveredFraction is double median
        && double.IsFinite(median)
        && median < FarBelowFraction;

    /// <summary>Whether a class's record is judged far below at all: every class but <see cref="ClassOther"/>, which is counted, never ranked.</summary>
    public static bool IsJudged(string changeClass) => changeClass != ClassOther;

    public const string StateRecorded = "recorded";
    public const string StateMeasuring = "measuring";
    public const string StateMeasured = "measured";
    public const string StateUnmeasured = "unmeasured";

    /// <summary>The unmeasured reasons, checked in this order. An unmeasured answer has exactly one.</summary>
    public const string ReasonEngineNotMeasured = "engine_not_measured";
    public const string ReasonChangedServerBoxChanged = "changed_server_box_changed";
    public const string ReasonChangedServerTooFewHours = "changed_server_too_few_hours";
    public const string ReasonChangedServerTooIdle = "changed_server_too_idle";
    public const string ReasonOverlappingChange = "overlapping_change";
    public const string ReasonTooFewControls = "too_few_controls";

    /// <summary>Why a candidate is not chosen at start or a member is dropped at measurement, one per server.</summary>
    public const string ExcludedChangedServer = "changed_server";
    public const string ExcludedEngine = "engine_differs";
    public const string ExcludedAzureSqlDatabase = "azure_sql_database_differs";
    public const string ExcludedDisabled = "disabled";
    public const string ExcludedTooFewHours = "too_few_hours";
    public const string ExcludedBoxChanged = "box_changed";
    public const string ExcludedTooIdle = "too_idle";
    public const string ExcludedOwnAppliedChange = "own_applied_change";
    public const string ExcludedChangeWindow = "change_window";
    public const string ExcludedCap = "over_cap";
    public const string ExcludedRemoved = "removed_from_registry";
    public const string ExcludedTooFewPairedHours = "too_few_paired_hours";
}

/// <summary>One UTC hour bucket <c>[HourUtc, HourUtc + 1 h)</c> of a server's CPU, as the hourly rollup gives it (#10536).
/// <paramref name="MeanCoresUsed"/> is the hour's mean CPU percent times its CPU count over 100, null when the hour has no value. A
/// non-finite value counts as none. <paramref name="CpuCount"/> is the count the hour was converted at.</summary>
public sealed record AppliedChangeHour(DateTime HourUtc, double? MeanCoresUsed, int? CpuCount);

/// <summary>A declared change window that names a server, <c>[StartUtc, EndUtc)</c>. A window over every server is not one of these.</summary>
public sealed record AppliedChangeSpan(DateTime StartUtc, DateTime EndUtc);

/// <summary>
/// What the caller reads for one server (#10536): the changed server or a control candidate. <paramref name="EngineKind"/> is the
/// registry's engine word. <paramref name="Hours"/> cover the before and after windows, <paramref name="CpuCounts"/> are the server's CPU
/// count samples. <paramref name="AppliedChangesUtc"/> are the applied times of the server's applied changes, other than the one being
/// measured. <paramref name="ChangeWindows"/> are the declared change windows whose server list names it.
/// </summary>
public sealed record AppliedChangeServer(
    int ServerId,
    string EngineKind,
    bool AzureSqlDatabase,
    bool Enabled,
    IReadOnlyList<AppliedChangeHour> Hours,
    IReadOnlyList<CpuCountSample> CpuCounts,
    IReadOnlyList<DateTime> AppliedChangesUtc,
    IReadOnlyList<AppliedChangeSpan> ChangeWindows);

/// <summary>The windows of one applied change, UTC hour buckets <c>[start, end)</c>. The before window ends at the hour holding the
/// applied time. The after window starts there when the change is on the hour, else an hour later, so the hour holding a mid-hour change
/// belongs to neither.</summary>
public sealed record AppliedChangeWindow(DateTime AppliedAtUtc, DateTime BeforeStartUtc, DateTime BeforeEndUtc, DateTime AfterStartUtc, DateTime AfterEndUtc)
{
    /// <summary>When the answer is measured: <see cref="AppliedChangeRules.SettleHours"/> after the after window ends.</summary>
    public DateTime SettledAtUtc => AfterEndUtc.AddHours(AppliedChangeRules.SettleHours);

    public bool InBefore(DateTime hourUtc) => hourUtc >= BeforeStartUtc && hourUtc < BeforeEndUtc;

    public bool InAfter(DateTime hourUtc) => hourUtc >= AfterStartUtc && hourUtc < AfterEndUtc;
}

/// <summary>One server left out of the control set, with the rule that left it out.</summary>
public sealed record AppliedChangeExclusion(int ServerId, string Reason);

/// <summary>The control set chosen at start (#10536). <paramref name="NotMeasuredReason"/> is set when the changed server is unmeasurable
/// already at start, and then <paramref name="Members"/> is null. Otherwise <paramref name="Members"/> are the chosen server ids in
/// server_id order, possibly fewer than the minimum, and <paramref name="Excluded"/> gives every other candidate's reason.
/// <paramref name="SameEngineCandidates"/> counts the candidates that pass rules 1 and 2 (another server with the changed server's engine
/// and Azure SQL Database flag), before the other rules and the cap. It leaves the changed server out, so the store's servers of that
/// engine and flag are SameEngineCandidates + 1, which a reply compares with <see cref="AppliedChangeRules.ServersNeeded"/>.</summary>
public sealed record AppliedChangeControlSet(
    AppliedChangeWindow Window,
    string? NotMeasuredReason,
    IReadOnlyList<int>? Members,
    IReadOnlyList<AppliedChangeExclusion> Excluded,
    int SameEngineCandidates);

/// <summary>
/// The answer for one applied change (#10536). <paramref name="State"/> is measuring, measured or unmeasured. Measuring and unmeasured
/// carry no means, ratio or effect, only the reason and the counts: <paramref name="ControlsChosen"/>, <paramref name="ControlCount"/>
/// (n, the members left after the drops), <paramref name="Dropped"/>, <paramref name="PairedHours"/> and
/// <paramref name="CountedAfterHours"/>. Measured carries B and A (<paramref name="BeforeMeanCores"/>, <paramref name="AfterMeanCores"/>),
/// m (<paramref name="MedianRatio"/>), the effect in cores (negative is cores saved), its percent, its percent of the box, and the 80% band.
/// <paramref name="EffectPercent"/> is null when m is 0, since a percent of a zero counterfactual has no meaning, and the effect in cores
/// and the band stand. <paramref name="WithinNoise"/> is true when the band holds 0, within
/// <see cref="AppliedChangeRules.ZeroTolerance"/> of the before mean. The members are judged only for too_few_controls and measured: an
/// answer unmeasured for an earlier reason has <paramref name="ControlCount"/> 0 and no <paramref name="Members"/>, and a measuring one
/// shows the chosen set. <paramref name="SameEngineCandidates"/> is the start's count of servers other than the changed one with its
/// engine and Azure SQL Database flag (<see cref="AppliedChangeControlSet.SameEngineCandidates"/>). A reply compares SameEngineCandidates + 1 with
/// <see cref="ServersNeeded"/>, and <paramref name="ControlCount"/> with <see cref="AppliedChangeRules.MinimumControls"/>.
/// </summary>
public sealed record AppliedChangeEffect(
    string State,
    string? NotMeasuredReason,
    AppliedChangeWindow Window,
    int SameEngineCandidates,
    int ControlsChosen,
    int ControlCount,
    IReadOnlyList<int> Members,
    IReadOnlyList<AppliedChangeExclusion> Dropped,
    int? PairedHours,
    int CountedAfterHours,
    double? BeforeMeanCores = null,
    double? AfterMeanCores = null,
    double? MedianRatio = null,
    double? EffectCores = null,
    double? EffectPercent = null,
    double? EffectPercentOfBox = null,
    double? BandLowCores = null,
    double? BandHighCores = null,
    bool WithinNoise = false)
{
    /// <summary>The servers of the changed server's engine and Azure SQL Database flag a measured effect needs, the changed server
    /// included (<see cref="AppliedChangeRules.ServersNeeded"/>).
    /// It counts the changed server and <see cref="SameEngineCandidates"/> does not, so a reply compares it with SameEngineCandidates + 1.</summary>
    public int ServersNeeded => AppliedChangeRules.ServersNeeded;
}

/// <summary>
/// The pure applied-change effect engine (#10536): the control set at start and the difference in differences at measurement, over plain
/// inputs the caller reads. Nothing here reads a store.
/// </summary>
public static class AppliedChangeEffectEngine
{
    /// <summary>The before and after windows of a change applied at <paramref name="appliedAt"/> (UTC; a local time is converted).</summary>
    public static AppliedChangeWindow Window(DateTime appliedAt)
    {
        DateTime applied = appliedAt.Kind == DateTimeKind.Local ? appliedAt.ToUniversalTime() : DateTime.SpecifyKind(appliedAt, DateTimeKind.Utc);
        DateTime h0 = CpuHeadroomEngine.HourOf(applied);
        DateTime h1 = applied == h0 ? h0 : h0.AddHours(1);
        return new AppliedChangeWindow(applied, h0.AddHours(-AppliedChangeRules.WindowHours), h0, h1, h1.AddHours(AppliedChangeRules.WindowHours));
    }

    /// <summary>
    /// The control set at start, from data before the applied time only. A candidate qualifies when it is not the changed server, has
    /// its engine and Azure SQL Database flag, is enabled, has <see cref="AppliedChangeRules.CoverageHours"/> before-window hours with a
    /// value, had no CPU count change between the before window's start and the applied time (by the samples and by the counted hours),
    /// has a before-window mean of at least <see cref="AppliedChangeRules.CoreFloor"/> cores (by <see cref="BelowFloor"/>), has no
    /// applied change of its own and is named by no change window inside <c>[before start, after end)</c>. Candidates are taken in
    /// server_id order up to
    /// <see cref="AppliedChangeRules.ControlCap"/>, so a resumed pass picks the same set. A PostgreSQL changed server, or one whose CPU
    /// count changed inside the before window, is unmeasured at start with no set. The samples rule is over time, not hour buckets, so
    /// a resize and revert between the hour start and a mid-hour applied time is a box change at start, though that hour is in neither
    /// window: a resize and a revert are two count changes beside the change, and the engine does not judge whether the revert restored
    /// the workload. The same pair after the applied time in that hour is a box change at measurement.
    /// </summary>
    public static AppliedChangeControlSet SelectControls(AppliedChangeServer changed, IReadOnlyList<AppliedChangeServer> candidates, DateTime appliedAt)
    {
        ArgumentNullException.ThrowIfNull(changed);
        ArgumentNullException.ThrowIfNull(candidates);
        var window = Window(appliedAt);
        int sameEngine = candidates.DistinctBy(c => c.ServerId).Count(c => c.ServerId != changed.ServerId
            && string.Equals(c.EngineKind, changed.EngineKind, StringComparison.OrdinalIgnoreCase)
            && c.AzureSqlDatabase == changed.AzureSqlDatabase);
        if (!IsSqlServer(changed))
        {
            return new AppliedChangeControlSet(window, AppliedChangeRules.ReasonEngineNotMeasured, null, [], sameEngine);
        }

        if (BoxChanged(changed, window.BeforeStartUtc, window.AppliedAtUtc, h => window.InBefore(h)))
        {
            return new AppliedChangeControlSet(window, AppliedChangeRules.ReasonChangedServerBoxChanged, null, [], sameEngine);
        }

        var members = new List<int>();
        var excluded = new List<AppliedChangeExclusion>();
        foreach (var candidate in candidates.OrderBy(c => c.ServerId).DistinctBy(c => c.ServerId))
        {
            string? reason = StartExclusion(changed, candidate, window);
            if (reason is null && members.Count >= AppliedChangeRules.ControlCap)
            {
                reason = AppliedChangeRules.ExcludedCap;
            }

            if (reason is null)
            {
                members.Add(candidate.ServerId);
            }
            else
            {
                excluded.Add(new AppliedChangeExclusion(candidate.ServerId, reason));
            }
        }

        return new AppliedChangeControlSet(window, null, members, excluded, sameEngine);
    }

    /// <summary>
    /// The answer at <paramref name="now"/> for the change applied at <paramref name="appliedAt"/> on <paramref name="changed"/>, against
    /// the set chosen at start (<paramref name="controlServerIds"/>) and the members as read now (<paramref name="controls"/>; a member
    /// not among them was removed from the registry). A member is dropped, never replaced, when it was removed, has fewer than
    /// <see cref="AppliedChangeRules.CoverageHours"/> after-window hours, its CPU count changed in <c>[applied, after end)</c> or its
    /// counted hours do not share one count, it has an applied change of its own or a change window naming it inside the window, it has
    /// fewer paired hours than the coverage, or its paired before mean is below the floor (a ratio needs a before mean the floor holds).
    /// Until <see cref="AppliedChangeWindow.SettledAtUtc"/> the state is measuring with the counted after hours and no number, unless the
    /// engine or a CPU count change already makes it unmeasured. <paramref name="sameEngineCandidates"/> is the start's
    /// <see cref="AppliedChangeControlSet.SameEngineCandidates"/>, carried into the answer.
    /// </summary>
    public static AppliedChangeEffect Measure(
        AppliedChangeServer changed, IReadOnlyList<int>? controlServerIds, IReadOnlyList<AppliedChangeServer> controls, DateTime appliedAt, DateTime now,
        int sameEngineCandidates)
    {
        ArgumentNullException.ThrowIfNull(changed);
        ArgumentNullException.ThrowIfNull(controls);
        var window = Window(appliedAt);
        DateTime nowUtc = now.Kind == DateTimeKind.Local ? now.ToUniversalTime() : now;
        var chosen = (controlServerIds ?? []).Distinct().OrderBy(id => id).ToList();
        var changedHours = Counted(changed.Hours);
        int countedAfter = changedHours.Keys.Count(h => window.InAfter(h) && h < nowUtc);

        AppliedChangeEffect Unmeasured(string reason, int n, IReadOnlyList<int> members, IReadOnlyList<AppliedChangeExclusion> dropped, int? paired) =>
            new(AppliedChangeRules.StateUnmeasured, reason, window, sameEngineCandidates, chosen.Count, n, members, dropped, paired, countedAfter);

        // 1 and 2 are final as soon as they are seen, so they hold while measuring too.
        if (!IsSqlServer(changed))
        {
            return Unmeasured(AppliedChangeRules.ReasonEngineNotMeasured, 0, [], [], null);
        }

        if (BoxChanged(changed, window.BeforeStartUtc, window.AfterEndUtc, h => window.InBefore(h) || window.InAfter(h)))
        {
            return Unmeasured(AppliedChangeRules.ReasonChangedServerBoxChanged, 0, [], [], null);
        }

        if (nowUtc < window.SettledAtUtc)
        {
            return new AppliedChangeEffect(AppliedChangeRules.StateMeasuring, null, window, sameEngineCandidates, chosen.Count, chosen.Count, chosen, [], null, countedAfter);
        }

        var (pairedC, beforeC, afterC) = Paired(changedHours, window);
        if (pairedC < AppliedChangeRules.CoverageHours)
        {
            return Unmeasured(AppliedChangeRules.ReasonChangedServerTooFewHours, 0, [], [], pairedC);
        }

        if (BelowFloor(beforeC))
        {
            return Unmeasured(AppliedChangeRules.ReasonChangedServerTooIdle, 0, [], [], pairedC);
        }

        if (changed.AppliedChangesUtc.Any(t => InWindow(t, window)))
        {
            return Unmeasured(AppliedChangeRules.ReasonOverlappingChange, 0, [], [], pairedC);
        }

        var byId = new Dictionary<int, AppliedChangeServer>();
        foreach (var c in controls)
        {
            byId.TryAdd(c.ServerId, c);
        }

        var members = new List<int>();
        var dropped = new List<AppliedChangeExclusion>();
        var ratios = new List<double>();
        foreach (int id in chosen)
        {
            string? reason;
            double ratio = double.NaN;
            if (!byId.TryGetValue(id, out var control))
            {
                reason = AppliedChangeRules.ExcludedRemoved;
            }
            else
            {
                var hours = Counted(control.Hours);
                reason = DropReason(control, hours, window);
                if (reason is null)
                {
                    var (paired, before, after) = Paired(hours, window);
                    if (paired < AppliedChangeRules.CoverageHours)
                    {
                        reason = AppliedChangeRules.ExcludedTooFewPairedHours;
                    }
                    else if (BelowFloor(before))
                    {
                        reason = AppliedChangeRules.ExcludedTooIdle;
                    }
                    else
                    {
                        ratio = Ratio(after, before);
                    }
                }
            }

            if (reason is null)
            {
                members.Add(id);
                ratios.Add(ratio);
            }
            else
            {
                dropped.Add(new AppliedChangeExclusion(id, reason));
            }
        }

        if (members.Count < AppliedChangeRules.MinimumControls)
        {
            return Unmeasured(AppliedChangeRules.ReasonTooFewControls, members.Count, members, dropped, pairedC);
        }

        ratios.Sort();
        double m = CpuHeadroomEngine.PercentileSorted(ratios, 0.5);
        double q10 = CpuHeadroomEngine.PercentileSorted(ratios, AppliedChangeRules.BandLowFraction);
        double q90 = CpuHeadroomEngine.PercentileSorted(ratios, AppliedChangeRules.BandHighFraction);
        double effect = afterC - Counterfactual(beforeC, m);
        double low = afterC - Counterfactual(beforeC, q90);
        double high = afterC - Counterfactual(beforeC, q10);
        // Today's CPU count is the windows' one count: a count change inside them made the answer unmeasured above.
        int? today = changedHours.Where(h => window.InBefore(h.Key) || window.InAfter(h.Key)).Select(h => h.Value.CpuCount).FirstOrDefault();
        double percent = afterC / beforeC / m - 1;
        double zero = beforeC * AppliedChangeRules.ZeroTolerance;
        return new AppliedChangeEffect(
            AppliedChangeRules.StateMeasured, null, window, sameEngineCandidates, chosen.Count, members.Count, members, dropped, pairedC, countedAfter,
            BeforeMeanCores: beforeC,
            AfterMeanCores: afterC,
            MedianRatio: m,
            EffectCores: effect,
            EffectPercent: m > 0 && double.IsFinite(percent) ? percent : null,
            EffectPercentOfBox: today is > 0 ? effect / today.Value * 100 : null,
            BandLowCores: low,
            BandHighCores: high,
            WithinNoise: low <= zero && high >= -zero);
    }

    /// <summary>The <see cref="AppliedChangeRules.CoreFloor"/> rule, the one comparison at every floor site (the changed server's B, a
    /// candidate's before mean at start, a member's paired before mean at measurement): below the floor by more than
    /// <see cref="AppliedChangeRules.FloorTolerance"/> of it.</summary>
    private static bool BelowFloor(double mean) => mean < AppliedChangeRules.CoreFloor * (1 - AppliedChangeRules.FloorTolerance);

    /// <summary>A control's change over the windows. A ratio, because a fleet-wide shift scales each server by its size.</summary>
    private static double Ratio(double after, double before) => after / before;

    /// <summary>The changed server's after window had it moved as the controls' middle did.</summary>
    private static double Counterfactual(double before, double ratio) => before * ratio;

    private static bool IsSqlServer(AppliedChangeServer server) =>
        string.Equals(server.EngineKind, AppliedChangeRules.EngineSqlServer, StringComparison.OrdinalIgnoreCase);

    /// <summary>Rules 1 to 8 for one candidate at start, the first that fails.</summary>
    private static string? StartExclusion(AppliedChangeServer changed, AppliedChangeServer candidate, AppliedChangeWindow window)
    {
        if (candidate.ServerId == changed.ServerId)
        {
            return AppliedChangeRules.ExcludedChangedServer;
        }

        if (!IsSqlServer(candidate))
        {
            return AppliedChangeRules.ExcludedEngine;
        }

        if (candidate.AzureSqlDatabase != changed.AzureSqlDatabase)
        {
            return AppliedChangeRules.ExcludedAzureSqlDatabase;
        }

        if (!candidate.Enabled)
        {
            return AppliedChangeRules.ExcludedDisabled;
        }

        var hours = Counted(candidate.Hours);
        var before = hours.Where(h => window.InBefore(h.Key)).Select(h => h.Value.Cores).ToList();
        if (before.Count < AppliedChangeRules.CoverageHours)
        {
            return AppliedChangeRules.ExcludedTooFewHours;
        }

        if (BoxChanged(candidate, window.BeforeStartUtc, window.AppliedAtUtc, h => window.InBefore(h)))
        {
            return AppliedChangeRules.ExcludedBoxChanged;
        }

        if (BelowFloor(Mean(before)))
        {
            return AppliedChangeRules.ExcludedTooIdle;
        }

        return OwnChangeExclusion(candidate, window);
    }

    /// <summary>The drop rules at measurement before pairing, the first that holds.</summary>
    private static string? DropReason(AppliedChangeServer control, Dictionary<DateTime, (double Cores, int? CpuCount)> hours, AppliedChangeWindow window)
    {
        if (hours.Keys.Count(window.InAfter) < AppliedChangeRules.CoverageHours)
        {
            return AppliedChangeRules.ExcludedTooFewHours;
        }

        if (BoxChanged(control, window.AppliedAtUtc, window.AfterEndUtc, h => window.InBefore(h) || window.InAfter(h)))
        {
            return AppliedChangeRules.ExcludedBoxChanged;
        }

        return OwnChangeExclusion(control, window);
    }

    /// <summary>Rules 7 and 8: an applied change of the server's own, or a change window naming it, inside <c>[before start, after end)</c>.</summary>
    private static string? OwnChangeExclusion(AppliedChangeServer server, AppliedChangeWindow window)
    {
        if (server.AppliedChangesUtc.Any(t => InWindow(t, window)))
        {
            return AppliedChangeRules.ExcludedOwnAppliedChange;
        }

        if (server.ChangeWindows.Any(w => Utc(w.StartUtc) < window.AfterEndUtc && Utc(w.EndUtc) > window.BeforeStartUtc))
        {
            return AppliedChangeRules.ExcludedChangeWindow;
        }

        return null;
    }

    private static bool InWindow(DateTime time, AppliedChangeWindow window)
    {
        DateTime t = Utc(time);
        return t >= window.BeforeStartUtc && t < window.AfterEndUtc;
    }

    /// <summary>The box-change rule: a CPU count change among the samples in <c>[from, to)</c> (<see cref="CpuHeadroomEngine.CountChanges"/>),
    /// or counted hours inside <paramref name="counted"/> that do not all hold one CPU count.</summary>
    private static bool BoxChanged(AppliedChangeServer server, DateTime from, DateTime to, Func<DateTime, bool> counted)
    {
        var samples = server.CpuCounts
            .Where(c => c.CpuCount > 0)
            .Select(c => c with { SampleTimeUtc = Utc(c.SampleTimeUtc) })
            .OrderBy(c => c.SampleTimeUtc)
            .ToList();
        if (CpuHeadroomEngine.CountChanges(samples, from, to).Count > 0)
        {
            return true;
        }

        return Counted(server.Hours).Where(h => counted(h.Key)).Select(h => h.Value.CpuCount).Distinct().Skip(1).Any();
    }

    /// <summary>The hours with a finite mean cores used, by UTC hour, the first row of an hour kept.</summary>
    private static Dictionary<DateTime, (double Cores, int? CpuCount)> Counted(IReadOnlyList<AppliedChangeHour> hours)
    {
        var counted = new Dictionary<DateTime, (double, int?)>();
        foreach (var h in hours)
        {
            if (h.MeanCoresUsed is double v && double.IsFinite(v))
            {
                counted.TryAdd(CpuHeadroomEngine.HourOf(h.HourUtc), (v, h.CpuCount));
            }
        }

        return counted;
    }

    /// <summary>The hours of the week (UTC) with a value in both windows, and B and A, the means over them in the before and after
    /// window. Each window is one whole week, so each hour of the week is one hour in each.</summary>
    private static (int Paired, double Before, double After) Paired(Dictionary<DateTime, (double Cores, int? CpuCount)> hours, AppliedChangeWindow window)
    {
        var before = new Dictionary<int, double>();
        var after = new Dictionary<int, double>();
        foreach (var (hour, value) in hours)
        {
            if (window.InBefore(hour))
            {
                before[CpuHeadroomEngine.HourOfWeek(hour)] = value.Cores;
            }
            else if (window.InAfter(hour))
            {
                after[CpuHeadroomEngine.HourOfWeek(hour)] = value.Cores;
            }
        }

        var b = new List<double>();
        var a = new List<double>();
        foreach (var (how, v) in before)
        {
            if (after.TryGetValue(how, out double w))
            {
                b.Add(v);
                a.Add(w);
            }
        }

        return b.Count == 0 ? (0, 0, 0) : (b.Count, Mean(b), Mean(a));
    }

    /// <summary>A mean with a compensated sum. The division can still leave a flat series' mean one unit in the last place below the value
    /// its hours hold (0.1 over 162 hours gives 0.09999999999999999), so the floor compares with <see cref="BelowFloor"/>.</summary>
    private static double Mean(List<double> values)
    {
        double sum = 0, compensation = 0;
        foreach (double v in values)
        {
            double t = sum + v;
            compensation += Math.Abs(sum) >= Math.Abs(v) ? (sum - t) + v : (v - t) + sum;
            sum = t;
        }

        return (sum + compensation) / values.Count;
    }

    private static DateTime Utc(DateTime time) => time.Kind == DateTimeKind.Local ? time.ToUniversalTime() : time;
}
