/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Viewer's Query Store clutter read (#3797), the desktop half of <c>get_query_store_clutter</c>. It runs the MCP tool's
/// statements (<see cref="DarlingQueryStoreClutterReader"/>) and takes verdicts and prose from <see cref="QueryStoreClutter"/>,
/// so one place decides Critical (#2530). Measurements stay nullable numbers so columns sort by magnitude.
/// A replica-excluded database stays in the grid as "excluded", so "not cluttered" differs from "not shown".
/// </summary>
public partial class ViewerDataService
{
    /// <summary>The Viewer's per-database clutter row: every arm flattened, every absence an em-dash.</summary>
    public sealed class QueryStoreClutterRow
    {
        public string DatabaseName { get; init; } = "";

        /// <summary>The band the composition assigned, spelled exactly as every other band on this wire
        /// spells it (<see cref="HealthSeverity"/>, #3703) so the row's colour and the MCP payload agree.</summary>
        public string Verdict { get; init; } = "";

        /// <summary>The reason tokens that raised the band, comma-joined — the colour is never the only
        /// evidence on the row.</summary>
        public string Reasons { get; init; } = "";

        /// <summary>"excluded" or an em-dash. Its own column beside <see cref="ExcludedReason"/> so the
        /// grid can be sorted and filtered by it.</summary>
        public string Excluded { get; init; } = "";

        /// <summary>Why the row is excluded, in the composition's own token
        /// (<c>qs_read_only_replica</c>) — never blank on an excluded row.</summary>
        public string ExcludedReason { get; init; } = "";

        /* Nullable throughout: a null is an arm the window held nothing for, and it must not sort or read
           as a zero. The grid renders it through TargetNullValue, so the absence looks like every other
           unmeasured cell in the Viewer while still sorting as "no value". */
        public double? RunsSlowestPct { get; init; }
        public double? SlowestSharePct { get; init; }
        public int? SlowestItemMsP50 { get; init; }
        public double? DominanceRatio { get; init; }
        public int? PlansPerQueryP95 { get; init; }
        public int? PlansPerQueryMax { get; init; }
        public double? NewPlansPerDay { get; init; }
        public double? OneShotFraction { get; init; }
        public int? DistinctPlans { get; init; }
        public string ActualState { get; init; } = "";

        /// <summary>The V137 (#3796) <c>query_capture_mode</c> verbatim. An em-dash is a health capture
        /// older than that rung — the mode was never asked for — and is NOT the engine's <c>NONE</c>.</summary>
        public string CaptureMode { get; init; } = "";

        public long? MaxPlansPerQuery { get; init; }
        public long? StaleQueryThresholdDays { get; init; }
        public double? PctOfCap { get; init; }

        /// <summary>When the options row this verdict read was captured, already on the display clock, so the
        /// column sorts chronologically rather than by the text of a formatted stamp.</summary>
        public DateTime? OptionsCaptured { get; init; }

        /// <summary>The UTC instant behind <see cref="OptionsCaptured"/> (#4766). A converted wall clock cannot say which
        /// of the two 01:30s of the repeated autumn hour it was, so the column text is worded from this.</summary>
        public DateTime? OptionsCapturedUtc { get; init; }

        /// <summary>What the Options Captured column shows (#4766): the instant in the display mode, with its UTC offset
        /// added in the repeated autumn hour. Null when the verdict read no options row, so the binding's
        /// <c>TargetNullValue</c> still draws the em-dash. The column binds this and sorts by <see cref="OptionsCaptured"/>.</summary>
        public string? OptionsCapturedText => OptionsCapturedUtc.HasValue
            ? ViewerTimeHelper.FormatForDisplay(OptionsCapturedUtc.Value, "yyyy-MM-dd HH:mm")
            : null;

        /// <summary>The composition's prose for this row's reasons, one sentence per reason — the same
        /// sentences the MCP payload and the web panel carry. Shown as the row's tooltip and in the
        /// detail pane under the grid.</summary>
        public string Recommendation { get; init; } = "";
    }

    /// <summary>The per-SERVER overhead proxy, already worded — the block the grid cannot hold because it
    /// does not belong to any one database.</summary>
    public sealed class QueryStoreOverheadSummary
    {
        public IReadOnlyList<QueryStoreOverheadWaitRow> Waits { get; init; } = Array.Empty<QueryStoreOverheadWaitRow>();

        /// <summary>The sleep waits <c>IgnoredWaitDefaults</c> drops at collection, named so the proxy is
        /// not mistaken for the whole of Query Store's cost.</summary>
        public string ExcludedWaitTypes { get; init; } = "";

        /// <summary>The clerk line, already saying whether an absence is "no captures" or "outside the
        /// collector's top 25" — a RANK, not a zero.</summary>
        public string MemoryClerk { get; init; } = "";

        /// <summary>#12805: the line shown under the grid; the whole text is its tooltip.</summary>
        public string MemoryClerkShort { get; init; } = "";

        /// <summary>#13036: why the empty wait grid is no finding, or null when it has rows or its range was watched.</summary>
        public string? WaitsNote { get; init; }

        /// <summary>Set when every Query-Store-bearing database on this server is a readable secondary:
        /// no per-database verdict is issued, and the sentence says to read the primary.</summary>
        public string? ServerNote { get; init; }
    }

    /// <summary>One non-sleep <c>QDS_*</c> wait type over the window.</summary>
    public sealed class QueryStoreOverheadWaitRow
    {
        public string WaitType { get; init; } = "";

        /// <summary>Null when no row in the window carried a knowable interval — a rate that cannot be
        /// formed, which is not a rate of zero.</summary>
        public double? WaitMsPerHour { get; init; }

        public long WaitMsTotal { get; init; }
        public long WaitingTasks { get; init; }
        public long MeasuredSeconds { get; init; }
        public DateTime LastObserved { get; init; }

        /// <summary>The UTC instant behind <see cref="LastObserved"/> (#4766); the column text is worded from it.</summary>
        public DateTime LastObservedUtc { get; init; }

        /// <summary>What the Last Seen column shows (#4766): the instant in the display mode, with its UTC offset added in the
        /// repeated autumn hour. The column binds this and sorts by <see cref="LastObserved"/>.</summary>
        public string LastObservedText => ViewerTimeHelper.FormatForDisplay(LastObservedUtc, "yyyy-MM-dd HH:mm");
    }

    /// <summary>Both halves of one read: the per-database rows and the one per-server overhead block.</summary>
    public sealed record QueryStoreClutterResult(
        List<QueryStoreClutterRow> Databases,
        QueryStoreOverheadSummary Overhead);

    /// <summary>
    /// Where this server's coverage starts for the clutter window (#4966): the later of the plan churn
    /// (<c>query_store_stats</c>) and the read cost (<c>query_store</c> collector runs, #5022) starts, or the one that answers. Two probes, since
    /// <see cref="DataWindowFloor.GetAsync"/> answers the earliest. Null when the window lies before coverage, when no source
    /// answers, and without probing for a window of 90 minutes or less. A probe that throws, throws here (<see cref="LaterStartAsync"/>).
    /// </summary>
    public Task<DateTime?> GetQueryStoreClutterDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        LaterStartAsync(
            () => PlanChurnStartAsync(serverId, startUtc, endUtc, cancellationToken),
            () => DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorRuns(DarlingQueryStoreClutterReader.CollectorName), serverId, startUtc, endUtc,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken));

    /// <summary>#9382: the plan churn's coverage start. The read takes whole days and hours from the clutter rollups and raw rows at the edges, so
    /// the start is where those reach (<see cref="DarlingQueryStoreClutterReader.GetPlanChurnCoverageStartAsync"/>), not raw's oldest row alone.
    /// Null for a window of 90 minutes or less and for one the sources cover whole, as the shared probe answers.</summary>
    private async Task<DateTime?> PlanChurnStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return null;
        }

        var start = await DarlingQueryStoreClutterReader.GetPlanChurnCoverageStartAsync(
            _dataSource, [serverId], startUtc, endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return RawWindowFloor.IsTruncated(start, startUtc) ? start : null;
    }

    /// <summary>
    /// The later of the plan churn's and the read cost's coverage start (#4966). A start that came back alone is the answer, and neither is null.
    /// A probe that throws throws here, so the tab's guard (<c>DataStartOrNullAsync</c>) drops the note, and a failed first probe starts no second.
    /// <c>internal static</c> so tests run it without a store.
    /// </summary>
    internal static async Task<DateTime?> LaterStartAsync(Func<Task<DateTime?>> planChurnStart, Func<Task<DateTime?>> readCostStart)
    {
        ArgumentNullException.ThrowIfNull(planChurnStart);
        ArgumentNullException.ThrowIfNull(readCostStart);

        var planChurn = await planChurnStart();
        var readCost = await readCostStart();
        return planChurn is { } churn && readCost is { } cost ? (churn >= cost ? churn : cost) : planChurn ?? readCost;
    }

    /// <summary>
    /// The clutter view for one server over the toolbar's window: runs the four shared arms, composes them, and projects for the grid.
    /// <paramref name="databaseNames"/> filters the composed rows here, not in the SQL, because the arms' denominators are per server.
    /// </summary>
    public async Task<QueryStoreClutterResult> GetQueryStoreClutterAsync(
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        IReadOnlyList<string>? databaseNames = null,
        CancellationToken cancellationToken = default)
    {
        var serverIds = new[] { serverId };
        var readCost = await DarlingQueryStoreClutterReader.GetReadCostAsync(_dataSource, serverIds, startUtc, endUtc, cancellationToken: cancellationToken);
        var planChurn = await DarlingQueryStoreClutterReader.GetPlanChurnAsync(_dataSource, serverIds, startUtc, endUtc, cancellationToken: cancellationToken);
        var config = await DarlingQueryStoreClutterReader.GetConfigAsync(_dataSource, serverIds, startUtc, endUtc, cancellationToken: cancellationToken);
        var waits = await DarlingQueryStoreClutterReader.GetQdsWaitsAsync(_dataSource, serverIds, startUtc, endUtc, cancellationToken);
        var clerk = await DarlingQueryStoreClutterReader.GetQueryStoreClerkAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

        var composed = QueryStoreClutter.Compose(readCost, planChurn, config);

        var wanted = databaseNames is { Count: > 0 }
            ? new HashSet<string>(databaseNames, StringComparer.OrdinalIgnoreCase)
            : null;

        var rows = composed
            .Where(r => wanted is null || wanted.Contains(r.DatabaseName))
            .Select(Project)
            .ToList();

        /* #13036: no wait and no capture is a finding only over a range their own collectors watched. */
        var waitsNote = waits.Any(QueryStoreClutter.HasCost)
            ? null
            : await EmptyRangeClaimAsync(serverId, "wait_stats", startUtc, endUtc, readRaw: true, cancellationToken);
        var clerkNote = clerk.Captures > 0
            ? null
            : await EmptyRangeClaimAsync(serverId, "memory_clerks", startUtc, endUtc, readRaw: true, cancellationToken);

        return new QueryStoreClutterResult(rows, ProjectOverhead(waits, clerk, config, waitsNote, clerkNote));
    }

    private static QueryStoreClutterRow Project(QueryStoreClutter.DatabaseClutter row)
    {
        var a = row.ReadCost;
        var b = row.PlanChurn;
        var c = row.Config;

        return new QueryStoreClutterRow
        {
            DatabaseName = row.DatabaseName,
            Verdict = row.Verdict.ToString(),
            Reasons = row.Reasons.Count == 0 && row.Verdict != HealthSeverity.Unknown ? Absent : QueryStoreClutter.ReasonsLine(row.Verdict, row.Reasons),
            Excluded = row.Excluded ? "excluded" : Absent,
            ExcludedReason = row.ExcludedReason ?? Absent,
            RunsSlowestPct = a is null ? null : Math.Round(QueryStoreClutter.RunsSlowestPct(a), 1),
            SlowestSharePct = a is null ? null : Math.Round(a.SlowestSharePctP50, 1),
            SlowestItemMsP50 = a?.SlowestItemMsP50,
            DominanceRatio = a is null ? null : Round(QueryStoreClutter.DominanceRatio(a), 2),
            PlansPerQueryP95 = b?.PlansPerQueryP95,
            PlansPerQueryMax = b?.PlansPerQueryMax,
            NewPlansPerDay = b is null ? null : Round(QueryStoreClutter.NewPlansPerDay(b), 1),
            OneShotFraction = b is null ? null : Round(QueryStoreClutter.NeverSeenTwiceFraction(b), 3),
            DistinctPlans = b?.DistinctPlans,
            ActualState = c is null ? Absent : c.ActualState,
            /* A pre-rung capture and an engine-set NONE are different facts and must not render alike; the
               dash is the one this grid already uses for "not measured". */
            CaptureMode = c?.QueryCaptureMode is { Length: > 0 } mode ? mode : Absent,
            MaxPlansPerQuery = c?.MaxPlansPerQuery,
            StaleQueryThresholdDays = c?.StaleQueryThresholdDays,
            PctOfCap = c is null ? null : Round(QueryStoreClutter.PctOfCap(c), 1),
            OptionsCaptured = c is null ? null : ViewerTimeHelper.ForDisplay(c.CapturedAt),
            OptionsCapturedUtc = c?.CapturedAt,
            Recommendation = string.Join(" ", QueryStoreClutter.Recommendations(row)),
        };
    }

    private static QueryStoreOverheadSummary ProjectOverhead(
        IReadOnlyList<DarlingQueryStoreClutterReader.QdsWaitRow> waits,
        DarlingQueryStoreClutterReader.ClerkRow clerk,
        IReadOnlyList<DarlingQueryStoreClutterReader.ConfigRow> config,
        string? waitsNote,
        string? clerkNote)
    {
        var included = waits
            .Where(w => !QueryStoreClutter.IsExcludedWaitType(w.WaitType))
            .Select(w => new QueryStoreOverheadWaitRow
            {
                WaitType = w.WaitType,
                WaitMsPerHour = Round(QueryStoreClutter.WaitMsPerHour(w.RatedWaitMs, w.MeasuredSeconds), 1),
                WaitMsTotal = w.WaitMsTotal,
                WaitingTasks = w.WaitingTasksTotal,
                MeasuredSeconds = w.MeasuredSeconds,
                LastObserved = ViewerTimeHelper.ForDisplay(w.LastObserved),
                LastObservedUtc = w.LastObserved,
            })
            .ToList();

        var clerkLine = clerk.Captures == 0
            ? clerkNote ?? "No memory_clerks sample in this window, so Query Store's memory clerks are unknown."
            : clerk.ClerkSamples == 0
                ? "No Query Store memory clerk was among the top 25 clerks over 1 MB in this window, which does not mean Query Store used no memory."
                : string.Create(CultureInfo.CurrentCulture, $"Query Store memory clerks: {clerk.LatestMemoryMb:N1} MB latest, {clerk.MaxMemoryMb:N1} MB window max, in {clerk.ClerkSamples:N0} of {clerk.Captures:N0} samples.")
                  + (clerk.LatestClerkCapture == clerk.LatestCapture
                      ? " The latest figure is from the newest sample."
                      : " They have since left the top 25, so the latest figure is the last one seen and may be out of date.")
                  + " Stored: " + string.Join(", ", clerk.Parts.Select(p => string.Create(CultureInfo.CurrentCulture, $"{p.ClerkType} {p.MemoryMb:N1} MB"))) + "."
                  + (clerk.NotStored.Count == 0 ? "" : " Not stored, so not in the sum, which is a floor: " + string.Join(", ", clerk.NotStored) + ".");

        return new QueryStoreOverheadSummary
        {
            Waits = included,
            ExcludedWaitTypes = string.Join(", ", QueryStoreClutter.ExcludedQdsWaitTypes),
            MemoryClerk = clerkLine,
            MemoryClerkShort = clerk.Captures == 0 || clerk.ClerkSamples == 0
                ? "Query Store memory use is not known in this window."
                : string.Create(CultureInfo.CurrentCulture, $"Query Store memory: {(clerk.NotStored.Count == 0 ? "" : "at least ")}{clerk.LatestMemoryMb:N1} MB latest{(clerk.LatestClerkCapture == clerk.LatestCapture ? "" : " (out of date)")}, {clerk.MaxMemoryMb:N1} MB window max."),
            WaitsNote = waitsNote,
            ServerNote = QueryStoreClutter.IsReplicaServer(config)
                ? "Every database with Query Store here is a readable secondary, so no per-database verdict is given. The overhead below is real. Check the primary for clutter."
                : null,
        };
    }

    /// <summary>The em-dash every Viewer grid uses for a value that was not measured — never a zero. Only the
    /// TEXT cells carry it here; a numeric cell's absence is a null the XAML renders through
    /// <c>TargetNullValue</c>, so the column still sorts by magnitude.</summary>
    private const string Absent = "—";

    /// <summary>Rounds a nullable figure, keeping null as null — an unmeasured quantity never becomes 0.</summary>
    private static double? Round(double? value, int digits) => value.HasValue ? Math.Round(value.Value, digits) : null;
}
