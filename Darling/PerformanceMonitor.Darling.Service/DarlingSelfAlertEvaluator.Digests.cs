/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The collector-cost regression alert, the fleet digests (collector cost, sweep rollup, analysis singles) and the delivered-document bookkeeping they share (#12489).
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /// <summary>
    /// FLEET-level: the tool's OWN collectors regressing in cost on the monitored servers (#2674). Reads
    /// <c>collect.collector_cost</c> for (server, collector) pairs whose latest day's query time exceeds their baseline,
    /// fires once per pair on entry, re-fires on the cooldown, and resolves when it drops back.
    /// <para>The figure includes the store's own plan/text probe and write-back (#3192), so a <c>query_store</c> regression can
    /// be the STORE slowing. The alert says so, see <see cref="CostIsNotAllTargetSide"/>.</para>
    /// Called once per cycle from the hourly store-metrics tick, AFTER the flush that writes the latest hour. Gated on the
    /// master alerts switch before the first store read (#3464).
    /// </summary>
    public async Task EvaluateCollectorCostAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        /* #3464: the master-switch gate, up front and before the first store read — the shape
           EvaluateStoreAlertsAsync established ("mirrors the engine's early return"). This method had NO
           consult ahead of the paging apply: the only AlertsEnabled on this path guarded the digest branch
           below, which runs AFTER ApplyCostRegressionsAsync, so the one self-alert family that pages
           fleet-wide was also the one that delivered 60 minutes into a fleet-wide mute while the engine
           sweep's server_alert_passes counters sat frozen. Master-off here means what it means for the
           engine: nothing is read, nothing is evaluated, nothing is recorded, and the fire/resolve state
           freezes where it stands — the regressions are a property of stored rows, so re-enabling resumes
           from the same answer the store would have given all along. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        List<Mcp.DarlingCollectorCostReader.CostRegression> regressions;
        var readClock = Stopwatch.StartNew();
        try
        {
            regressions = await Mcp.DarlingCollectorCostReader.GetCostRegressionsAsync(
                postgres, _utcNow() - CostRegressionBaselineWindow,
                CostRegressionBaselineFloorMs, CostRegressionFactor, CostRegressionAddedMsFloor,
                cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A self-alert read that fails must not take the loop down — it is best-effort telemetry. */
            _logger?.LogDebug(ex, "collector-cost regression evaluation failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "collector-cost regression self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        /* #3443: the fan-out denominator — how many servers each collector actually ran on. This is
           get_collector_cost's OWN ranked read (GetTopAsync), not a private query, so the digest's census
           and the routing denominator are the same numbers the MCP surface serves and cannot disagree with
           it. One aggregate over 24 hours of an hourly table. */
        List<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census;
        var censusClock = Stopwatch.StartNew();
        try
        {
            census = await Mcp.DarlingCollectorCostReader.GetTopAsync(
                postgres, _utcNow() - CollectorCostDenominatorWindow, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Without the denominator there is no routing decision to make, so this tick does NOTHING
               rather than guessing. Falling back to "route everything to the page" would reinstate the
               delivery this change exists to end; falling back to "route nothing" would fire a spurious
               resolution for every pair that was paging. Skipping keeps _activeCostRegression and every
               interval untouched, and the regressions are a property of stored rows rather than of this
               moment — the next tick reads the same answer. */
            _logger?.LogDebug(ex, "collector-cost census read failed after {ElapsedMs} ms", censusClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "collector-cost census self-alert", censusClock.ElapsedMilliseconds);
            return;
        }

        var routing = RouteCostRegressions(regressions, census);
        await ApplyCostRegressionsAsync(routing.Paging, cancellationToken);

        /* The digest's own interval, checked here so 23 of every 24 hourly ticks do no extra store work —
           the delivered-today gate (#3580): memory first, the stamp only when memory cannot answer. The
           master switch already returned above, before the first store read (#3464); AlertsEnabled is
           ALSO checked inside the apply, like every sibling, so a direct caller cannot skip it. */
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastCostDigest, CollectorCostDigestKey, PgSelfAlertDeliveryStampStore.CostDigestStateKey,
                CollectorCostDigestInterval, _utcNow(), "collector-cost digest", cancellationToken))
        {
            return;
        }

        List<Mcp.DarlingCollectorCostReader.CostMover> movers;
        var moverClock = Stopwatch.StartNew();
        try
        {
            movers = await Mcp.DarlingCollectorCostReader.GetCostMoversAsync(
                postgres, _utcNow() - CostRegressionBaselineWindow, CostRegressionAddedMsFloor,
                MaxListedCostMovers, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "collector-cost digest read failed after {ElapsedMs} ms", moverClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "collector-cost digest self-alert", moverClock.ElapsedMilliseconds);
            return;
        }

        await ApplyCollectorCostDigestAsync(movers, census, cancellationToken);
    }

    /// <summary>The apply half of <see cref="EvaluateCollectorCostAsync"/>, split out so the fire-once /
    /// re-fire / resolve lifecycle is unit-testable with a recording deliverer and a controllable clock,
    /// with the regression set fabricated rather than read from a store. Gated on the master alerts
    /// switch, like every sibling apply (#3464 — this was the one that was not).</summary>
    internal async Task ApplyCostRegressionsAsync(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> regressions, CancellationToken cancellationToken)
    {
        /* #3464: the consult this apply never had, and the measured half of that issue: with
           alerts_enabled read back false on both SQL Server stores, a Collector Cost Regression reached
           the live paging channel an hour into the mute, because every sibling apply gates here and this
           one delivered through FireAsync with no master consult anywhere between the hourly tick and the
           channel. The gate is the sibling shape — no evaluation, no history rows, cooldown and
           active-edge state frozen — rather than the connection edge's track-always split, because unlike
           a connection edge there is no cross-sweep state machine here to corrupt: the fire/resolve edge
           is rebuilt from stored rows the moment the switch comes back on. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        var current = new HashSet<string>(StringComparer.Ordinal);

        foreach (var regression in regressions)
        {
            var key = $"cost:{regression.ServerId}:{regression.CollectorName}";
            current.Add(key);
            _activeCostRegression[key] = regression.ServerName;

            /* #2707: the reader's own latest_metric_time is the newest collect.collector_cost row folded
               into LatestMs — a cooldown-elapsed re-ask against a hourly flush that hasn't landed a new row
               yet must wait for that row rather than re-fire on a total it already reported. Same shape as
               #2704's collection-time gate on Poison Wait. */
            bool hadPriorDataPoint = _lastCostRegressionDataPoint.TryGetValue(key, out var lastDataPoint);
            bool hasFreshDataPoint = !hadPriorDataPoint || regression.LatestMetricTime > lastDataPoint;

            if (hasFreshDataPoint && CooldownElapsed(_lastCostRegressionAlert, key, now))
            {
                _lastCostRegressionAlert[key] = now;
                _lastCostRegressionDataPoint[key] = regression.LatestMetricTime;
                var ratio = regression.BaselineMsPerRun > 0
                    ? regression.LatestMsPerRun / regression.BaselineMsPerRun
                    : 0;
                var threshold = regression.ThresholdMsPerRun(CostRegressionFactor);
                var delivery = await FireAsync(
                    key, regression.ServerName, "Collector Cost Regression",
                    currentValue: $"{regression.LatestMsPerRun:N1} ms/run",
                    /* #3441's rule extended by #3462: the reported threshold is the one that actually selected
                       the row, and since #3462 that is a conjunction in two units — the per-run bound AND the
                       added-cost-per-day floor — so both are stated, or a reader falsifying the arithmetic
                       would reconstruct a looser predicate than the one that fired. */
                    thresholdValue: $"{threshold:N1} ms/run (the greater of its {regression.BaselineMsPerRun:N1} ms/run mean " +
                        $"and its {regression.BaselineP95MsPerRun:N1} ms/run daily p95, x {CostRegressionFactor:N1}), " +
                        $"worth at least {CostRegressionAddedMsFloor / 1000.0:N0} s/day of added collection time",
                    detail: $"The '{regression.CollectorName}' collector's OWN query time on {regression.ServerName} rose to " +
                        $"{regression.LatestMsPerRun:N1} ms per run, {ratio:N1}x its {CostRegressionBaselineWindow.TotalDays:N0}-day " +
                        $"baseline of {regression.BaselineMsPerRun:N1} ms per run ({regression.LatestRuns:N0} runs totalling " +
                        $"{regression.LatestMs:N0} ms so far today, adding {regression.AddedMsPerDay / 1000.0:N1} s of collection " +
                        $"time a day at that volume - a regression is reported only when that added cost reaches " +
                        $"{CostRegressionAddedMsFloor / 1000.0:N0} s/day, the materiality floor both delivery surfaces share, so this " +
                        $"is not a few hundred milliseconds of nothing). It also cleared {threshold:N1} ms per run, the factor on the HIGHER of " +
                        $"that mean and the p95 of its OWN daily per-run cost over the window " +
                        $"({regression.BaselineP95MsPerRun:N1} ms) - so this is not the collector's own upper mode on a " +
                        $"normal slow day. " +
                        $"This is the MONITORING TOOL's own cost, not the " +
                        $"server's workload. Each individual run is costing more than it used to. Measured PER RUN so " +
                        $"a cadence change cannot read as a cost change. get_collector_cost with " +
                        $"collector_name={regression.CollectorName} shows the trend. {CostIsNotAllTargetSide}",
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: $"{regression.CollectorName} collection cost on {regression.ServerName} is {ratio:N1}x its per-run baseline",
                    numericCurrentValue: regression.LatestMsPerRun,
                    numericThresholdValue: threshold,
                    cancellationToken,
                    /* #4223 self-monitor notebook: the collector this firing is about, as structured data,
                       so the notebook template can scope its collection-log/cost/stall-probe reads to it
                       instead of showing every collector's log. */
                    context: new AlertContext { CollectorName = regression.CollectorName });
                if (AfterSelfFire("Collector Cost Regression", _lastCostRegressionAlert, key, now, SharedCooldown, delivery))
                {
                    /* #4795: the data point was marked reported before the send. Put it back to what it was (or to
                       nothing, when this was the first report), so the retry is not read as already reported. */
                    RestoreMarker(_lastCostRegressionDataPoint, key, hadPriorDataPoint ? lastDataPoint : (DateTime?)null);
                }
            }
        }

        /* Resolve any pair that was regressing and no longer is (edge recovery, one history row). */
        foreach (var key in _activeCostRegression.Keys.ToArray())
        {
            if (!current.Contains(key) && _activeCostRegression.TryRemove(key, out var serverName))
            {
                _lastCostRegressionAlert.TryRemove(key, out _);
                _lastCostRegressionDataPoint.TryRemove(key, out _);
                var parts = key.Split(':', 3);
                var collector = parts.Length == 3 ? parts[2] : key;
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, "Collector Cost Regression",
                    "Cost Regression Cleared",
                    $"{serverName}: {collector} collection cost is no longer rising on a majority of the servers it runs on"),
                    cancellationToken);
            }
        }
    }

    /// <summary>
    /// #3443: which selected regressions reach the PAGING channel and which go to <see cref="CollectorCostDigestMetric"/>
    /// instead. PURE, and it decides nothing about detection: every row in <paramref name="regressions"/> appears in one of
    /// the two lists.
    /// <para>A lone collector's cost rise, at any magnitude the floor admits, degrades nothing and needs nothing before
    /// morning. The urgent shape is the same collector rising across the fleet at once (a deployment or store-side change),
    /// which <see cref="CostRegressionFleetWideMinServers"/> and the majority rule select.</para>
    /// <para>The demotion fails toward the REPORT, opposite to this product's usual direction, and that is safe only because
    /// the digest exists: a collector missing from <paramref name="census"/> still appears there in full, and the movers read
    /// gates on the same floor. If the digest were removed this rule would have to invert.</para>
    /// <para>Nothing is aggregated on the paging side: a fleet-wide regression still fires per (server, collector), so a
    /// never-announced incident is not swallowed by a key shared with another server (#1154).</para>
    /// </summary>
    /// <param name="regressions">Everything the regression predicate selected this tick.</param>
    /// <param name="census">
    /// The fan-out denominator: <c>get_collector_cost</c>'s own ranked read over
    /// <see cref="CollectorCostDenominatorWindow"/>, whose <c>ServerCount</c> is how many servers each collector ran on.
    /// A collector absent from it has no denominator and is report-only.
    /// </param>
    internal static CostRegressionRouting RouteCostRegressions(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> regressions,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census)
    {
        var paging = new List<Mcp.DarlingCollectorCostReader.CostRegression>();
        var reportOnly = new List<Mcp.DarlingCollectorCostReader.CostRegression>();

        /* Distinct SERVERS per collector, not row count: the predicate returns one row per
           (server, collector), but counting rows would let a duplicated row inflate a fan-out. */
        var regressedServers = new Dictionary<string, HashSet<int>>(StringComparer.Ordinal);
        foreach (var regression in regressions)
        {
            if (!regressedServers.TryGetValue(regression.CollectorName, out var servers))
            {
                servers = new HashSet<int>();
                regressedServers[regression.CollectorName] = servers;
            }

            servers.Add(regression.ServerId);
        }

        var collectedServers = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var row in census)
        {
            /* Highest wins on a duplicated collector name, so a duplicate cannot shrink a denominator and
               make the majority rule easier to satisfy. */
            if (!collectedServers.TryGetValue(row.CollectorName, out var existing) || row.ServerCount > existing)
            {
                collectedServers[row.CollectorName] = row.ServerCount;
            }
        }

        foreach (var regression in regressions)
        {
            var regressed = regressedServers[regression.CollectorName].Count;

            /* A collector absent from the census has no denominator, and "unknown" must not read as a
               fleet of ZERO: zero satisfies the majority comparison for any numerator at all, so folding
               the miss into a default of 0 pages exactly the pair with the least evidence behind it. The
               TryGetValue is therefore part of the condition — no denominator, no majority claim, and the
               pair goes to the digest in full (the fail-toward-the-report direction the remarks argue). */
            if (collectedServers.TryGetValue(regression.CollectorName, out var collected)
                && regressed >= CostRegressionFleetWideMinServers
                && regressed * 2 > collected)
            {
                paging.Add(regression);
            }
            else
            {
                reportOnly.Add(regression);
            }
        }

        return new CostRegressionRouting(paging, reportOnly);
    }

    /// <summary>
    /// Where each selected regression goes (#3443). One value so a caller cannot read one list and drop the other, and every
    /// input row is in exactly one of the two.
    /// </summary>
    internal readonly record struct CostRegressionRouting(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> Paging,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> ReportOnly);

    /// <summary>
    /// FLEET-level (#3443): the collector-cost DIGEST, one message per <see cref="CollectorCostDigestInterval"/>, listing every
    /// (server, collector) pair whose per-run cost moved materially against its baseline in either direction (#3462, the same
    /// <see cref="CostRegressionAddedMsFloor"/> as the paging predicate), ranked by collection time added or removed per day,
    /// plus the heaviest collectors over the same window with no floor (expensive without moving is that section's catch, #2862).
    /// <para>A report: fired with no severity, so <see cref="AlertSeverity.ForMetric"/> uses the metric's DECLARED INFO arm and
    /// not the unmapped-metric fall-through, which a later severity sweep (#1136/#2090) would turn into a WARNING.</para>
    /// <para>No resolution edge: a digest measures a period and has no state to leave, so no active flag and no "Cleared" row.</para>
    /// <para>Empty sends nothing: no eligible pairs and no cost at all is <c>get_collection_health</c>'s question.</para>
    /// <para>Muted through the shared seam. <see cref="StaleMuteMetric"/> decides its own mute because it reports mutes.</para>
    /// </summary>
    internal async Task ApplyCollectorCostDigestAsync(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostMover> movers,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census,
        CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastCostDigest, CollectorCostDigestKey, PgSelfAlertDeliveryStampStore.CostDigestStateKey,
                CollectorCostDigestInterval, now, "collector-cost digest", cancellationToken))
        {
            return;
        }

        if (movers.Count == 0 && census.Count == 0)
        {
            return;
        }

        var (shortMessage, detail) = RenderCollectorCostDigest(movers, census);

        /* #3580: the stamp is written AFTER the fire and only on a delivery the deliverer did not report
           failed — it used to be written before the fire, unconditionally, which is the "fired-today" gate
           this issue retires. A fire that throws before the deliverer is reached (the mute seam) delivered
           nothing either, and takes the same path: no stamp, the next tick retries. */
        var delivery = await FireAsync(
            StoreKey(CollectorCostDigestKey), _storeLabel, CollectorCostDigestMetric,
            currentValue: movers.Count.ToString(CultureInfo.InvariantCulture),
            /* There is no threshold. Saying so in the string is the point of the string: this surface
               exists because the same figures under a threshold could not be judged from a card. The
               numeric below is the 0 the NOT NULL column demands. */
            thresholdValue: "no threshold (report)",
            detail: detail,
            /* No override: the per-metric map's declared INFO arm decides. See the remarks. */
            severity: null,
            shortMessage: shortMessage,
            /* A genuine whole number — the count of movers listed (AlertMetricClassifier renders it as a
               count, the Stale Mute Rules shape). */
            numericCurrentValue: movers.Count,
            numericThresholdValue: 0,
            cancellationToken,
            /* #3834: the same rows the prose lists, as structured items — the prose above is unchanged and
               still leads every channel (it carries the report-not-incident framing and the materiality
               floor, which no field list states), and these give every surface that can render a table
               something to render: the Viewer's dialog, the Teams fact sets, Slack's field sections and
               {{context_json}}. Carries no Incidents, so this report stays outside per-event splitting. */
            context: BuildCollectorCostDigestContext(movers, census),
            scheduledReport: true);

        await RecordDocumentDeliveredAsync(
            _lastCostDigest, CollectorCostDigestKey, PgSelfAlertDeliveryStampStore.CostDigestStateKey,
            delivery, CollectorCostDigestInterval, now, "collector-cost digest", cancellationToken);
    }

    /// <summary>
    /// Renders the digest (#3443). PURE and static, so the document a human reads is assertable.
    /// <para>Each line carries every figure needed to judge the move: latest cost per run, run-weighted baseline, ratio, the
    /// baseline's p95 and worst day, runs behind the latest figure, worst single run, and signed seconds per day. The
    /// dispersion pair makes the ratio judgeable (#3462).</para>
    /// <para>The heaviest-first census is load-bearing: a ranking by movement cannot surface a collector that is expensive
    /// without being newly expensive (#2862).</para>
    /// <para>Summary statistics rather than a per-day series: the closing line names <c>get_collector_cost</c> for the series.</para>
    /// </summary>
    /* Internal rather than private so the pin over the prose can compare the SHIPPED fire's detail_text
       against this renderer's own output (#3834) — the two sibling documents' renderers are already
       internal for the same reason. */
    internal static (string ShortMessage, string Detail) RenderCollectorCostDigest(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostMover> movers,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census)
    {
        /* Read off the rows rather than recomputed: every row of one read carries the same denominator, and
           a digest that states "N of M" has to take the M from the answer the N came out of. */
        var eligible = movers.Count == 0 ? 0 : movers[0].EligiblePairs;
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"Collector cost digest: {movers.Count} of {eligible} (server, collector) pairs moved materially against their own baseline");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $" This is a REPORT, not an incident: it is the monitoring tool's own query time on the monitored"
            + $" servers, nothing here is degraded, no data is lost and nothing needs doing before morning."
            + $" Ranked by the collection time each move adds or removes per day, so a stable heavy collector"
            + $" sorts low and a cheap one that moved on high volume sorts high. Only moves worth at least"
            + $" {CostRegressionAddedMsFloor / 1000.0:N0} s/day in either direction are listed - the same materiality floor the paging"
            + $" condition applies, inherited from the metric so a few hundred milliseconds of movement is not"
            + $" restated here as news. There is no ratio factor and no dispersion bound: the"
            + $" baseline's own p95 and worst day are on every line for the reader to judge. A NEGATIVE figure"
            + $" is a collector that got CHEAPER, which the paging condition cannot report at all."));

        if (movers.Count > 0)
        {
            sb.Append("\nMoved most (per-run cost against its own ")
              .Append(movers[0].BaselineDays.ToString(CultureInfo.InvariantCulture))
              .Append("-day baseline where stated):");
        }

        foreach (var mover in movers)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n- {mover.CollectorName} on {mover.ServerName}: {mover.LatestMsPerRun:N1} ms/run vs a"
                + $" {mover.BaselineMsPerRun:N1} ms/run baseline ({mover.Ratio:N2}x) over {mover.BaselineDays:N0} prior days"
                + $" whose own p95 was {mover.BaselineP95MsPerRun:N1} ms/run and worst day {mover.BaselineWorstDayMsPerRun:N1} ms/run;"
                + $" {mover.LatestRuns:N0} runs, worst single run {mover.LatestWorstMs:N0} ms"
                + $" -> {mover.AddedMsPerDay / 1000.0:+0.0;-0.0;0.0} s/day"));
        }

        if (census.Count > 0)
        {
            /* The census is the routing denominator's read reused (GetTopAsync over
               CollectorCostDenominatorWindow), NOT the movers' 14-day baseline — so the header names the
               trailing 24 hours rather than claiming "the same window" as the section above it, which
               told the reader the two rankings shared a baseline they do not (#3448 review). The figure
               is spelled from the constant so the words cannot drift from the read. */
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\nHeaviest collectors over the trailing {CollectorCostDenominatorWindow.TotalHours:N0} hours,"
                + $" every server together - a collector can be expensive without having moved, and a movement"
                + $" ranking cannot see that:"));
        }

        var listed = 0;
        foreach (var row in census)
        {
            if (listed >= MaxListedCostHeaviest)
            {
                break;
            }

            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n= {row.CollectorName}: {row.TotalSqlMs:N0} ms over {row.RunCount:N0} runs on {row.ServerCount:N0} servers"
                + $" ({row.AvgSqlMs:N0} ms/run, worst single run {row.MaxSqlMs:N0} ms)"));
            listed++;
        }

        var remaining = census.Count - listed;
        if (remaining > 0)
        {
            sb.Append("\n+ ").Append(remaining.ToString(CultureInfo.InvariantCulture))
              .Append(" more collectors (see get_collector_cost).");
        }

        sb.Append(
            "\nThe figures are summary statistics over the window, not a per-day series - get_collector_cost"
            + " with a collector_name is where the series lives, and get_collection_health is where a"
            + " collector's runs, failures and abandonment rate live. ");
        sb.Append(CostIsNotAllTargetSide);

        return (shortMessage, sb.ToString());
    }

    /* ------------------------- #3834: the three reports' structured rows ------------------------- */

    /// <summary>
    /// The collector-cost digest's rows as an <see cref="AlertContext"/> (#3834), additive beside the prose
    /// <see cref="RenderCollectorCostDigest"/> returns.
    /// <para>Both are needed: the prose states this is a REPORT and not an incident, and the rows carry figures a paragraph
    /// loses (a top mover whose run count is 1, a worst-run outlier). The Viewer dialog binds label/value pairs, Teams renders
    /// fact sets, Slack field sections, and <c>{{context_json}}</c> carries the figures to automation.</para>
    /// <para>The prose is unchanged: <see cref="AlertDetailText.ProseForDelivery"/> suppresses prose only when it is textually
    /// EQUAL to <see cref="AlertDetailText.Flatten"/> of the context, which an essay never is.</para>
    /// <para>The census is cut at <see cref="MaxListedCostHeaviest"/> as the prose cuts it, and the remainder gets a
    /// heading-only "+N more" item so a rows-only surface cannot imply it showed everything. PURE and static.</para>
    /// </summary>
    internal static AlertContext BuildCollectorCostDigestContext(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostMover> movers,
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CollectorCostSummaryRow> census)
    {
        var context = new AlertContext();

        /* One item per (server, collector) mover, in the ranking the alert already applied — nothing is
           re-sorted, so the row a reader finds first is the row the prose lists first. The field ORDER is
           the reading order the issue's worked example settled on: the delta first, because "how much
           collection time did this move" is the question the ranking answers, then the pair the ratio is
           between, then the dispersion that makes the ratio judgeable, then the volume the per-run figure
           averages over. */
        foreach (var mover in movers)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"{mover.CollectorName} on {mover.ServerName}"),
                Fields =
                {
                    ("Delta", string.Create(CultureInfo.InvariantCulture, $"{mover.AddedMsPerDay / 1000.0:+0.0;-0.0;0.0} s/day")),
                    ("Per run", string.Create(CultureInfo.InvariantCulture, $"{mover.LatestMsPerRun:N1} ms")),
                    ("Baseline", string.Create(CultureInfo.InvariantCulture,
                        $"{mover.BaselineMsPerRun:N1} ms over {mover.BaselineDays:N0} prior days")),
                    ("Ratio", string.Create(CultureInfo.InvariantCulture, $"{mover.Ratio:N2}x")),
                    ("Baseline p95", string.Create(CultureInfo.InvariantCulture, $"{mover.BaselineP95MsPerRun:N1} ms")),
                    ("Baseline worst", string.Create(CultureInfo.InvariantCulture, $"{mover.BaselineWorstDayMsPerRun:N1} ms")),
                    ("Runs", string.Create(CultureInfo.InvariantCulture, $"{mover.LatestRuns:N0}")),
                    ("Worst run", string.Create(CultureInfo.InvariantCulture, $"{mover.LatestWorstMs:N0} ms")),
                }
            });
        }

        /* The heaviest-first census, cut where the prose cuts it. Expensive-without-moving is this section's
           whole catch (#2862), and a movement ranking cannot see it — so the rows carry it too rather than
           leaving the structured reader with only the movers. */
        var listed = 0;
        foreach (var row in census)
        {
            if (listed >= MaxListedCostHeaviest)
            {
                break;
            }

            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Heaviest: {row.CollectorName}"),
                Fields =
                {
                    ("Total", string.Create(CultureInfo.InvariantCulture, $"{row.TotalSqlMs:N0} ms")),
                    ("Runs", string.Create(CultureInfo.InvariantCulture, $"{row.RunCount:N0}")),
                    ("Servers", string.Create(CultureInfo.InvariantCulture, $"{row.ServerCount:N0}")),
                    ("Per run", string.Create(CultureInfo.InvariantCulture, $"{row.AvgSqlMs:N0} ms")),
                    ("Worst run", string.Create(CultureInfo.InvariantCulture, $"{row.MaxSqlMs:N0} ms")),
                }
            });
            listed++;
        }

        var remaining = census.Count - listed;
        if (remaining > 0)
        {
            /* A heading-only item, the shape AlertContextBuilders already uses for a stated remainder
               (BuildBlockingContext's "+N more distinct blocking incidents"): a surface that renders only
               rows must not be able to read this document as complete. */
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{remaining:N0} more collectors not listed (see get_collector_cost)")
            });
        }

        return context;
    }

    /// <summary>
    /// The fleet-sweep rollup's rows as an <see cref="AlertContext"/> (#3834): additive beside the prose, one item per thing
    /// that HAPPENED, every cap applied with its remainder stated as a row. Band transitions first, then watch items opened
    /// and closed, then the would-have-paged ledger's families. The aggregate counts lead as one summary item because they
    /// describe the WINDOW, and a rows-only surface would otherwise lose that some sweeps could not prove their instruments.
    /// </summary>
    internal static AlertContext BuildFleetSweepRollupContext(
        FleetSweepRollupFacts facts, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        var context = new AlertContext();

        /* The window and its aggregates as one leading item — the frame the #2506 echo discipline requires a
           report to carry, in the structure as well as in the sentence: a report that does not say what
           window it covers invites the reader to assume a different one. */
        var summary = new AlertDetailItem
        {
            Heading = "Rollup window",
            Fields =
            {
                ("Window start (UTC)", string.Create(CultureInfo.InvariantCulture, $"{spanStartUtc:o}")),
                ("Window end (UTC)", string.Create(CultureInfo.InvariantCulture, $"{spanEndUtc:o}")),
                ("Sweeps", string.Create(CultureInfo.InvariantCulture, $"{facts.Sweeps:N0}")),
                ("Band transitions", string.Create(CultureInfo.InvariantCulture, $"{facts.Transitions.Count:N0}")),
                ("Watch opened", string.Create(CultureInfo.InvariantCulture, $"{facts.Opened.Count:N0}")),
                ("Watch closed", string.Create(CultureInfo.InvariantCulture, $"{facts.Closed.Count:N0}")),
                ("Liveness incidents", string.Create(CultureInfo.InvariantCulture, $"{facts.LivenessIncidents:N0}")),
                ("Muted sweeps", string.Create(CultureInfo.InvariantCulture, $"{facts.MutedSweeps:N0}")),
                ("Unreadable items", string.Create(CultureInfo.InvariantCulture, $"{facts.UnreadableItems:N0}")),
            }
        };

        if (facts.NewestBands.Count > 0)
        {
            summary.Fields.Add(("Fleet as of newest readable sweep", string.Join(", ", facts.NewestBands.Select(b =>
                string.Create(CultureInfo.InvariantCulture, $"{b.Key} {b.Value}")))));
        }

        context.Details.Add(summary);

        var listedTransitions = 0;
        foreach (var transition in facts.Transitions)
        {
            if (listedTransitions >= MaxListedRollupTransitions)
            {
                break;
            }

            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Band transition: {transition.Server}"),
                Fields =
                {
                    ("Server", transition.Server),
                    ("From", transition.From),
                    ("To", transition.To),
                }
            };
            if (transition.Reason is not null)
            {
                item.Fields.Add(("Reason", transition.Reason));
            }

            context.Details.Add(item);
            listedTransitions++;
        }

        if (facts.Transitions.Count > listedTransitions)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{facts.Transitions.Count - listedTransitions:N0} more band transitions (see the web timeline)")
            });
        }

        AppendWatchItems(context, "opened", facts.Opened);
        AppendWatchItems(context, "closed", facts.Closed);

        /* The ledger only exists when a covered sweep ran muted; its rows are what the silence cost, and the
           prose renders them per family with the server names capped. Same shape here. */
        foreach (var family in facts.Ledger)
        {
            var servers = string.Join(", ", family.Servers.Take(MaxListedRollupLedgerServers));
            if (family.Servers.Count > MaxListedRollupLedgerServers)
            {
                servers += string.Create(CultureInfo.InvariantCulture,
                    $" +{family.Servers.Count - MaxListedRollupLedgerServers:N0} more servers");
            }

            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Would have paged: {family.Family}"),
                Fields =
                {
                    ("Family", family.Family),
                    ("Rows", string.Create(CultureInfo.InvariantCulture, $"{family.Rows:N0}")),
                    ("Servers", servers),
                }
            });
        }

        return context;
    }

    /// <summary>One watch-event section's rows ("opened" or "closed"), capped and with the remainder stated
    /// as its own heading-only item — <see cref="AppendWatchSection"/>'s discipline, in structure.</summary>
    private static void AppendWatchItems(
        AlertContext context, string verb, IReadOnlyList<RollupWatchEvent> events)
    {
        var listed = 0;
        foreach (var item in events)
        {
            if (listed >= MaxListedRollupWatchEvents)
            {
                break;
            }

            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Watch {verb}: {item.ItemKey}"),
                Fields =
                {
                    ("Item", item.ItemKey),
                    ("Subject", item.Subject),
                    ("Condition", item.Condition),
                }
            });
            listed++;
        }

        if (events.Count > listed)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{events.Count - listed:N0} more watch items {verb} (see the watch-item worklist)")
            });
        }
    }

    /// <summary>
    /// The analysis singles digest's rows as an <see cref="AlertContext"/> (#3834): additive beside the prose, the alert's
    /// ranking preserved, every cap's remainder stated as a row.
    /// <para>One item per top mover by severity with the KEY a page would have carried (the alert-history
    /// <c>metric_name</c>, the story hash <c>get_analysis_findings</c> resolves), the gate's reason and the #1140 dedup
    /// fingerprints. By-family blocks follow, with the server list capped as the prose caps it.</para>
    /// <para>The dedup keys ride as a FIELD, not <see cref="AlertContext.Incidents"/>: they fingerprint OTHER alerts' findings,
    /// and populating Incidents would enter this report into per-event splitting and the incident delivery filter, a paging
    /// mechanism it stays outside of.</para>
    /// </summary>
    internal static AlertContext BuildAnalysisSinglesDigestContext(AnalysisSinglesDigestFacts facts)
    {
        var context = new AlertContext();

        if (facts.Held > 0)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = "Held back from paging",
                Fields =
                {
                    ("Held alerts", string.Create(CultureInfo.InvariantCulture, $"{facts.Held:N0}")),
                    ("Groups", string.Create(CultureInfo.InvariantCulture, $"{facts.HeldGroups.Count:N0}")),
                }
            });
            /* One record-shaped detail, one record per group (#7086): 40 groups as 40 field items cost 80 of a Slack
               message's 50 blocks and pushed the singles off it, while records pack into a few sections under the
               3,000 character cap (and into one fact per group on a Teams card, the same line an email shows). The line
               is the one the prose document uses, so the two cannot drift. */
            var heldRecords = new AlertDetailItem { Heading = "Held groups" };
            var ordinal = 0;
            foreach (var group in facts.HeldGroups.Take(MaxListedHeldGroups))
            {
                ordinal++;
                heldRecords.Records.Add(new AlertDetailRecord(ordinal, HeldGroupLine(group), new List<(string Label, string Text)>()));
            }
            context.Details.Add(heldRecords);
            if (facts.HeldGroups.Count > MaxListedHeldGroups)
            {
                context.Details.Add(new AlertDetailItem
                {
                    Heading = string.Create(CultureInfo.InvariantCulture,
                        $"+{facts.HeldGroups.Count - MaxListedHeldGroups:N0} more held groups, not listed")
                });
            }
        }

        if (facts.Singles == 0)
        {
            return context;
        }

        context.Details.Add(new AlertDetailItem
        {
            Heading = "Singles summary",
            Fields =
            {
                ("Singles", string.Create(CultureInfo.InvariantCulture, $"{facts.Singles:N0}")),
                ("Servers", string.Create(CultureInfo.InvariantCulture, $"{facts.SingleServers:N0}")),
                ("Ledger rows", string.Create(CultureInfo.InvariantCulture, $"{facts.Rows:N0}")),
                ("Families", string.Create(CultureInfo.InvariantCulture, $"{facts.Families.Count:N0}")),
            }
        });

        var rank = 0;
        foreach (var single in facts.TopMovers)
        {
            rank++;
            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"#{rank} {single.Server}: {single.Family}"),
                Fields =
                {
                    ("Server", single.Server),
                    ("Family", single.Family),
                    ("Key", single.Key),
                    ("Severity", string.Create(CultureInfo.InvariantCulture, $"{single.Severity:F2}")),
                    ("Last recorded (UTC)", string.Create(CultureInfo.InvariantCulture, $"{single.LastRecordedUtc:o}")),
                }
            };
            if (!string.IsNullOrEmpty(single.Reason))
            {
                item.Fields.Add(("Routing reason", single.Reason));
            }
            if (single.DedupKeys.Count > 0)
            {
                item.Fields.Add(("Dedup keys", string.Join(", ", single.DedupKeys)));
            }

            context.Details.Add(item);
        }

        if (facts.Singles > facts.TopMovers.Count)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture,
                    $"+{facts.Singles - facts.TopMovers.Count:N0} more singles below the top {MaxListedSinglesMovers}, listed by family")
            });
        }

        foreach (var family in facts.Families)
        {
            var item = new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"Family: {family.Family}"),
                Fields =
                {
                    ("Singles", string.Create(CultureInfo.InvariantCulture, $"{family.Singles:N0}")),
                    ("Servers", string.Create(CultureInfo.InvariantCulture, $"{family.Servers.Count:N0}")),
                }
            };

            foreach (var server in family.Servers.Take(MaxListedSinglesServersPerFamily))
            {
                var keys = string.Join("; ", server.Singles.Take(MaxListedSinglesPerServer).Select(s =>
                    string.Create(CultureInfo.InvariantCulture, $"{s.Key} {s.Severity:F2}")));
                if (server.Singles.Count > MaxListedSinglesPerServer)
                {
                    keys += string.Create(CultureInfo.InvariantCulture,
                        $" +{server.Singles.Count - MaxListedSinglesPerServer:N0} more");
                }

                item.Fields.Add((server.Server, keys));
            }

            if (family.Servers.Count > MaxListedSinglesServersPerFamily)
            {
                item.Fields.Add(("Not listed",
                    string.Create(CultureInfo.InvariantCulture,
                        $"+{family.Servers.Count - MaxListedSinglesServersPerFamily:N0} more servers")));
            }

            context.Details.Add(item);
        }

        return context;
    }

    /* ------------------------- #3466 lane 4: the fleet sweep's daily rollup ------------------------- */

    /// <summary>
    /// FLEET-level (#3466): the fleet sweep's DAILY CHANNEL ROLLUP, one message at most once per
    /// <see cref="FleetSweepRollupInterval"/>, summarizing the trailing day: band transitions, watch items opened and closed,
    /// sweeps that could not prove their instruments and, when any covered sweep ran under master-off, the would-have-paged
    /// ledger. Reuses the digest machinery (#3448): daily dedup, empty-sends-nothing, declared INFO arm, shared mute seam.
    /// <para>Gated on the master switch before the first store read (#3464). Here the gate IS the delivery contract: the sweep
    /// engine keeps running under master-off, so this method is the only place the sweep feature touches a channel. The gate
    /// does not consume the interval, so the first tick after re-enable delivers a rollup of ITS trailing day, muted sweeps
    /// included.</para>
    /// <para>A rollup covers only the trailing day. Muted days beyond that get no post of their own, because recapping an
    /// unbounded backlog floods the channel the mute existed to quiet. The sweep documents stay the permanent record (web feed,
    /// <c>get_sweep_reports</c>), and the first post after re-enable states how many covered sweeps ran muted.</para>
    /// <para>Called from the hourly store-metrics tick beside the collector-cost evaluation, with the delivered-today gate of
    /// <see cref="DocumentDeliveredInsideIntervalAsync"/> (#3580). Testable through <see cref="ApplyFleetSweepRollupAsync"/>.</para>
    /// </summary>
    public async Task EvaluateFleetSweepRollupAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        /* #3464: the master gate before the first store read - the EvaluateCollectorCostAsync shape.
           ALSO consulted inside the apply, like every sibling, so a direct caller cannot skip it. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        /* #3580: delivered-today, memory first and the stamp when memory cannot answer. */
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSweepRollup, FleetSweepRollupKey, PgSelfAlertDeliveryStampStore.FleetSweepRollupStateKey,
                FleetSweepRollupInterval, now, "fleet-sweep rollup", cancellationToken))
        {
            return;
        }

        var spanStartUtc = now - FleetSweepRollupInterval;

        List<FleetSweepRun> runs;
        List<FleetSweepLedgerSpanEntry> ledger;
        Dictionary<int, string> serverNames;
        var readClock = Stopwatch.StartNew();
        try
        {
            /* One clock, restarted per read: the failure surface census requires the elapsed a fault
               records to belong to the operation that faulted, not to everything the try ran first. */
            runs = await FleetSweepStore.GetSweepsBySpanForRollupAsync(postgres, spanStartUtc, now, cancellationToken);
            readClock.Restart();
            ledger = await FleetSweepStore.GetWouldHavePagedBySpanAsync(postgres, spanStartUtc, now, cancellationToken);
            readClock.Restart();
            serverNames = await FleetSweepStore.GetSweepServerNamesBySpanAsync(postgres, spanStartUtc, now, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed read skips the tick WITHOUT consuming the interval, and it is counted: the rollup
               posts nothing on an empty day by design, so a fault folded into "empty" would convert an
               unreadable store into a permanently quiet channel - the quiet-is-not-clean misreading at the
               delivery end. The next hourly tick asks again. */
            _logger?.LogDebug(ex, "fleet-sweep rollup read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "fleet-sweep rollup self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyFleetSweepRollupAsync(runs, ledger, serverNames, spanStartUtc, now, cancellationToken);
    }

    /// <summary>
    /// The apply half of <see cref="EvaluateFleetSweepRollupAsync"/>, split out so the fire/dedup lifecycle is testable with a
    /// recording deliverer, a clock and fixture rows (the <see cref="ApplyCollectorCostDigestAsync"/> shape).
    /// <para>A day with nothing to say posts NOTHING, not an all-clear: the digest's "empty sends nothing" rule, and an honest
    /// all-clear would need the instrument-liveness proof behind it, which the web feed already carries every sweep. A quiet day
    /// does not consume the interval.</para>
    /// <para>Something to say is <see cref="FleetSweepRollupFacts.HasReportableContent"/>: a band transition, a watch item
    /// opening or closing, a sweep that could not prove its instruments, an unparseable sweep document (an unreadable day must
    /// not read as quiet), or any covered sweep run under master-off, even with an EMPTY ledger ("muted, and nothing would have
    /// paged" is owed where silence would read as "nothing was checked").</para>
    /// <para>No resolution edge and <c>severity: null</c>, so the DECLARED INFO arm decides (#3443). Muted through the shared seam.</para>
    /// </summary>
    internal async Task ApplyFleetSweepRollupAsync(
        IReadOnlyList<FleetSweepRun> runs,
        IReadOnlyList<FleetSweepLedgerSpanEntry> ledger,
        IReadOnlyDictionary<int, string> serverNames,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSweepRollup, FleetSweepRollupKey, PgSelfAlertDeliveryStampStore.FleetSweepRollupStateKey,
                FleetSweepRollupInterval, now, "fleet-sweep rollup", cancellationToken))
        {
            return;
        }

        var facts = ExtractRollupFacts(runs, ledger, serverNames);
        if (!facts.HasReportableContent)
        {
            return;
        }

        var (shortMessage, detail) = RenderFleetSweepRollup(facts, spanStartUtc, spanEndUtc);

        /* #3580: stamped after the fire, and only on a delivery not reported failed — the digest's rule. */
        var delivery = await FireAsync(
            StoreKey(FleetSweepRollupKey), _storeLabel, FleetSweepRollupMetric,
            currentValue: facts.Sweeps.ToString(CultureInfo.InvariantCulture),
            /* There is no threshold - the digest's exact posture, stated in the string because the NOT NULL
               column demands a value and "report" is the honest one. */
            thresholdValue: "no threshold (report)",
            detail: detail,
            /* No override: the per-metric map's declared INFO arm decides. See the remarks. */
            severity: null,
            shortMessage: shortMessage,
            /* The count of sweeps the rollup covers - a genuine whole number (AlertMetricClassifier renders
               it as a count, the digest's shape). */
            numericCurrentValue: facts.Sweeps,
            numericThresholdValue: 0,
            cancellationToken,
            /* #3834: the digest's structured rows, on the same terms — see BuildFleetSweepRollupContext. */
            context: BuildFleetSweepRollupContext(facts, spanStartUtc, spanEndUtc),
            scheduledReport: true);

        await RecordDocumentDeliveredAsync(
            _lastSweepRollup, FleetSweepRollupKey, PgSelfAlertDeliveryStampStore.FleetSweepRollupStateKey,
            delivery, FleetSweepRollupInterval, now, "fleet-sweep rollup", cancellationToken);
    }

    /* ------------------------- #3712: the analysis singles digest ------------------------- */

    /// <summary>
    /// FLEET-level (#3712): the ANALYSIS SINGLES DIGEST, the third daily document beside the collector-cost digest and the
    /// fleet-sweep rollup. One message at most once per <see cref="AnalysisSinglesDigestInterval"/>, naming every analysis
    /// finding the corroboration gate routed to the digest in the trailing day, grouped by family then server, with top movers
    /// by severity carrying the dedup keys a page would have carried.
    /// <para><c>AnalysisNotificationService</c> routes lone, low-confidence anomaly stories here instead of paging: they stay
    /// visible on web and MCP and in the ledger with the reason, and reach no paging channel. This is the one channel copy.</para>
    /// <para>The source is the LEDGER, not the findings table (<see cref="AnalysisSinglesDigestReader"/>): a digest-routed row
    /// exists for exactly the findings the gate decided about and carries the reason and fingerprints. Rows are deduplicated per
    /// (server, story) at the newest severity.</para>
    /// <para>Gated on the master switch up front and inside. Empty sends nothing and does not consume the interval. A failed
    /// read skips the tick WITHOUT consuming the interval and counts into the #3013 census, because folding a fault into "no
    /// singles today" would make an unreadable store a permanently quiet document. Testable through
    /// <see cref="ApplyAnalysisSinglesDigestAsync"/>.</para>
    /// </summary>
    public async Task EvaluateAnalysisSinglesDigestAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSinglesDigest, AnalysisSinglesDigestKey, PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestStateKey,
                AnalysisSinglesDigestInterval, now, "analysis singles digest", cancellationToken))
        {
            return;
        }

        var spanStartUtc = now - AnalysisSinglesDigestInterval;

        List<AnalysisSinglesDigestReader.DigestRoutedRow> rows;
        var readClock = Stopwatch.StartNew();
        try
        {
            rows = await AnalysisSinglesDigestReader.GetDigestRoutedRowsAsync(postgres, spanStartUtc, now, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed read skips the tick WITHOUT consuming the interval, and it is counted: the digest posts
               nothing on an empty day by design, so a fault folded into "empty" would convert an unreadable
               store into a permanently quiet document — the quiet-is-not-clean misreading at the delivery
               end. The next hourly tick asks again. */
            _logger?.LogDebug(ex, "analysis singles digest read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "analysis singles digest self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyAnalysisSinglesDigestAsync(rows, spanStartUtc, now, cancellationToken);
    }

    /// <summary>
    /// The apply half of <see cref="EvaluateAnalysisSinglesDigestAsync"/>, split out so the fire/dedup lifecycle is testable
    /// (the <see cref="ApplyFleetSweepRollupAsync"/> shape). No resolution edge and <c>severity: null</c>, so the DECLARED INFO
    /// arm decides. Muted through the shared seam.
    /// </summary>
    internal async Task ApplyAnalysisSinglesDigestAsync(
        IReadOnlyList<AnalysisSinglesDigestReader.DigestRoutedRow> rows,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (await DocumentDeliveredInsideIntervalAsync(
                _lastSinglesDigest, AnalysisSinglesDigestKey, PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestStateKey,
                AnalysisSinglesDigestInterval, now, "analysis singles digest", cancellationToken))
        {
            return;
        }

        var facts = ExtractSinglesDigestFacts(rows);
        if (facts.Singles == 0 && facts.Held == 0)
        {
            return;
        }

        var (shortMessage, detail) = RenderAnalysisSinglesDigest(facts, spanStartUtc, spanEndUtc);

        /* #3580: stamped after the fire, and only on a delivery not reported failed — the digest's rule. */
        var delivery = await FireAsync(
            StoreKey(AnalysisSinglesDigestKey), _storeLabel, AnalysisSinglesDigestMetric,
            currentValue: (facts.Singles + facts.Held).ToString(CultureInfo.InvariantCulture),
            /* There is no threshold — the digest's exact posture, stated in the string because the NOT NULL
               column demands a value and "report" is the honest one. */
            thresholdValue: "no threshold (report)",
            detail: detail,
            /* No override: the per-metric map's declared INFO arm decides. */
            severity: null,
            shortMessage: shortMessage,
            /* The count of distinct singles plus held alerts the digest covers — a genuine whole number
               (AlertMetricClassifier renders it as a count, the digest's shape). */
            numericCurrentValue: facts.Singles + facts.Held,
            numericThresholdValue: 0,
            cancellationToken,
            /* #3834: the digest's structured rows, on the same terms — see
               BuildAnalysisSinglesDigestContext, including why the dedup keys ride as a field rather than
               as Incidents. */
            context: BuildAnalysisSinglesDigestContext(facts),
            scheduledReport: true,
            displayName: AnalysisSinglesDigestTitle);

        await RecordDocumentDeliveredAsync(
            _lastSinglesDigest, AnalysisSinglesDigestKey, PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestStateKey,
            delivery, AnalysisSinglesDigestInterval, now, "analysis singles digest", cancellationToken);
    }

    /// <summary>One uncorroborated finding the digest names: server, family (the category parsed from the metric name), the KEY
    /// a page would have carried (<c>Analysis: {category} [{hash8}]</c>, the ledger's and <c>get_alert_history</c>'s
    /// <c>metric_name</c>), newest severity, the gate's reason, the #1140 dedup fingerprints, and when it was last recorded.</summary>
    internal sealed record AnalysisSingle(
        string Server, string Family, string Key, double Severity, string Reason,
        IReadOnlyList<string> DedupKeys, DateTime LastRecordedUtc);

    /// <summary>One server's singles inside a family block, newest-severity-first.</summary>
    internal sealed record SinglesServer(string Server, IReadOnlyList<AnalysisSingle> Singles);

    /// <summary>One family block: how many singles, on how many servers, and the per-server lines.</summary>
    internal sealed record SinglesFamily(string Family, int Singles, IReadOnlyList<SinglesServer> Servers);

    /// <summary>
    /// Everything one singles digest says, extracted pure from the span's ledger rows so the empty decision and the render read
    /// one value. <see cref="Singles"/> is a distinct count over deduplicated findings and <see cref="Rows"/> their raw row
    /// count, stated in the document when it differs. <see cref="Held"/> counts held-alert rows (#7086) and
    /// <see cref="HeldGroups"/> groups them by server and metric. <see cref="Servers"/> is distinct servers over both kinds and
    /// <see cref="SingleServers"/> over singles alone.
    /// </summary>
    internal sealed record AnalysisSinglesDigestFacts(
        int Singles,
        int Servers,
        int Rows,
        IReadOnlyList<AnalysisSingle> TopMovers,
        IReadOnlyList<SinglesFamily> Families,
        int Held,
        IReadOnlyList<HeldAlertGroup> HeldGroups,
        int SingleServers);

    /// <summary>One group of alerts held back from paging (#7086): every digest row of one metric on one server in the
    /// span. <see cref="Count"/> is the number of held rows, <see cref="FirstUtc"/> and <see cref="LastUtc"/> bound them,
    /// and <see cref="Reason"/> is the routing reason stored on the NEWEST of them, so the line says why the latest one
    /// was held without any caller having to register a formatter.</summary>
    internal sealed record HeldAlertGroup(
        string Server, string Metric, int Count, DateTime FirstUtc, DateTime LastUtc, string Reason);

    /// <summary>
    /// Extracts the digest's facts from the span's digest-routed rows. PURE. Rows are deduplicated per (server, key), the newest
    /// row's severity and reason winning. The family is the category between the <c>Analysis: </c> prefix and the <c> [</c>
    /// hash bracket (<c>FindingMessageFormatter.MetricName</c>), and a name that does not parse keeps its whole text so nothing
    /// is dropped. A row whose context JSON does not parse keeps its place with an empty reason and no keys.
    /// </summary>
    internal static AnalysisSinglesDigestFacts ExtractSinglesDigestFacts(
        IReadOnlyList<AnalysisSinglesDigestReader.DigestRoutedRow> rows)
    {
        if (rows is null)
        {
            throw new ArgumentNullException(nameof(rows));
        }

        /* Oldest-first input (the reader's ORDER BY), so the LAST write for a key is the newest row. */
        var byKey = new Dictionary<(int ServerId, string Key), AnalysisSingle>();
        var heldByKey = new Dictionary<(int ServerId, string Server, string Metric), HeldAlertGroup>();
        var analysisRows = 0;
        var heldRows = 0;
        foreach (var row in rows)
        {
            if (row is null || string.IsNullOrEmpty(row.MetricName))
            {
                continue;
            }

            var reason = AlertContextSerializer.TryReadRouting(row.ContextJson)?.Reason ?? string.Empty;

            /* #7086: a digest row that is not an analysis finding is an alert the engine HELD back from paging. It is
               grouped, not deduplicated: ten held rows of one metric on one server are ten events, and the line says ten. */
            if (!row.MetricName.StartsWith(AnalysisMetricPrefix, StringComparison.Ordinal))
            {
                heldRows++;
                var heldServer = string.IsNullOrEmpty(row.ServerName)
                    ? row.ServerId.ToString(CultureInfo.InvariantCulture)
                    : row.ServerName;
                var heldKey = (row.ServerId, heldServer, row.MetricName);
                heldByKey[heldKey] = heldByKey.TryGetValue(heldKey, out var prior)
                    ? prior with
                    {
                        Count = prior.Count + 1,
                        FirstUtc = row.AlertTime < prior.FirstUtc ? row.AlertTime : prior.FirstUtc,
                        LastUtc = row.AlertTime > prior.LastUtc ? row.AlertTime : prior.LastUtc,
                        Reason = row.AlertTime >= prior.LastUtc ? reason : prior.Reason
                    }
                    : new HeldAlertGroup(heldServer, row.MetricName, 1, row.AlertTime, row.AlertTime, reason);
                continue;
            }

            analysisRows++;
            var dedupKeys = ReadDedupKeys(row.ContextJson);
            var server = string.IsNullOrEmpty(row.ServerName)
                ? row.ServerId.ToString(CultureInfo.InvariantCulture)
                : row.ServerName;

            byKey[(row.ServerId, row.MetricName)] = new AnalysisSingle(
                server, FamilyOf(row.MetricName), row.MetricName, row.Severity, reason, dedupKeys, row.AlertTime);
        }

        var singles = byKey.Values.ToList();
        var topMovers = singles
            .OrderByDescending(s => s.Severity)
            .ThenBy(s => s.Server, StringComparer.Ordinal)
            .ThenBy(s => s.Key, StringComparer.Ordinal)
            .Take(MaxListedSinglesMovers)
            .ToList();

        /* Families ordered most-populous first, then by name; servers inside a family the same way; singles
           on a server severity-desc. Deterministic, so the document a human reads is assertable. */
        var families = singles
            .GroupBy(s => s.Family, StringComparer.Ordinal)
            .Select(g => new SinglesFamily(
                g.Key,
                g.Count(),
                g.GroupBy(s => s.Server, StringComparer.Ordinal)
                    .Select(sg => new SinglesServer(
                        sg.Key,
                        sg.OrderByDescending(s => s.Severity).ThenBy(s => s.Key, StringComparer.Ordinal).ToList()))
                    .OrderByDescending(sg => sg.Singles.Count)
                    .ThenBy(sg => sg.Server, StringComparer.Ordinal)
                    .ToList()))
            .OrderByDescending(f => f.Singles)
            .ThenBy(f => f.Family, StringComparer.Ordinal)
            .ToList();

        var heldGroups = heldByKey.Values
            .OrderByDescending(g => g.Count)
            .ThenBy(g => g.Server, StringComparer.Ordinal)
            .ThenBy(g => g.Metric, StringComparer.Ordinal)
            .ToList();

        var singleServers = singles.Select(s => s.Server).Distinct(StringComparer.Ordinal).Count();
        return new AnalysisSinglesDigestFacts(
            singles.Count,
            singles.Select(s => s.Server).Concat(heldGroups.Select(g => g.Server)).Distinct(StringComparer.Ordinal).Count(),
            analysisRows,
            topMovers,
            families,
            heldRows,
            heldGroups,
            singleServers);
    }

    /// <summary>The prefix every analysis finding's alert-history metric name carries (<c>Analysis: {category} [{hash8}]</c>).</summary>
    private const string AnalysisMetricPrefix = "Analysis: ";

    /// <summary>The finding's category out of <c>Analysis: {category} [{hash8}]</c>, or the whole name when
    /// it is not that shape.</summary>
    internal static string FamilyOf(string metricName)
    {
        const string prefix = "Analysis: ";
        if (!metricName.StartsWith(prefix, StringComparison.Ordinal))
        {
            return metricName;
        }

        var bracket = metricName.IndexOf(" [", prefix.Length, StringComparison.Ordinal);
        var end = bracket < 0 ? metricName.Length : bracket;
        var category = metricName[prefix.Length..end].Trim();
        return category.Length == 0 ? metricName : category;
    }

    /// <summary>The #1140 dedup fingerprints a row's context carries, in order — the keys a page would have
    /// delivered under <c>{{dedup_key}}</c>. Empty for a row with no incidents or an unparseable context.</summary>
    private static IReadOnlyList<string> ReadDedupKeys(string? contextJson)
    {
        if (!AlertContextSerializer.TryDeserialize(contextJson, out var context) || context.Incidents is not { Count: > 0 })
        {
            return Array.Empty<string>();
        }

        return context.Incidents
            .Select(i => i.DedupKey)
            .Where(k => !string.IsNullOrEmpty(k))
            .Distinct(StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// Renders the singles digest (#3712). PURE and static, so the document is assertable. The detail states the span, what a
    /// single IS and where the full finding lives, then top movers by severity, then by-family blocks. Every cap states the
    /// remainder it did not list.
    /// </summary>
    internal static (string ShortMessage, string Detail) RenderAnalysisSinglesDigest(
        AnalysisSinglesDigestFacts facts, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        var shortMessage = DigestShortMessage(facts);

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $" This is a REPORT, not an incident: the once-a-day copy of what the monitor recorded"
            + $" but did not page between {spanStartUtc:o} and {spanEndUtc:o}, the trailing day only."
            + $" Every item is already readable in get_alert_history (notification_type 'digest', with routing_reason)."
            + $" Nothing here waits on this digest: a condition that later meets its paging bar pages then, as its own alert."));

        if (facts.Held > 0)
        {
            AppendHeldSection(sb, facts);
        }

        if (facts.Singles == 0)
        {
            return (shortMessage, sb.ToString());
        }

        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nAnalysis singles ({facts.Singles} across {facts.SingleServers} servers)."
            + $" A single is a finding at or above the notify severity with ONE fact in its chain and no matched co-fire check."
            + $" It was persisted the instant it fired and is readable now in get_analysis_findings (by the story hash in its key)."
            + $" A single that gains corroboration pages at that moment as a new firing."));

        if (facts.Rows != facts.Singles)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.Rows} ledger rows collapsed to {facts.Singles} distinct singles (a story re-recorded"
                + $" after a service restart counts once, at its newest severity)."));
        }

        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nTop movers by severity ({Math.Min(facts.TopMovers.Count, MaxListedSinglesMovers)} of {facts.Singles}):"));
        var rank = 0;
        foreach (var single in facts.TopMovers)
        {
            rank++;
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{rank}. {single.Server}: {single.Key}, severity {single.Severity:F2}"));
            if (!string.IsNullOrEmpty(single.Reason))
            {
                sb.Append(". ").Append(single.Reason);
            }
            if (single.DedupKeys.Count > 0)
            {
                sb.Append(". Dedup: ").Append(string.Join(", ", single.DedupKeys));
            }
        }
        if (facts.Singles > facts.TopMovers.Count)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n+ {facts.Singles - facts.TopMovers.Count} more singles below the top {MaxListedSinglesMovers}, listed by family below."));
        }

        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nBy family ({facts.Families.Count} families):"));
        foreach (var family in facts.Families)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n- {family.Family}: {family.Singles} singles across {family.Servers.Count} servers"));
            foreach (var server in family.Servers.Take(MaxListedSinglesServersPerFamily))
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture, $"\n    {server.Server}: "));
                sb.Append(string.Join("; ", server.Singles.Take(MaxListedSinglesPerServer).Select(s =>
                    string.Create(CultureInfo.InvariantCulture, $"{s.Key} {s.Severity:F2}"))));
                if (server.Singles.Count > MaxListedSinglesPerServer)
                {
                    sb.Append(string.Create(CultureInfo.InvariantCulture,
                        $" + {server.Singles.Count - MaxListedSinglesPerServer} more"));
                }
            }
            if (family.Servers.Count > MaxListedSinglesServersPerFamily)
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\n    + {family.Servers.Count - MaxListedSinglesServersPerFamily} more servers"));
            }
        }

        sb.Append("\nTo promote a single: open its finding on the web surface or read it with get_analysis_findings;"
            + " the key above is its alert-history metric_name and the dedup fingerprints are the ones a page"
            + " would have delivered. To page every notify-worthy finding again, set the route to 'page' in the"
            + " Viewer's Settings > Automated Analysis or through update_alert_settings (analysis.uncorroborated_route;"
            + " live within one collection sweep) - the store column wins over darling.json's analysis.uncorroboratedRoute,"
            + " which governs only while the column is NULL.");

        return (shortMessage, sb.ToString());
    }

    /// <summary>
    /// The digest's headline (#7086), counting both kinds: "12 held alerts and 30 analysis singles across 9 servers".
    /// A kind with nothing in it is left out, so a day of held alerts only reads "3 held alerts across 1 server".
    /// </summary>
    internal static string DigestShortMessage(AnalysisSinglesDigestFacts facts)
    {
        var parts = new List<string>(2);
        if (facts.Held > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"{facts.Held} held {(facts.Held == 1 ? "alert" : "alerts")}"));
        }
        if (facts.Singles > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"{facts.Singles} analysis {(facts.Singles == 1 ? "single" : "singles")}"));
        }

        return string.Create(CultureInfo.InvariantCulture,
            $"{string.Join(" and ", parts)} across {facts.Servers} {(facts.Servers == 1 ? "server" : "servers")}");
    }

    /// <summary>One held group as one line (#7086): server, metric, how many were held, the first and last time and the latest
    /// reason. Built from the reason the hold stored on its row, so a caller's hold text is all the digest needs.</summary>
    internal static string HeldGroupLine(HeldAlertGroup group)
    {
        var when = group.Count == 1
            ? string.Create(CultureInfo.InvariantCulture, $"at {group.LastUtc:yyyy-MM-dd HH:mm} UTC")
            : string.Create(CultureInfo.InvariantCulture,
                $"first {group.FirstUtc:yyyy-MM-dd HH:mm} UTC, last {group.LastUtc:yyyy-MM-dd HH:mm} UTC");
        var line = string.Create(CultureInfo.InvariantCulture, $"{group.Server}, {group.Metric}: {group.Count} held, {when}");
        return string.IsNullOrEmpty(group.Reason) ? line : line + ". " + group.Reason;
    }

    private static void AppendHeldSection(StringBuilder sb, AnalysisSinglesDigestFacts facts)
    {
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $"\nHeld back from paging ({facts.Held} {(facts.Held == 1 ? "alert" : "alerts")} in {facts.HeldGroups.Count} {(facts.HeldGroups.Count == 1 ? "group" : "groups")}):"));
        foreach (var group in facts.HeldGroups.Take(MaxListedHeldGroups))
        {
            sb.Append("\n- ").Append(HeldGroupLine(group));
        }
        if (facts.HeldGroups.Count > MaxListedHeldGroups)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n+ {facts.HeldGroups.Count - MaxListedHeldGroups} more groups, not listed (get_alert_history has every row)."));
        }
    }

    /* ------------------------- #3580: the daily documents' delivered-today gate ------------------------- */

    /// <summary>
    /// Whether a daily document was DELIVERED inside its interval as of <paramref name="now"/>, the gate both documents'
    /// evaluate and apply halves consult (#3580). The store SEEDS process memory after a start, memory serves the process, and
    /// every delivery writes both (the #981 email-cooldown shape).
    /// <para>Memory answers whenever it holds anything: 23 of 24 hourly ticks cost one dictionary lookup. It may also answer
    /// "outside the interval, deliver" without re-asking, because this process is the ONE writer, so once seeded the store
    /// cannot hold a newer stamp.</para>
    /// <para>The store is asked ONCE per document per process, on the first tick, and the answer is cached including
    /// "nothing": a stamp inside the interval gates, one outside lets the document proceed, and no row or a failed read caches
    /// <see cref="NoDeliveryKnown"/>, which reads as "deliver". Re-asking on a fault would log and count the same failure twice
    /// per tick in the #3013 census.</para>
    /// <para>A failed stamp read falls OPEN to memory, warns, and is counted once per process. Failing CLOSED would let a store
    /// hiccup silence a daily document. Fail-open costs at most one extra copy per process, because the memory gate holds once
    /// a delivery lands. No store configured (<see cref="_deliveryStamps"/> null) is memory only.</para>
    /// </summary>
    private async Task<bool> DocumentDeliveredInsideIntervalAsync(
        ConcurrentDictionary<string, DateTime> lastDelivered, string memoryKey, string stampKey,
        TimeSpan interval, DateTime now, string documentName, CancellationToken cancellationToken)
    {
        /* #4732: a delivery time ahead of the clock (it stepped back since the document went out) is replaced by
           this check's reading and counted from there, so the next send is due one interval later, not the step
           plus the interval. The sentinel is the minimum time and can never be ahead. */
        if (LastFiredStamp.TryGet(lastDelivered, memoryKey, now, out var known))
        {
            return known != NoDeliveryKnown && now - known < interval;
        }

        if (_deliveryStamps is null)
        {
            return false;
        }

        DateTime? stamped;
        var stampClock = Stopwatch.StartNew();
        try
        {
            stamped = await _deliveryStamps.GetDeliveredAtUtcAsync(stampKey, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* One read name for both documents, because the #3013 census keys a counted site on a LITERAL
               name with its own clock and this is one site serving two callers; the log line beside it
               names the document, so the actionable half is not lost — it is a line away. The sentinel
               is what makes this warning and this count fire once per process rather than once per check:
               the apply half's own gate, seconds from now, finds memory populated and does not re-ask. */
            _logger?.LogWarning(ex,
                "{Document} delivery stamp could not be read after {ElapsedMs} ms; gating on process memory from here, which re-announces once per restart until the store answers",
                documentName, stampClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "daily-document delivery-stamp self-alert", stampClock.ElapsedMilliseconds);
            lastDelivered[memoryKey] = NoDeliveryKnown;
            return false;
        }

        if (stamped is not DateTime deliveredAt)
        {
            lastDelivered[memoryKey] = NoDeliveryKnown;
            return false;
        }

        /* #4732: the stored delivery time is the one stamp here that comes from a restart's seed. Seeded ahead of the
           clock (the clock stepped back across the restart), it goes through the same rule as the in-memory stamp. */
        deliveredAt = LastFiredStamp.Settle(deliveredAt, now);
        lastDelivered[memoryKey] = deliveredAt;
        return now - deliveredAt < interval;
    }

    /// <summary>
    /// What <see cref="DocumentDeliveredInsideIntervalAsync"/> caches when the store had no answer (no row, or a read that
    /// threw), so the store is asked once per document per process (#3580). Reads as "deliver": compared by identity before the
    /// interval arithmetic, so it is never mistaken for a real stamp. <see cref="DateTime.MinValue"/> rather than a nullable
    /// because every sibling gate keys on presence, and presence means "asked".
    /// </summary>
    private static readonly DateTime NoDeliveryKnown = DateTime.MinValue;

    /// <summary>
    /// The slot a delivery at <paramref name="now"/> serves (#4652): the latest slot at or before now on the daily grid anchored
    /// at the previous slot, so a late tick does not push the next slot later. A missed day is skipped, not replayed
    /// (<see cref="CollectorCadence.NextDue"/>). With no previous slot the delivery instant starts the grid.
    /// </summary>
    internal static DateTime ServedSlot(DateTime? previousSlot, DateTime now, TimeSpan interval) =>
        previousSlot is DateTime previous && previous != NoDeliveryKnown && now >= previous + interval
            ? CollectorCadence.NextDue(previous, now, interval) - interval
            : now;

    /// <summary>How long a document whose delivery keeps failing the same way goes between Warning lines
    /// (#6215). The retry itself is every tick and is unchanged; only the log level of the repeats is.</summary>
    internal static readonly TimeSpan DocumentFailureReminderInterval = TimeSpan.FromDays(1);

    /// <summary>One document's run of failed deliveries: what failed, how often, and when the log last said so
    /// at Warning.</summary>
    private sealed class DocumentFailureRun
    {
        public string Error = string.Empty;
        public int Count;
        public DateTime FirstUtc;
        public DateTime LastWarnedUtc;
    }

    private readonly ConcurrentDictionary<string, DocumentFailureRun> _documentFailures = new();

    /// <summary>
    /// #6215: the log half of a failed document delivery. The document retries every tick (no stamp is written), but a dead
    /// channel must not log the same Warning hourly (the Windows event log keeps Warnings). The FIRST failure, and any whose
    /// error differs from the last, is a Warning. A repeat of the same error is Information with the running count, and a
    /// Warning again once <see cref="DocumentFailureReminderInterval"/> has passed since the last Warning. The channel's own
    /// state is reported by the "Notification Channel Failing" alert. Runs on the evaluator's clock.
    /// </summary>
    private void LogDocumentDeliveryFailure(string documentName, string error, DateTime now)
    {
        var run = _documentFailures.AddOrUpdate(
            documentName,
            _ => new DocumentFailureRun { Error = error, Count = 1, FirstUtc = now, LastWarnedUtc = now },
            (_, existing) =>
            {
                if (!string.Equals(existing.Error, error, StringComparison.Ordinal))
                {
                    return new DocumentFailureRun { Error = error, Count = 1, FirstUtc = now, LastWarnedUtc = now };
                }

                existing.Count++;
                return existing;
            });

        if (run.Count == 1)
        {
            _logger?.LogWarning(
                "{Document} delivery failed ({Error}); no delivery stamp written, so the next tick retries it",
                documentName, error);
            return;
        }

        if (now - run.LastWarnedUtc >= DocumentFailureReminderInterval)
        {
            run.LastWarnedUtc = now;
            _logger?.LogWarning(
                "{Document} delivery is still failing ({Error}): {Count} failed attempts since {SinceUtc:u}; it is retried every tick",
                documentName, error, run.Count, run.FirstUtc);
            return;
        }

        _logger?.LogInformation(
            "{Document} delivery failed again ({Error}): {Count} failed attempts since {SinceUtc:u}; the next tick retries it",
            documentName, error, run.Count, run.FirstUtc);
    }

    /// <summary>The one Information line when a document that was failing is delivered (#6215).</summary>
    private void LogDocumentDeliveryRecovered(string documentName)
    {
        if (_documentFailures.TryRemove(documentName, out var run))
        {
            _logger?.LogInformation(
                "{Document} delivery recovered after {Count} failed attempts since {SinceUtc:u}",
                documentName, run.Count, run.FirstUtc);
        }
    }

    /// <summary>
    /// Records that a daily document was DELIVERED, as the SLOT it served (<see cref="ServedSlot"/>), into process memory and
    /// the delivery stamp when a store is configured, unless the deliverer reported <see cref="AlertDelivery.ChannelFailed"/> (#3580).
    /// <para>"Failed" is the one disposition that writes nothing: a channel was attempted and nothing reached a reader, so the
    /// next tick must retry. Every other answer is a delivery or the product's decision that nothing is owed:
    /// <see cref="AlertDelivery.ChannelMuted"/>, <see cref="AlertDelivery.ChannelNoneConfigured"/> (the history row IS the
    /// delivery, and retrying hourly would write 24 rows a day), <see cref="AlertDelivery.ChannelThrottled"/> and
    /// <see cref="AlertDelivery.ChannelFolded"/>. A <c>null</c> report is "unreported", not "failed", and stamps. Stating the
    /// exclusion rather than an allow-list means a disposition added later defaults to the quiet side.</para>
    /// <para>The stamp write is failure-isolated and NOT counted (a write, not a condition read, the
    /// <see cref="RecordResolutionAsync"/> distinction). Memory is stamped first, so a store that will not take the write still
    /// gates this process, and the warning says the next restart will re-announce. The slot comes from <paramref name="now"/>,
    /// the controllable clock.</para>
    /// </summary>
    private async Task RecordDocumentDeliveredAsync(
        ConcurrentDictionary<string, DateTime> lastDelivered, string memoryKey, string stampKey,
        AlertDelivery? delivery, TimeSpan interval, DateTime now, string documentName, CancellationToken cancellationToken)
    {
        if (delivery is { Channel: AlertDelivery.ChannelFailed })
        {
            LogDocumentDeliveryFailure(documentName, delivery.SendError ?? "no error text", now);
            return;
        }

        LogDocumentDeliveryRecovered(documentName);

/* #4652: record the SLOT this delivery served, not the send instant, so the next day's slot is one interval
           after this one however late the tick that sent it ran. The gate above has already cached the previous
           slot (from memory or the stamp store) under memoryKey. */
        var previousSlot = lastDelivered.TryGetValue(memoryKey, out var known) ? known : (DateTime?)null;
        var slot = ServedSlot(previousSlot, now, interval);
        lastDelivered[memoryKey] = slot;

        if (_deliveryStamps is null)
        {
            return;
        }

        try
        {
            await _deliveryStamps.RecordDeliveredAtUtcAsync(stampKey, slot, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: a stamp WRITE, not a condition read. */
            _logger?.LogWarning(ex,
                "{Document} was delivered but its delivery stamp could not be written; process memory gates it until the next restart, which will re-announce it",
                documentName);
        }
    }

    /// <summary>One band transition a covered sweep reported: the server by name (the documents carry names
    /// on transitions), the two bands, and the stated reason when the new band needed defending.</summary>
    internal sealed record RollupTransition(string Server, string From, string To, string? Reason);

    /// <summary>One watch-item event (opened or closed) a covered sweep reported, with the subject already
    /// resolved for a channel render: the server name from the span's verdicts, "the fleet" for the
    /// fleet-scope sentinel, or the bare id stated as such when no verdict named it.</summary>
    internal sealed record RollupWatchEvent(string Subject, string ItemKey, string Condition);

    /// <summary>One would-have-paged family aggregated across the span's muted sweeps: how many ledger rows
    /// it produced and which servers (resolved names, sorted) produced them.</summary>
    internal sealed record RollupLedgerFamily(string Family, int Rows, IReadOnlyList<string> Servers);

    /// <summary>
    /// Everything one rollup says, extracted pure from the day's run rows, ledger rows and names map, so the
    /// reportable-content decision and the render read one value. The counts are TOTALS: the render caps what it lists and
    /// states the remainder.
    /// </summary>
    internal sealed record FleetSweepRollupFacts(
        int Sweeps,
        int MutedSweeps,
        int LivenessIncidents,
        int UnreadableItems,
        IReadOnlyList<RollupTransition> Transitions,
        IReadOnlyList<RollupWatchEvent> Opened,
        IReadOnlyList<RollupWatchEvent> Closed,
        IReadOnlyList<RollupLedgerFamily> Ledger,
        int LedgerRows,
        int LedgerServers,
        IReadOnlyList<KeyValuePair<string, int>> NewestBands)
    {
        /// <summary>Whether the day earned a channel post - see <see cref="ApplyFleetSweepRollupAsync"/>'s
        /// remarks for why each member of this disjunction is reportable and why their absence is NOT an
        /// all-clear post. An empty day (zero sweeps) is vacuously false through every term.</summary>
        public bool HasReportableContent =>
            Transitions.Count > 0 || Opened.Count > 0 || Closed.Count > 0
            || LivenessIncidents > 0 || MutedSweeps > 0 || UnreadableItems > 0;
    }

    /// <summary>
    /// Extracts the rollup's facts from the day's rows. PURE, so <c>FleetSweepRollupTests</c> drives every branch with fixtures.
    /// The run columns carry the mute header and liveness verdict. Transitions and watch events are parsed from each run's own
    /// document (<c>changes.band_transitions</c>, <c>watch.opened</c>, <c>watch.closed</c>), the authority on what each sweep
    /// SAID. Anything unreadable is COUNTED (<see cref="FleetSweepRollupFacts.UnreadableItems"/>) and the count is itself
    /// reportable: an unreadable day must not render as a quiet one. Runs are processed oldest-first, so transitions read
    /// chronologically and the final band census is the newest READABLE sweep's.
    /// </summary>
    internal static FleetSweepRollupFacts ExtractRollupFacts(
        IReadOnlyList<FleetSweepRun> runs,
        IReadOnlyList<FleetSweepLedgerSpanEntry> ledger,
        IReadOnlyDictionary<int, string> serverNames)
    {
        var ordered = runs.OrderBy(r => r.SweptAtUtc).ThenBy(r => r.SweepId).ToList();

        var muted = 0;
        var liveness = 0;
        var unreadable = 0;
        var transitions = new List<RollupTransition>();
        var opened = new List<RollupWatchEvent>();
        var closed = new List<RollupWatchEvent>();
        IReadOnlyList<KeyValuePair<string, int>> newestBands = Array.Empty<KeyValuePair<string, int>>();

        foreach (var run in ordered)
        {
            if (!run.AlertsEnabled)
            {
                muted++;
            }

            if (!run.InstrumentsAlive)
            {
                liveness++;
            }

            try
            {
                using var document = JsonDocument.Parse(run.ReportJson);
                var root = document.RootElement;

                if (root.ValueKind != JsonValueKind.Object)
                {
                    unreadable++;
                    continue;
                }

                if (root.TryGetProperty("changes", out var changes)
                    && changes.ValueKind == JsonValueKind.Object
                    && changes.TryGetProperty("band_transitions", out var bandTransitions)
                    && bandTransitions.ValueKind == JsonValueKind.Array)
                {
                    foreach (var transition in bandTransitions.EnumerateArray())
                    {
                        var server = StringProperty(transition, "server");
                        var from = StringProperty(transition, "from");
                        var to = StringProperty(transition, "to");
                        if (server is not null && from is not null && to is not null)
                        {
                            transitions.Add(new RollupTransition(server, from, to, StringProperty(transition, "reason")));
                        }
                    }
                }

                if (root.TryGetProperty("watch", out var watch) && watch.ValueKind == JsonValueKind.Object)
                {
                    unreadable += AppendWatchEvents(watch, "opened", serverNames, opened);
                    unreadable += AppendWatchEvents(watch, "closed", serverNames, closed);
                }

                /* Ordered oldest-first, so the last readable band census standing is the newest one - the
                   "where the fleet ended the day" line. */
                if (root.TryGetProperty("fleet", out var fleet)
                    && fleet.ValueKind == JsonValueKind.Object
                    && fleet.TryGetProperty("bands", out var bands)
                    && bands.ValueKind == JsonValueKind.Object)
                {
                    var census = new List<KeyValuePair<string, int>>();
                    var censusReadable = true;
                    foreach (var band in bands.EnumerateObject())
                    {
                        if (band.Value.ValueKind != JsonValueKind.Number)
                        {
                            continue;
                        }

                        /* TryGetInt32, not GetInt32: a band count is engine-written and int-sized, so a
                           JSON number an int cannot hold is a corrupt census - and GetInt32 answers it
                           with FormatException/OverflowException, which the JsonException-only catch
                           below would NOT swallow. An escape here kills the whole rollup tick for up to
                           a day, the exact silent outage the unreadable counter exists to prevent. The
                           corrupt census is counted unreadable like a corrupt document, and the
                           fleet-as-of line keeps the newest sweep whose census WAS readable. */
                        if (!band.Value.TryGetInt32(out var count))
                        {
                            censusReadable = false;
                            break;
                        }

                        census.Add(new KeyValuePair<string, int>(band.Name, count));
                    }

                    if (censusReadable)
                    {
                        newestBands = census.OrderBy(b => b.Key, StringComparer.Ordinal).ToList();
                    }
                    else
                    {
                        unreadable++;
                    }
                }
            }
            catch (JsonException)
            {
                /* A sweep document that did not parse becomes the rollup's own evidence: the store read
                   above is the counted site, and this arm CONVERTS the fault into the unreadable count
                   the rollup reports (an unreadable day must not read as a quiet one) rather than
                   swallowing it. Counting it as a read failure would double-book the one read. */
                unreadable++;
            }
        }

        var families = ledger
            .GroupBy(entry => entry.AlertFamily, StringComparer.Ordinal)
            .OrderBy(g => g.Key, StringComparer.Ordinal)
            .Select(g => new RollupLedgerFamily(
                g.Key,
                g.Count(),
                g.Select(entry => SubjectName(entry.ServerId, serverNames))
                    .Distinct(StringComparer.Ordinal)
                    .OrderBy(name => name, StringComparer.Ordinal)
                    .ToList()))
            .ToList();

        return new FleetSweepRollupFacts(
            ordered.Count, muted, liveness, unreadable,
            transitions, opened, closed,
            families, ledger.Count,
            ledger.Select(entry => entry.ServerId).Distinct().Count(),
            newestBands);
    }

    /// <summary>
    /// Renders the rollup. PURE and static like <see cref="RenderCollectorCostDigest"/>: <c>FleetSweepRollupTests</c> parses the
    /// output and holds its printed figures to each other. Sections render only when they have something to say. The frame states
    /// the covered window explicitly (#2506) and names the web feed as the record surface, because the rollup is the day's
    /// CEILING, not the day.
    /// </summary>
    internal static (string ShortMessage, string Detail) RenderFleetSweepRollup(
        FleetSweepRollupFacts facts, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"Fleet sweep rollup: {facts.Sweeps} sweeps, {facts.Transitions.Count} band transitions,"
            + $" {facts.Opened.Count} watch items opened, {facts.Closed.Count} closed,"
            + $" {facts.LivenessIncidents} liveness incidents, {facts.MutedSweeps} muted sweeps");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $" This is a REPORT, not an incident. It is the fleet sweep's one channel post for the day (the web feed's"
            + $" Fleet Sweeps timeline is the workhorse at full cadence, and"
            + $" channel delivery is bounded at one daily rollup). It covers {spanStartUtc:o} to"
            + $" {spanEndUtc:o}: the trailing day only, never a recap of older history, because the sweep"
            + $" documents are the permanent record and this is their ceiling."));

        if (facts.NewestBands.Count > 0)
        {
            sb.Append("\nThe fleet as of the newest readable covered sweep: ");
            sb.Append(string.Join(", ", facts.NewestBands.Select(b =>
                string.Create(CultureInfo.InvariantCulture, $"{b.Key} {b.Value}"))));
            sb.Append('.');
        }

        if (facts.MutedSweeps > 0)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.MutedSweeps} of the {facts.Sweeps} covered sweeps ran with the alert master"
                + $" switch OFF. Delivery was off while they ran; the sweeps kept publishing to the web feed"
                + $" with the mute stated on every document, which is the muted-mode contract."));

            if (facts.LedgerRows > 0)
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\nThe would-have-paged ledger those sweeps carried, and what the silence cost:"
                    + $" {facts.LedgerRows} rows across {facts.LedgerServers} servers and"
                    + $" {facts.Ledger.Count} families:"));

                foreach (var family in facts.Ledger)
                {
                    sb.Append(string.Create(CultureInfo.InvariantCulture,
                        $"\n- {family.Family}: {family.Rows} rows on "));
                    sb.Append(string.Join(", ", family.Servers.Take(MaxListedRollupLedgerServers)));
                    if (family.Servers.Count > MaxListedRollupLedgerServers)
                    {
                        sb.Append(string.Create(CultureInfo.InvariantCulture,
                            $" + {family.Servers.Count - MaxListedRollupLedgerServers} more servers"));
                    }
                }

                sb.Append("\nEach row carries its evidence on the sweep document it rode in on: the figures"
                    + " and the thresholds they crossed live there, not here.");
            }
            else
            {
                sb.Append("\nThose sweeps carried an EMPTY would-have-paged ledger. They were muted, and nothing the"
                    + " sweep's scoring banded Critical. That is a statement, not an absence: the check was"
                    + " made on every muted sweep.");
            }
        }

        if (facts.LivenessIncidents > 0)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.LivenessIncidents} covered sweeps could NOT prove their instruments were alive."
                + $" Quiet is not clean. Read those sweeps' liveness blocks before believing any quiet card"
                + $" they carry."));
        }

        if (facts.UnreadableItems > 0)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n{facts.UnreadableItems} unreadable items across the covered sweeps' documents: whole"
                + $" documents or single entries that did not parse, counted here so an unreadable day"
                + $" cannot read as a quiet one."));
        }

        if (facts.Transitions.Count > 0)
        {
            sb.Append("\nBand transitions, chronological:");
            var listed = 0;
            foreach (var transition in facts.Transitions)
            {
                if (listed >= MaxListedRollupTransitions)
                {
                    break;
                }

                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\n- {transition.Server}: {transition.From} -> {transition.To}"));
                if (transition.Reason is not null)
                {
                    sb.Append(" (").Append(transition.Reason).Append(')');
                }

                listed++;
            }

            if (facts.Transitions.Count > listed)
            {
                sb.Append(string.Create(CultureInfo.InvariantCulture,
                    $"\n+ {facts.Transitions.Count - listed} more band transitions (see the web timeline)."));
            }
        }

        AppendWatchSection(sb, "opened", facts.Opened);
        AppendWatchSection(sb, "closed", facts.Closed);

        sb.Append("\nEvery sweep in full (verdicts, evidence, liveness blocks and the ledger rows' own"
            + " figures) lives on the Fleet Sweeps web page and get_sweep_reports. This rollup is the"
            + " day's ceiling, not the record.");

        return (shortMessage, sb.ToString());
    }

    /// <summary>One watch-event section ("opened" or "closed"), rendered only when it has rows, capped with
    /// a stated remainder like every list in this document.</summary>
    private static void AppendWatchSection(StringBuilder sb, string verb, IReadOnlyList<RollupWatchEvent> events)
    {
        if (events.Count == 0)
        {
            return;
        }

        sb.Append("\nWatch items ").Append(verb).Append(':');
        var listed = 0;
        foreach (var item in events)
        {
            if (listed >= MaxListedRollupWatchEvents)
            {
                break;
            }

            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n- {item.ItemKey} on {item.Subject}: {item.Condition}"));
            listed++;
        }

        if (events.Count > listed)
        {
            sb.Append(string.Create(CultureInfo.InvariantCulture,
                $"\n+ {events.Count - listed} more (see the watch-item worklist)."));
        }
    }

    /// <summary>The watch arrays' entries resolved to render-ready events. The documents carry subjects by bare id, so the span's
    /// verdict names resolve them, the fleet sentinel is named as the fleet, and a server no verdict named degrades to its id
    /// stated as such. Returns how many entries were UNREADABLE (missing their item, or a server id no int holds), so the caller
    /// counts them on the one unreadable counter instead of dropping them.</summary>
    private static int AppendWatchEvents(
        JsonElement watch, string property, IReadOnlyDictionary<int, string> serverNames, List<RollupWatchEvent> events)
    {
        if (!watch.TryGetProperty(property, out var array) || array.ValueKind != JsonValueKind.Array)
        {
            return 0;
        }

        var unreadable = 0;
        foreach (var entry in array.EnumerateArray())
        {
            var itemKey = StringProperty(entry, "item");
            if (itemKey is null
                || !entry.TryGetProperty("server_id", out var serverId)
                || serverId.ValueKind != JsonValueKind.Number
                || !serverId.TryGetInt32(out var serverIdValue))
            {
                unreadable++;
                continue;
            }

            events.Add(new RollupWatchEvent(
                SubjectName(serverIdValue, serverNames),
                itemKey,
                StringProperty(entry, "condition") ?? string.Empty));
        }

        return unreadable;
    }

    private static string SubjectName(int serverId, IReadOnlyDictionary<int, string> serverNames) =>
        serverId == FleetSweepStore.FleetScopeServerId
            ? "the fleet"
            : serverNames.TryGetValue(serverId, out var name)
                ? name
                : string.Create(CultureInfo.InvariantCulture, $"server id {serverId}");

    private static string? StringProperty(JsonElement element, string property) =>
        element.ValueKind == JsonValueKind.Object
        && element.TryGetProperty(property, out var value)
        && value.ValueKind == JsonValueKind.String
            ? value.GetString()
            : null;
}
