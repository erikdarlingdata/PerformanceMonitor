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
    /// FLEET-level: the tool's own collectors regressing in cost (#2674), read from <c>collect.collector_cost</c>. The figure
    /// includes store write-back (#3192), see <see cref="CostIsNotAllTargetSide"/>. Called from the hourly store-metrics tick
    /// after the flush. Gated on the master alerts switch before the first store read (#3464).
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

        List<Mcp.DarlingCollectorCostReader.CostRegression> risen;
        List<Mcp.DarlingCollectorCostReader.CostPair> pairs;
        var readClock = Stopwatch.StartNew();
        try
        {
            /* No added-cost floor here: a pair whose runs are still slow but too few to reach the floor has not recovered (#14256). */
            (risen, pairs) = await Mcp.DarlingCollectorCostReader.GetCostRegressionsAsync(
                postgres, _utcNow() - CostRegressionBaselineWindow,
                CostRegressionBaselineFloorMs, CostRegressionFactor, addedMsFloor: 0,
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

        var routing = RouteCostRegressions(risen.Where(r => r.AddedMsPerDay >= CostRegressionAddedMsFloor).ToList(), census);
        var evidence = new CostClearEvidence(pairs.ToDictionary(p => CostKey(p.ServerId, p.CollectorName), StringComparer.Ordinal));
        await ApplyCostRegressionsAsync(routing.Paging, cancellationToken, evidence);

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

    internal const string CostRegressionMetric = "Collector Cost Regression";
    internal const string CostRegressionClearedTitle = "Cost Regression Cleared";

    /// <summary>The id is written the way <see cref="AlertHistoryServerIdentity.StorageId"/> reads it, whatever minus sign the machine's culture has.</summary>
    internal static string CostKey(int serverId, string collectorName) =>
        string.Create(CultureInfo.InvariantCulture, $"{AlertHistoryServerIdentity.CostKeyPrefix}{serverId}:{collectorName}");

    /// <summary>True once the cost alerts that were open when this process started are in <see cref="_activeCostRegression"/>.</summary>
    private bool _openCostAlertsRead;

    /// <summary>Takes over the cost alerts left open across a restart, so each one clears and none is sent again inside its cooldown.
    /// Nothing is taken over unless every row was read: the next pass reads again.</summary>
    private async Task ReadOpenCostAlertsAtStartAsync(CancellationToken cancellationToken)
    {
        if (_openCostAlertsRead)
        {
            return;
        }

        var titles = StateAlertResolutionTitles[CostRegressionMetric];
        var readClock = Stopwatch.StartNew();
        try
        {
            var open = new List<(string Key, AlertHistoryFire Fire)>();
            var keys = await _historyStore.GetOpenAlertKeysAsync(
                AlertHistoryServerIdentity.CostKeyPrefix, CostRegressionMetric, titles, _serviceStartUtc);
            readClock.Restart();
            foreach (var key in keys)
            {
                var rows = await _historyStore.GetKeyedStandingAsync(key, CostRegressionMetric, titles, null, _serviceStartUtc);
                readClock.Restart();
                if (rows.OpenFor(_ => true, null) is { } fire)
                {
                    open.Add((key, fire));
                }
            }

            foreach (var (key, fire) in open)
            {
                /* A row without the added cost: it was above the factor times the baseline, so this is the least that was added,
                   and a smaller added cost only makes the clear wait for more runs. */
                var addedMsPerRun = AlertContextSerializer.TryReadCollectorAddedMsPerRun(fire.ContextJson)
                    ?? fire.CurrentValue * (1 - 1 / CostRegressionFactor);
                if (_activeCostRegression.TryAdd(key, ($"server {key.Split(':', 3)[1]}", addedMsPerRun)))
                {
                    _lastCostRegressionAlert.TryAdd(key, fire.FireAtUtc);
                    _lastCostRegressionDataPoint.TryAdd(
                        key, AlertContextSerializer.TryReadNewestSample(fire.ContextJson)?.InstantUtc ?? fire.FireAtUtc);
                }
            }

            _openCostAlertsRead = true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incidents from alert history after {ElapsedMs} ms; an alert from before this start may be sent again, and stays open until the next pass: {Message}", CostRegressionMetric, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(null, "collector-cost open-alert self-alert", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>What a read says about pairs that no longer page (#14256): every pair with rows, by its alert key. A pair without rows is gone.</summary>
    internal sealed record CostClearEvidence(IReadOnlyDictionary<string, Mcp.DarlingCollectorCostReader.CostPair> Pairs)
    {
        /// <summary>A pair with rows recovers only when it could be scored, is under the per-run rule, and ran often enough to have reached the
        /// floor at the added cost that was alerted.</summary>
        public bool Recovered(string key, double addedMsPerRun) =>
            !Pairs.TryGetValue(key, out var pair)
            || (pair.Scorable && !pair.Risen && pair.LatestRuns * addedMsPerRun >= CostRegressionAddedMsFloor);
    }

    /// <summary>The apply half of <see cref="EvaluateCollectorCostAsync"/>, split out so the fire-once /
    /// re-fire / resolve lifecycle is unit-testable with a recording deliverer and a controllable clock,
    /// with the regression set fabricated rather than read from a store. Gated on the master alerts
    /// switch, like every sibling apply (#3464 — this was the one that was not). Without <paramref name="evidence"/> no open alert clears.</summary>
    internal async Task ApplyCostRegressionsAsync(
        IReadOnlyList<Mcp.DarlingCollectorCostReader.CostRegression> regressions, CancellationToken cancellationToken,
        CostClearEvidence? evidence = null)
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

        await ReadOpenCostAlertsAtStartAsync(cancellationToken);

        var now = _utcNow();
        var current = new HashSet<string>(StringComparer.Ordinal);

        foreach (var regression in regressions)
        {
            var key = CostKey(regression.ServerId, regression.CollectorName);
            current.Add(key);
            _activeCostRegression[key] = (regression.ServerName, regression.LatestMsPerRun - regression.BaselineMsPerRun);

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
                    key, regression.ServerName, CostRegressionMetric,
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
                    context: AlertSampleAge.Stamp(
                        new AlertContext
                        {
                            CollectorName = regression.CollectorName,
                            CollectorAddedMsPerRun = regression.LatestMsPerRun - regression.BaselineMsPerRun
                        },
                        "collector cost", regression.LatestMetricTime, now));
                if (AfterSelfFire(CostRegressionMetric, _lastCostRegressionAlert, key, now, SharedCooldown, delivery))
                {
                    /* #4795: the data point was marked reported before the send. Put it back to what it was (or to
                       nothing, when this was the first report), so the retry is not read as already reported. */
                    RestoreMarker(_lastCostRegressionDataPoint, key, hadPriorDataPoint ? lastDataPoint : (DateTime?)null);
                }
            }
        }

        /* Resolve any pair that was regressing and was read again as fine, or is gone (edge recovery, one history row). */
        foreach (var (key, (alertedName, addedMsPerRun)) in _activeCostRegression.ToArray())
        {
            if (!current.Contains(key) && evidence?.Recovered(key, addedMsPerRun) == true && _activeCostRegression.TryRemove(key, out _))
            {
                _lastCostRegressionAlert.TryRemove(key, out _);
                _lastCostRegressionDataPoint.TryRemove(key, out _);
                var parts = key.Split(':', 3);
                var collector = parts.Length == 3 ? parts[2] : key;
                var hasRuns = evidence.Pairs.TryGetValue(key, out var pair);
                var serverName = hasRuns ? pair!.ServerName : alertedName;
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CostRegressionMetric,
                    CostRegressionClearedTitle,
                    hasRuns
                        ? $"{serverName}: {collector} is back under its cost limit per run"
                        : $"{serverName}: {collector} has no recent runs to judge"),
                    cancellationToken);
            }
        }
    }

    /// <summary>
    /// #3443: splits regressions into PAGING and <see cref="CollectorCostDigestMetric"/> (pure, every row lands in one).
    /// A fleet-wide rise pages (<see cref="CostRegressionFleetWideMinServers"/>), a lone one is report-only. Demoting is safe only
    /// because the digest lists it. Paging stays per (server, collector) so no incident is swallowed by a shared key (#1154).
    /// </summary>
    /// <param name="regressions">Everything the regression predicate selected this tick.</param>
    /// <param name="census">
    /// The fan-out denominator from <c>get_collector_cost</c>'s ranked read. A collector absent from it is report-only.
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
    /// FLEET-level (#3443): the collector-cost digest, one message per <see cref="CollectorCostDigestInterval"/>, listing
    /// movers either way past <see cref="CostRegressionAddedMsFloor"/> (#3462) plus the heaviest collectors (#2862). No severity,
    /// so <see cref="AlertSeverity.ForMetric"/> takes the declared INFO arm, safe from later severity sweeps (#1136/#2090).
    /// No resolution edge. Empty sends nothing.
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
    /// Renders the digest (#3443), pure and static. Each line carries the baseline's p95 and worst day so the ratio can be
    /// judged (#3462). The heaviest-first list catches collectors expensive without moving (#2862).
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
    /// The digest rows as an <see cref="AlertContext"/> (#3834), beside the prose: the rows keep figures a paragraph loses.
    /// <see cref="AlertDetailText.ProseForDelivery"/> drops prose only when textually equal to the flattened context. The
    /// <see cref="MaxListedCostHeaviest"/> cut gets a "+N more" item.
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
    /// The fleet-sweep rollup as an <see cref="AlertContext"/> (#3834). The aggregate summary item leads so a rows-only surface
    /// still shows that some sweeps could not prove their instruments.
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
    /// The singles digest as an <see cref="AlertContext"/> (#3834). The dedup keys ride as a field, not
    /// <see cref="AlertContext.Incidents"/>: they fingerprint other alerts' findings, and Incidents would enter paging.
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
    /// FLEET-level (#3466): the daily fleet-sweep rollup, at most once per <see cref="FleetSweepRollupInterval"/>. Gated on the
    /// master switch before the first store read (#3464): this is the sweep feature's only channel touch. The gate does not
    /// consume the interval. The span starts where the last delivered rollup ended (<see cref="DocumentSpanStartAsync"/>). Delivered-today gate: #3580.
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

        if (await DocumentSpanStartAsync(
                PgSelfAlertDeliveryStampStore.FleetSweepRollupSpanEndStateKey, FleetSweepRollupInterval, now,
                "fleet-sweep rollup", cancellationToken) is not DateTime spanStartUtc)
        {
            return;
        }

        /* The span ends at the newest stored sweep (#14647). Sweeps run one after another, so a sweep that is not stored yet is newer. */
        DateTime spanEndUtc;
        List<FleetSweepRun> runs;
        List<FleetSweepLedgerSpanEntry> ledger;
        Dictionary<int, string> serverNames;
        var readClock = Stopwatch.StartNew();
        try
        {
            /* One clock, restarted per read: the failure surface census requires the elapsed a fault
               records to belong to the operation that faulted, not to everything the try ran first. */
            runs = await FleetSweepStore.GetSweepsBySpanAsync(postgres, spanStartUtc, now, cancellationToken);
            spanEndUtc = runs.Count > 0 ? runs[0].SweptAtUtc : now;
            readClock.Restart();
            ledger = await FleetSweepStore.GetWouldHavePagedBySpanAsync(postgres, spanStartUtc, spanEndUtc, cancellationToken);
            readClock.Restart();
            serverNames = await FleetSweepStore.GetSweepServerNamesBySpanAsync(postgres, spanStartUtc, spanEndUtc, cancellationToken);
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

        await ApplyFleetSweepRollupAsync(runs, ledger, serverNames, spanStartUtc, spanEndUtc, cancellationToken,
            startWasLimited: spanStartUtc == now - DocumentSpanLimit);
    }

    /// <summary>
    /// The apply half of <see cref="EvaluateFleetSweepRollupAsync"/>, split out for tests. A day with nothing reportable
    /// (<see cref="FleetSweepRollupFacts.HasReportableContent"/>) posts nothing and does not consume the interval.
    /// An unparseable sweep and a muted sweep count as reportable, so silence never reads as quiet (#3443: declared INFO).
    /// </summary>
    internal async Task ApplyFleetSweepRollupAsync(
        IReadOnlyList<FleetSweepRun> runs,
        IReadOnlyList<FleetSweepLedgerSpanEntry> ledger,
        IReadOnlyDictionary<int, string> serverNames,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken,
        bool startWasLimited = false)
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

        var (shortMessage, detail) = RenderFleetSweepRollup(
            facts, spanStartUtc, spanEndUtc, startWasLimited);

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
            delivery, FleetSweepRollupInterval, now, "fleet-sweep rollup", cancellationToken,
            (PgSelfAlertDeliveryStampStore.FleetSweepRollupSpanEndStateKey, spanEndUtc));
    }

    /* ------------------------- #3712: the analysis singles digest ------------------------- */

    /// <summary>
    /// FLEET-level (#3712): the daily ANALYSIS SINGLES DIGEST, the one channel copy of lone findings that
    /// <c>AnalysisNotificationService</c> routes off paging. It reads the ledger (<see cref="AnalysisSinglesDigestReader"/>).
    /// A failed read skips the tick without consuming the interval (#3013), so an unreadable store is not a quiet one.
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

        var spanEndUtc = now - DocumentSettleTime;
        if (await DocumentSpanStartAsync(
                PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestSpanEndStateKey, AnalysisSinglesDigestInterval, spanEndUtc,
                "analysis singles digest", cancellationToken) is not DateTime spanStartUtc)
        {
            return;
        }

        List<AnalysisSinglesDigestReader.DigestRoutedRow> rows;
        var readClock = Stopwatch.StartNew();
        try
        {
            rows = await AnalysisSinglesDigestReader.GetDigestRoutedRowsAsync(postgres, spanStartUtc, spanEndUtc, cancellationToken);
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

        IReadOnlyDictionary<string, string>? ruleNames = null;
        var nameClock = Stopwatch.StartNew();
        try
        {
            ruleNames = await CustomAlertRuleNames.ReadAsync(
                postgres, rows.Select(r => r.MetricName), AnalysisSinglesDigestReader.CommandTimeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The digest still goes out, with the rule ids in place of the names. */
            _logger?.LogWarning(ex, "analysis singles digest could not read the custom rule names after {ElapsedMs} ms", nameClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "analysis singles digest rule-name self-alert", nameClock.ElapsedMilliseconds);
        }

        await ApplyAnalysisSinglesDigestAsync(rows, spanStartUtc, spanEndUtc, cancellationToken, ruleNames);
    }

    /// <summary>
    /// The apply half of <see cref="EvaluateAnalysisSinglesDigestAsync"/>, split out for tests. No resolution edge.
    /// <c>severity: null</c> takes the declared INFO arm.
    /// </summary>
    internal async Task ApplyAnalysisSinglesDigestAsync(
        IReadOnlyList<AnalysisSinglesDigestReader.DigestRoutedRow> rows,
        DateTime spanStartUtc,
        DateTime spanEndUtc,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, string>? ruleNames = null)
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

        var facts = ExtractSinglesDigestFacts(rows, ruleNames);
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
            delivery, AnalysisSinglesDigestInterval, now, "analysis singles digest", cancellationToken,
            (PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestSpanEndStateKey, spanEndUtc));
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
    /// One singles digest, pure from the ledger rows. <see cref="Singles"/> counts deduplicated findings, <see cref="Rows"/>
    /// raw rows, <see cref="Held"/> held-alert rows (#7086), <see cref="Servers"/> both kinds, <see cref="SingleServers"/> singles.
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
    /// Extracts the facts, pure. Rows dedupe per (server, key), newest winning. The family is the text between
    /// <c>Analysis: </c> and <c> [</c> (<c>FindingMessageFormatter.MetricName</c>). Nothing unparseable is dropped.
    /// A held row of a custom rule shows its name from <paramref name="ruleNames"/> (<see cref="CustomAlertRuleNames"/>).
    /// </summary>
    internal static AnalysisSinglesDigestFacts ExtractSinglesDigestFacts(
        IReadOnlyList<AnalysisSinglesDigestReader.DigestRoutedRow> rows,
        IReadOnlyDictionary<string, string>? ruleNames = null)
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
                    : new HeldAlertGroup(heldServer, CustomAlertRuleNames.NameOf(row.MetricName, ruleNames), 1, row.AlertTime, row.AlertTime, reason);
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
    /// Renders the singles digest (#3712), pure and static. Every cap states what it did not list.
    /// </summary>
    internal static (string ShortMessage, string Detail) RenderAnalysisSinglesDigest(
        AnalysisSinglesDigestFacts facts, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        var shortMessage = DigestShortMessage(facts);

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(string.Create(CultureInfo.InvariantCulture,
            $" This is a REPORT, not an incident: the once-a-day copy of what the monitor recorded"
            + $" but did not page between {spanStartUtc:o} and {spanEndUtc:o}.{SpanLimitNote(spanEndUtc - spanStartUtc >= DocumentSpanLimit)}"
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
    /// Whether a daily document was delivered inside its interval (#3580). Memory answers once seeded, since this process is
    /// the only writer. The store is asked once per document per process. A failed stamp read falls open, warns once and costs
    /// at most one extra copy, because failing closed would let a store hiccup silence the document.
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

    /// <summary>The longest span one daily document covers, however long ago the last one was delivered (#14647).</summary>
    internal static readonly TimeSpan DocumentSpanLimit = TimeSpan.FromDays(7);

    /// <summary>How long before the send the analysis singles digest's span ends (#14647). A row is stamped before it is stored,
    /// so a row stamped later than this may not be stored yet.</summary>
    internal static readonly TimeSpan DocumentSettleTime = TimeSpan.FromMinutes(10);

    /// <summary>The end of each document's last delivered span, by state key: a cache of the stamp store.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _deliveredSpanEnds = new();

    /// <summary>
    /// Where a document's next span starts (#14647): the end of its last delivered span, at most <see cref="DocumentSpanLimit"/>
    /// before <paramref name="spanEndUtc"/>. One interval before it when no end is known or the known end is later. Null when the store could not be read: the
    /// caller skips the tick, because a guessed start repeats or loses alerts.
    /// </summary>
    private async Task<DateTime?> DocumentSpanStartAsync(
        string spanEndKey, TimeSpan interval, DateTime spanEndUtc, string documentName, CancellationToken cancellationToken)
    {
        DateTime? lastEnd = _deliveredSpanEnds.TryGetValue(spanEndKey, out var known) ? known : null;
        if (lastEnd is null && _deliveryStamps is not null)
        {
            var spanClock = Stopwatch.StartNew();
            try
            {
                lastEnd = await _deliveryStamps.GetDeliveredAtUtcAsync(spanEndKey, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger?.LogWarning(ex,
                    "{Document} could not read where its last span ended after {ElapsedMs} ms; the next tick asks again",
                    documentName, spanClock.ElapsedMilliseconds);
                _readFailures?.RecordReadFailure(null, "daily-document span-end self-alert", spanClock.ElapsedMilliseconds);
                return null;
            }
        }

        if (lastEnd is not DateTime end || end > spanEndUtc)
        {
            return spanEndUtc - interval;
        }

        var earliest = spanEndUtc - DocumentSpanLimit;
        return end < earliest ? earliest : end;
    }

    /// <summary>The sentence a document adds when its span starts at the limit, otherwise empty.</summary>
    private static string SpanLimitNote(bool startWasLimited) =>
        startWasLimited
            ? string.Create(CultureInfo.InvariantCulture,
                $" That is the limit of {DocumentSpanLimit.TotalDays:N0} days for one report: anything older since the last one is not in it.")
            : string.Empty;

    /// <summary>
    /// Cached when the store had no answer (no row or a failed read), so it is asked once (#3580). Compared by identity and reads
    /// as "deliver". Not nullable because the sibling gates key on presence.
    /// </summary>
    private static readonly DateTime NoDeliveryKnown = DateTime.MinValue;

    /// <summary>
    /// The slot a delivery at <paramref name="now"/> serves (#4652): the latest on the daily grid from the previous slot, so a
    /// late tick does not push later slots. A missed day is skipped (<see cref="CollectorCadence.NextDue"/>).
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
    /// #6215: logs a failed document delivery. A dead channel must not write the same Warning every tick (the Windows event log
    /// keeps them): repeats are Information until <see cref="DocumentFailureReminderInterval"/> passes.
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
    /// Records a delivery as the slot it served (<see cref="ServedSlot"/>). Only <see cref="AlertDelivery.ChannelFailed"/> writes
    /// nothing, so the next tick retries (#3580). Every other report stamps, including none configured (the history row is the
    /// delivery), muted and a null report. Memory is stamped first so a failed store write still gates this process.
    /// <paramref name="span"/> is the key and end of the delivered span, for a document that has one.
    /// </summary>
    private async Task RecordDocumentDeliveredAsync(
        ConcurrentDictionary<string, DateTime> lastDelivered, string memoryKey, string stampKey,
        AlertDelivery? delivery, TimeSpan interval, DateTime now, string documentName, CancellationToken cancellationToken,
        (string StateKey, DateTime EndUtc)? span = null)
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
        if (span is { } covered)
        {
            _deliveredSpanEnds[covered.StateKey] = covered.EndUtc;
        }

        if (_deliveryStamps is null)
        {
            return;
        }

        try
        {
            if (span is { } delivered)
            {
                await _deliveryStamps.RecordDeliveredSpanAsync(stampKey, slot, delivered.StateKey, delivered.EndUtc, cancellationToken);
            }
            else
            {
                await _deliveryStamps.RecordDeliveredAtUtcAsync(stampKey, slot, cancellationToken);
            }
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
    /// One rollup's facts, pure. The counts are totals: the render caps lists and states the remainder.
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
    /// Extracts the rollup facts, pure. Transitions and watch events come from each run's own document
    /// (<c>changes.band_transitions</c>, <c>watch.opened</c>, <c>watch.closed</c>). Unreadable items are counted and reportable
    /// (<see cref="FleetSweepRollupFacts.UnreadableItems"/>). Oldest first, so the census is the newest readable sweep's.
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
    /// Renders the rollup, pure and static. It states the covered window (#2506) and names the web feed as the record.
    /// </summary>
    /// <param name="startWasLimited">The span starts at the limit. Its length cannot tell: it ends at the newest sweep, before now.</param>
    internal static (string ShortMessage, string Detail) RenderFleetSweepRollup(
        FleetSweepRollupFacts facts, DateTime spanStartUtc, DateTime spanEndUtc, bool startWasLimited = false)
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
            + $" {spanEndUtc:o}.{SpanLimitNote(startWasLimited)} The sweep documents are the permanent record."));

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
