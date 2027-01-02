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
/// The store-level self-alerts: disk pressure, store growth, autovacuum and vacuum stalls, custom rule health, external alerts, stale mutes, store settings, upgrade, collection gap, fleet gate and listener certificates (#12489).
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /* ---------------- store disk pressure (fleet-level, polled) ---------------- */

    /// <summary>
    /// Disk pressure at the shipped defaults: FREE below <see cref="DiskFreeWarnPercent"/> of the total AND below
    /// <see cref="DiskFreeWarnFloorGb"/> (#3528). A non-positive total is "can't tell" (false).
    /// <para><paramref name="percentFree"/> is stored as a number (#1881), so 0 always means a full volume.</para>
    /// </summary>
    internal static bool IsDiskPressure(long freeBytes, long totalBytes, out string reason, out double percentFree)
        => IsDiskPressure(freeBytes, totalBytes, DiskFreeWarnPercent, DiskFreeWarnFloorGb, out reason, out percentFree);

    /// <summary>#2107: the percent-only form — floor disabled, kept for the tests that pin the percent
    /// edge on its own. The sweep calls the two-knob overload below.</summary>
    internal static bool IsDiskPressure(long freeBytes, long totalBytes, double warnPercent, out string reason, out double percentFree)
        => IsDiskPressure(freeBytes, totalBytes, warnPercent, 0.0, out reason, out percentFree);

    /// <summary>#3528: the configurable form — the sweep passes the store-backed
    /// <c>SelfDiskFreeWarnPercent</c> AND <c>SelfDiskFreeWarnGb</c> (0 = no floor).</summary>
    internal static bool IsDiskPressure(long freeBytes, long totalBytes, double warnPercent, double floorGb, out string reason, out double percentFree)
    {
        if (totalBytes <= 0)
        {
            reason = "";
            percentFree = 0;
            return false;
        }

        percentFree = (double)freeBytes / totalBytes * 100.0;
        double freeGb = freeBytes / (1024.0 * 1024.0 * 1024.0);
        if (percentFree < warnPercent && (floorGb <= 0 || freeGb < floorGb))
        {
            reason = $"The monitor store's disk volume has only {percentFree.ToString("0.#", CultureInfo.InvariantCulture)}% free ({FormatGb(freeBytes)} of {FormatGb(totalBytes)}).";
            return true;
        }

        reason = "";
        return false;
    }

    /// <summary>
    /// The isolating entry point the worker's disk-pressure sweep calls, the fleet-level twin of
    /// <see cref="EvaluateStoreAlertsAsync"/>. A throwing seam (the pre-deliver mute check <c>_isAlertMuted</c> is not internally
    /// isolated) must not escape into the un-guarded collection sweep loop. Cancellation propagates.
    /// </summary>
    public async Task EvaluateDiskPressureAsync(
        long? freeBytes, long? totalBytes, long? storeSizeBytes, CancellationToken cancellationToken,
        bool storeSizeEstimated = false)
    {
        try
        {
            await ApplyDiskPressureAsync(freeBytes, totalBytes, storeSizeBytes, cancellationToken, storeSizeEstimated);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: this method is handed its evidence as parameters and
               performs no store read — the catch covers the apply/deliver half. The reads that FEED it are counted
               at their own sites in DarlingWorker. */
            _logger?.LogError(ex, "Store disk-pressure self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies Store Disk Pressure: fire on entry, re-fire after the cooldown, one resolved row on recovery.
    /// Gated on the master alerts switch. A null free/total (remote BYO store) is a no-op.
    /// <paramref name="storeSizeBytes"/> only labels the text, never triggers (#3199).
    /// <paramref name="storeSizeEstimated"/> marks it "~" and "(estimate)" (#6245).
    /// </summary>
    internal async Task ApplyDiskPressureAsync(
        long? freeBytes, long? totalBytes, long? storeSizeBytes, CancellationToken cancellationToken,
        bool storeSizeEstimated = false)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        /* Can't determine the store volume's free space (remote BYO store, or the drive was not ready) — no
           signal, so neither fire nor clear a standing alert. */
        if (freeBytes is not long free || totalBytes is not long total || total <= 0)
        {
            return;
        }

        var now = _utcNow();
        /* #2107/#3528: store-backed thresholds (clamped on read); the constants remain only as the
           shipped defaults. */
        double warnPercent = _settings.SelfDiskFreeWarnPercent;
        double floorGb = _settings.SelfDiskFreeWarnGb;
        bool pressure = IsDiskPressure(free, total, warnPercent, floorGb, out var reason, out var percentFree);

        if (pressure)
        {
            _activeDiskPressure[DiskKey] = true;
            await SeedStandingDiskPressureAsync(cancellationToken);

            /* #2101: a standing breach at an UNCHANGED level must not re-notify every cooldown — a
               store volume parked at 7% free is one condition, not a condition per 15 minutes. The
               same #754 worsening gate the target-server volume alert runs behind: fire on entry,
               re-fire only when free% has dropped at least the margin below the last-alerted level
               (still cooldown-limited), one resolution on recovery. This is THE self-alert with a
               real measurement, which is what makes the gate fit here and deliberately NOT on the
               state-only siblings (Collection Stopped / Agent Not Running / Capture Down) — those
               have no level to worsen, and since #5489/#5493 they are state alerts that send one alert per
               occurrence (ConnectionAlertPolicy), not a per-cooldown reminder. */
            double? lastAlertedPercent =
                _lastAlertedDiskPressurePercent.TryGetValue(DiskKey, out var lastPct) ? lastPct : (double?)null;
            if (LowDiskAlertGate.ShouldAlert(percentFree, lastAlertedPercent)
                && CooldownElapsed(_lastDiskPressureAlert, DiskKey, now))
            {
                _lastDiskPressureAlert[DiskKey] = now;
                _lastAlertedDiskPressurePercent[DiskKey] = percentFree;
                /* Names the sample rather than claiming currency: the size is the self-metrics series'
                   newest whole-store row, not a live measurement (#3199 — measuring it live cost a
                   filesystem walk on the collection loop's serial thread every five minutes, 3,177 ms of
                   a 5 s bound on a 225 GiB store). "currently" would be a claim this value cannot make.
                   The word "hourly" is deliberately absent too: that is the sweep's CADENCE, and measured
                   gaps in the series run past it, so naming it here would imply an age the row does not
                   carry. */
                var storeText = storeSizeBytes is long size
                    ? $" The store measured {(storeSizeEstimated ? "~" : "")}{FormatGb(size)}{(storeSizeEstimated ? " (estimate)" : "")} at its last self-metrics sample."
                    : "";
                var delivery = await FireAsync(
                    StoreKey(DiskKey), _storeLabel, DiskPressureMetric, reason,
                    /* #3528: the threshold string names BOTH gates when the floor is active, so the history
                       row's threshold column states the condition that actually fired. */
                    floorGb > 0
                        ? $"{warnPercent.ToString("0.#", CultureInfo.InvariantCulture)}% free and under {floorGb.ToString("0.#", CultureInfo.InvariantCulture)} GB"
                        : $"{warnPercent.ToString("0.#", CultureInfo.InvariantCulture)}% free",
                    detail: reason + storeText + " When the store volume fills, collection and every write stop " +
                        "for the WHOLE fleet, and a headless service has no dashboard to warn you. Free space on the " +
                        "store volume, shorten retention (config_collector_schedules), enable TimescaleDB compression, " +
                        "or move the store to a larger disk.",
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: reason,
                    /* #1881: THE ONE SELF-ALERT WITH A REAL MEASUREMENT, and the one metric
                       AlertMetricClassifier.IsStateOnly must never list — percent-free is genuinely what
                       this alert is about, and a genuine 0 means a FULL volume. It stored the right number
                       before only because its sentence happens to reach the percent first; passing it
                       explicitly means an operator's volume path ("D2:\\") can no longer get there first,
                       and the stored value stops depending on prose word order. The threshold is a real
                       bound too, which is what separates this metric from every sibling above. */
                    numericCurrentValue: percentFree, numericThresholdValue: warnPercent,
                    cancellationToken);
                if (AfterSelfFire(DiskPressureMetric, _lastDiskPressureAlert, DiskKey, now, SharedCooldown, delivery))
                {
                    /* #4795: the worsening gate's last-alerted level was advanced before the send. Put it back, so the
                       retry still sees this level as worse than the last one that was reported. */
                    RestoreMarker(_lastAlertedDiskPressurePercent, DiskKey, lastAlertedPercent);
                }
            }
        }
        else if (SawStateClear(DiskPressureMetric, DiskKey) && await EpisodeEndedAsync(
            _activeDiskPressure, DiskKey, DiskPressureMetric, StoreKey(DiskKey), cancellationToken))
        {
            _lastAlertedDiskPressurePercent.TryRemove(DiskKey, out _);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(DiskKey), _storeLabel, DiskPressureMetric,
                DiskPressureResolvedMetric, "Monitor store volume free space recovered"), cancellationToken);
        }
    }

    /// <summary>Takes over a disk alert that an earlier process sent and nothing has resolved: its time for the cooldown, and its
    /// percent free as the level a new alert must be worse than.</summary>
    private async Task SeedStandingDiskPressureAsync(CancellationToken cancellationToken)
    {
        if (await SeedStandingStateAsync(
                _lastDiskPressureAlert, DiskKey, DiskKey, StoreKey(DiskKey), DiskPressureMetric, cancellationToken) is { } standing)
        {
            _lastAlertedDiskPressurePercent[DiskKey] = standing.CurrentValue;
        }
    }

    /* ---------------- store growth (fleet-level, polled hourly, #9000) ---------------- */

    /// <summary>The fixed key for the fleet-level Store Growth edge (not a real server); non-numeric so the deliverer's #1236 int.TryParse
    /// override no-ops on it, like <see cref="DiskKey"/>.</summary>
    private const string GrowthKey = "store-growth";

    /// <summary>The alert metric name the Store Growth edge fires under (#9000). A WEBHOOK AUTOMATION KEY like its siblings and keyed on by the
    /// triage map, so it is a const and must stay stable across releases. Its value in GB is the mean size over the last 24 hours less the
    /// mean over the 24 hours before.</summary>
    internal const string StoreGrowthMetric = "Store Growth";

    /// <summary>The resolution title the recovery edge records into <c>config_alert_log.metric_name</c>; the triage map aliases it back to
    /// <see cref="StoreGrowthMetric"/>.</summary>
    internal const string StoreGrowthResolvedMetric = "Store Growth Resolved";

    /// <summary>A standing breach alerts again only when its growth reaches this multiple of the growth the last alert reported (and the shared
    /// cooldown has run out). The condition reads a 24 hour window, so one spike stays true for a day.</summary>
    internal const double StoreGrowthWorseningFactor = 1.25;

    /// <summary>A day's size is a 24-hour mean, so one step in size keeps raising the growth for the 24 hours after it (from a 24th of the
    /// step to the whole step, #10789). For this long after an alert names a line, that line's growth only raises its reported marker, and
    /// its worsening test starts from the highest growth of that day. One step pages once.</summary>
    internal static readonly TimeSpan StoreGrowthSettleWindow = TimeSpan.FromHours(24);

    /// <summary>What an alert reported for one line (#10871): the highest growth it counts as reported, and when an alert last named it.
    /// <see cref="Crossed"/> is true once the line crossed while the alert stands: an open line, which the climb check does not uncross
    /// (#10897). It goes back to false at the first reading that judges the line neither crossed nor held, while the growth and the time
    /// stay. The store line is named by every alert, so a mark alone does not make it open.</summary>
    private readonly record struct StoreGrowthMark(double GrowthBytes, DateTime ReportedAt, bool Crossed = false);

    private readonly Func<StoreGrowthSettings> _storeGrowthSettings;
    private readonly ConcurrentDictionary<string, bool> _activeStoreGrowth = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastStoreGrowthAlert = new();

    /// <summary>One mark per line an alert named (#10871), keyed by <see cref="StoreGrowthMarkKey"/>: the store line, named by every
    /// alert's text, and each object that crossed. In memory only: after a restart an open alert keeps its time, not its marks.</summary>
    private readonly ConcurrentDictionary<string, StoreGrowthMark> _storeGrowthMarks = new();

    /// <summary>True while the standing alert was sent by an earlier process, whose open lines no mark names.</summary>
    private bool _storeGrowthTakenOver;

    private static string StoreGrowthMarkKey(StoreGrowthLine line) => StoreGrowthJudge.LineKey(line.IsStore, line.Name, line.Kind);

    /// <summary>
    /// The worker's hourly entry point. Skips the read when the master alerts switch or the Store Growth switch is off, reads the
    /// store once (<see cref="StoreGrowthReader"/>), and hands the reading to <see cref="ApplyStoreGrowthAsync"/> in the
    /// disk-pressure sweep's failure isolation. A failed read changes no state. <paramref name="freeBytes"/> is the store
    /// volume's free space (null for a remote store) and only adds the days until full to the text.
    /// </summary>
    public async Task EvaluateStoreGrowthAsync(NpgsqlDataSource postgres, long? freeBytes, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || !_storeGrowthSettings().Enabled)
        {
            return;
        }

        StoreGrowthReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            reading = await StoreGrowthReader.ReadAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store growth self-alert read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store growth self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        try
        {
            await ApplyStoreGrowthAsync(reading, freeBytes, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Not counted as a swallowed read: the read above succeeded, this catch covers the apply/deliver half. */
            _logger?.LogError(ex, "Store growth self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies Store Growth (#9000). Each named line keeps its own mark (#10871). It sends when a crossed line is new,
    /// or has grown <see cref="StoreGrowthWorseningFactor"/> times its mark after <see cref="StoreGrowthSettleWindow"/>,
    /// and the cooldown has run. Only the store line and <see cref="StoreGrowthVerdict.Listed"/> objects can send.
    /// Within the window growth only raises the mark (#10897). The first reading that judges the store line with no line
    /// crossed or held clears the state (one resolved row if it had fired). An unreadable or unjudgeable reading changes
    /// nothing, but a line judged neither crossed nor held is closed, even on a missing store-line day (#10911).
    /// </summary>
    internal async Task ApplyStoreGrowthAsync(StoreGrowthReading? reading, long? freeBytes, CancellationToken cancellationToken)
    {
        var growthSettings = _storeGrowthSettings();
        if (!_settings.AlertsEnabled || !growthSettings.Enabled || reading is null)
        {
            return;
        }

        /* #10897: a line that crossed on the standing alert stays crossed while it grows two days running, so the alert ends when that
           growth ends, not when the last day's climb check fails. */
        var open = new HashSet<string>(_storeGrowthMarks.Where(m => m.Value.Crossed).Select(m => m.Key));
        var verdict = StoreGrowthJudge.Judge(reading, growthSettings, open);

        /* #10897: open means crossed on the alert still standing, at this reading. A marked line judged neither crossed nor held has ended
           its growth two days running, so it is no longer open, while its growth and its time stay for the settle window and the 25 percent
           rule. A held line and a line with no verdict keep their state. Each line is judged on its own samples, so this runs before the
           store-line check below: an object that ends on a day the store line cannot be judged is no longer open either (#10911). It runs
           before the send, so a failed send's rollback restores the marks as this left them. */
        foreach (var key in verdict.Ended ?? Array.Empty<string>())
        {
            if (_storeGrowthMarks.TryGetValue(key, out var endedMark) && endedMark.Crossed)
            {
                _storeGrowthMarks[key] = endedMark with { Crossed = false };
            }
        }

        if (verdict.Store is null)
        {
            /* The store line has no growth value for the last day: the last 24 hours or the 24 hours before have fewer than
               StoreGrowthJudge.MinDaySamples hourly samples (a restart, skipped sweeps). That is a missing reading, not a recovery.
               No resolution and no alert. Every mark keeps its growth and its time, and a line judged ended is no longer open (above). */
            return;
        }

        if (!verdict.Crossed)
        {
            if (verdict.Store.BaselineBytes is null)
            {
                /* The store line has fewer than StoreGrowthJudge.MinBaselineDays daily changes in the 14 days before, so no line can be judged
                   against a typical day. An unknown rate is not the usual rate: no resolution, and a standing alert keeps its state. */
                return;
            }

            if (verdict.Held)
            {
                /* #10871: a line below an older high would cross but its day before (48 to 72 hours back) has too few hourly samples to give
                   a growth, or (#10897) it grew two days running and a span of its last day's rise has too few samples. An unknown rate is
                   not the usual rate: no resolution, no alert, and every mark keeps its growth and its time. A held line stays open, and
                   another line judged neither crossed nor held is no longer open (above). */
                return;
            }

            /* The lines that an earlier process's alert left open are not known here, so its growth has ended only when no line would
               stay crossed as an open one (#14379). */
            if (_storeGrowthTakenOver || !_activeStoreGrowth.ContainsKey(GrowthKey))
            {
                var anyOpen = StoreGrowthJudge.Judge(reading, growthSettings, new HashSet<string>(
                    reading.Series.Select(s => StoreGrowthJudge.LineKey(s.IsStore, s.Name, s.Kind))));
                if (anyOpen.Crossed || anyOpen.Held)
                {
                    return;
                }
            }

            _storeGrowthTakenOver = false;
            _storeGrowthMarks.Clear();
            if (SawStateClear(StoreGrowthMetric, GrowthKey)
                && await EpisodeEndedAsync(_activeStoreGrowth, GrowthKey, StoreGrowthMetric, StoreKey(GrowthKey), cancellationToken))
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(GrowthKey), _storeLabel, StoreGrowthMetric,
                    StoreGrowthResolvedMetric, "The store and its objects are growing at their usual rate again"), cancellationToken);
            }

            return;
        }

        _activeStoreGrowth[GrowthKey] = true;
        if (await SeedStandingStateAsync(
                _lastStoreGrowthAlert, GrowthKey, GrowthKey, StoreKey(GrowthKey), StoreGrowthMetric, cancellationToken) is not null)
        {
            _storeGrowthTakenOver = true;
        }

        var now = _utcNow();
        var headline = verdict.Store is { Crossed: true } storeLine ? storeLine : verdict.Objects[0];
        /* The store line is named by every alert's text, crossed or not, and every crossed object is marked, the ones past the listed five
           too, so an object the text leaves out does not count as new at every cooldown. Only the store line and the listed objects can
           make a page: the text lists no object past the five, so a page one of them set off would show no cause. */
        var named = new List<StoreGrowthLine> { verdict.Store };
        named.AddRange(verdict.Objects);
        var listed = new HashSet<string>(verdict.Listed.Select(StoreGrowthMarkKey)) { StoreGrowthMarkKey(verdict.Store) };
        var fresh = false;
        foreach (var line in named)
        {
            var key = StoreGrowthMarkKey(line);
            if (!_storeGrowthMarks.TryGetValue(key, out var mark))
            {
                fresh |= line.Crossed && listed.Contains(key);
                continue;
            }

            if (line.Crossed && !mark.Crossed)
            {
                /* A line named before it crossed (the store line, on an object's page) is open from the first reading it crosses. */
                mark = mark with { Crossed = true };
                _storeGrowthMarks[key] = mark;
            }

            if (now >= mark.ReportedAt && now - mark.ReportedAt < StoreGrowthSettleWindow)
            {
                /* The day mean is still taking in what the alert reported for this line: the same event, so its mark rises and it is not
                   a reason to send. */
                if (line.GrowthBytes > mark.GrowthBytes)
                {
                    _storeGrowthMarks[key] = mark with { GrowthBytes = line.GrowthBytes };
                }

                continue;
            }

            fresh |= line.Crossed && listed.Contains(key) && line.GrowthBytes >= mark.GrowthBytes * StoreGrowthWorseningFactor;
        }

        if (!fresh)
        {
            return;
        }

        if (!CooldownElapsed(_lastStoreGrowthAlert, GrowthKey, now))
        {
            return;
        }

        _lastStoreGrowthAlert[GrowthKey] = now;
        /* Every line the alert names takes the growth it reports (never below its mark) and a settle window from now. The priors come back
           if every channel fails. */
        var priorMarks = new List<(string Key, StoreGrowthMark? Mark)>();
        foreach (var line in named)
        {
            var key = StoreGrowthMarkKey(line);
            StoreGrowthMark? prior = _storeGrowthMarks.TryGetValue(key, out var mark) ? mark : null;
            priorMarks.Add((key, prior));
            _storeGrowthMarks[key] = new StoreGrowthMark(Math.Max(prior?.GrowthBytes ?? line.GrowthBytes, line.GrowthBytes), now, line.Crossed || prior is { Crossed: true });
        }

        var floorGb = headline.IsStore ? growthSettings.StoreFloorGb : growthSettings.ObjectFloorGb;
        var shortMessage = BuildStoreGrowthShortMessage(verdict);
        var delivery = await FireAsync(
            StoreKey(GrowthKey), _storeLabel, StoreGrowthMetric,
            currentValue: StoreGrowthReader.FormatGb(headline.GrowthBytes),
            thresholdValue: BuildStoreGrowthThreshold(verdict, floorGb),
            detail: BuildStoreGrowthDetail(verdict, freeBytes),
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            numericCurrentValue: headline.GrowthBytes / (1024.0 * 1024.0 * 1024.0),
            numericThresholdValue: floorGb,
            cancellationToken);
        if (AfterSelfFire(StoreGrowthMetric, _lastStoreGrowthAlert, GrowthKey, now, SharedCooldown, delivery))
        {
            /* #4795, as on disk pressure: the marks moved before the send. Put each back so the retry still counts as new or worse, and
               each settle window back so it does not hold the retry. */
            foreach (var (key, prior) in priorMarks)
            {
                RestoreMarker(_storeGrowthMarks, key, prior);
            }
        }
    }

    /// <summary>The alert's threshold text. A crossed line on the page that is open and not known to climb (<see cref="StoreGrowthLine.Kept"/>)
    /// is not still climbing, so the text then says two days running only (#10897).</summary>
    internal static string BuildStoreGrowthThreshold(StoreGrowthVerdict verdict, int floorGb)
    {
        var multiple = StoreGrowthJudge.BaselineMultiple.ToString("0.#", CultureInfo.InvariantCulture);
        var kept = verdict.Store is { Crossed: true, Kept: true } || verdict.Listed.Any(o => o.Kept);
        var running = kept ? "two days running" : "two days running and still climbing";
        return floorGb > 0
            ? $"{multiple} times its own baseline and at least {floorGb.ToString(CultureInfo.InvariantCulture)} GB a day, at a new 14-day high, or {running}"
            : $"{multiple} times its own baseline, at a new 14-day high, or {running}";
    }

    private static string DescribeStoreGrowthLine(StoreGrowthLine line) =>
        $"{line.Name} grew {StoreGrowthReader.FormatGb(line.GrowthBytes)} against a typical {StoreGrowthReader.FormatGb(line.BaselineBytes ?? 0)}";

    /// <summary>The headline of the alert: the store's growth when it crossed, then the largest object. No em dashes and no semicolons.</summary>
    internal static string BuildStoreGrowthShortMessage(StoreGrowthVerdict verdict)
    {
        var parts = new List<string>();
        if (verdict.Store is { Crossed: true } store)
        {
            parts.Add($"The store's mean size grew {StoreGrowthReader.FormatGb(store.GrowthBytes)} in a day against a typical {StoreGrowthReader.FormatGb(store.BaselineBytes ?? 0)}");
        }

        if (verdict.Objects.Count > 0)
        {
            parts.Add(DescribeStoreGrowthLine(verdict.Objects[0]));
        }

        return string.Join(". Largest object: ", parts) + ".";
    }

    /// <summary>The alert text. No em dashes and no semicolons: it is public text.</summary>
    internal static string BuildStoreGrowthDetail(StoreGrowthVerdict verdict, long? freeBytes)
    {
        var text = new StringBuilder();
        if (verdict.Store is { } store)
        {
            if (store.GrowthBytes > 0)
            {
                text.Append(CultureInfo.InvariantCulture,
                    $"The store's mean size over the last 24 hours is {StoreGrowthReader.FormatGb(store.GrowthBytes)} above its mean over the 24 hours before. ");
            }
            else
            {
                text.Append("The store's mean size over the last 24 hours is no higher than over the 24 hours before. ");
            }

            if (store.BaselineBytes is long baseline)
            {
                text.Append(CultureInfo.InvariantCulture, $"Its typical day over the 14 days before is {StoreGrowthReader.FormatGb(baseline)}. ");
            }
            else
            {
                text.Append(CultureInfo.InvariantCulture, $"It has no typical day yet: fewer than {StoreGrowthJudge.MinBaselineDays} daily changes in the 14 days before. ");
            }
            if (freeBytes is long free && store.GrowthBytes > 0)
            {
                if (verdict.TakingIn || store.NotSteady)
                {
                    /* #10868: a crossed line on the page is taking in a change, so the store's growth holds the part taken in so far and free
                       space over it is not a count of days. #10915: free space over the store's growth is a count of days only when the
                       store's own last day is a known steady climb, although an object pages. A finished step (#10881, #10900), a step
                       still being taken in, an unknown rise or a held line (#10897) and a store held level are not, and none of them is
                       named as a change being taken in. */
                    var why = verdict.TakingIn
                        ? "while a day mean is still taking in a change"
                        : "because the store's growth over its last day is not shown to be a steady daily rate";
                    text.Append(CultureInfo.InvariantCulture,
                        $"The store volume has {StoreGrowthReader.FormatGb(free)} free. The days until it is full are left out {why}. ");
                }
                else
                {
                    var days = free / (double)store.GrowthBytes;
                    text.Append(CultureInfo.InvariantCulture,
                        $"The store volume has {StoreGrowthReader.FormatGb(free)} free. At that rate it is full in about {days.ToString("0.#", CultureInfo.InvariantCulture)} days. ");
                }
            }
        }

        if (verdict.Objects.Count > 0)
        {
            text.Append("Objects at a new high, or growing two days running, at least 3 times faster than their own typical day: ");
            text.Append(string.Join(", ", verdict.Listed.Select(DescribeStoreGrowthLine)));
            text.Append(". ");
        }

        if (verdict.TakingIn)
        {
            var names = new List<string>();
            if (verdict.Store is { Crossed: true, TakingIn: true })
            {
                names.Add("the store");
            }

            names.AddRange(verdict.Listed.Where(o => o.TakingIn).Select(o => o.Name));
            /* No start time: a day before that was usual can still hold the first hours of a slow ramp, so the change may have begun up to
               about 36 hours back (#10871). */
            text.Append(CultureInfo.InvariantCulture,
                $"Still taking in a change: {string.Join(", ", names)}. A day's size is the mean of its hourly samples, so a change shows in full only a day after it, and until then its growth is the part taken in so far, not a daily rate. ");
        }

        if (verdict.Listed.Any(o => o.Name == PayloadDimensions.QueryPlanDimTable))
        {
            text.Append(StoreSelfMetrics.PlanContentSizeNote).Append(' ');
        }

        text.Append("Find what is writing more than before. Shorten retention (config_collector_schedules), enable TimescaleDB compression, or move the store to a larger disk.");
        return text.ToString();
    }

    /* ---------------- store autovacuum behind (fleet-level, polled hourly — #7368) ---------------- */

    /// <summary>The fixed key for the fleet-level Store Autovacuum Behind edge (not a real server); non-numeric so the
    /// deliverer's #1236 int.TryParse override no-ops on it, like <see cref="DiskKey"/>.</summary>
    private const string AutovacuumKey = "autovacuum";

    /// <summary>The alert metric name the Store Autovacuum Behind edge fires under (#7368). A WEBHOOK AUTOMATION KEY like its
    /// siblings and keyed on by the triage map, so it is a const and must stay stable across releases. Its value is the count of
    /// big tables past the line (a count metric to <c>AlertMetricClassifier</c>).</summary>
    internal const string AutovacuumBehindMetric = "Store Autovacuum Behind";

    /// <summary>The resolution title the recovery edge records into <c>config_alert_log.metric_name</c>; the triage map aliases it back
    /// to <see cref="AutovacuumBehindMetric"/>.</summary>
    internal const string AutovacuumBehindResolvedMetric = "Store Autovacuum Behind Resolved";

    /// <summary>How many hourly reads in a row must find a table over the line before the alert fires, so one large build
    /// that autovacuum catches up on within the hour does not page.</summary>
    internal const int AutovacuumBehindReadsToFire = 2;

    /// <summary>The Store Autovacuum Behind edge: <see cref="_autovacuumBehindReads"/> counts the hourly reads in a row that found a
    /// table over the line, <see cref="_activeAutovacuumBehind"/> is set once the alert has fired. All three are in memory only,
    /// like the disk-pressure edge: a service restart forgets them, so the first read after a restart counts as the first of two
    /// even when the alert was standing before, and a standing alert that clears across a restart records no resolution row.</summary>
    private readonly ConcurrentDictionary<string, int> _autovacuumBehindReads = new();
    private readonly ConcurrentDictionary<string, bool> _activeAutovacuumBehind = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastAutovacuumBehindAlert = new();

    /// <summary>What the last Store Autovacuum Behind alert reported: the count of tables over the line and the worst ratio (0 when the
    /// worst table had no ratio). The worsening gate compares the next reading with it.</summary>
    internal readonly record struct AutovacuumBehindMarker(int Tables, double Ratio);

    private readonly ConcurrentDictionary<string, AutovacuumBehindMarker> _lastAlertedAutovacuumBehind = new();

    /// <summary>The ratio must rise to this multiple of the last reported ratio to count as worse. The read runs hourly and the cooldown
    /// is minutes, so without a gate a standing condition would page every hour for days (the #2101 problem on Store Disk Pressure).
    /// A table is first reported at 3 times its threshold or more, so 1.5 times steps it 3, 4.5, 6.75 and on: a clear step up, where a
    /// table creeping a few percent an hour stays quiet. A larger count of tables over the line is worse at any ratio.</summary>
    internal const double AutovacuumWorseningFactor = 1.5;

    /// <summary>True when <paramref name="reading"/> is worse than what the last alert reported: more tables over the line, or a worst
    /// ratio of <see cref="AutovacuumWorseningFactor"/> times the last one. True when nothing has been reported yet.</summary>
    internal static bool AutovacuumBehindWorsened(StoreAutovacuumReading reading, AutovacuumBehindMarker? last) =>
        last is not { } prior
        || reading.TablesOverLine > prior.Tables
        || (reading.WorstRatio is double ratio && ratio >= prior.Ratio * AutovacuumWorseningFactor);

    /// <summary>
    /// The worker's hourly autovacuum entry point. Skips the read when alerts are off. A failed read changes no state.
    /// <paramref name="managedStore"/> only picks the sentence on where to change a PostgreSQL setting.
    /// </summary>
    public async Task EvaluateAutovacuumBehindAsync(
        NpgsqlDataSource postgres, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        StoreAutovacuumReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            reading = await StoreAutovacuumReader.ReadAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store autovacuum self-alert read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store autovacuum self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        try
        {
            await ApplyAutovacuumBehindAsync(reading, managedStore, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Not counted as a swallowed read: the read above succeeded, this catch covers the apply/deliver half. */
            _logger?.LogError(ex, "Store autovacuum self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies Store Autovacuum Behind (#7368): fires on the <see cref="AutovacuumBehindReadsToFire"/>th read in a row
    /// over the line, re-fires only when worse (<see cref="AutovacuumBehindWorsened"/>) and past the cooldown.
    /// The first clean read clears the count (resolved row if fired). A null reading changes nothing. Gated on alerts.
    /// </summary>
    internal async Task ApplyAutovacuumBehindAsync(
        StoreAutovacuumReading? reading, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || reading is null)
        {
            return;
        }

        if (!reading.IsBehind)
        {
            _autovacuumBehindReads.TryRemove(AutovacuumKey, out _);
            _lastAlertedAutovacuumBehind.TryRemove(AutovacuumKey, out _);
            if (SawStateClear(AutovacuumBehindMetric, AutovacuumKey)
                && await EpisodeEndedAsync(_activeAutovacuumBehind, AutovacuumKey, AutovacuumBehindMetric, StoreKey(AutovacuumKey), cancellationToken))
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(AutovacuumKey), _storeLabel, AutovacuumBehindMetric,
                    AutovacuumBehindResolvedMetric,
                    "No table with over 1,000,000 live rows is past 3 times its analyze threshold any more"), cancellationToken);
            }

            return;
        }

        var reads = _autovacuumBehindReads.AddOrUpdate(AutovacuumKey, 1, static (_, n) => n < int.MaxValue ? n + 1 : n);
        if (reads < AutovacuumBehindReadsToFire)
        {
            return;
        }

        _activeAutovacuumBehind[AutovacuumKey] = true;
        await SeedStandingStateAsync(
            _lastAutovacuumBehindAlert, AutovacuumKey, AutovacuumKey, StoreKey(AutovacuumKey), AutovacuumBehindMetric, cancellationToken);
        var now = _utcNow();
        AutovacuumBehindMarker? lastReported =
            _lastAlertedAutovacuumBehind.TryGetValue(AutovacuumKey, out var marker) ? marker : null;
        if (!AutovacuumBehindWorsened(reading, lastReported)
            || !CooldownElapsed(_lastAutovacuumBehindAlert, AutovacuumKey, now))
        {
            return;
        }

        _lastAutovacuumBehindAlert[AutovacuumKey] = now;
        _lastAlertedAutovacuumBehind[AutovacuumKey] = new AutovacuumBehindMarker(reading.TablesOverLine, reading.WorstRatio ?? 0);
        var shortMessage = BuildAutovacuumShortMessage(reading);
        var delivery = await FireAsync(
            StoreKey(AutovacuumKey), _storeLabel, AutovacuumBehindMetric,
            currentValue: reading.TablesOverLine.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: BuildAutovacuumDetail(reading, managedStore),
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            numericCurrentValue: reading.TablesOverLine,
            numericThresholdValue: 0,
            cancellationToken);
        if (AfterSelfFire(AutovacuumBehindMetric, _lastAutovacuumBehindAlert, AutovacuumKey, now, SharedCooldown, delivery))
        {
            /* #4795, as on disk pressure: the marker moved before the send. Put it back so the retry still counts as worse. */
            RestoreMarker(_lastAlertedAutovacuumBehind, AutovacuumKey, lastReported);
        }
    }

    /// <summary>The closing sentence of the managed-store advice on the autovacuum cost limit (#11520). On a Windows store the service
    /// writes the cost delay and limit itself, so the sentence says where an operator's lines win. No em dash and no semicolon.</summary>
    private static readonly string ManagedVacuumThrottleSentence =
        "On a Windows store the service writes " + PerformanceMonitor.Common.WindowsVacuumTick.CostDelaySetting + " and "
        + PerformanceMonitor.Common.WindowsVacuumTick.CostLimitSetting + " to darling-managed.conf, and a line of yours below the include or in ALTER SYSTEM wins over it. "
        + "The service does not manage autovacuum_max_workers, so there is nothing for it in darling.json, and darling-managed.conf is rewritten on every start.";

    private static string FormatAutovacuumRatio(double ratio) =>
        ratio.ToString("0.#", CultureInfo.InvariantCulture);

    /// <summary>"23.7 times its threshold", or "its analyze threshold is 0" for a worst table whose threshold works out to 0, which
    /// has no ratio to quote.</summary>
    private static string DescribeAutovacuumWorst(StoreAutovacuumReading reading, string thresholdWord) =>
        reading.WorstRatio is double ratio
            ? $"at {FormatAutovacuumRatio(ratio)} times its {thresholdWord}"
            : $"whose {thresholdWord} is 0";

    internal static string BuildAutovacuumShortMessage(StoreAutovacuumReading reading) =>
        string.Create(CultureInfo.InvariantCulture,
            $"autovacuum is {(reading.AutovacuumOn ? "behind" : "off and behind")} on {reading.TablesOverLine} big {(reading.TablesOverLine == 1 ? "table" : "tables")}, worst {reading.WorstTable} {DescribeAutovacuumWorst(reading, "analyze threshold")}");

    /// <summary>The alert text. No em dashes and no semicolons: it is public text.</summary>
    internal static string BuildAutovacuumDetail(StoreAutovacuumReading reading, bool managedStore)
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture,
            $"{reading.TablesOverLine} {(reading.TablesOverLine == 1 ? "table" : "tables")} with over 1,000,000 live rows {(reading.TablesOverLine == 1 ? "is" : "are")} past 3 times the autoanalyze threshold on two hourly reads in a row. ");
        text.Append(CultureInfo.InvariantCulture,
            $"The worst is {reading.WorstTable} {DescribeAutovacuumWorst(reading, "threshold")} (autovacuum starts at 1 time). ");
        if (!reading.AutovacuumOn)
        {
            text.Append("Autovacuum is off on the store, so nothing is analyzing these tables. ");
        }

        text.Append(CultureInfo.InvariantCulture,
            $"{reading.WorkersInUse} of {reading.MaxWorkers} autovacuum workers are running. ");
        if (reading.LongestWorkerSeconds is double age && reading.LongestWorkerTable is { } workerTable)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"The longest has been on {workerTable} for {StoreAutovacuumReader.FormatAge(age)}. ");
        }
        else if (reading.LongestWorkerSeconds is double ageOnly)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"The longest has been running for {StoreAutovacuumReader.FormatAge(ageOnly)}. Its table is not shown because the store login cannot read other sessions' query text. ");
        }
        else if (reading.LongestWorkerTable is { } tableOnly)
        {
            text.Append(CultureInfo.InvariantCulture, $"The longest is on {tableOnly}. ");
        }
        else if (reading.WorkersInUse > 0)
        {
            text.Append("The longest worker's age and table are not shown because the store login cannot read other sessions' details. ");
        }

        text.Append("Tables without fresh statistics make the planner misjudge row counts, and a bad estimate shows up as a slow query or a sort that spills. ");
        if (!reading.AutovacuumOn)
        {
            text.Append("Turn autovacuum back on: set autovacuum = on, which takes a reload. Raising the worker count does nothing while it is off. ");
            text.Append(managedStore
                ? "On the managed store, set it with ALTER SYSTEM or add a line below the include line in postgresql.conf. The service does not manage this setting, so there is nothing for it in darling.json, and darling-managed.conf is rewritten on every start."
                : "Change it on the store's PostgreSQL.");
            return text.ToString();
        }

        text.Append("Raise autovacuum_vacuum_cost_limit and autovacuum_max_workers. ");
        text.Append(reading.ServerVersionNum >= 180000
            ? "On PostgreSQL 18 both take a reload, and autovacuum_max_workers can go up to autovacuum_worker_slots without a restart. "
            : "autovacuum_vacuum_cost_limit takes a reload, and autovacuum_max_workers takes a restart on this PostgreSQL version. ");
        /* #11520: a Windows server sleeps a delay below the timer tick a whole tick, so the cost limit and delay overstate the rate. */
        if (reading.SleepsATick)
        {
            text.Append(PerformanceMonitor.Common.WindowsVacuumTick.StoreNote);
        }

        text.Append(managedStore
            ? "On the managed store, set them with ALTER SYSTEM or add lines below the include line in postgresql.conf. " + ManagedVacuumThrottleSentence
            : "Change them on the store's PostgreSQL.");
        return text.ToString();
    }

    /* ---------------- store vacuum stalled (fleet-level, polled hourly, #8950) ---------------- */

    /// <summary>The fixed key for the fleet-level Store Vacuum Stalled edge (not a real server); non-numeric so the deliverer's
    /// #1236 int.TryParse override no-ops on it, like <see cref="AutovacuumKey"/>.</summary>
    private const string VacuumStalledKey = "vacuum-stalled";

    /// <summary>The alert metric name the Store Vacuum Stalled edge fires under (#8950). A WEBHOOK AUTOMATION KEY like its siblings
    /// and keyed on by the triage map, so it is a const and must stay stable across releases. Its value is the count of store
    /// tables behind on autovacuum or repeatedly cancelled (a count metric to <c>AlertMetricClassifier</c>).</summary>
    internal const string VacuumStalledMetric = "Store Vacuum Stalled";

    /// <summary>The resolution title the recovery edge records into <c>config_alert_log.metric_name</c>; the triage map aliases it back
    /// to <see cref="VacuumStalledMetric"/>.</summary>
    internal const string VacuumStalledResolvedMetric = "Store Vacuum Stalled Resolved";

    /// <summary>How many hourly reads in a row must find a stalled table before the alert fires. A table that crossed its start point
    /// minutes before a read counts as behind when its last vacuum is over a day old, and autovacuum usually reaches it well inside
    /// the hour, so one read is not enough.</summary>
    internal const int VacuumStalledReadsToFire = 2;

    /// <summary>The Store Vacuum Stalled edge, in memory only like <see cref="_autovacuumBehindReads"/> and its siblings: a service
    /// restart forgets them, so the first read after a restart counts as the first of two, and a standing alert that clears across a
    /// restart records no resolution row.</summary>
    private readonly ConcurrentDictionary<string, int> _vacuumStalledReads = new();
    private readonly ConcurrentDictionary<string, bool> _activeVacuumStalled = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastVacuumStalledAlert = new();

    /// <summary>What the last Store Vacuum Stalled alert reported: the tables behind and the tables repeatedly cancelled. The
    /// worsening gate compares the next reading with it.</summary>
    internal readonly record struct VacuumStalledMarker(int Behind, int Cancelled);

    private readonly ConcurrentDictionary<string, VacuumStalledMarker> _lastAlertedVacuumStalled = new();

    /// <summary>True when <paramref name="reading"/> is worse than what the last alert reported: more tables behind or more tables
    /// repeatedly cancelled. True when nothing has been reported yet. The hours behind and the cancel counts grow on their own while
    /// the condition stands, so they never count as worse.</summary>
    internal static bool VacuumStalledWorsened(StoreVacuumStalledReading reading, VacuumStalledMarker? last) =>
        last is not { } prior
        || reading.TablesBehind > prior.Behind
        || reading.TablesRepeatedlyCancelled > prior.Cancelled;

    /// <summary>
    /// The worker's hourly vacuum entry point. Skips the read when the master alerts switch is off, reads the store's autovacuum
    /// progress once (<see cref="DarlingStoreTableHealthReader.GetVacuumAsync"/>, bounded by the MCP read deadline), and hands the
    /// reading to <see cref="ApplyVacuumStalledAsync"/>. A failed read changes no state.
    /// </summary>
    public async Task EvaluateVacuumStalledAsync(
        NpgsqlDataSource postgres, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        StoreVacuumStalledReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            var asOf = _utcNow();
            reading = StoreVacuumStalledReading.From(
                await DarlingStoreTableHealthReader.GetVacuumAsync(postgres, asOf, cancellationToken), asOf);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger?.LogDebug(ex, "store vacuum stalled self-alert read failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store vacuum stalled self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        try
        {
            await ApplyVacuumStalledAsync(reading, managedStore, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Not counted as a swallowed read: the read above succeeded, this catch covers the apply/deliver half. */
            _logger?.LogError(ex, "Store vacuum stalled self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies Store Vacuum Stalled (#8950): fires on the <see cref="VacuumStalledReadsToFire"/>th stalled read in a
    /// row, re-fires only when worse (<see cref="VacuumStalledWorsened"/>) and past the cooldown. The first clean read
    /// clears the count (resolved row if fired). A null reading changes nothing. Gated on alerts.
    /// </summary>
    internal async Task ApplyVacuumStalledAsync(
        StoreVacuumStalledReading? reading, bool managedStore, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || reading is null)
        {
            return;
        }

        if (!reading.IsStalled)
        {
            _vacuumStalledReads.TryRemove(VacuumStalledKey, out _);
            _lastAlertedVacuumStalled.TryRemove(VacuumStalledKey, out _);
            if (SawStateClear(VacuumStalledMetric, VacuumStalledKey)
                && await EpisodeEndedAsync(_activeVacuumStalled, VacuumStalledKey, VacuumStalledMetric, StoreKey(VacuumStalledKey), cancellationToken))
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(VacuumStalledKey), _storeLabel, VacuumStalledMetric,
                    VacuumStalledResolvedMetric,
                    string.Create(CultureInfo.InvariantCulture,
                        $"No store table is behind on autovacuum or has had it cancelled {DarlingStoreTableHealthReader.RepeatedCancelMinimum} or more times in 24 hours any more")),
                    cancellationToken);
            }

            return;
        }

        var reads = _vacuumStalledReads.AddOrUpdate(VacuumStalledKey, 1, static (_, n) => n < int.MaxValue ? n + 1 : n);
        if (reads < VacuumStalledReadsToFire)
        {
            return;
        }

        _activeVacuumStalled[VacuumStalledKey] = true;
        await SeedStandingStateAsync(
            _lastVacuumStalledAlert, VacuumStalledKey, VacuumStalledKey, StoreKey(VacuumStalledKey), VacuumStalledMetric, cancellationToken);
        var now = _utcNow();
        VacuumStalledMarker? lastReported =
            _lastAlertedVacuumStalled.TryGetValue(VacuumStalledKey, out var marker) ? marker : null;
        if (!VacuumStalledWorsened(reading, lastReported)
            || !CooldownElapsed(_lastVacuumStalledAlert, VacuumStalledKey, now))
        {
            return;
        }

        _lastVacuumStalledAlert[VacuumStalledKey] = now;
        _lastAlertedVacuumStalled[VacuumStalledKey] = new VacuumStalledMarker(reading.TablesBehind, reading.TablesRepeatedlyCancelled);
        var delivery = await FireAsync(
            StoreKey(VacuumStalledKey), _storeLabel, VacuumStalledMetric,
            currentValue: reading.TablesStalled.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: BuildVacuumStalledDetail(reading, managedStore),
            severity: AlertSeverityLevel.Warning,
            shortMessage: BuildVacuumStalledShortMessage(reading),
            numericCurrentValue: reading.TablesStalled,
            numericThresholdValue: 0,
            cancellationToken);
        if (AfterSelfFire(VacuumStalledMetric, _lastVacuumStalledAlert, VacuumStalledKey, now, SharedCooldown, delivery))
        {
            /* #4795, as on the autovacuum-behind edge: the marker moved before the send. Put it back so the retry still counts as worse. */
            RestoreMarker(_lastAlertedVacuumStalled, VacuumStalledKey, lastReported);
        }
    }

    private static string StalledTables(int count) =>
        string.Create(CultureInfo.InvariantCulture, $"{count} {(count == 1 ? "table" : "tables")}");

    private static string StalledTimes(long count) =>
        string.Create(CultureInfo.InvariantCulture, $"{count} {(count == 1 ? "time" : "times")}");

    /// <summary>"last vacuumed 31 h ago", or "with no vacuum on record" for a table with a part never vacuumed since the statistics began.
    /// No hours for that one: the statistics can be older than the time they give (they survive a clean restart) and a part can be newer
    /// (a chunk made since), so no figure is true of both.</summary>
    private static string DescribeVacuumBehind(StoreVacuumStalledReading reading) =>
        reading.WorstBehindNeverVacuumed
            ? "with no vacuum on record"
            : $"last vacuumed {StoreVacuumStalledReading.FormatHours(reading.WorstBehindHours ?? 0)} ago";

    internal static string BuildVacuumStalledShortMessage(StoreVacuumStalledReading reading)
    {
        var text = new StringBuilder($"autovacuum is stalled on {StalledTables(reading.TablesStalled)}");
        if (reading.TablesBehind > 0 && reading.WorstBehindTable is { } behind)
        {
            text.Append(CultureInfo.InvariantCulture,
                $", {reading.TablesBehind} behind (worst {behind}, {DescribeVacuumBehind(reading)})");
        }

        if (reading.TablesRepeatedlyCancelled > 0 && reading.WorstCancelledTable is { } cancelled)
        {
            text.Append(CultureInfo.InvariantCulture,
                $", {reading.TablesRepeatedlyCancelled} cancelled repeatedly (worst {cancelled}, {StalledTimes(reading.WorstCancels)} in 24 hours)");
        }

        return text.ToString();
    }

    /// <summary>The alert text. No em dashes and no semicolons: it is public text.</summary>
    internal static string BuildVacuumStalledDetail(StoreVacuumStalledReading reading, bool managedStore)
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture,
            $"Autovacuum is stalled on {StalledTables(reading.TablesStalled)} in the store on two hourly reads in a row. ");
        if (reading.TablesBehind > 0 && reading.WorstBehindTable is { } behind)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"{StalledTables(reading.TablesBehind)} {(reading.TablesBehind == 1 ? "has" : "have")} dead or inserted rows past the point where autovacuum starts and no vacuum in 24 hours. ");
            text.Append(CultureInfo.InvariantCulture, $"The worst is {behind}, {DescribeVacuumBehind(reading)}. ");
        }

        if (reading.TablesRepeatedlyCancelled > 0 && reading.WorstCancelledTable is { } cancelled)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"{StalledTables(reading.TablesRepeatedlyCancelled)} had autovacuum cancelled {DarlingStoreTableHealthReader.RepeatedCancelMinimum} or more times in 24 hours. ");
            text.Append(CultureInfo.InvariantCulture, $"The worst is {cancelled}, cancelled {StalledTimes(reading.WorstCancels)}");
            if (reading.WorstAnalyzeCancels > 0)
            {
                text.Append(CultureInfo.InvariantCulture, $" ({reading.WorstAnalyzeCancels} of them automatic analyzes)");
            }

            text.Append(reading.WorstLastCancel is DateTime last
                ? string.Create(CultureInfo.InvariantCulture, $", last at {last:yyyy-MM-dd HH:mm} UTC. ")
                : ". ");
            text.Append("A cancelled autovacuum stops before it finishes the table, and the next one starts the table again. PostgreSQL cancels one when another session waits on a lock that conflicts with it, such as ALTER TABLE, TRUNCATE, DROP, LOCK TABLE or a TimescaleDB job that compresses or drops chunks. The store log has the lines around each cancel. ");
        }

        text.Append("Store Health in the Viewer and on the web page, and the get_store_table_health tool, list these tables first, with the store's autovacuum settings and write budget. ");
        if (reading.TablesRepeatedlyCancelled > 0)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"Move the job that takes the lock away from the times autovacuum works on the table, or run {reading.WorstCancelledCommand} on the table after the job. ");
        }

        if (reading.TablesBehind > 0)
        {
            text.Append("When every autovacuum worker is busy, raise autovacuum_vacuum_cost_limit and autovacuum_max_workers, or run VACUUM on the table at a quiet hour. ");
            text.Append("autovacuum_vacuum_cost_limit takes a reload, and autovacuum_max_workers takes a restart before PostgreSQL 18. ");
            /* #11520: this read has no platform or delay, so the sentence carries its own condition. */
            text.Append(PerformanceMonitor.Common.WindowsVacuumTick.ConditionalNote);
            text.Append(managedStore
                ? "On the managed store, set them with ALTER SYSTEM or add lines below the include line in postgresql.conf. " + ManagedVacuumThrottleSentence
                : "Change them on the store's PostgreSQL.");
        }

        return text.ToString().TrimEnd();
    }

    /* ---------------- custom-alert-rule health (fleet-level, polled — #3304) ---------------- */

    /// <summary>
    /// Isolating wrapper for the custom-alert-rule-health self-alert (#3304), like <see cref="EvaluateDiskPressureAsync"/>: a
    /// throwing seam (a mute rule's <c>Matches()</c>) must not stop the worker's fleet-global maintenance pass.
    /// </summary>
    public async Task EvaluateCustomRuleHealthAsync(CustomAlertHealthReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyCustomRuleHealthAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: this method is handed its evidence (the report)
               as a parameter and performs no store read — the catch covers the apply/deliver half, exactly
               like the sibling store self-alert wrappers. The read that BUILDS the report lives in
               CustomAlertEvaluator, outside this alert-pass census. */
            _logger?.LogError(ex, "Custom-alert rule-health self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies one alert for all broken or never-firing custom rules (a <c>pg_*</c> rename can break many): fires on
    /// entry and when a rule joins the set (#5493), repeats per <c>connection_refire_minutes</c>, resolves when all are
    /// healthy (<see cref="CustomAlertHealthReport.EveryRuleJudged"/> for an alert from before the start). Gated on alerts. The detail never holds the compiled SQL, only rule id/name and the parse error.
    /// </summary>
    internal async Task ApplyCustomRuleHealthAsync(CustomAlertHealthReport report, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || report is null)
        {
            return;
        }

        var now = _utcNow();
        if (report.HasIssues)
        {
            _activeCustomRuleHealth[CustomRuleHealthKey] = true;
            if (await SeedStandingStateAsync(
                _lastCustomRuleHealthAlert, CustomRuleHealthKey, CustomRuleHealthKey, StoreKey(CustomRuleHealthKey), CustomRuleHealthMetric, cancellationToken) is { } seededFrom)
            {
                _customRuleHealthFromHistory = true;
                /* The rules the open alert named, so one it did not name is news below. */
                if (AlertContextSerializer.TryReadStandingFor(seededFrom.ContextJson) is { } namedRules)
                {
                    _customRuleHealthIds[CustomRuleHealthKey] = namedRules
                        .Select(id => long.TryParse(id, NumberStyles.None, CultureInfo.InvariantCulture, out var ruleId) ? ruleId : (long?)null)
                        .OfType<long>().ToHashSet();
                }
            }

            /* #5493: a state alert (see ApplyCaptureDownAsync): one alert on entry, a repeat only per
               connection_refire_minutes. The CURRENT report is rendered each time it is sent, so a rule that breaks
               later shows up in the next repeat. */
            /* A rule that JOINS the unhealthy set while the alert stands is news: one alert that names the current
               set and says which rules are new. A rule that leaves sends nothing. */
            var currentIds = new HashSet<long>(
                report.BrokenRules.Select(r => r.RuleId).Concat(report.NeverFiringRules.Select(r => r.RuleId)));
            var newRules = new List<CustomAlertRuleHealthIssue>();
            if (_customRuleHealthIds.TryGetValue(CustomRuleHealthKey, out var previousIds)
                && LastFiredStamp.TryGet(_lastCustomRuleHealthAlert, CustomRuleHealthKey, now, out _))
            {
                newRules.AddRange(report.BrokenRules.Concat(report.NeverFiringRules)
                    .Where(r => !previousIds.Contains(r.RuleId)).OrderBy(r => r.RuleId));
                if (newRules.Count > 0)
                {
                    _lastCustomRuleHealthAlert.TryRemove(CustomRuleHealthKey, out _);
                    EndRetries(_stateRetries, StateRetryKey(CustomRuleHealthMetric, CustomRuleHealthKey));
                }
            }

            _customRuleHealthIds[CustomRuleHealthKey] = currentIds;
            var decision = DecideStateAlert(_lastCustomRuleHealthAlert, CustomRuleHealthKey, CustomRuleHealthMetric, CustomRuleHealthKey, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastCustomRuleHealthAlert[CustomRuleHealthKey] = now;
                var (shortMessage, detail) = RenderCustomRuleHealth(report);
                if (newRules.Count > 0)
                {
                    detail = "New since the previous alert were " + string.Join(", ", newRules.Select(r =>
                        string.Create(CultureInfo.InvariantCulture, $"rule {r.RuleId} \"{r.RuleName}\""))) + ". " + detail;
                }

                var delivery = await FireAsync(
                    StoreKey(CustomRuleHealthKey), _storeLabel, CustomRuleHealthMetric,
                    currentValue: report.TotalIssues.ToString(CultureInfo.InvariantCulture),
                    thresholdValue: "0",
                    detail: StateRepeatNote(decision, refire) + detail,
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: shortMessage,
                    /* The count of unhealthy rules is a genuine whole number (AlertMetricClassifier renders it
                       as a count); the healthy bound is 0. */
                    numericCurrentValue: report.TotalIssues,
                    numericThresholdValue: 0,
                    cancellationToken,
                    context: new AlertContext { StandingFor = currentIds.Order().Select(id => id.ToString(CultureInfo.InvariantCulture)).ToList() });
                NoteStateSend(CustomRuleHealthMetric, CustomRuleHealthKey, delivery);
            }
        }
        else if ((report.EveryRuleJudged || (_activeCustomRuleHealth.ContainsKey(CustomRuleHealthKey) && !_customRuleHealthFromHistory))
            && SawStateClear(CustomRuleHealthMetric, CustomRuleHealthKey) && await EpisodeEndedAsync(
            _activeCustomRuleHealth, CustomRuleHealthKey, CustomRuleHealthMetric, StoreKey(CustomRuleHealthKey), cancellationToken))
        {
            EndStateAlert(_lastCustomRuleHealthAlert, CustomRuleHealthKey, CustomRuleHealthMetric, CustomRuleHealthKey);
            _customRuleHealthIds.TryRemove(CustomRuleHealthKey, out _);
            _customRuleHealthFromHistory = false;
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(CustomRuleHealthKey), _storeLabel, CustomRuleHealthMetric,
                CustomRuleHealthResolvedMetric,
                "All custom alert rules compile and are firing-eligible again"), cancellationToken);
        }
    }

    /// <summary>
    /// Renders the aggregated alert's one-line summary and multi-line <c>detail_text</c>. Each rule line starts with
    /// <c>"- Rule &lt;id&gt;"</c>, which <see cref="AlertMuteContext.PopulateFromDetailText"/> cannot read as a mute-context
    /// label. The list is capped at <see cref="MaxListedUnhealthyRules"/> with a "+N more" tail.
    /// </summary>
    private static (string ShortMessage, string Detail) RenderCustomRuleHealth(CustomAlertHealthReport report)
    {
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"{report.TotalIssues} custom alert {(report.TotalIssues == 1 ? "rule needs" : "rules need")} attention: {report.BrokenRules.Count} no longer {(report.BrokenRules.Count == 1 ? "compiles" : "compile")}, {report.NeverFiringRules.Count} armed but never {(report.NeverFiringRules.Count == 1 ? "fires" : "fire")}");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');

        var listed = 0;
        void AppendSection(string heading, IReadOnlyList<CustomAlertRuleHealthIssue> issues)
        {
            if (issues.Count == 0 || listed >= MaxListedUnhealthyRules)
            {
                return;
            }

            sb.Append('\n').Append(heading).Append(':');
            foreach (var issue in issues)
            {
                if (listed >= MaxListedUnhealthyRules)
                {
                    break;
                }

                /* Leading "- Rule <id>" never matches a PopulateFromDetailText label; name/reason are pre-sanitized. */
                sb.Append("\n- Rule ").Append(issue.RuleId.ToString(CultureInfo.InvariantCulture))
                  .Append(" \"").Append(issue.RuleName).Append("\": ").Append(issue.Reason);
                listed++;
            }
        }

        AppendSection("Broken (will not fire)", report.BrokenRules);
        AppendSection("Armed but never fires", report.NeverFiringRules);

        var remaining = report.TotalIssues - listed;
        if (remaining > 0)
        {
            sb.Append("\n+ ").Append(remaining.ToString(CultureInfo.InvariantCulture)).Append(" more (see the service log).");
        }

        return (shortMessage, sb.ToString());
    }

    /* ---------------- external alert delivery (fleet-level, polled — #5654) ---------------- */

    /// <summary>
    /// What the drain gave up on inside <see cref="ExternalAlertsWindow"/>: the store's counts per source and status. A failed
    /// read sends no report, so the standing alert is held rather than resolved.
    /// </summary>
    internal sealed record ExternalAlertsReport(IReadOnlyList<PerformanceMonitor.Darling.Storage.ExternalAlertUndeliveredCount> Counts)
    {
        internal int Total => Counts.Sum(c => c.Count);

        internal int Of(string status) => Counts.Where(c => c.Status == status).Sum(c => c.Count);
    }

    /// <summary>
    /// Isolating wrapper for the external-alert delivery self-alert, mirroring <see cref="EvaluateCustomRuleHealthAsync"/>:
    /// a throwing seam (a mute rule's <c>Matches()</c>) is contained here so it never stops the worker's fleet-global pass.
    /// </summary>
    public async Task EvaluateExternalAlertsAsync(ExternalAlertsReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyExternalAlertsAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report arrives as a parameter and this method reads
               nothing; the worker's read of the counts records its own failure. */
            _logger?.LogError(ex, "External-alert delivery self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the "external alerts were not delivered" condition (#5654), the standing-condition shape of
    /// <see cref="ApplyCustomRuleHealthAsync"/>: one alert on entry, a repeat per <c>connection_refire_minutes</c> with the
    /// current counts, and one "External Alerts Delivered Again" row when the window holds no expired, interrupted or failed
    /// row. Gated on the master alerts switch. The detail names sources and counts only, never a submitted title, detail or key.
    /// </summary>
    internal async Task ApplyExternalAlertsAsync(ExternalAlertsReport report, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || report is null)
        {
            return;
        }

        var now = _utcNow();
        var total = report.Total;
        if (total > 0)
        {
            _activeExternalAlerts[ExternalAlertsKey] = true;
            await SeedStandingStateAsync(
                _lastExternalAlertsAlert, ExternalAlertsKey, ExternalAlertsKey, StoreKey(ExternalAlertsKey), ExternalAlertsUndeliveredMetric, cancellationToken);
            var decision = DecideStateAlert(_lastExternalAlertsAlert, ExternalAlertsKey, ExternalAlertsUndeliveredMetric, ExternalAlertsKey, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastExternalAlertsAlert[ExternalAlertsKey] = now;
                var (shortMessage, detail) = RenderExternalAlerts(report);
                var delivery = await FireAsync(
                    StoreKey(ExternalAlertsKey), _storeLabel, ExternalAlertsUndeliveredMetric,
                    currentValue: total.ToString(CultureInfo.InvariantCulture),
                    thresholdValue: "0",
                    detail: StateRepeatNote(decision, refire) + detail,
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: shortMessage,
                    numericCurrentValue: total,
                    numericThresholdValue: 0,
                    cancellationToken);
                NoteStateSend(ExternalAlertsUndeliveredMetric, ExternalAlertsKey, delivery);
            }
        }
        else if (SawStateClear(ExternalAlertsUndeliveredMetric, ExternalAlertsKey) && await EpisodeEndedAsync(
            _activeExternalAlerts, ExternalAlertsKey, ExternalAlertsUndeliveredMetric, StoreKey(ExternalAlertsKey), cancellationToken))
        {
            EndStateAlert(_lastExternalAlertsAlert, ExternalAlertsKey, ExternalAlertsUndeliveredMetric, ExternalAlertsKey);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(ExternalAlertsKey), _storeLabel, ExternalAlertsUndeliveredMetric,
                ExternalAlertsDeliveredAgainMetric,
                "No external alert has expired, been interrupted or failed to send in the last hour"), cancellationToken);
        }
    }

    private static (string ShortMessage, string Detail) RenderExternalAlerts(ExternalAlertsReport report)
    {
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"{report.Total} external {(report.Total == 1 ? "alert was" : "alerts were")} not delivered in the last hour: {report.Of("expired")} expired, {report.Of("interrupted")} interrupted, {report.Of("failed")} failed to send");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');

        var perSource = report.Counts.GroupBy(c => c.SourceName, StringComparer.Ordinal).OrderBy(g => g.Key, StringComparer.Ordinal).ToList();
        foreach (var group in perSource.Take(MaxListedExternalSources))
        {
            /* Leading "- Source" never matches a PopulateFromDetailText label. */
            sb.Append("\n- Source ").Append(group.Key).Append(": ")
              .Append(string.Join(", ", group.OrderBy(c => c.Status, StringComparer.Ordinal).Select(c =>
                  string.Create(CultureInfo.InvariantCulture, $"{c.Count} {c.Status}"))));
        }

        if (perSource.Count > MaxListedExternalSources)
        {
            /* #6700: "1 more source." / "N more sources." */
            var unlisted = perSource.Count - MaxListedExternalSources;
            sb.Append("\n+ ").Append(unlisted.ToString(CultureInfo.InvariantCulture)).Append(unlisted == 1 ? " more source." : " more sources.");
        }

        sb.Append("\nExpired: still queued when its deadline passed. Interrupted: a stopped service had claimed it and it is not sent again. Failed: every channel refused it and the retries ran out.");
        return (shortMessage, sb.ToString());
    }

    /* ---------------- stale mute rules (fleet-level, polled — #3306) ---------------- */

    /// <summary>
    /// Isolating wrapper for the stale-mute self-alert (#3306), like <see cref="EvaluateCustomRuleHealthAsync"/>.
    /// A rule list that was never read proves nothing, so it is not judged.
    /// </summary>
    public async Task EvaluateStaleMuteRulesAsync(MuteRuleService muteRules, CancellationToken cancellationToken)
    {
        try
        {
            if (muteRules.HasLoaded)
            {
                await ApplyStaleMuteRulesAsync(muteRules.GetRules(), cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the rules come from the live MuteRuleService
               cache, and a failed alert history read is caught and counted where it is made. */
            _logger?.LogError(ex, "Stale-mute self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies the stale mute condition (#3306): enabled, no expiry, older than <see cref="StaleMuteAge"/>.
    /// <para>Excludes (#7183) digest rules and recurring rules with a real bound
    /// (<see cref="MuteRecurrence.CoversNearlyEveryHour"/>).</para>
    /// <para>It never deletes or expires a rule: silent un-muting would flood the channel.</para>
    /// <para><see cref="MuteRule.MatchesEveryAlert"/> is CRITICAL, a scoped rule WARNING. Re-states per
    /// <see cref="StaleMuteRefire"/>, one resolution row. Gated on alerts.</para>
    /// </summary>
    internal async Task ApplyStaleMuteRulesAsync(
        IReadOnlyList<MuteRule> rules, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        /* Unbounded, in force, and older than every expiry the product offers. Ordered oldest-first so the
           elided tail is the least interesting end.

           "In force" reduces to Enabled here: a rule with no expiry cannot have lapsed, so the expiry test
           that belongs in the general predicate would be dead code in this one — and it reads MuteRule's
           IsExpired, which consults DateTime.UtcNow rather than this evaluator's injected clock. Dropping it
           leaves the whole condition judged on ONE clock, which is what makes the age assertions mean what
           they say. A rule carrying ANY expiry is excluded either way, past or future: a bound is a bound,
           and a rule that has one reviews itself. */
        var stale = new List<MuteRule>();
        foreach (var rule in rules)
        {
            if (rule is null || !rule.Enabled || rule.ExpiresAtUtc.HasValue)
            {
                continue;
            }

            /* #7183: a recurring window (#7040) is bounded by its schedule, so a missing expiry is the design
               and not a forgotten rule. A digest rule (#7083) holds alerts for the daily digest and suppresses
               nothing, so it is no blind spot. Neither belongs in the stale set.

               The exception is a recurring window open 23 hours or longer on all seven days (00:00-23:59 daily,
               or 00:01-00:00 across midnight): the validator only refuses start == end, so it is accepted, and it
               mutes nearly around the clock with no expiry. The schedule is no bound then, so that rule is judged
               like a plain open-ended mute. */
            if (rule.IsDigestAction
                || (rule.IsRecurring
                    && !MuteRecurrence.CoversNearlyEveryHour(rule.RecurDays, rule.RecurStartTime, rule.RecurEndTime)))
            {
                continue;
            }

            if (now - rule.CreatedAtUtc >= StaleMuteAge)
            {
                stale.Add(rule);
            }
        }

        stale.Sort(static (a, b) => a.CreatedAtUtc.CompareTo(b.CreatedAtUtc));

        if (stale.Count == 0)
        {
            if (SawStateClear(StaleMuteMetric, StaleMuteKey)
                && await EpisodeEndedAsync(_activeStaleMute, StaleMuteKey, StaleMuteMetric, StoreKey(StaleMuteKey), cancellationToken))
            {
                _lastStaleMuteAlert.TryRemove(StaleMuteKey, out _);
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(StaleMuteKey), _storeLabel, StaleMuteMetric, StaleMuteResolvedMetric,
                    "No mute rule is suppressing alerts without an expiry any more"), cancellationToken);
            }

            return;
        }

        _activeStaleMute[StaleMuteKey] = true;
        await SeedStandingStateAsync(
            _lastStaleMuteAlert, StaleMuteKey, StaleMuteKey, StoreKey(StaleMuteKey), StaleMuteMetric, cancellationToken);

        /* Standing condition: fire on entry, re-fire only per StaleMuteRefire while any rule qualifies. The
           CURRENT set is rendered each time, so a rule that ages past the bound later shows up on the next
           re-fire. Its OWN interval rather than the shared CooldownElapsed the siblings use, because the
           fact it reports changes on a scale of days — see StaleMuteRefire. */
        if (LastFiredStamp.TryGet(_lastStaleMuteAlert, StaleMuteKey, now, out var lastFired)
            && now - lastFired < StaleMuteRefire)
        {
            return;
        }

        _lastStaleMuteAlert[StaleMuteKey] = now;
        bool blanket = stale.Exists(static r => r.MatchesEveryAlert);
        var (shortMessage, detail) = RenderStaleMuteRules(stale, now, blanket);

        var delivery = await FireAsync(
            StoreKey(StaleMuteKey), _storeLabel, StaleMuteMetric,
            currentValue: stale.Count.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: detail,
            severity: blanket ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* The count of stale rules is a genuine whole number (AlertMetricClassifier renders it as a
               count); the healthy bound is 0. */
            numericCurrentValue: stale.Count,
            numericThresholdValue: 0,
            cancellationToken,
            context: null,
            /* The ONE condition that decides its own mute rather than asking the shared seam, because the
               seam returns a single boolean over every rule and cannot say which rule answered — see
               FindExplicitMute. Always non-null, so the seam is never consulted for this metric. */
            muted: FindExplicitMute(rules, now) is not null);
        AfterSelfFire(StaleMuteMetric, _lastStaleMuteAlert, StaleMuteKey, now, StaleMuteRefire, delivery);
    }

    /// <summary>
    /// The mute rule that deliberately silences this alert, or null (#3348). Not <c>_isAlertMuted</c>: a blanket rule
    /// matches every alert, this one included.
    /// <para>Only a rule that names <see cref="StaleMuteMetric"/> (<see cref="MuteRule.NamesMetric"/>) counts, and it must
    /// still pass <see cref="MuteRule.MatchesAt"/> on this alert's context (same server label, #3500).</para>
    /// <para>A muted alert is still recorded in history with the rule that silenced it.</para>
    /// </summary>
    private MuteRule? FindExplicitMute(IReadOnlyList<MuteRule> rules, DateTime now)
    {
        var context = new AlertMuteContext
        {
            ServerName = _storeLabel,
            MetricName = StaleMuteMetric
        };

        foreach (var rule in rules)
        {
            if (rule is null || !rule.NamesMetric(StaleMuteMetric))
            {
                continue;
            }

            if (rule.MatchesAt(context, now))
            {
                return rule;
            }
        }

        return null;
    }

    /// <summary>
    /// Renders the stale-mute summary and <c>detail_text</c>. Lines start "- Rule &lt;id&gt;" so
    /// <see cref="AlertMuteContext.PopulateFromDetailText"/> cannot read them as labels. Operator text is sanitized
    /// (<see cref="CustomAlertEvaluator.SanitizeDisplayText"/>, #3304) against forged label lines.
    /// </summary>
    private static (string ShortMessage, string Detail) RenderStaleMuteRules(
        List<MuteRule> stale, DateTime nowUtc, bool blanket)
    {
        var oldestDays = (nowUtc - stale[0].CreatedAtUtc).TotalDays;
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"{stale.Count} {(stale.Count == 1 ? "mute rule has" : "mute rules have")} been suppressing alerts with no expiry for over {StaleMuteAge.TotalDays:F0} days (oldest {oldestDays:F0} days)");

        var sb = new StringBuilder();
        sb.Append(shortMessage).Append('.');
        sb.Append(
            blanket
                ? " At least one of them constrains nothing, so it suppresses EVERY alert on this store -"
                  + " this store reads healthy because nothing is being reported, not because nothing is wrong."
                : " Each one hides a specific alert.");
        sb.Append(
            " A mute is a deliberate blind spot and nothing else in this product reports that one exists, so"
            + " the question this alert asks is whether the reason each rule was created for is still true."
            + " Nothing has been un-muted: a silent expiry would flood the delivery channel unannounced,"
            + " which is usually why the rule was made permanent in the first place. Review them with"
            + " get_mute_rules and delete or re-scope the ones whose reason has passed.");

        var listed = 0;
        foreach (var rule in stale)
        {
            if (listed >= MaxListedStaleMuteRules)
            {
                break;
            }

            var ageDays = (nowUtc - rule.CreatedAtUtc).TotalDays;
            var summary = CustomAlertEvaluator.SanitizeDisplayText(rule.Summary, MaxStaleMuteSummaryLength);
            var reason = CustomAlertEvaluator.SanitizeDisplayText(rule.Reason, MaxStaleMuteReasonLength);

            /* Leading "- Rule <id>" never matches a PopulateFromDetailText label; the two operator-authored
               values on the line are sanitized above. */
            sb.Append("\n- Rule ").Append(CustomAlertEvaluator.SanitizeDisplayText(rule.Id, 64))
              .Append(string.Create(CultureInfo.InvariantCulture, $": {ageDays:F0} days old, never expires, matches "))
              .Append(summary.Length == 0 ? "(matches all alerts)" : summary);
            if (reason.Length > 0)
            {
                sb.Append(" [reason: ").Append(reason).Append(']');
            }

            listed++;
        }

        var remaining = stale.Count - listed;
        if (remaining > 0)
        {
            sb.Append("\n+ ").Append(remaining.ToString(CultureInfo.InvariantCulture)).Append(" more (see get_mute_rules).");
        }

        return (shortMessage, sb.ToString());
    }

    /* ---------------- managed store settings needing attention (fleet-level, polled — #4215) ---------------- */

    /// <summary>
    /// The worker's per-tick view of the managed <c>darling-managed.conf</c> outcome (#4215). When
    /// <paramref name="IsManagedStore"/> is false the alert never fires. <paramref name="RejectedSettingNames"/> comes from
    /// <c>collect.managed_conf_verdicts</c>. Null means the read failed, so it neither fires nor resolves on its own.
    /// <paramref name="ConfWriteRan"/> is false when this start adopted a running store and never looked at the file, so
    /// <paramref name="UsedLastGoodConf"/> and <paramref name="HandEdited"/> say nothing about an earlier process's alert.
    /// It is also false when this start finished a migration: there a <c>Verified</c> <paramref name="Verification"/> proves the file.
    /// </summary>
    internal sealed record StoreSettingsReport(
        bool IsManagedStore,
        bool UsedLastGoodConf,
        bool HandEdited,
        IReadOnlyList<string>? RejectedSettingNames,
        ManagedConfMigrationOutcome? Verification = null,
        bool ConfWriteRan = true);

    private readonly ConcurrentDictionary<string, bool> _activeStoreSettings = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastStoreSettingsAlert = new();

    /// <summary>True while the standing alert was sent before the start: the condition that caused it is not known, so only a look at
    /// the managed file ends it.</summary>
    private volatile bool _storeSettingsFromHistory;

    /// <summary>The conditions the standing alert has named, so that one it did not name is sent at once. Null when the alert's
    /// history row does not say.</summary>
    private HashSet<string>? _storeSettingsNamed;

    /// <summary>Starts the condition of each setting that failed verification. Alone, as in an older history row, it stands for every
    /// one of them.</summary>
    private const string FailedVerification = "failed verification";

    /// <summary>The fixed key for the fleet-level store-settings edge (not a real server); non-numeric so the
    /// deliverer's #1236 int.TryParse override no-ops on it, like <see cref="StaleMuteKey"/>.</summary>
    private const string StoreSettingsKey = "storesettings";

    /// <summary>The alert metric name the store-settings self-alert fires under (#4215). A WEBHOOK AUTOMATION
    /// KEY like its siblings, so it is a const and must stay stable across releases. Classified as a count
    /// metric by <c>AlertMetricClassifier</c> (the value is the number of conditions in force).</summary>
    internal const string StoreSettingsMetric = "Store Settings Need Attention";

    /// <summary>The resolution title recorded when none of the four conditions holds any more. Carries a
    /// recognized resolution suffix ("Resolved") so the shared <c>AlertMetricClassifier.IsResolution</c>
    /// styles it green.</summary>
    internal const string StoreSettingsResolvedMetric = "Store Settings Resolved";

    /// <summary>How often a standing store-settings condition re-states itself — the <see cref="StaleMuteRefire"/>
    /// reasoning exactly: none of the four facts moves inside a run (only a restart changes any of them), so
    /// re-stating on the shared per-cycle cooldown would just repeat the same sentence every sweep.</summary>
    internal static readonly TimeSpan StoreSettingsRefire = TimeSpan.FromDays(1);

    /// <summary>
    /// Isolating wrapper for the store-settings self-alert (#4215), like <see cref="EvaluateStaleMuteRulesAsync"/>.
    /// </summary>
    public async Task EvaluateStoreSettingsAsync(StoreSettingsReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyStoreSettingsAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter DarlingWorker already
               built (its one store read, the rejected-verdict list, is isolated at its own call site). The
               alert-history reads here handle their own failures. */
            _logger?.LogError(ex, "Store settings self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Edge-applies "managed store settings need attention" (#4215, #4336): the last good file ran, a hand edit is kept,
    /// a <see cref="HostSettingVerdict.RejectedValue"/> verdict, or
    /// <see cref="ManagedConfVerificationStatus.Failed"/>. Pending restart, stale-after-hardware-change and Unknown do not
    /// fire it.
    /// <para>Never fires for a BYO store or off Windows. Re-states per <see cref="StoreSettingsRefire"/>, one resolution.
    /// Gated on alerts.</para>
    /// </summary>
    internal async Task ApplyStoreSettingsAsync(StoreSettingsReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled || !report.IsManagedStore)
        {
            return;
        }

        var now = _utcNow();
        var reasons = new List<string>();
        var conditions = new List<string>();
        if (report.UsedLastGoodConf)
        {
            conditions.Add("last-good copy");
            reasons.Add(
                "this start ran PostgreSQL on the last-good copy of darling-managed.conf because the freshly "
                + "rendered file failed postgres -C validation (or could not be written)");
        }

        if (report.HandEdited)
        {
            conditions.Add("hand edit");
            reasons.Add("darling-managed.conf is hand-edited, and the edit is being kept in force rather than overwritten");
        }

        /* #4336: a failed verification is a fourth, independent condition. Failed means a
           mismatch was found between the after-snapshot and pg_file_settings and the restore already ran
           (postgresql.conf when a backup path exists, otherwise the previous verified darling-managed.conf).
           This condition always states plainly when Status is Failed; Unknown is handled below with the
           other unknown-read fact. */
        if (report.Verification is { Status: ManagedConfVerificationStatus.Failed } verification)
        {
            var mismatchedList = string.Join(", ", verification.MismatchedKeys);
            var restoredFrom = verification.BackupPath is not null
                ? FormattableString.Invariant($"postgresql.conf was restored from {verification.BackupPath}")
                : "the previous verified darling-managed.conf was restored";
            var runningNote = verification.Step == ManagedConfMigrationStep.B
                ? "; the running server keeps the new values until its next restart"
                : string.Empty;
            conditions.AddRange(verification.MismatchedKeys.Count > 0
                ? verification.MismatchedKeys.Select(key => FailedVerification + " " + key)
                : new[] { FailedVerification + " (no setting named)" });
            reasons.Add(FormattableString.Invariant(
                $"verifying darling-managed.conf failed (step {verification.Step}): {mismatchedList} did not match pg_file_settings; {restoredFrom}{runningNote}"));
        }

        /* #4215, extended to the verification read (#4336): null means the rejected-settings read FAILED this tick, and Verification's
           Status being Unknown means the before/after snapshot itself could not be taken — both UNKNOWN, not
           empty. An unknown condition neither fires nor resolves on its own; it keeps the family's CURRENT
           state and lets the other conditions decide. If any of those is already true, the family is firing
           regardless of what the unknown read says, so fall through to the normal fire/re-state path below
           without ever stating a fact we didn't read. If none is true, there is nothing else to decide this
           tick: return without touching _activeStoreSettings or _lastStoreSettingsAlert, so an active alert
           stays active (no resolve, no stale re-fire) and an inactive family stays inactive (no fire). A
           successful read — including one that comes back empty — always states exactly what it found. */
        var otherConditionsActive = reasons.Count > 0;
        var anyUnknown = report.RejectedSettingNames is null
            || report.Verification?.Status == ManagedConfVerificationStatus.Unknown;

        if (report.RejectedSettingNames is null)
        {
            if (!otherConditionsActive)
            {
                return;
            }
        }
        else if (report.RejectedSettingNames.Count > 0)
        {
            var rejectedList = string.Join(", ", report.RejectedSettingNames);
            conditions.AddRange(report.RejectedSettingNames.Select(name => "rejected " + name));
            reasons.Add(string.Create(CultureInfo.InvariantCulture,
                $"PostgreSQL rejected the managed value for {report.RejectedSettingNames.Count} owned {(report.RejectedSettingNames.Count == 1 ? "setting" : "settings")}: {rejectedList}"));
        }

        if (anyUnknown && reasons.Count == 0)
        {
            return;
        }

        if (reasons.Count == 0)
        {
            var confProven = report.ConfWriteRan || report.Verification?.Status == ManagedConfVerificationStatus.Verified;
            if ((confProven || (_activeStoreSettings.ContainsKey(StoreSettingsKey) && !_storeSettingsFromHistory))
                && SawStateClear(StoreSettingsMetric, StoreSettingsKey)
                && await EpisodeEndedAsync(
                    _activeStoreSettings, StoreSettingsKey, StoreSettingsMetric, StoreKey(StoreSettingsKey), cancellationToken))
            {
                _lastStoreSettingsAlert.TryRemove(StoreSettingsKey, out _);
                _storeSettingsFromHistory = false;
                _storeSettingsNamed = null;
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(StoreSettingsKey), _storeLabel, StoreSettingsMetric, StoreSettingsResolvedMetric,
                    "darling-managed.conf started clean, carries no kept-in-force hand edit, and PostgreSQL "
                    + "rejects none of its owned settings"), cancellationToken);
            }

            return;
        }

        _activeStoreSettings[StoreSettingsKey] = true;
        if (await SeedStandingStateAsync(
            _lastStoreSettingsAlert, StoreSettingsKey, StoreSettingsKey, StoreKey(StoreSettingsKey), StoreSettingsMetric, cancellationToken) is { } seededFrom)
        {
            _storeSettingsFromHistory = true;
            _storeSettingsNamed = AlertContextSerializer.TryReadStandingFor(seededFrom.ContextJson)?.ToHashSet(StringComparer.OrdinalIgnoreCase);
        }

        /* Standing condition: fire on entry and when a condition joins that the alert did not name, as a restart can add one.
           Else re-state only per StoreSettingsRefire while any fact still holds — its OWN interval rather than the shared
           cooldown, the StaleMuteRefire reasoning: none of these four facts moves faster than a restart. */
        var named = _storeSettingsNamed;
        if ((named is null || conditions.TrueForAll(condition => named.Contains(condition)
                || (condition.StartsWith(FailedVerification, StringComparison.Ordinal) && named.Contains(FailedVerification))))
            && LastFiredStamp.TryGet(_lastStoreSettingsAlert, StoreSettingsKey, now, out var lastFired)
            && now - lastFired < StoreSettingsRefire)
        {
            return;
        }

        _lastStoreSettingsAlert[StoreSettingsKey] = now;
        _storeSettingsNamed = conditions.ToHashSet(StringComparer.OrdinalIgnoreCase);

        var detail = string.Join(". ", reasons) + ". Run --check-settings for the full picture.";
        var shortMessage = FormattableString.Invariant($"{reasons.Count} managed-store setting {(reasons.Count == 1 ? "condition needs" : "conditions need")} attention");

        var delivery = await FireAsync(
            StoreKey(StoreSettingsKey), _storeLabel, StoreSettingsMetric,
            currentValue: reasons.Count.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "0",
            detail: detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* The count of conditions in force is a genuine whole number; the healthy bound is 0 — the
               "Custom Alert Rules Unhealthy" / "Stale Mute Rules" shape. */
            numericCurrentValue: reasons.Count,
            numericThresholdValue: 0,
            cancellationToken,
            context: new AlertContext { StandingFor = conditions });
        AfterSelfFire(StoreSettingsMetric, _lastStoreSettingsAlert, StoreSettingsKey, now, StoreSettingsRefire, delivery);
    }

    /* ---------------- compression-job self-heal (fleet-level, polled — #1581) ---------------- */

    /// <summary>
    /// The alert metric name the store runtime upgrade fires under (#1706). A WEBHOOK AUTOMATION KEY like
    /// its siblings, so it is a const and must stay stable across releases.
    /// </summary>
    internal const string StoreUpgradeMetric = "Store Runtime Upgrade";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the DiskKey shape).</summary>
    private const string StoreUpgradeKey = "storeupgrade";

    /// <summary>
    /// What one service start's store runtime upgrade did — a platform-neutral copy of the Windows-only
    /// bootstrap's outcome, so the alert path does not have to reference a Windows-attributed type.
    /// </summary>
    internal sealed record StoreUpgradeReport(
        bool Succeeded,
        int FromMajor,
        int ToMajor,
        string? FromTimescale,
        string? ToTimescale,
        string? FailedStep,
        string? FailureMessage,
        bool WithoutRollbackCopy,
        /* #3927: what a FAILED upgrade actually put back, read only when Succeeded is false. The two data
           directory flags are exclusive: pg_upgrade's hard-link rename of the old cluster's control file was
           undone, or the directory could not be put back at all. The defaults are the clean revert, which is
           what every failure report meant before these existed. */
        bool RuntimeReverted = true,
        bool ControlFileRestored = false,
        bool DataDirectoryNotRestored = false,
        /* True when the package was not blocked, so the next service start tries the upgrade again. */
        bool TriesAgain = false);

    /// <summary>
    /// Reports the outcome of a store runtime upgrade once per service start (#1706). It is an event, not an edge machine, fired
    /// at the first opportunity the alert engine exists. The store is down while an upgrade runs, so the outcome is carried out of
    /// the bootstrap and raised here, with a live store.
    /// </summary>
    public async Task EvaluateStoreUpgradeAsync(StoreUpgradeReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        try
        {
            var timescale = string.IsNullOrEmpty(report.ToTimescale)
                ? string.Empty
                : $" TimescaleDB {report.FromTimescale ?? "(none)"} -> {report.ToTimescale}.";

            if (report.Succeeded)
            {
                /* A post-commit bookkeeping failure arrives as Succeeded WITH a message. When it is present
                   the reassuring rollback sentence is not merely incomplete, it is wrong — the retention
                   marker is the very thing that failed — so it is replaced rather than appended to, and the
                   severity escalates to Critical. An operator receiving "upgraded, all tidy" while the log
                   says otherwise is the failure this whole review round was about. */
                var degraded = !string.IsNullOrWhiteSpace(report.FailureMessage);

                var rollback = degraded
                    /* The retention counter is DESIGNED to tolerate a missing marker — the sweep reads an
                       absent counter as 1, so the copy simply ages out one service start later than usual.
                       Saying it never ages out would send an operator to delete a multi-gigabyte directory by
                       hand for no reason. What IS true, and is the actual signal: the countdown cannot
                       advance while whatever blocked the write is still blocking it, because the sweep's own
                       counter write fails the same way. */
                    ? $" BUT post-upgrade bookkeeping did NOT complete: {report.FailureMessage}. The store itself is fine and running on PostgreSQL {report.ToMajor}. This is about cleanup, not data. The retained copy's countdown simply starts on the next service start, so it ages out one start later than usual; it only stays put if whatever blocked the write is still blocking it. Check free disk space on the store volume, clear the underlying problem, and remove the directory by hand only if it is still there after a couple of starts."
                    : report.WithoutRollbackCopy
                        ? " The upgrade ran in hard-link mode, so there is NO rollback copy of the pre-upgrade store. The only way back is a restore from backup."
                        : " The pre-upgrade data directory is kept as a rollback copy for the next couple of service starts, then deleted automatically.";

                await FireAsync(
                    StoreKey(StoreUpgradeKey), _storeLabel, StoreUpgradeMetric,
                    degraded ? $"PostgreSQL {report.ToMajor} (cleanup incomplete)" : $"PostgreSQL {report.ToMajor}",
                    $"PostgreSQL {report.FromMajor}",
                    detail: $"The monitor's own store was upgraded in place from PostgreSQL {report.FromMajor} to {report.ToMajor}.{timescale} " +
                        "Collection was paused for the duration and has resumed. The upgraded store was verified before this alert: server version, " +
                        "TimescaleDB extension version, and a real read of a collector table." + rollback,
                    /* Warning for a clean upgrade — the store was still OFFLINE for minutes and there is a
                       corresponding hole in every collector's history, which is worth attention even though
                       nothing went wrong. CRITICAL when bookkeeping failed, because that one needs somebody
                       to actually go and look. */
                    severity: degraded ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                    shortMessage: degraded
                        ? $"store upgraded to PostgreSQL {report.ToMajor}, but post-upgrade cleanup did NOT complete"
                        : $"store upgraded to PostgreSQL {report.ToMajor}",
                    /* #1881: both sides are PostgreSQL MAJOR VERSIONS ("PostgreSQL 18" against "PostgreSQL
                       17"), which the history store used to record as this alert's current value and
                       threshold — a column of measurements in which some of the measurements were 18. A
                       version is an identity, not a quantity, and an in-place store upgrade measures
                       nothing; the versions stay in the text, where they read as versions. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                return;
            }

            /* #3927: a failure may claim only what it actually put back. This used to say "reverted ... collecting
               normally, no data was lost, because the pre-upgrade data directory is never modified until the
               upgrade succeeds" for every failure. In hard-link mode that last clause stops being true once
               pg_upgrade begins linking and renames the old cluster's pg_control, and a revert refused under a
               server the upgrade could not stop is not a revert. Each shape states its own facts and nothing
               more. */
            string aftermath;
            string shortAftermath;
            if (report.DataDirectoryNotRestored)
            {
                /* No store starts in this shape, so this text cannot actually reach anyone: the alert engine
                   needs the store. It is written anyway, because a false claim that is only safe while it is
                   unreachable is one refactor away from being delivered. */
                aftermath =
                    "The store CANNOT start on either runtime until its pre-upgrade data directory is put back by hand. The upgrade had changed it " +
                    "(in hard-link mode pg_upgrade renames the old cluster's global\\pg_control to global\\pg_control.old, and a failed directory swap can leave the whole directory under its retained name), " +
                    "and putting it back automatically failed. The data is intact on disk and nothing needs restoring from a backup. The service log's CRITICAL entries name the exact file or directory to move" +
                    (report.RuntimeReverted ? "." : ", and the previous PostgreSQL runtime has to be put back by hand as well.");
                shortAftermath = "the store CANNOT start until its data directory is put back by hand";
            }
            else if (!report.RuntimeReverted)
            {
                /* The one not-reverted shape that can deliver this at all: the service is up, so it attached to a
                   server that was already running, because the binaries it would start itself cannot open the
                   store. The next start has no such server to lean on. */
                aftermath =
                    $"The previous PostgreSQL {report.FromMajor} runtime could NOT be put back, so the service's pg-runtime\\pgsql still holds the PostgreSQL {report.ToMajor} binaries, which cannot open this store. The store's data is intact. " +
                    "Collection is running only because a PostgreSQL server was already running on the store's data directory (most likely the old cluster this upgrade started and could not stop) and the service attached to it. The NEXT service start will fail. " +
                    "Before restarting the service, stop that server, then move pg-runtime\\pgsql aside and move the rescued runtime in pg-runtime-prev\\pgsql into its place. The service log's CRITICAL entries name the exact paths.";
                shortAftermath = "runtime NOT reverted, act before the next restart";
            }
            else
            {
                aftermath =
                    $"The store reverted to PostgreSQL {report.FromMajor} and is collecting normally, and no data was lost" +
                    (report.ControlFileRestored
                        ? ". One thing had to be undone first: the upgrade ran in hard-link mode, and pg_upgrade had already renamed the old cluster's global\\pg_control to global\\pg_control.old, which it does so the old cluster cannot be started while the two share files. That rename was undone before the revert, and the new cluster was never started outside pg_upgrade, so the old cluster is intact. "
                        : ", because the upgrade had not modified the pre-upgrade data directory. ") +
                    (report.TriesAgain
                        ? "The failure can pass by itself (too little disk space, or a file another program held), so the service tries the upgrade again at its next start. " +
                          "Clear the cause named above, then restart the service."
                        : "The service will NOT retry this same package automatically, so the store stays on its current major until someone acts. " +
                          "Investigate before the next release: a store that cannot move forward accumulates the version drift this machinery exists to end.");
                shortAftermath = report.TriesAgain ? "reverted, still running, tried again at the next start" : "reverted, still running";
            }

            await FireAsync(
                StoreKey(StoreUpgradeKey), _storeLabel, StoreUpgradeMetric,
                $"PostgreSQL {report.FromMajor} (upgrade failed)", $"PostgreSQL {report.ToMajor}",
                detail: $"The monitor's own store FAILED to upgrade from PostgreSQL {report.FromMajor} to {report.ToMajor}, at step '{report.FailedStep}': {report.FailureMessage} " +
                    aftermath,
                severity: AlertSeverityLevel.Critical,
                shortMessage: $"store upgrade to PostgreSQL {report.ToMajor} FAILED at {report.FailedStep}: {shortAftermath}",
                /* Versions again, on the failure path — see the success branch above. */
                numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter; no store read happens here. */
            _logger?.LogError(ex, "Store runtime upgrade self-alert failed: {Message}", ex.Message);
        }
    }

    /* ---------------- the gap before this start (#5450) ---------------- */

    /// <summary>
    /// The alert metric name for "the service was not collecting before this start" (#5450). A WEBHOOK
    /// AUTOMATION KEY like its siblings, so it is a const and must stay stable across releases.
    /// </summary>
    internal const string CollectionGapAtStartMetric = "Collection Gap At Start";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the DiskKey shape).</summary>
    private const string CollectionGapKey = "collectiongapatstart";

    /// <summary>
    /// The shortest gap that is reported. An ordinary install or upgrade restart takes one to two minutes, so 15 never fires on
    /// one. A const, not a setting.
    /// </summary>
    internal static readonly TimeSpan CollectionGapAtStartThreshold = TimeSpan.FromMinutes(15);

    /// <summary>
    /// The newest collection time in the store before this start's first collector wrote, over the enabled servers only (#5450).
    /// A store with no enabled server reads NULL and fires nothing, and the fleet sentinel (server_id 0) is not a configured
    /// server. One backward probe of <c>idx_collection_log_time (server_id, collection_time)</c> per server, each stopping at its
    /// first row, so it never scans or sorts the table.
    /// </summary>
    internal const string NewestCollectionTimeSql = $@"
SELECT max(n.collection_time)
FROM config.config_monitored_servers c
CROSS JOIN LATERAL (
    SELECT l.collection_time
    FROM collect.collection_log l
    WHERE l.server_id = c.server_id
    AND   l.{CollectionCycleRow.NotCycleRowSql}
    ORDER BY l.collection_time DESC
    LIMIT 1) n
WHERE c.is_enabled";

    /// <summary>
    /// <paramref name="LastCollectionUtc"/> comes from a <c>timestamp</c> column written as UTC, so Npgsql returns it with Kind
    /// Unspecified. <paramref name="StartUtc"/> is the service process start, so a migration or runtime upgrade after the start
    /// is not counted as downtime. Null at the call site when no enabled server had rows.
    /// </summary>
    internal sealed record CollectionGapReport(DateTime LastCollectionUtc, DateTime StartUtc);

    /// <summary>
    /// Raises "Collection Gap At Start" once per service start when the newest pre-start collection is at least
    /// <see cref="CollectionGapAtStartThreshold"/> before the start (#5450). The self-monitor alerts cannot see their own
    /// downtime, but the next start can. An event, fired once and never re-evaluated.
    /// </summary>
    public async Task EvaluateCollectionGapAtStartAsync(CollectionGapReport? report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        /* A negative gap (a clock step, or a row newer than the start) is under the threshold too. */
        var gap = report.StartUtc - report.LastCollectionUtc;
        if (gap < CollectionGapAtStartThreshold)
        {
            return;
        }

        try
        {
            var minutes = (int)Math.Floor(gap.TotalMinutes);
            var last = report.LastCollectionUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
            var start = report.StartUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
            await FireAsync(
                StoreKey(CollectionGapKey), _storeLabel, CollectionGapAtStartMetric,
                $"{minutes} minutes", $"{(int)CollectionGapAtStartThreshold.TotalMinutes} minutes",
                detail: $"Darling was not collecting from {last} to {start} UTC ({minutes} minutes). " +
                    "Nothing was collected for any server in that window. " +
                    "If this was not a planned stop, check why the service or its host was down.",
                severity: AlertSeverityLevel.Warning,
                shortMessage: $"not collecting for {minutes} minutes before this start",
                numericCurrentValue: minutes, numericThresholdValue: (int)CollectionGapAtStartThreshold.TotalMinutes,
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* The report is a parameter; no store read happens here. */
            _logger?.LogError(ex, "Collection gap at start self-alert failed: {Message}", ex.Message);
        }
    }

    /* ---------------- the store's TimescaleDB extension (#3908) ---------------- */

    /// <summary>
    /// Fleet-level key for the store's TimescaleDB extension. It shares the metric of <see cref="StoreUpgradeKey"/> with a
    /// different condition, so a start that upgrades PostgreSQL and cannot move the extension raises both.
    /// </summary>
    private const string StoreTimescaleKey = "storetimescale";

    /// <summary>
    /// What one service start found about the store's TimescaleDB extension (#3908): the update to the runtime's version failed
    /// (<paramref name="Failed"/>), or the extension is behind that version and no update ran.
    /// <paramref name="FromVersion"/> is what the store is on, null when unreadable. A platform-neutral copy of the Windows-only
    /// bootstrap's outcome, like <see cref="StoreUpgradeReport"/>.
    /// </summary>
    internal sealed record StoreTimescaleReport(bool Failed, string? FromVersion, string? ToVersion, string? FailureMessage);

    /// <summary>
    /// Reports a store whose TimescaleDB extension is not the runtime's version (#3908), once per service start, as an event like
    /// <see cref="EvaluateStoreUpgradeAsync"/>. It shares the major upgrade's metric, being the same family and operator action.
    /// CRITICAL either way: the store runs on an older extension than the release was tested with, typically because of an
    /// advisory against it.
    /// </summary>
    public async Task EvaluateStoreTimescaleAsync(StoreTimescaleReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        try
        {
            var from = report.FromVersion is null ? "its current TimescaleDB" : $"TimescaleDB {report.FromVersion}";
            var to = report.ToVersion is null ? "the runtime's TimescaleDB" : $"TimescaleDB {report.ToVersion}";
            var reason = string.IsNullOrWhiteSpace(report.FailureMessage)
                ? string.Empty
                : $" Reason: {report.FailureMessage.Trim().TrimEnd('.')}.";

            var state = report.Failed
                ? $"The store is running and collecting on {from}, whose library this runtime still carries, so nothing is down. The update is retried on the next service start."
                : $"The store is running and collecting on {from}. Nothing moved it this start. It moves the next time this service starts the store itself, before anything can connect; a server started by something else, or one this service adopted, keeps this version until then.";

            await FireAsync(
                StoreKey(StoreTimescaleKey), _storeLabel, StoreUpgradeMetric,
                from, to,
                detail: $"The monitor's own store {(report.Failed ? "could not move" : "has not moved")} from {from} to {to}, the version its runtime ships.{reason} {state} " +
                    "Until it moves, the store runs an older extension than the one this release was built and tested with.",
                severity: AlertSeverityLevel.Critical,
                shortMessage: report.Failed
                    ? $"store {to} update FAILED, still running on {from}"
                    : $"store is on {from}, runtime ships {to}",
                /* Versions are identities, not quantities (#1881): they stay in the text. */
                numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter; no store read happens here. */
            _logger?.LogError(ex, "Store TimescaleDB self-alert failed: {Message}", ex.Message);
        }
    }

    /* ---------------- collection falling behind (#4732) ---------------- */

    /// <summary>The fixed fleet-level key for the "Collection Falling Behind" edge (not a real server); non-numeric so
    /// the deliverer's #1236 int.TryParse no-ops on it, like <see cref="StaleMuteKey"/>.</summary>
    private const string FleetGateKey = "fleetgate";

    private readonly ConcurrentDictionary<string, bool> _activeFleetGate = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastFleetGateAlert = new();
    private readonly ConcurrentDictionary<string, DateTime> _fleetGateQuietSince = new();

    /// <summary>The metric the fleet-gate self-alert fires under (#4732). A WEBHOOK AUTOMATION KEY like its siblings, a
    /// const, stable across releases. Its numeric columns carry a real measurement: the share of due slots that were
    /// skipped, against the fire threshold.</summary>
    internal const string FleetGateMetric = "Collection Falling Behind";

    /// <summary>The resolution title recorded when the fleet has kept up for a full hour. Carries a recognized resolution
    /// suffix ("Cleared") so <c>AlertMetricClassifier.IsResolution</c> styles it green.</summary>
    internal const string FleetGateClearedMetric = "Collection Falling Behind Cleared";

    /// <summary>Fires when at least this percentage of the slots that came due in the last hour were skipped, and at
    /// least <see cref="FleetGateBehindMinSkipped"/> of them. A constant, not a setting (#4732).</summary>
    internal const int FleetGateBehindPercent = 5;

    /// <summary>The floor under <see cref="FleetGateBehindPercent"/>: a handful of skips on a small fleet is a
    /// hiccup, not a pattern, however large a share of a small hour it makes up.</summary>
    internal const long FleetGateBehindMinSkipped = 20;

    /// <summary>The share the fleet has to stay under to count as caught up: under this percentage of due slots
    /// skipped, for <see cref="FleetGateQuietHold"/>. Well under the fire threshold so a fleet hovering near it
    /// does not flap.</summary>
    internal const int FleetGateQuietPercent = 1;

    /// <summary>How long the last-hour share has to stay under <see cref="FleetGateQuietPercent"/> before the alert
    /// resolves.</summary>
    internal static readonly TimeSpan FleetGateQuietHold = TimeSpan.FromHours(1);

    /// <summary>#5597: the minutes after the service starts (once per process: a stall, a clock step, a pause ending and the
    /// memory launch guard's release do not restart them) whose counts the alert leaves out. Every collector comes due at once
    /// then and the first bodies run long, so slots are skipped on a store that is not behind. A skipped slot is counted in the
    /// minute the run that stepped over it lands, so a slot due at minute 14 that a run steps over at minute 16 is judged: a late
    /// run is never hidden by the exemption.</summary>
    internal const int FleetGateStartupMinutes = 15;

    /// <summary>#5597: the fewest minutes after <see cref="FleetGateStartupMinutes"/> the alert needs before it judges at all,
    /// because a handful of ticks lets one slow body decide the share. A store that is behind from its start fires about 30 to 31
    /// minutes after it (the alert runs once a minute, and the start is the sweep loop's first tick).</summary>
    internal const int FleetGateMinJudgedMinutes = 15;

    /// <summary>
    /// #5597: the whole minutes (at most the 60 the gate keeps) the alert judges: the uptime
    /// (<see cref="SkipCreditFloor.Uptime"/>, a monotonic clock) less <see cref="FleetGateStartupMinutes"/>, rounded down, 0
    /// before the loop has ticked. One method for the alert text and the hourly log line, so they cannot disagree.
    /// </summary>
    internal static int FleetGateJudgedMinutes(TimeSpan? uptime)
    {
        if (uptime is not { } ran)
        {
            return 0;
        }

        var whole = (ran - TimeSpan.FromMinutes(FleetGateStartupMinutes)).Ticks / TimeSpan.TicksPerMinute;
        return (int)Math.Clamp(whole, 0, FleetGateStats.WindowMinutes);
    }

    /// <summary>
    /// What the fleet collection gate did over the last hour (#4732): collector slots that ran and were skipped, how long bodies
    /// queued for a slot, the gate's width and the instant the hour ends. Built by <c>DarlingWorker.BuildFleetGateReport</c> from
    /// <see cref="FleetGateStats"/>.
    /// </summary>
    internal sealed record FleetGateReport(
        long Run,
        long Skipped,
        long QueueWaits,
        TimeSpan QueueWaitTotal,
        TimeSpan QueueWaitMax,
        int GateWidth,
        DateTime WindowEndUtc,
        int JudgedMinutes = FleetGateStats.WindowMinutes)
    {
        /// <summary>#5597: whether the window the counts cover is long enough to judge: it leaves out the minutes right after
        /// a service start (<see cref="FleetGateStartupMinutes"/>) and needs <see cref="FleetGateMinJudgedMinutes"/> after them. While
        /// it is not, the alert neither fires nor resolves.</summary>
        public bool IsJudged => JudgedMinutes >= FleetGateMinJudgedMinutes;

        /// <summary>Slots that came due in the hour: the ones that ran plus the ones skipped.</summary>
        public long Due => Run + Skipped;

        /// <summary>The share of due slots that were skipped, as a percentage; 0 when nothing came due.</summary>
        public double SkippedPercent => Due == 0 ? 0 : 100.0 * Skipped / Due;

        /// <summary>The fire test: at least <see cref="FleetGateBehindMinSkipped"/> skipped AND at least
        /// <see cref="FleetGateBehindPercent"/> of the due slots. Integer arithmetic, so 5.0% exactly counts and 4.99%
        /// does not.</summary>
        public bool IsBehind => IsJudged && Skipped >= FleetGateBehindMinSkipped && Skipped * 100 >= Due * FleetGateBehindPercent;

        /// <summary>The caught-up test: nothing skipped, or under <see cref="FleetGateQuietPercent"/> of the due slots.</summary>
        public bool IsQuiet => Skipped == 0 || Skipped * 100 < Due * FleetGateQuietPercent;

        public TimeSpan QueueWaitAverage => QueueWaits == 0 ? TimeSpan.Zero : TimeSpan.FromTicks(QueueWaitTotal.Ticks / QueueWaits);
    }

    /// <summary>
    /// The isolating entry point for the "Collection Falling Behind" self-alert (#4732), the twin of
    /// <see cref="EvaluateWebTlsCertificateAsync"/>. Returns whether the alert is standing after this evaluation, which picks the
    /// level of the worker's hourly log line (always false while the master alerts switch is off).
    /// </summary>
    public async Task<bool> EvaluateFleetGateAsync(FleetGateReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyFleetGateAsync(report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter built from the worker's
               in-memory gate counts, and the history reads count their own failures. */
            _logger?.LogError(ex, "Fleet gate self-alert failed: {Message}", ex.Message);
        }

        /* With the master switch off ApplyFleetGateAsync returns before it can resolve, so an alert that fired earlier
           keeps its standing flag for as long as the switch stays off. Nothing is standing to anyone then, and the
           worker picks its hourly log line's level from this result: a flag left set kept that line at Warning
           ("falling behind") at 0 slots skipped. Switching alerts back on picks the flag up where it was left. */
        return _settings.AlertsEnabled
            && _activeFleetGate.TryGetValue(FleetGateKey, out var active) && active;
    }

    /// <summary>
    /// Edge-applies "collection schedule falling behind" (#4732): a late slot is skipped, not replayed
    /// (<see cref="CollectorCadence.NextDue"/>), so this counts skipped against run slots.
    /// <para>Judges only slots after start + <see cref="FleetGateStartupMinutes"/>, over at most an hour, on monotonic
    /// uptime (<see cref="FleetGateStats.SnapshotJudged"/>) so a clock step cannot pull in start-up counts (#5597).</para>
    /// <para>Fires at <see cref="FleetGateBehindMinSkipped"/> skips and <see cref="FleetGateBehindPercent"/> of due slots.
    /// Resolves after <see cref="FleetGateQuietHold"/> under <see cref="FleetGateQuietPercent"/>. Between the two it does
    /// neither, so it does not flap. Re-states per the cooldown. Gated on alerts.</para>
    /// </summary>
    internal async Task ApplyFleetGateAsync(FleetGateReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        /* #5597: right after a start the window is too short to judge. Not firing, and not resolving either: a standing alert
           keeps standing, and its quiet clock keeps its place, until there is a window to read. */
        if (!report.IsJudged)
        {
            return;
        }

        var now = _utcNow();
        var standing = _activeFleetGate.TryGetValue(FleetGateKey, out var was) && was;

        /* An alert an earlier process left open stands until its quiet hour is over, like one this process sent. */
        if (!standing && !report.IsBehind
            && await ReadFireLeftOpenAsync(FleetGateKey, FleetGateMetric, StoreKey(FleetGateKey), cancellationToken) is { } leftOpen)
        {
            _activeFleetGate[FleetGateKey] = true;
            _lastFleetGateAlert[FleetGateKey] = leftOpen.FireAtUtc;
            standing = true;
        }

        if (!standing)
        {
            if (!report.IsBehind)
            {
                /* An alert the history could not be asked about may still be in its quiet hour, so only an answered read settles it. */
                if (_endedEpisodeChecked.ContainsKey(StateRetryKey(FleetGateMetric, FleetGateKey)))
                {
                    SawStateClear(FleetGateMetric, FleetGateKey);
                }

                return;
            }

            await SeedStandingStateAsync(_lastFleetGateAlert, FleetGateKey, FleetGateKey, StoreKey(FleetGateKey), FleetGateMetric, cancellationToken);
            _activeFleetGate[FleetGateKey] = true;
            _endedEpisodeChecked[StateRetryKey(FleetGateMetric, FleetGateKey)] = true;
            _fleetGateQuietSince.TryRemove(FleetGateKey, out _);
        }
        else if (report.IsQuiet)
        {
            /* Caught up, but the hour has to be a whole one: the last-hour share is a sliding statistic, so the
               first quiet reading only starts the clock. */
            var quietSince = _fleetGateQuietSince.GetOrAdd(FleetGateKey, now);
            if (now - quietSince < FleetGateQuietHold)
            {
                return;
            }

            _activeFleetGate.TryRemove(FleetGateKey, out _);
            _fleetGateQuietSince.TryRemove(FleetGateKey, out _);
            EndStateAlert(_lastFleetGateAlert, FleetGateKey, FleetGateMetric, FleetGateKey);
            EndSelfHoldEpisode(FleetGateMetric, FleetGateKey);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(FleetGateKey), _storeLabel, FleetGateMetric, FleetGateClearedMetric,
                $"Collection has kept up with its schedule: under {FleetGateQuietPercent}% of the slots that came due were skipped for the last hour"),
                cancellationToken);
            return;
        }
        else
        {
            _fleetGateQuietSince.TryRemove(FleetGateKey, out _);

            /* Between the two thresholds: still standing, not worth re-stating. */
            if (!report.IsBehind)
            {
                return;
            }
        }

        /* #5493: a state alert (see ApplyCaptureDownAsync): one alert on entry, a repeat only per
           connection_refire_minutes. */
        /* #7086 part 4: the condition pages once it has stood 30 minutes. The episode's first breach writes one held row (no page,
           no stamp, no retry state); the evaluations after it, up to the 30th minute, write nothing. An episode already paged
           (a stamp in memory, or seeded above from a delivered fire in history after a restart) is not held again. */
        var pagedAlready = LastFiredStamp.TryGet(_lastFleetGateAlert, FleetGateKey, now, out _);
        var hold = JudgeSelfHold(FleetGateMetric, FleetGateKey, now, pagedAlready, byEvaluations: false, out var firstOfEpisode);
        /* One send serves both roads: a held fire (the episode's first breach) records the digest row and stamps nothing;
           a page decides on the repeat policy as before and hands its answer to NoteStateSend. */
        var decision = ConnectionAlertDecision.Lost;
        var refire = 0;
        if (hold is not null)
        {
            if (!firstOfEpisode)
            {
                return;
            }
        }
        else
        {
            decision = DecideStateAlert(_lastFleetGateAlert, FleetGateKey, FleetGateMetric, FleetGateKey, now, out refire);
            if (decision is not (ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown))
            {
                return;
            }

            _lastFleetGateAlert[FleetGateKey] = now;
        }

        var (shortMessage, detail, currentValue) = RenderFleetGate(report);
        var delivery = await FireAsync(
            StoreKey(FleetGateKey), _storeLabel, FleetGateMetric,
            currentValue: currentValue,
            thresholdValue: string.Create(CultureInfo.InvariantCulture, $"{FleetGateBehindPercent}% and at least {FleetGateBehindMinSkipped} slots"),
            detail: (hold is null ? StateRepeatNote(decision, refire) : string.Empty) + detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* A real measurement: the share of due slots skipped, against the share that fires. */
            numericCurrentValue: Math.Round(report.SkippedPercent, 1), numericThresholdValue: FleetGateBehindPercent,
            cancellationToken,
            hold: hold);
        if (hold is null)
        {
            NoteStateSend(FleetGateMetric, FleetGateKey, delivery);
        }
    }

    /// <summary>Renders the (shortMessage, detail, currentValue) for the "Collection Falling Behind" alert: the counts,
    /// the gate's width and the hour they cover. Pure; pinned by tests.</summary>
    internal static (string ShortMessage, string Detail, string CurrentValue) RenderFleetGate(FleetGateReport report)
    {
        var inv = CultureInfo.InvariantCulture;
        var percent = report.SkippedPercent.ToString("0.#", inv);
        /* #5597: a window shorter than the hour names itself: its minutes and its slots, and that the minutes right after the
           start were left out. */
        var shortHour = report.JudgedMinutes < FleetGateStats.WindowMinutes;
        var shortMessage = shortHour
            ? string.Create(inv, $"collection skipped {report.Skipped:N0} of {report.Due:N0} due slots in the last {report.JudgedMinutes} minutes ({percent}%)")
            : string.Create(inv, $"collection skipped {report.Skipped:N0} of {report.Due:N0} due slots in the last hour ({percent}%)");
        var windowText = shortHour
            ? string.Create(inv, $"In the {report.JudgedMinutes} minutes to {report.WindowEndUtc:yyyy-MM-dd HH:mm} UTC (what was counted in the first {FleetGateStartupMinutes} minutes after the service started is left out, since every collector comes due at once then)")
            : string.Create(inv, $"In the hour to {report.WindowEndUtc:yyyy-MM-dd HH:mm} UTC");
        var detail =
            windowText + string.Create(inv, $" the fleet collection gate (width {report.GateWidth}) ran {report.Run:N0} collector slots and skipped {report.Skipped:N0} ({percent}% of the {report.Due:N0} that came due). ")
            + "A slot that comes due while its server's previous collection body is still running, or while every gate slot is taken, "
            + "is skipped rather than replayed, so those samples were never collected. "
            + string.Create(inv, $"{report.QueueWaits:N0} collection bodies waited for a gate slot, {report.QueueWaitAverage.TotalMilliseconds:N0} ms on average and {report.QueueWaitMax.TotalMilliseconds:N0} ms at the longest. ")
            + string.Create(inv, $"The gate width is the max_concurrent_sweeps setting, and its ceiling of {DarlingWorker.SweepGateCeiling} is tied to the store's connection pool. ")
            + string.Create(inv, $"The alert clears after an hour in which under {FleetGateQuietPercent}% of the due slots were skipped.");
        return (shortMessage, detail, string.Create(inv, $"{percent}% skipped"));
    }

    /* ---------------- web dashboard and MCP TLS certificate expiry (#3514, #5288) ---------------- */

    /// <summary>
    /// A listener host's view of its served TLS certificate (web #3514, MCP #5288), free of X.509 types.
    /// The other fields mean something only when <paramref name="Configured"/> is true.
    /// <paramref name="RefusedNotYetValid"/> is the load-time verdict (#3517), not re-derived from the date.
    /// <paramref name="LoadRefusal"/> says why the certificate could not load (#5288). Its date fields are then blank.
    /// <paramref name="HostSettled"/> is false until the host's listener was up or the store disabled it. Until then "not configured"
    /// proves nothing, and a configured certificate is loaded but not served.
    /// </summary>
    internal sealed record WebTlsCertReport(
        bool Configured,
        DateTimeOffset NotBeforeUtc,
        DateTimeOffset NotAfterUtc,
        string Subject,
        string Thumbprint,
        bool RefusedNotYetValid,
        string? LoadRefusal = null,
        bool HostSettled = true);

    /// <summary>
    /// The isolating entry point for the web-dashboard TLS certificate expiry self-alert (#3514), the fleet-level twin of
    /// <see cref="EvaluateStaleMuteRulesAsync"/>. Wraps <see cref="ApplyWebTlsCertificateAsync"/> so a throwing pre-deliver mute
    /// check cannot escape into the collection sweep.
    /// </summary>
    public Task EvaluateWebTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        EvaluateListenerTlsCertificateAsync(TlsListener.Web, report, cancellationToken);

    /// <summary>
    /// The isolating entry point for the MCP endpoint's TLS certificate expiry self-alert (#5288), the web entry point's twin over
    /// the MCP listener's own key and metric pair.
    /// </summary>
    public Task EvaluateMcpTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        EvaluateListenerTlsCertificateAsync(TlsListener.Mcp, report, cancellationToken);

    /// <summary>The one failure-isolating wrapper behind both listeners' entry points (#5288), so the catch
    /// exists once and the two listeners cannot drift in what they swallow.</summary>
    private async Task EvaluateListenerTlsCertificateAsync(
        TlsListener listener, WebTlsCertReport report, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyListenerTlsCertificateAsync(listener, report, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the report is a parameter from the listener
               host's in-memory TLS certificate state publish (WebTlsCertificateState for the web host,
               McpTlsCertificateState for the MCP host), and a failed alert history read is caught and
               counted where it is made. Two literal
               messages in ONE catch rather than a templated one: the failed-read census reads this catch's
               text, and the web line's formatted message stays byte-identical to what it has always logged.
               The exception rides with each call, so the file log appends " | Type: Message" to that line, and
               the console log also shows the stack. */
            if (listener == TlsListener.Mcp)
            {
                _logger?.LogError(ex, "MCP TLS certificate self-alert failed: {Message}", ex.Message);
            }
            else
            {
                _logger?.LogError(ex, "Web TLS certificate self-alert failed: {Message}", ex.Message);
            }
        }
    }

    /// <summary>The web dashboard's TLS certificate expiry edge (#3514): <see cref="ApplyListenerTlsCertificateAsync"/>
    /// for <see cref="TlsListener.Web"/>. Kept under its original name because every web pin calls it.</summary>
    internal Task ApplyWebTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        ApplyListenerTlsCertificateAsync(TlsListener.Web, report, cancellationToken);

    /// <summary>The MCP endpoint's TLS certificate expiry edge (#5288): <see cref="ApplyListenerTlsCertificateAsync"/>
    /// for <see cref="TlsListener.Mcp"/>. Internal so it pins directly with a recording deliverer and a
    /// controllable clock, like the web twin.</summary>
    internal Task ApplyMcpTlsCertificateAsync(WebTlsCertReport report, CancellationToken cancellationToken) =>
        ApplyListenerTlsCertificateAsync(TlsListener.Mcp, report, cancellationToken);

    /// <summary>
    /// Edge-applies the TLS certificate expiry alert for the web (#3514, <c>webtlscert</c>) or MCP listener (#5288,
    /// <c>mcptlscert</c>). <see cref="TlsListenerDescriptor"/> supplies key, metrics and wording, so a shared certificate
    /// fires twice.
    /// <para>The certificate loads once at start, so this re-reads its expiry each sweep: WARNING inside
    /// <see cref="WebTlsCertWarnWindow"/>, CRITICAL once lapsed.</para>
    /// <para>Not-yet-valid (#3517) fires CRITICAL on the host's verdict, not the date: the listener stays loopback-only
    /// until restart.</para>
    /// <para>Load refusal (#5288) is reported, not cleared, since cleared reads healthy and would resolve a standing alert.
    /// It fires on its own re-state stamp and ignores the blank dates.</para>
    /// <para>Re-states per <see cref="WebTlsCertRefire"/>. Resolves when renewed or <c>Configured=false</c>. The interval and the
    /// resolution hold over a restart, read from the alert history. The history does not say which arm fired, so it restores
    /// only the family's stamp and a load refusal is announced again by each start. A row below Critical does not hold back
    /// the first Critical of a refused certificate. Gated on alerts.</para>
    /// </summary>
    internal async Task ApplyListenerTlsCertificateAsync(
        TlsListener listener, WebTlsCertReport report, CancellationToken cancellationToken)
    {
        if (report is null || !_settings.AlertsEnabled)
        {
            return;
        }

        var tls = DescribeTlsListener(listener);
        var now = _utcNow();

        /* The host's verdict, not the clock's: see the method summary. Meaningful only when configured. */
        var refusedNotYetValid = report.Configured && report.RefusedNotYetValid;

        /* The host's other verdict (#5288): the certificate could not be loaded, so there is no date to read. */
        var loadRefusal = report.Configured ? report.LoadRefusal : null;
        var loadRefused = loadRefusal is not null;

        /* Healthy is either "no certificate to watch" or "being served, with more than the warning window
           still to run". The subtraction is DateTime-on-DateTime so it is a pure TimeSpan and never trips the
           DateTimeOffset(...) Kind guard on a test-injected clock. A load refusal is neither. */
        var healthy =
            !report.Configured
            || (!loadRefused && !refusedNotYetValid && report.NotAfterUtc.UtcDateTime - now > WebTlsCertWarnWindow);

        if (healthy)
        {
            if ((report.HostSettled || (_activeListenerTlsCert.ContainsKey(tls.Key) && !_listenerTlsCertFromHistory.ContainsKey(tls.Key)))
                && SawStateClear(tls.ExpiryMetric, tls.Key)
                && await EpisodeEndedAsync(_activeListenerTlsCert, tls.Key, tls.ExpiryMetric, StoreKey(tls.Key), cancellationToken))
            {
                _lastListenerTlsCertAlert.TryRemove(tls.Key, out _);
                _lastListenerTlsCertAlert.TryRemove(tls.Key + LoadRefusalStampSuffix, out _);
                _listenerTlsCertFromHistory.TryRemove(tls.Key, out _);
                /* The configured-and-healthy line names BOTH facts the family alerts on — served, and outside
                   the window — because the active alert it clears may have been either arm (#3517): a
                   dashboard toggled off and on within one supervisor tick re-publishes a now-usable
                   certificate before the sweep ever sees the null, so this is the line a cured
                   not-yet-valid refusal resolves with too. */
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(tls.Key), _storeLabel, tls.ExpiryMetric, tls.RenewedMetric,
                    report.Configured
                        ? $"The {tls.Surface}'s TLS certificate is being served and is outside the expiry window"
                        : $"The {tls.Surface} is no longer serving a TLS certificate to watch"), cancellationToken);
            }

            return;
        }

        /* No dates exist for a load refusal, and a blank NotAfter would read as expired: never derive it there. */
        var expired = !loadRefused && report.NotAfterUtc.UtcDateTime <= now;

        _activeListenerTlsCert[tls.Key] = true;
        var standing = await SeedStandingStateAsync(
            _lastListenerTlsCertAlert, tls.Key, tls.Key, StoreKey(tls.Key), tls.ExpiryMetric, cancellationToken);
        if (standing is not null)
        {
            _listenerTlsCertFromHistory[tls.Key] = true;
        }

        if (standing is not null && (expired || refusedNotYetValid)
            && AlertContextSerializer.TryReadSeverity(standing.ContextJson) != AlertSeverityLevel.Critical)
        {
            _lastListenerTlsCertAlert.TryRemove(tls.Key, out _);
        }

        /* A load refusal keeps its own stamp beside the family's: a standing in-window warning (or a refusal the
           host made earlier) must not hold back the first Critical about a certificate that has just failed to
           load, and the refusal then re-states on its own daily interval like every other arm. */
        var stampKey = loadRefused ? tls.Key + LoadRefusalStampSuffix : tls.Key;

        /* Standing condition: fire on entry, re-state only per WebTlsCertRefire while it holds — its OWN
           interval rather than the shared cooldown, for the StaleMuteRefire reason (a fixed date measured
           against the clock, identical every sweep). */
        if (LastFiredStamp.TryGet(_lastListenerTlsCertAlert, stampKey, now, out var lastFired)
            && now - lastFired < WebTlsCertRefire)
        {
            return;
        }

        _lastListenerTlsCertAlert[stampKey] = now;

        var (shortMessage, detail, currentValue) =
            RenderListenerTlsCert(tls, report, now, expired, refusedNotYetValid, loadRefusal);

        var delivery = await FireAsync(
            StoreKey(tls.Key), _storeLabel, tls.ExpiryMetric,
            currentValue: currentValue,
            /* The refusal arms have no window to name — the bar they failed is "loads" and "valid now". */
            thresholdValue: loadRefused
                ? "loads at service start"
                : refusedNotYetValid && !expired
                    ? "valid at service start"
                    : $"{Hosting.DarlingWebTls.ExpiryWarningDays} days",
            detail: detail,
            /* Critical for EVERY refusal: expired, not-yet-valid and cannot-load leave the LAN listener equally
               unreachable. */
            severity: expired || refusedNotYetValid || loadRefused ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
            shortMessage: shortMessage,
            /* State-only: an expiry is a date, not a quantity — see WebTlsCertExpiryMetric. */
            numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
            cancellationToken);
        AfterSelfFire(tls.ExpiryMetric, _lastListenerTlsCertAlert, stampKey, now, WebTlsCertRefire, delivery);
    }
}
