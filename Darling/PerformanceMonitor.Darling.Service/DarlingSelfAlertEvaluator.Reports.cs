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
/// The daily health report and the collection history audit (#12489).
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /* ------------------------- #7041: the scheduled Daily Health Report ------------------------- */

    /// <summary>
    /// Metric name of the Daily Health Report (#7041). A webhook automation key (family <c>reports</c>, declared INFO): keep it
    /// stable. A route or mute rule keyed on it chooses the channels and recipients, or silences the report.
    /// </summary>
    internal const string DailyHealthReportMetric = "Daily Health Report";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the <see cref="DiskKey"/> shape).</summary>
    private const string DailyHealthReportKey = "dailyhealthreport";

    /// <summary>When the report was last known DELIVERED, a cache of the stamp (the <see cref="_lastSweepRollup"/> idiom).</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastDailyReport = new();

    /// <summary>
    /// How long after a failed build or a failed send the next attempt waits. The check rides the 15-second sweep, and a build reads the
    /// store for every server, so a store that cannot answer must not be asked again every tick.
    /// </summary>
    internal static readonly TimeSpan DailyReportRetryDelay = TimeSpan.FromMinutes(5);

    private DateTime _nextDailyReportAttemptUtc = DateTime.MinValue;

    /// <summary>The longest <c>Text</c> a chat or webhook post carries. Teams rejects a card near 28 KB, so a long fleet's text is cut at a line and points at the email and the web page.</summary>
    internal const int DailyReportMaxTextLength = 10_000;

    /// <summary>Where the report is built from. Null (a test harness, or a build with no builder) means the report is never sent.</summary>
    internal IDailyHealthReportSource? DailyReportSource { get; set; }

    /// <summary>The report's settings, read live so a store edit takes effect on the next check. Null means off.</summary>
    internal Func<DailyHealthReportSchedule>? DailyReportSchedule { get; set; }

    /// <summary>
    /// The scheduled send (#7041), on every sweep tick: the due check is the only cost until a report is due. Due at or after
    /// <c>send_at</c> local time in the report's zone, so a service down at <c>send_at</c> sends when back the same local day. One per
    /// local day, by the delivered-today stamp (<see cref="PgSelfAlertDeliveryStampStore.DailyHealthReportStateKey"/>). A failed
    /// delivery stamps nothing and retries that day after <see cref="DailyReportRetryDelay"/>. Never backfills a missed day. An
    /// unanswerable stamp read falls back to process memory, which re-sends once after a restart (the rollup's fail-open rule).
    /// </summary>
    public async Task EvaluateDailyHealthReportAsync(CancellationToken cancellationToken)
    {
        var source = DailyReportSource;
        if (DailyReportSchedule?.Invoke() is not { Enabled: true } schedule || source is null || !_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        if (!schedule.IsDue(now) || now < _nextDailyReportAttemptUtc)
        {
            return;
        }

        if (await DailyReportDeliveredTodayAsync(schedule, now, cancellationToken))
        {
            return;
        }

        DailyHealthReportRendered report;
        var buildClock = Stopwatch.StartNew();
        try
        {
            report = await source.BuildAsync(schedule.MostRecentSendAtUtc(now), cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed build consumes nothing: the next attempt is DailyReportRetryDelay away, the same day. */
            _nextDailyReportAttemptUtc = now + DailyReportRetryDelay;
            _logger?.LogWarning(ex, "Daily health report build failed after {ElapsedMs} ms; trying again in {Delay}", buildClock.ElapsedMilliseconds, DailyReportRetryDelay);
            _readFailures?.RecordReadFailure(null, "daily-health-report self-alert", buildClock.ElapsedMilliseconds);
            return;
        }

        var delivery = await DeliverDailyHealthReportAsync(report, schedule.Title, cancellationToken);
        await RecordDailyReportDeliveredAsync(delivery, now, cancellationToken);
    }

    /// <summary>
    /// Sends one built report through the alert pipeline: <see cref="DailyHealthReportMetric"/> at the declared INFO tier, so
    /// routes choose the channels and recipients and a mute rule mutes it. Email carries the report's HTML page and subject, the
    /// others its text. Leaves the delivered-today stamp alone, so <c>send_daily_health_report_now</c> shares this without
    /// touching the day's scheduled report.
    /// </summary>
    internal Task<AlertDelivery?> DeliverDailyHealthReportAsync(
        DailyHealthReportRendered report, string title, CancellationToken cancellationToken) =>
        FireAsync(
            StoreKey(DailyHealthReportKey), _storeLabel, DailyHealthReportMetric,
            currentValue: report.ServerCount.ToString(CultureInfo.InvariantCulture),
            thresholdValue: "no threshold (report)",
            detail: CapDailyReportText(report.Text),
            severity: null,
            shortMessage: report.Subject,
            numericCurrentValue: report.ServerCount,
            numericThresholdValue: 0,
            cancellationToken,
            /* A once-a-day document has no repeat to throttle: the per-(server, metric) delivery cooldown would otherwise mute the
               scheduled send for 15 minutes after a manual one and the day's report would never go out (#7041). */
            context: new AlertContext { EmailHtmlBody = report.Html, EmailSubject = report.Subject, EscalationBypassesCooldown = true },
            scheduledReport: true,
            displayName: title);

    /// <summary>
    /// The manual send (#7041, <c>send_daily_health_report_now</c>): builds the report for the period that ended at the most
    /// recent <c>send_at</c> and sends it through <see cref="DeliverDailyHealthReportAsync"/>. Never reads or writes the stamp or
    /// the retry delay. Works while the report is off, refused while the alert master switch is off. A build failure
    /// propagates to the tool.
    /// </summary>
    internal async Task<Mcp.DailyHealthReportSendResult> SendDailyHealthReportNowAsync(CancellationToken cancellationToken)
    {
        var source = DailyReportSource;
        if (source is null || DailyReportSchedule is not { } scheduleSource)
        {
            return Mcp.DailyHealthReportSendResult.Refused("not_available", "This service has no Daily Health Report builder.");
        }

        if (!_settings.AlertsEnabled)
        {
            return Mcp.DailyHealthReportSendResult.Refused("alerts_disabled", "The alert master switch is off, so no alert is delivered.");
        }

        var schedule = scheduleSource();
        var periodEnd = schedule.MostRecentSendAtUtc(_utcNow());
        var report = await source.BuildAsync(periodEnd, cancellationToken);
        var delivery = await DeliverDailyHealthReportAsync(report, schedule.Title, cancellationToken);
        return new Mcp.DailyHealthReportSendResult(true, null, null, periodEnd, report.ServerCount, delivery?.Channel ?? "unreported");
    }

    /// <summary>Cuts the report text at a line break under <see cref="DailyReportMaxTextLength"/> and says where the rest is.</summary>
    internal static string CapDailyReportText(string text)
    {
        if (text.Length <= DailyReportMaxTextLength)
        {
            return text;
        }

        var cut = text.LastIndexOf('\n', DailyReportMaxTextLength - 1);
        if (cut < DailyReportMaxTextLength / 2)
        {
            /* A hard cut lands on a whole text element: a split surrogate pair reaches the chat as U+FFFD (#3625). */
            cut = McpHelpers.TextElementCutLength(text, DailyReportMaxTextLength);
        }

        return text[..cut].TrimEnd() + "\n(Shortened for chat. The email and the web page carry the full report.)";
    }

    /// <summary>
    /// Whether a report was already delivered on today's local date: process memory first, the stamp when memory cannot answer. A stamp
    /// that cannot be read leaves the answer as "not delivered" (fail open, counted once), the rollup's rule.
    /// </summary>
    private async Task<bool> DailyReportDeliveredTodayAsync(DailyHealthReportSchedule schedule, DateTime now, CancellationToken cancellationToken)
    {
        if (!_lastDailyReport.TryGetValue(DailyHealthReportKey, out var known))
        {
            known = NoDeliveryKnown;
            if (_deliveryStamps is not null)
            {
                var stampClock = Stopwatch.StartNew();
                try
                {
                    known = await _deliveryStamps.GetDeliveredAtUtcAsync(
                        PgSelfAlertDeliveryStampStore.DailyHealthReportStateKey, cancellationToken) ?? NoDeliveryKnown;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning(ex,
                        "Daily health report delivery stamp could not be read after {ElapsedMs} ms; gating on process memory from here, which re-sends once per restart until the store answers",
                        stampClock.ElapsedMilliseconds);
                    _readFailures?.RecordReadFailure(null, "daily-health-report delivery-stamp self-alert", stampClock.ElapsedMilliseconds);
                }
            }

            _lastDailyReport[DailyHealthReportKey] = known;
        }

        return known != NoDeliveryKnown && schedule.LocalDate(known) == schedule.LocalDate(now);
    }

    /// <summary>
    /// Stamps a delivery (memory, then store) unless nothing reached a reader: every channel failed, was throttled by the
    /// delivery cooldown or was folded onto another delivery, in which case the next attempt retries after
    /// <see cref="DailyReportRetryDelay"/>. A muted or unconfigured send is still the day's delivery.
    /// </summary>
    private async Task RecordDailyReportDeliveredAsync(AlertDelivery? delivery, DateTime now, CancellationToken cancellationToken)
    {
        if (delivery is { Channel: AlertDelivery.ChannelFailed or AlertDelivery.ChannelThrottled or AlertDelivery.ChannelFolded })
        {
            _nextDailyReportAttemptUtc = now + DailyReportRetryDelay;
            LogDocumentDeliveryFailure("daily health report", delivery.SendError ?? $"not delivered ({delivery.Channel})", now);
            return;
        }

        LogDocumentDeliveryRecovered("daily health report");
        _lastDailyReport[DailyHealthReportKey] = now;
        if (_deliveryStamps is null)
        {
            return;
        }

        try
        {
            await _deliveryStamps.RecordDeliveredAtUtcAsync(PgSelfAlertDeliveryStampStore.DailyHealthReportStateKey, now, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: a stamp WRITE, not a condition read. */
            _logger?.LogWarning(ex,
                "The daily health report went out but its stamp could not be persisted; process memory gates it until the next restart, which will re-send it");
        }
    }

    /* ------------------------- #5450: the daily retained-history audit ------------------------- */

    /// <summary>
    /// The alert metric name for the daily retained-history audit (#5450, proposal 3). A WEBHOOK AUTOMATION KEY
    /// like its siblings, so it is a const and must stay stable across releases.
    /// </summary>
    internal const string CollectionGapsInHistoryMetric = "Collection Gaps In History";

    /// <summary>Fleet-level key, non-numeric so it never collides with a real server_id (the DiskKey shape).</summary>
    private const string CollectionHistoryAuditKey = "collectionhistoryaudit";

    /// <summary>The audit's day grid: one slot a day, at <see cref="CollectionHistoryAudit.DueTimeOfDay"/>.</summary>
    internal static readonly TimeSpan HistoryAuditInterval = TimeSpan.FromDays(1);

    /// <summary>The slot of the latest audit pass, the <see cref="_lastSweepRollup"/> idiom: a cache of the stamp.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastHistoryAudit = new();

    /// <summary>Reads one rollup's hour buckets between the bounds; null when the relation does not exist.</summary>
    internal delegate Task<IReadOnlyList<CollectionHistoryAudit.HourBucket>?> HistoryRollupReader(
        CollectionHistoryAudit.Rollup rollup, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken);

    /// <summary>Reads how many servers were quiet in each hour between the bounds: the collector ran and stored nothing.</summary>
    internal delegate Task<IReadOnlyDictionary<DateTime, int>> HistoryQuietReader(
        string collectorName, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken);

    /// <summary>
    /// FLEET-level (#5450): the daily retained-history audit. Once per UTC day, on the first pass at or after 03:00Z, compares each
    /// source's per-hour counts for the previous UTC day with the seven before, and raises at most one "Collection Gaps In History"
    /// Warning naming the flagged hour ranges. It catches outages the service was not alive for and degraded collection whose rows
    /// still arrive. Sources and tests are on <see cref="CollectionHistoryAudit"/>.
    /// <para>Once a day across restarts: the <see cref="DocumentDeliveredInsideIntervalAsync"/> gate over the stamp store, slot pinned
    /// to 03:00Z. A quiet day and a delivered one both stamp. A delivery reported failed does not, so the next tick retries.</para>
    /// <para>A source whose read failed (logged, counted in the read-failure census), or with no bucket at or after the audited day's
    /// 23:00, is retried on later ticks, and nothing is raised or stamped until all are read or absent. At the next day's 03:00Z slot
    /// the audit gives up on it with one warning and raises what it has, naming each unread source. A source read but never ready
    /// keeps its flagged hours (no rows counts as 0), marked not complete. A give-up with nothing flagged raises nothing. Held state
    /// is process memory, so a restart starts the day over.</para>
    /// <para>One alert per audited day: the day is in the delivery key because the cooldown falls back to (server key, metric) for a
    /// self-alert, which would throttle day D+1's alert after day D's give-up in the same tick (#5461).</para>
    /// <para>Only the previous UTC day is audited. Collection Gap At Start reports a down window on restart.</para>
    /// </summary>
    public async Task EvaluateCollectionHistoryAuditAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        /* #10227: a store at the legacy Query Store hourly's freeze point does not audit it, and neither does a store that could not be measured. */
        var rollups = CollectionHistoryAudit.RollupsFor(
            await CollectionHistoryAudit.ReadLegacyQueryStoreHourlyFreezeAsync(postgres, cancellationToken));

        await ApplyCollectionHistoryAuditAsync(
            (rollup, from, to, token) => CollectionHistoryAudit.ReadAsync(postgres, rollup, from, to, token),
            (collector, from, to, token) => CollectionHistoryAudit.ReadQuietServersAsync(postgres, collector, from, to, token),
            rollups, cancellationToken);
    }

    /// <summary>One audit day's held state: the sources read so far and the findings of the ones that flagged.</summary>
    private sealed class HistoryAuditDay
    {
        public HistoryAuditDay(DateTime day) => Day = day;

        public DateTime Day { get; }

        public HashSet<string> Done { get; } = new(StringComparer.Ordinal);

        public Dictionary<string, IReadOnlyList<CollectionHistoryAudit.FlaggedRange>> Findings { get; } = new(StringComparer.Ordinal);

        /// <summary>The ranges of a source that was read but not ready, from its latest read: raised only if the
        /// audit gives up on it (H1 of the #5461 round 2 review).</summary>
        public Dictionary<string, IReadOnlyList<CollectionHistoryAudit.FlaggedRange>> Unsettled { get; } = new(StringComparer.Ordinal);
    }

    /// <summary>The day being retried: set while a source of the audited day is unread, null otherwise.</summary>
    private HistoryAuditDay? _historyAuditDay;

    /// <summary>
    /// The audit with its reads handed in, so the gate, the one-alert rule and the failure isolation are
    /// unit-testable with a controllable clock and fixture buckets.
    /// </summary>
    internal async Task ApplyCollectionHistoryAuditAsync(
        HistoryRollupReader read, HistoryQuietReader readQuiet, IReadOnlyList<CollectionHistoryAudit.Rollup> rollups,
        CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        /* A day with unread sources is retried until the next day's slot, then given up on. */
        var held = _historyAuditDay;
        if (held is not null && now >= held.Day.AddDays(2) + CollectionHistoryAudit.DueTimeOfDay)
        {
            await GiveUpOnHistoryAuditDayAsync(held, rollups, cancellationToken);
            held = null;
            _historyAuditDay = null;
        }

        if (held is null)
        {
            if (now.TimeOfDay < CollectionHistoryAudit.DueTimeOfDay)
            {
                return;
            }

            if (await DocumentDeliveredInsideIntervalAsync(
                    _lastHistoryAudit, CollectionHistoryAuditKey, PgSelfAlertDeliveryStampStore.HistoryAuditStateKey,
                    HistoryAuditInterval, now, "collection-history audit", cancellationToken))
            {
                return;
            }

            /* Nothing known (no stamp, or none readable) anchors the slot grid on 03:00Z of today instead of on this
               instant, so the next day's audit is due at 03:00Z and not a day after whenever this one happened to run. */
            if (!_lastHistoryAudit.TryGetValue(CollectionHistoryAuditKey, out var known) || known == NoDeliveryKnown)
            {
                _lastHistoryAudit[CollectionHistoryAuditKey] =
                    now.Date + CollectionHistoryAudit.DueTimeOfDay - HistoryAuditInterval;
            }

            held = new HistoryAuditDay(now.Date.AddDays(-1));
            _historyAuditDay = held;
        }

        var auditDay = held.Day;
        var from = CollectionHistoryAudit.ReadFrom(auditDay);
        var to = CollectionHistoryAudit.ReadTo(auditDay, now);

        foreach (var rollup in rollups)
        {
            if (held.Done.Contains(rollup.Relation))
            {
                continue;
            }

            IReadOnlyList<CollectionHistoryAudit.HourBucket>? buckets;
            var readClock = Stopwatch.StartNew();
            try
            {
                buckets = await read(rollup, from, to, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                /* One warning, one count, and on to the next source; this one is retried on a later tick. */
                _logger?.LogWarning(ex,
                    "Collection-history audit could not read {Rollup} after {ElapsedMs} ms; it is retried on a later tick",
                    rollup.Relation, readClock.ElapsedMilliseconds);
                _readFailures?.RecordReadFailure(null, "collection-history audit read", readClock.ElapsedMilliseconds);
                continue;
            }

            if (buckets is null)
            {
                held.Done.Add(rollup.Relation);
                continue;
            }

            var ranges = CollectionHistoryAudit.Analyze(auditDay, buckets);
            if (ranges is null)
            {
                held.Done.Add(rollup.Relation);
                continue;
            }

            /* A server that ran nothing in an hour has no row in a workload rollup, so flagged hours are judged again with
               the servers whose collector ran and stored nothing. */
            if (ranges.Count > 0 && rollup.CollectorName is { } collector)
            {
                var quietClock = Stopwatch.StartNew();
                try
                {
                    var quiet = await readQuiet(collector, auditDay, auditDay.AddDays(1), cancellationToken);
                    ranges = CollectionHistoryAudit.Analyze(auditDay, buckets, quiet) ?? ranges;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    held.Unsettled[rollup.Relation] = ranges;
                    _logger?.LogWarning(ex,
                        "Collection-history audit could not read the quiet hours of {Collector} for {Rollup} after {ElapsedMs} ms; it is retried on a later tick",
                        collector, rollup.Relation, quietClock.ElapsedMilliseconds);
                    _readFailures?.RecordReadFailure(null, "collection-history audit quiet hours read", quietClock.ElapsedMilliseconds);
                    continue;
                }
            }

            if (!CollectionHistoryAudit.IsSettled(auditDay, buckets))
            {
                /* Not ready: no bucket at or after the day's 23:00 bucket yet. Like a failed read, but its ranges are
                   kept: if the audit gives up on it they reach the alert (H1 of the #5461 round 2 review). */
                held.Unsettled[rollup.Relation] = ranges;
                _logger?.LogInformation(
                    "Collection-history audit: {Rollup} has no bucket at or after {Hour:u} yet; it is retried on a later tick",
                    rollup.Relation, auditDay.AddHours(23));
                continue;
            }

            held.Done.Add(rollup.Relation);
            held.Unsettled.Remove(rollup.Relation);
            if (ranges.Count > 0)
            {
                held.Findings[rollup.Relation] = ranges;
            }
        }

        if (rollups.Any(r => !held.Done.Contains(r.Relation)))
        {
            return;
        }

        AlertDelivery? delivery = null;
        var alert = HistoryAuditAlert(held, rollups, Array.Empty<CollectionHistoryAudit.Rollup>());
        if (alert is not null)
        {
            delivery = await FireAsync(
                StoreKey(HistoryAuditDayKey(held.Day)), _storeLabel, CollectionGapsInHistoryMetric,
                alert.ValueText, "half of usual",
                detail: alert.Detail,
                severity: AlertSeverityLevel.Warning,
                shortMessage: alert.ShortMessage,
                numericCurrentValue: alert.Hours, numericThresholdValue: 0,
                cancellationToken);
        }

        _historyAuditDay = null;
        await RecordDocumentDeliveredAsync(
            _lastHistoryAudit, CollectionHistoryAuditKey, PgSelfAlertDeliveryStampStore.HistoryAuditStateKey,
            delivery, HistoryAuditInterval, now, "collection-history audit", cancellationToken);
    }

    /// <summary>
    /// The retries ran out at the next day's slot: one warning naming each source never read, and the one alert for whatever was
    /// read, naming the unread sources. The send keeps no answer and is not retried, because the day is given up on.
    /// </summary>
    private async Task GiveUpOnHistoryAuditDayAsync(
        HistoryAuditDay held, IReadOnlyList<CollectionHistoryAudit.Rollup> rollups, CancellationToken cancellationToken)
    {
        var unread = rollups.Where(r => !held.Done.Contains(r.Relation)).ToArray();
        _logger?.LogWarning(
            "Collection-history audit gave up on {Rollups} for {Day:yyyy-MM-dd}: they could not be read, or had not caught up, by the next day's slot",
            string.Join(", ", unread.Select(r => r.Relation)), held.Day);

        /* The master switch, consulted here as the sibling applies do (#3464): the caller gated at its top, but this
           member fires on its own and the switch can go off between that check and here. Off: the warning above is
           logged, nothing is raised, and the caller still clears the held day so it is not given up on again. */
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var alert = HistoryAuditAlert(held, rollups, unread);
        if (alert is null)
        {
            return;
        }

        await FireAsync(
            StoreKey(HistoryAuditDayKey(held.Day)), _storeLabel, CollectionGapsInHistoryMetric,
            alert.ValueText, "half of usual",
            detail: alert.Detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: alert.ShortMessage,
            numericCurrentValue: alert.Hours, numericThresholdValue: 0,
            cancellationToken);
    }

    /// <summary>
    /// Family key of one audited day's alert, qualified by <see cref="StoreKey"/> at the fire site (#5461). Non-numeric, so it
    /// never parses as a server_id. A self-alert has no incidents, so the cooldown key is this plus the metric and two days are
    /// two keys.
    /// </summary>
    private static string HistoryAuditDayKey(DateTime auditDay) =>
        CollectionHistoryAuditKey + ":" + auditDay.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    /// <summary>The audit alert's pieces, shared by the day's one alert and the give-up alert.</summary>
    private sealed record HistoryAuditAlertText(int Hours, string ValueText, string Detail, string ShortMessage);

    /// <summary>Null when no source flagged an hour: nothing to raise.</summary>
    private static HistoryAuditAlertText? HistoryAuditAlert(
        HistoryAuditDay held, IReadOnlyList<CollectionHistoryAudit.Rollup> rollups,
        IReadOnlyList<CollectionHistoryAudit.Rollup> unread)
    {
        /* A source given up on that was read but never ready contributes what it flagged, marked as not complete. */
        var incomplete = unread
            .Where(r => held.Unsettled.TryGetValue(r.Relation, out var ranges) && ranges.Count > 0)
            .Select(r => r.Relation)
            .ToHashSet(StringComparer.Ordinal);
        var findings = rollups
            .Where(r => held.Findings.ContainsKey(r.Relation) || incomplete.Contains(r.Relation))
            .Select(r => (Rollup: r, Ranges: held.Findings.TryGetValue(r.Relation, out var done) ? done : held.Unsettled[r.Relation]))
            .ToList();
        if (findings.Count == 0)
        {
            return null;
        }

        var hours = CollectionHistoryAudit.FlaggedHours(findings);
        return new HistoryAuditAlertText(
            hours,
            string.Create(CultureInfo.InvariantCulture, $"{hours} {(hours == 1 ? "hour" : "hours")}"),
            CollectionHistoryAudit.Render(held.Day, findings, unread, incomplete),
            string.Create(CultureInfo.InvariantCulture,
                $"{hours} thin {(hours == 1 ? "hour" : "hours")} in retained history on {held.Day:yyyy-MM-dd}"));
    }
}
