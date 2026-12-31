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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

public sealed partial class AlertEngine
{
    /* ---------------- CPU (Lite AlertEngine.cs:62-114) ---------------- */

    /// <summary>
    /// Consecutive breaching CPU samples required before High CPU is an incident (#3282). The first bar above the excursion
    /// lengths #3282 measured. A constant, not a setting, following <c>PostgresAlertEvaluator</c>: a knob needs a column, a
    /// migration, a settings member and MCP plumbing (#3314).
    /// </summary>
    public const int CpuBreachSamples = 3;

    /// <summary>
    /// Consecutive clearing CPU samples required to resolve an open High CPU incident (#3282). Fewer than
    /// <see cref="CpuBreachSamples"/>: an early resolve announces a recovery the next sample contradicts, a late one only
    /// leaves a stale incident open.
    /// </summary>
    public const int CpuClearSamples = 2;

    /// <summary>
    /// Consecutive breaching samples that open a SQL Server High CPU incident (#7085). <see cref="CpuBreachSamples"/> keeps 3
    /// for the PostgreSQL gate.
    /// </summary>
    public const int SqlCpuBreachSamples = 5;

    /// <summary>
    /// Consecutive samples with capacity at or over the bar and instance CPU under it that open a "Capacity at ceiling"
    /// incident on a serverless PostgreSQL target (#9501). Clears after <see cref="CpuClearSamples"/>.
    /// </summary>
    public const int PgCapacityCeilingSamples = 5;

    /// <summary>The (server, metric) key the "Capacity at ceiling" gate is persisted under, the same string the mute context and the
    /// history row use (#9501).</summary>
    public const string PgCapacityCeilingMetric = AlertFamily.CapacityAtCeilingMetric;

    /// <summary>
    /// The (server, metric) key the CPU gate's state is persisted under, the same string the mute context, the history row and
    /// the resolve use.
    /// </summary>
    public const string CpuPersistenceMetric = OpenEngineAlerts.HighCpuMetric;

    /// <summary>
    /// #7085: the watermark row holding when the open High CPU incident began, as whole minutes since the Unix epoch. The
    /// restart seed counts only delivered rows of the open incident, not an older one that closed without a clear row.
    /// </summary>
    public const string CpuIncidentOpenedMetric = "High CPU incident opened";

    private async Task CheckCpuAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId,
        DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        /* Mode selection INSIDE the engine — ServerSummaryItem.CpuPercentForAlert semantics
           (Lite LocalDataService.Overview.cs:143-144): Total → TotalCpuPercent ?? CpuPercent;
           SqlOnly → CpuPercent. Applied per observation (CpuValueFor). */
        string cpuMetricLabel = _settings.CpuAlertMode == CpuAlertMode.TotalServer ? "Total CPU" : "SQL CPU"; /* :64 */

        if (!_settings.CpuEnabled)
        {
            /* The disabled case is not an observation and never was: flipping the feature off is not the
               CPU recovering, so the gate is left exactly as it stands and no resolve is announced (the
               pre-#3282 code reached the same outcome through its own _settings.CpuEnabled guard on the
               resolve arm). Re-enabling resumes from the streak that was there. */
            return;
        }

        /* The observation is the ring-buffer SAMPLE, identified by snapshot.CpuSampleTimeUtc: the sweep runs
           on s_alertSweepInterval (30 s) while that sample advances about once a minute, so without the
           instant the SAME sample would advance the streak on consecutive sweeps and CpuBreachSamples would
           be reached inside 90 seconds — shorter than every excursion #3282 measured, i.e. the defect intact
           behind a gate that looked like it fixed it. The fresh-sample rule, the null-instant fallback and
           the skip-a-write-when-nothing-moved rule live in ObservePersistenceAsync since #3653 (A5) put a
           second arm behind the same gate. The instant is the row's UTC twin where the store has one and the
           target's local stamp before V134 (#3744); the gate compares it for EQUALITY, so which clock stamped
           it is not a gate input — see ObservePersistenceAsync for why order was the wrong test. */
        /* #7295: without the saved CPU persistence record this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, CpuSeedStep))
        {
            return;
        }

        int cpuThreshold = Threshold(AlertThresholdKey.CpuThresholdPercent, key);
        var observations = SelectCpuObservations(snapshot, key, now);
        var events = new List<(bool IsFire, double Value, DateTime? ReadingUtc)>();
        foreach (var obs in observations)
        {
            var sampleValue = CpuValueFor(obs);
            if (!sampleValue.HasValue)
            {
                /* NO-DATA FREEZES THE GATE — never a breach, never a clear. The pre-#3282 code fell through to
                   its resolve arm here, so a CPU sample that simply went missing announced a recovery nobody
                   measured, rendered "<server>: Total CPU back to %" because the value it interpolated was
                   null. Freezing is the same call CustomAlertEvaluator makes on a null scalar, and the same
                   reason every per-check catch in this class logs and skips: resolving on absent evidence
                   fabricates a recovery exactly as firing on it fabricates an alert. */
                continue;
            }

            bool breaching = sampleValue.Value >= cpuThreshold;      /* :65-67 */

            /* #7085: the incident clears on TIME under the bar, not a sample count. The gate is handed an unreachable clear bar
               until the run of clear samples has lasted SqlCpuClearHold by the samples' own instants, then a bar of one so
               that sample resolves. A breaching sample ends the run; a sample with no value never reaches here. */
            int clearBar = int.MaxValue;
            if (breaching)
            {
                _cpuClearRunStart.TryRemove(key, out _);
            }
            else if (_cpuPersistence.TryGetValue(key, out var cpuPrior) && cpuPrior.State.Firing)
            {
                /* UTC instants only: obs.Instant can be the target's LOCAL stamp on a pre-V134 row, and a difference of local stamps
                   moves with DST (a spring-forward gap shortens the hold by an hour, a fall-back lengthens it). Where the observation has
                   no UTC instant the hold runs on the sweep's own UTC clock (now) instead: it never mixes frames and no DST shift moves
                   it, and it differs from the sample-time span only by the collector's lag (about a minute). */
                var sampleAt = obs.UtcInstant ?? now;
                var runStart = _cpuClearRunStart.GetOrAdd(key, sampleAt);
                if (sampleAt - runStart >= SqlCpuClearHold)
                {
                    clearBar = 1;
                }
            }

            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _cpuPersistence, CpuPersistenceMetric, key, obs.Instant, breaching,
                SqlCpuBreachSamples, clearBar);
            if (outcome == PersistenceOutcome.Resolve)
            {
                _cpuClearRunStart.TryRemove(key, out _);
            }
            else if (outcome == PersistenceOutcome.Fire)
            {
                /* #7085: the incident begins here, paged or not. The instant is what lets a restart count only this incident's delivered
                   rows (SeedRestoredCpuIncidentAsync). Whole minutes in the watermark's int, rounded down, which is safe because the
                   previous incident's last fire row is at least the 15 minute clear hold older than this edge. */
                var openedAt = now;
                /* An incident that ended under suppression wrote no clear row, so the start-up seed can hold its tier. Its last page is
                   at least the clear hold old. */
                if (!_cpuEscalation.IsTouched(key) && _cpuEscalation.Highest(key) is { } earlier
                    && await ReadStandingAsync(key, CpuPersistenceMetric, EscalationSeed.CpuResolvedTitle, ct, countMuted: false) is { } standing
                    && standing.Fires.All(f => f.FireAtUtc <= now - SqlCpuClearHold))
                {
                    _cpuEscalation.Close(key);
                    _cpuEarlierPage[key] = earlier;
                }

                _cpuIncidentOpenedUtc[key] = openedAt;
                try
                {
                    await _stateStore.SaveEdgeTriggerWatermarkAsync(
                        key, CpuIncidentOpenedMetric, (int)Math.Floor((openedAt - DateTime.UnixEpoch).TotalMinutes));
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    /* The save sits between the gate's persisted rising edge and the queued fire, so a store write that throws here
                       would lose the opening page for good: the gate already holds Firing and never produces that edge again. Log and
                       carry on. With no stored instant a restart seeds this incident unbounded, as for a legacy one. */
                    _logger?.LogError(ex, "Could not save the High CPU incident's opening instant for {ServerKey}; the opening page still goes out, and a restart will read this incident unbounded: {Message}", key, ex.Message);
                }
            }

            if (incidentOpen && breaching)
            {
                /* Consecutive fire candidates collapse to the last one: one announcement per batch, carrying
                   the newest breaching reading. The cooldown inside FireCpuAsync still decides delivery. */
                if (events.Count > 0 && events[^1].IsFire)
                {
                    events[^1] = (true, sampleValue.Value, obs.UtcInstant);
                }
                else
                {
                    events.Add((true, sampleValue.Value, obs.UtcInstant));
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)                          /* :101 */
            {
                events.Add((false, sampleValue.Value, obs.UtcInstant));
            }
        }

        /* #7085: events go out in sample order. A resolve is only ever produced by a completed clear hold (SqlCpuClearHold of sample
           time under the bar), so a fire behind it in the same batch is a NEW incident that took SqlCpuBreachSamples breaching
           samples to open: the old incident closed (Resolved, tier closed) and the new one pages as an opening page. #5642 cancelled
           such a pair, which was right when two clear samples closed an incident; with the hold it dropped the resolve, never closed
           the tier and left the new incident inheriting the old one's. Consecutive fires already collapsed to the later one above. */
        foreach (var (isFire, eventValue, readingUtc) in events)
        {
            if (isFire)
            {
                await FireCpuAsync(key, serverName, serverId, now, alertCooldown, suppressed, eventValue, cpuMetricLabel, readingUtc, ct);
            }
            else
            {
                /* #5715: the incident is over whether or not anyone is told, so the next one starts from nothing delivered. */
                _cpuEscalation.Close(key);
                _cpuRestoredOpen.TryRemove(key, out _);
                _cpuMutedFire.TryRemove(key, out _);
                _cpuIncidentOpenedUtc.TryRemove(key, out _);
                /* The cooldown stamp belongs to the incident that just closed: a new incident in this same batch, or any time after,
                   is an opening page and must not wait out a cooldown the old incident's last page started. */
                _lastCpuAlert.TryRemove(key, out _);
                if (suppressed)
                {
                    continue;
                }

                _cpuEarlierPage.TryRemove(key, out _);

                /* The FALLING EDGE comes from the gate rather than from a single sample dropping under the
                   bar, which is the other half of #3282: the pre-gate code resolved on the first clear sample,
                   so a 93%-for-two-minutes excursion produced a fire and a resolve 147 seconds apart and an
                   operator got both before either meant anything. The gate fires this exactly once, after
                   CpuClearSamples consecutive clears. Still gated on !suppressed, exactly as before. */
                await NotifyResolutionAsync(new AlertResolution(
                    key, serverName, CpuPersistenceMetric,
                    EscalationSeed.CpuResolvedTitle,                                                 /* :110 */
                    $"{serverName}: {cpuMetricLabel} back to {eventValue:F0}%"), ct); /* :111 */
            }
        }
    }

    private double? CpuValueFor(CpuObservation obs) =>
        _settings.CpuAlertMode == CpuAlertMode.TotalServer ? (obs.Total ?? obs.Sql) : obs.Sql;

    /// <summary>The most samples one sweep feeds the CPU gate (#5642): the PostgreSQL check's bound.</summary>
    internal const int CpuSampleBatchLimit = 32;

    /// <summary>The age carrier's label on a High CPU alert (#5642): the reading the gate fired on. The
    /// percentage on the card is the last BREACHING reading of the batch, which is not always the newest sample
    /// (a clear sample can follow it in the same batch), so the line says "CPU reading", not "Newest CPU sample":
    /// the value and the instant describe one measurement.</summary>
    internal const string CpuReadingSource = "CPU reading";

    private readonly record struct CpuObservation(double? Sql, double? Total, DateTime? Instant, DateTime? UtcInstant);

    /// <summary>
    /// The observations the CPU gate sees this sweep (#5642), oldest first: each recent sample collected at or after
    /// <see cref="AlertServerSnapshot.WatchingSinceUtc"/> and newer than the persisted watermark, so a run of readings over the line
    /// fires when the last one lands, however the collector batched them. Bounded to <see cref="CpuSampleLookback"/> and
    /// <see cref="CpuSampleBatchLimit"/>, and future samples are ignored. Older backfill is never replayed, so a spike that ended
    /// before a restart does not alert. With no <c>WatchingSinceUtc</c>, or a watermark later than the newest sample (clock skew),
    /// only the latest sample is used (<see cref="ObservePersistenceAsync"/>).
    /// </summary>
    private IReadOnlyList<CpuObservation> SelectCpuObservations(AlertServerSnapshot snapshot, string key, DateTime now)
    {
        var singleUtc = snapshot.CpuSampleUtcOnly
            ?? (snapshot.RecentCpuSamples is { Count: > 0 } recentForAge ? recentForAge.Max(s => s.SampleTimeUtc) : (DateTime?)null);
        var single = new[] { new CpuObservation(snapshot.SqlCpuPercent, snapshot.TotalCpuPercent, snapshot.CpuSampleTimeUtc, singleUtc) };
        if (snapshot.RecentCpuSamples is not { Count: > 0 } recent)
        {
            return single;
        }

        /* An UNKNOWN watching-since collapses to the single newest sample (#5642), the same path a missing list
           takes: unknown is never "every sample eligible". A host that cannot say when it began watching cannot
           tell the samples collected while it watched from the backfilled history of a spike that ended before
           it started, and judging those one by one would open an incident nobody saw happen. */
        if (snapshot.WatchingSinceUtc is not { } watchingSince)
        {
            return single;
        }

        var floor = now - CpuSampleLookback;
        if (watchingSince > floor)
        {
            floor = watchingSince;
        }

        var inBounds = recent
            .Where(s => s.SampleTimeUtc <= now)
            .OrderBy(s => s.SampleTimeUtc)
            .ToList();
        if (inBounds.Count == 0)
        {
            return single;
        }

        DateTime? watermark = _cpuPersistence.TryGetValue(key, out var prior) ? prior.LastObservedSampleUtc : null;
        if (watermark.HasValue && watermark.Value > inBounds[^1].SampleTimeUtc)
        {
            return single;
        }

        var live = inBounds
            .Where(s => s.SampleTimeUtc >= floor && (!watermark.HasValue || s.SampleTimeUtc > watermark.Value))
            .TakeLast(CpuSampleBatchLimit)
            .Select(s => new CpuObservation(s.SqlCpuPercent, s.TotalCpuPercent, s.SampleTimeUtc, s.SampleTimeUtc))
            .ToList();
        return live.Count == 0 ? single : live;
    }

    /// <summary>
    /// #7085: decides from the alert history whether the High CPU incident open at restart was paged, at the first unsuppressed fire
    /// after it. The persisted Firing bit is set under suppression and after an every-channel-failed send, so it is not proof of
    /// delivery (#3633). Rows come from <see cref="IAlertHistoryStore.GetStandingAsync"/>, read like the #7068 seeds:
    /// <list type="bullet">
    /// <item>An open delivered fire: paged. Its highest tier, however old, is restored (a tierless legacy row counts as Warning), so
    /// only a rise above it pages. The one-cooldown seed (<see cref="EnsureEscalationSeededAsync"/>) misses a Warning older than the
    /// cooldown.</item>
    /// <item>No open delivered fire: nothing paged. The restart's cooldown stamp and any seeded tier are dropped and the fire is an
    /// opening page.</item>
    /// <item>No reader, or the read failed (logged and counted): unknown. The stamp stays, so the opening page comes one cooldown
    /// after the restart rather than never.</item>
    /// </list>
    /// </summary>
    private async Task SeedRestoredCpuIncidentAsync(string key, CancellationToken ct)
    {
        var standing = await ReadStandingAsync(key, CpuPersistenceMetric, EscalationSeed.CpuResolvedTitle, ct, countMuted: false);
        if (standing is null)
        {
            return;
        }

        DateTime? newestClear = null;
        foreach (var clear in standing.Clears)
        {
            if (newestClear is null || clear.AtUtc > newestClear)
            {
                newestClear = clear.AtUtc;
            }
        }

        _cpuIncidentOpenedUtc.TryGetValue(key, out var openedAt);
        AlertSeverityLevel? highest = null;
        foreach (var fire in standing.Fires)
        {
            /* Only this incident's rows: an earlier incident that ended while alerts were suppressed wrote no clear row, so its fire
               row would otherwise stand for this one. Without a stored opening instant (an incident that opened before this build)
               the read is unbounded, as it was. */
            if (!AlertHistoryEscalationSeed.IsOpen(fire.FireAtUtc, newestClear)
                || (openedAt != default && fire.FireAtUtc < openedAt))
            {
                continue;
            }

            var tier = AlertContextSerializer.TryReadSeverity(fire.ContextJson) ?? AlertSeverityLevel.Warning;
            if (highest is null || tier > highest)
            {
                highest = tier;
            }
        }

        /* This read is bounded to the incident. The start-up seed is not, so its tier never outranks this one. */
        var seeded = _cpuEscalation.Highest(key);
        _cpuEscalation.Restore(key, highest);
        if (highest is null)
        {
            if (seeded is { } earlier)
            {
                _cpuEarlierPage[key] = earlier;
            }

            _lastCpuAlert.TryRemove(key, out _);
        }
    }

    private async Task FireCpuAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed,
        double alertCpuValue, string cpuMetricLabel, DateTime? readingUtc, CancellationToken ct)
    {
        /* #7085: an incident that has already paged is held open until CPU stays under the bar for SqlCpuClearHold, so
           inside it only an escalation pages: no cooldown reminder, no page for a new run over the bar after a dip. A fire whose
           every channel failed put its tier back, so the incident has not paged yet and the cooldown path retries it. */
        if (!suppressed && _cpuRestoredOpen.TryRemove(key, out _))
        {
            /* The incident was open when this process started, and the persisted Firing bit says nothing about whether a page
               REACHED anyone (the gate advances under suppression and after an every-channel-failed send): the alert history does. */
            await SeedRestoredCpuIncidentAsync(key, ct);
        }

        /* #5715: the tier is graded BEFORE the gate (GradeCpuFire is pure) and that one value is the fire's tier, so the
           escalation test and the card cannot disagree. A Warning incident now graded Critical is delivered past the
           cooldown; the stamp below restarts it, and the context's flag lets the email and webhook cooldowns through. */
        var cpuGrade = GradeCpuFire(alertCpuValue);
        var escalation = _cpuEscalation.IsEscalation(key, cpuGrade);

        /* #7085: _cpuEscalation holds what was DELIVERED. A muted fire is not a page, so it counts for one cooldown only: while that
           cooldown lasts a rise has to beat its tier too (a mute that spans the incident writes at most one muted fire per cooldown,
           plus one per rise, as before #7085), and once it has run out the incident is judged on what was delivered, so the open
           incident pages once after the mute is lifted and holds again from there. */
        var delivered = _cpuEscalation.Highest(key);
        var held = delivered;
        if (_cpuMutedFire.TryGetValue(key, out var mutedFire))
        {
            if (now - mutedFire.At < alertCooldown)
            {
                held = held is { } deliveredTier && deliveredTier >= mutedFire.Tier ? deliveredTier : mutedFire.Tier;
            }
            else
            {
                _cpuMutedFire.TryRemove(key, out _);
            }
        }

        bool rise = held is { } heldTier && cpuGrade > heldTier;
        bool incidentPaged = delivered is not null;
        /* An escalation whose every channel failed waits out the back-dated stamp (#5715), the same backoff as any failed send. */
        bool opensGate = incidentPaged
            ? rise && EscalationOpensGate(CpuPersistenceMetric, key, rise, _lastCpuAlert, now, alertCooldown)
            : EscalationOpensGate(CpuPersistenceMetric, key, rise, _lastCpuAlert, now, alertCooldown);

        if (!suppressed && opensGate) /* :72 */
        {
            var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = CpuPersistenceMetric }; /* :74 */
            var mute = JudgeMute(muteCtx);                              /* :75 */
            _lastCpuAlert[key] = now;                                           /* :76 — stamped even when muted */
            /* Recorded before the send (the history row must not be late), put back below when every channel failed. A muted fire,
               or one held for the digest, records its tier as muted, not as delivered (nothing was sent). */
            var priorTier = delivered;
            if (mute.Silenced)
            {
                _cpuMutedFire[key] = (cpuGrade, now);
            }
            else
            {
                _cpuEscalation.Record(key, cpuGrade);
                _cpuMutedFire.TryRemove(key, out _);
            }

            /* #3495: name the active backup on the card. Everything the annotation needs was knowable
               at fire time from the same active-session surface the operator ended up reading by hand
               (get_active_queries' underlying table — the query_snapshots read the LRQ alert already
               rides), so this is one read of data the store already holds on the same sweep: no new
               collector, no new cadence. Inside the fire branch deliberately — cooldown-bounded, so a
               quiet sweep pays nothing — and taken for muted fires too, so the history row carries the
               same detail the delivered card would have.

               ANNOTATION, NEVER SUPPRESSION: the threshold compare, the persistence gate, the tiers and
               the fire above are all decided before this read exists; it can only ever ADD a line.

               Every filter is off and the exclusion list empty, on purpose: the LRQ alert's noise
               opt-outs exist to keep maintenance OFF that alert (excludeBackups drops BACKUPTHREAD/
               BACKUPIO waits), and this probe wants exactly the population those filters remove — the
               backup filtered out of the long-running alert is precisely what this line names. An
               excluded DATABASE stays visible too: the exclusion setting governs alert noise, and a
               backup of an excluded database still burns this server's CPU. Threshold 0 = every session
               in the latest fresh snapshot; the read's own 10-minute staleness floor still applies, so a
               dead collector cannot dress an old backup up as a live one. The #3653 (Q5) opt-out knob is
               passed as None for the same reason the five filters are off: an operator excludes their
               permanent background requests from the LONG-RUNNING alert, and a backup run by an excluded
               service login is still the thing burning this server's CPU.

               Log-and-degrade: a failed annotation read costs the card its maintenance line and NOTHING
               else — the alert already fired above this read in every sense that matters, and the empty
               string leaves cpuDetailText byte-identical to the pre-#3495 card. Counted on #3013's
               surface because it IS a store read the alert pass swallowed; Warning rather than Error
               because the CONDITION was evaluated correctly — only the annotation went blind. */
            string maintenanceDetail = "";
            var maintenanceClock = Stopwatch.StartNew();
            try
            {
                var activeSessions = await _readAdapter.GetLongRunningQueriesAsync(
                    key,
                    thresholdMinutes: 0,
                    maxResults: ActiveMaintenanceProbeMaxRows,
                    excludeSpServerDiagnostics: false,
                    excludeWaitFor: false,
                    excludeBackups: false,
                    excludeMiscWaits: false,
                    excludeCdc: false,
                    Array.Empty<string>(),
                    LongRunningQueryExclusions.None,
                    cancellationToken: ct);
                maintenanceDetail = AlertContextBuilders.BuildActiveMaintenanceDetail(activeSessions.Sessions);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Could not read active sessions for the High CPU card's maintenance annotation on {Server} after {ElapsedMs} ms — the alert fires without it: {Message}",
                    serverName, maintenanceClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "CPU maintenance annotation", maintenanceClock.ElapsedMilliseconds);
            }

            int cpuThreshold = Threshold(AlertThresholdKey.CpuThresholdPercent, key);
            var cpuDetailText = $"  {cpuMetricLabel}: {alertCpuValue:F0}%\n  Threshold: {cpuThreshold}%{maintenanceDetail}"; /* :89 + #3495 */

            /* :91-98 — ShortMessage = the toast body of :84 minus the server-name prefix. The numerics
               are REQUIRED, not optional (#1830): the ported no-numerics form left the history stores
               parsing "87% (Total CPU)", which fails on the parenthesized label, so every High CPU row
               stored current_value 0 in Lite AND Darling while the toast/email/webhook text stayed
               correct. alertCpuValue.HasValue is guaranteed here — the null arm above returns.

               #3653 (A8e): CPU used to pass NO context, and so no tier — every row rendered amber by
               name, a 100% fire indistinguishable from an 80% one while the card beside it was red. The
               context now exists for exactly one member: the grade (GradeCpuFire — the CPU health
               band's Critical bar). Details stay empty and DetailText stays the hand-built block above,
               byte-identical, so every channel renders what it rendered before plus the tier. Set on
               BOTH the context and the outcome for the reason the deadlock and Poison Wait sites give:
               Lite's deliverer persists only the context, Darling's folds the outcome in. */
            var cpuContext = AlertSampleAge.Stamp(
                new AlertContext
                {
                    SeverityOverride = cpuGrade,
                    EscalationBypassesCooldown = escalation || (_cpuEarlierPage.TryGetValue(key, out var earlierPage) && cpuGrade > earlierPage),
                }, CpuReadingSource, readingUtc, now);
            /* #5642: the context holds no Details, so the typed field alone would not reach a text channel; the
               hand-built text carries the age line (AlertDetailText.SampleAgeLine, appended once), and the
               channel renderers print the typed field only when the prose does not already carry it. */
            cpuDetailText = AlertDetailText.WithSampleAge(cpuDetailText, cpuContext) ?? cpuDetailText;
            var delivery = await FireAsync(new AlertOutcome(
                key, serverName, CpuPersistenceMetric,
                $"{alertCpuValue:F0}% ({cpuMetricLabel})",
                $"{cpuThreshold}%",
                Context: cpuContext, DetailText: cpuDetailText,
                NumericCurrentValue: alertCpuValue, NumericThresholdValue: cpuThreshold,
                Muted: mute.Muted, Hold: mute.Hold, Severity: cpuGrade,
                ShortMessage: $"{cpuMetricLabel} at {alertCpuValue:F0}% (threshold: {cpuThreshold}%)"), ct);
            AfterFire(CpuPersistenceMetric, _lastCpuAlert, key, now, alertCooldown, delivery);

            /* A fire nobody received has not delivered this tier: the retry is still the escalation (#5709 round 2). */
            if (EveryChannelFailed(delivery))
            {
                _cpuEscalation.Restore(key, priorTier);
            }
            else if (!mute.Silenced)
            {
                _cpuEarlierPage.TryRemove(key, out _);
            }
        }
    }
}
