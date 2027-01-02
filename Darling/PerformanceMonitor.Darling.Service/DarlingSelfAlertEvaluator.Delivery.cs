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
/// Delivery of a self-alert: the fire and resolution records, the self-health hold, the state-alert helpers and the key and format helpers (#12489).
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /* ---------------- shared helpers ---------------- */

    /// <summary>
    /// Builds a resolved history row for a recovered condition, pairing "Detected" with "Cleared". Never emailed or webhooked. It uses
    /// <see cref="AlertDelivery.NoChannelApplies"/>, not <c>AlertSent: true</c>, so <c>alert_sent</c> keeps meaning "delivered".
    /// </summary>
    public static AlertHistoryRecord BuildResolutionRecord(AlertResolution resolution, string? contextJson = null) =>
        AlertResolutionRecords.BuildResolutionRecord(resolution, contextJson)
            with { AlertKey = StoredAlertKey(resolution.ServerKey, resolution.MetricName) };

    /// <summary>The member of a resolution row's <c>context_json</c> that names the metric the row resolves (#6003); shared with Lite (#6010).</summary>
    public const string ResolvesMember = AlertResolutionRecords.ResolvesMember;

    /// <summary>A resolution row's <c>context_json</c> (#6003, D7); the one implementation is <see cref="AlertResolutionRecords.ResolutionContextJson"/>, shared with Lite.</summary>
    public static string ResolutionContextJson(string? contextJson, string metricName) =>
        AlertResolutionRecords.ResolutionContextJson(contextJson, metricName);

    /// <summary>
    /// The "no measurement" value for the history stores' NOT NULL <c>current_value</c>/<c>threshold_value</c> (#1881). Without it the
    /// text fallback (<c>AlertValueParser.ParseOrDefault</c>) takes the first digit anywhere in the text, such as one in a server name.
    /// </summary>
    private const double StateOnlyValue = 0;

    /// <param name="numericCurrentValue">The measurement behind <paramref name="currentValue"/>, or <see cref="StateOnlyValue"/>. REQUIRED
    /// so a new self-alert cannot fall into the text-parsing fallback (#1881).</param>
    /// <param name="numericThresholdValue">The bound behind <paramref name="thresholdValue"/>, on the same terms.</param>
    /// <param name="muted">The mute decision when the caller already made it, else null. Only "Stale Mute Rules" passes it (#3348): the
    /// shared seam cannot say which rule answered, and a rule that constrains nothing mutes every alert. Any other caller passing this
    /// re-introduces that self-suppression.</param>
    /// <returns>What the deliverer reported the channels did (#3580), or null. An arm that keeps it hands it to
    /// <see cref="AfterSelfFire"/> or <see cref="NoteRetrySend"/> (#4795) so a total failure comes due again. Arms that discard it are
    /// edges listed in <c>SelfAlertFailedSendCensusTests</c>.</returns>
    /* The optional context TRAILS the cancellation token so the dozens of existing positional call
       sites stay untouched — only the callers that have discrete facts to carry (#2109: the AG
       database alerts) name it. Same for muted, which defaults to asking the seam like its siblings. */
    private async Task<AlertDelivery?> FireAsync(
        string serverKey, string serverName, string metricName, string currentValue, string thresholdValue,
        string detail, AlertSeverityLevel? severity, string shortMessage,
        double? numericCurrentValue, double? numericThresholdValue, CancellationToken cancellationToken,
        AlertContext? context = null, bool? muted = null, bool scheduledReport = false, string? displayName = null,
        AlertHold? hold = null, string? subject = null)
    {
        /* Same mute treatment as the engine: a muted self-alert is still recorded (flagged muted) but its
           channels are skipped — the deliverer honors AlertOutcome.Muted. A caller that brought its own
           decision does not even ASK, so a throwing Matches() cannot reach it either. */
        /* #7083: a mute rule wins; else a digest rule's open window holds the fire for the daily digest, unless the caller already
           holds it for its own reason. A window hold stamps as a mute does, so the log line and the caller's state read it as silenced. */
        bool isMuted;
        AlertMuteContext? heldFor = null;
        if (muted is bool callerMuted)
        {
            isMuted = callerMuted;
        }
        else
        {
            var muteContext = new AlertMuteContext
            {
                ServerName = serverName,
                ServerId = AlertHistoryServerIdentity.MuteServerId(serverKey),
                MetricName = metricName
            };
            /* #14646: a scheduled report is what carries the held alerts, so a digest rule never holds it. */
            var judgment = MuteJudgment.Judge(_isAlertMuted, scheduledReport ? null : _digestWindowReason, muteContext);
            isMuted = judgment.Muted;
            heldFor = hold is null && judgment.Hold is not null ? muteContext : null;
            hold ??= judgment.Hold;
        }

        /* #1681: log the FIRING, not just the recovery. RecordResolutionAsync has always logged at Information,
           so the service log showed "… Recovered" with nothing before it — which reads as a spontaneous
           recovery from a condition that never happened, and is worse than logging neither half. Every
           self-alert went through here silently: compression-job stuck, disk pressure, capture-down,
           agent-not-running, collection-health. Warning rather than Information because a firing self-alert is
           by definition something wrong with the monitor itself, and because it must stand out from the
           Information-level recovery it will eventually pair with. Muted alerts are logged too — muting
           suppresses the notification channels, not the operator's ability to find it in the log afterwards. */
        if (scheduledReport)
        {
            /* #6215: a scheduled report (the collector-cost digest, the fleet-sweep rollup, the analysis singles
               digest) is a measurement of a period, not a condition that went wrong. Logging it as "ALERT
               TRIGGERED [Warning]" put it in the Windows event log, and a channel that failed it retried it
               every hourly tick, so a healthy install wrote the same warning every hour. It is logged at
               Information with its own marker; a real alert a report carries is fired on its own path. */
            _logger?.LogInformation(
                "{Line}", AlertFiringLog.Report(serverName, metricName, shortMessage, isMuted));
        }
        else
        {
            /* #10047: a recovery fired as an alert of its own ("Server Restored", fired with no severity) is a clear,
               not a fault. It is logged at Information in the RESOLVED shape, so it neither reads as TRIGGERED nor
               counts in the Windows event log and the start's warning count. Delivery below is unchanged. */
            var entry = AlertFiringLine.For(
                serverName, metricName, severity?.ToString() ?? "Warning", shortMessage, isMuted, hold is not null);
            if (entry.IsRecovery)
            {
                _logger?.LogInformation("{Line}", entry.Line);
            }
            else
            {
                _logger?.LogWarning("{Line}", entry.Line);
            }
        }

        var delivery = await _deliverer.DeliverAndReportAsync(new AlertOutcome(
            serverKey, serverName, metricName, currentValue, thresholdValue,
            Context: context, DetailText: detail,
            NumericCurrentValue: numericCurrentValue, NumericThresholdValue: numericThresholdValue,
            Muted: isMuted, Severity: severity, ShortMessage: shortMessage, DisplayName: displayName,
            Hold: hold) { Subject = subject }, cancellationToken);
        return heldFor is not null && delivery is { Channel: AlertDelivery.ChannelDigest }
            ? delivery with { HeldFor = heldFor }
            : delivery;
    }

    private async Task RecordResolutionAsync(AlertResolution resolution, CancellationToken cancellationToken)
    {
        /* #1681: the RESOLVED half, in the shared shape so it greps together with the TRIGGERED line the
           firing wrote. resolution.Title is the recovery's own name ("Capture Restored"); the metric it
           clears is carried separately, and the pair is readable either way. */
        _logger?.LogInformation("{Line}",
            AlertFiringLog.Resolved(resolution.ServerName, resolution.Title, resolution.Message));
        try
        {
            /* #5825: the service's own clears follow the same setting as every other clear. */
            if (_deliverer is IAlertResolutionSender sender)
            {
                await sender.DeliverResolutionAsync(resolution, cancellationToken: cancellationToken);
            }
            else
            {
                await _historyStore.RecordAlertAsync(BuildResolutionRecord(resolution));
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* An audit-row write must never break the loop (RecordAlertAsync is already failure-isolated;
               this is belt-and-suspenders for any other IAlertHistoryStore). */
            /* NOT counted by #3013's swallowed-read counter: an audit-row WRITE, not a condition read. */
            _logger?.LogError(ex, "Failed to record resolution '{Title}': {Message}", resolution.Title, ex.Message);
        }
    }

    /// <summary>The shared alert cooldown (<c>CooldownMinutes</c>), read live. <see cref="CooldownElapsed"/>
    /// compares against it and the arms that report a send's answer to <see cref="AfterSelfFire"/> pass it, so the
    /// gate and the back-dated stamp cannot disagree about how long the cooldown is.</summary>
    private TimeSpan SharedCooldown => TimeSpan.FromMinutes(_settings.CooldownMinutes);

    /* ---------------- self-health hold (#7086 part 4) ---------------- */

    /// <summary>How long a store self-health condition (Store Checkpointer Pressure, Collection Falling Behind) must have
    /// stood before it pages (#7086). Until then the episode's first breach writes one held (digest) row and nothing pages.</summary>
    internal static readonly TimeSpan SelfHealthHold = TimeSpan.FromMinutes(30);

    /// <summary>The same bar for a check that is evaluated less often than every 10 minutes (Store Checkpointer Pressure
    /// rides the hourly store self-metrics tick): the condition must breach this many evaluations in a row. Three hourly
    /// evaluations is longer than 30 minutes by design, because one evaluation cannot tell a blip from a standing condition.</summary>
    internal const int SelfHealthHoldEvaluations = 3;

    /// <summary>Test seam: false lets a first breach page at once, the behavior before #7086, so a test that pins something other
    /// than the hold does not have to run the evaluator through a held episode first. Always true in the service.</summary>
    internal bool HoldSelfHealth { get; set; } = true;

    private sealed class HoldEpisode
    {
        public HoldEpisode(DateTime startedUtc) => StartedUtc = startedUtc;

        public DateTime StartedUtc { get; }

        public int Evaluations { get; set; }

        /// <summary>True once the episode earned its page (or was already paged before this process started): later breaches
        /// in the same episode follow the family's own cooldown, unheld.</summary>
        public bool Released { get; set; }
    }

    /// <summary>The open self-health episodes by metric and key, in memory only. A service restart forgets them: an episode
    /// that was still held starts again (one more held row, a fresh 30 minutes or 3 evaluations), and one that had already
    /// paged is seeded from the delivered fire in history where its family seeds, and is not held again.</summary>
    private readonly ConcurrentDictionary<string, HoldEpisode> _holdEpisodes = new(StringComparer.Ordinal);

    /// <summary>
    /// Judges one breaching evaluation of a self-health condition against the hold (#7086). Returns null when the page may
    /// go out (the episode has stood long enough, or was already paged), else the <see cref="AlertHold"/> to fire under.
    /// <paramref name="firstOfEpisode"/> is true on the breach that opens the episode, the only held evaluation that
    /// writes a row. Call it once per breaching evaluation.
    /// </summary>
    private AlertHold? JudgeSelfHold(
        string metric, string key, DateTime now, bool alreadyPaged, bool byEvaluations, out bool firstOfEpisode)
    {
        firstOfEpisode = false;
        if (!HoldSelfHealth)
        {
            return null;
        }

        var holdKey = StateRetryKey(metric, key);
        if (!_holdEpisodes.TryGetValue(holdKey, out var episode))
        {
            episode = new HoldEpisode(now);
            _holdEpisodes[holdKey] = episode;
            firstOfEpisode = true;
        }

        episode.Evaluations++;
        if (episode.Released || alreadyPaged)
        {
            episode.Released = true;
            return null;
        }

        var stood = byEvaluations
            ? episode.Evaluations >= SelfHealthHoldEvaluations
            : now - episode.StartedUtc >= SelfHealthHold;
        if (stood)
        {
            episode.Released = true;
            return null;
        }

        return new AlertHold(byEvaluations
            ? string.Create(CultureInfo.InvariantCulture,
                $"Held for the digest: {metric} breached {episode.Evaluations} of {SelfHealthHoldEvaluations} evaluations in a row. It pages once it breaches {SelfHealthHoldEvaluations} in a row.")
            : string.Create(CultureInfo.InvariantCulture,
                $"Held for the digest: {metric} has stood {(int)(now - episode.StartedUtc).TotalMinutes} of {(int)SelfHealthHold.TotalMinutes} minutes. It pages once it has stood {(int)SelfHealthHold.TotalMinutes} minutes."));
    }

    /// <summary>Forgets an episode when its condition clears.</summary>
    private void EndSelfHoldEpisode(string metric, string key) =>
        _holdEpisodes.TryRemove(StateRetryKey(metric, key), out _);

    /// <summary>
    /// The shared cooldown gate: no prior fire, or <see cref="SharedCooldown"/> has elapsed. A stamp AHEAD of
    /// <paramref name="now"/> (the wall clock stepped back, #4732) is replaced by <paramref name="now"/> in
    /// <paramref name="lastFired"/> (<see cref="LastFiredStamp.TryGet"/>), so the repeat is due one cooldown after the
    /// first check that sees the step.
    /// </summary>
    private bool CooldownElapsed(ConcurrentDictionary<string, DateTime> lastFired, string key, DateTime now) =>
        !LastFiredStamp.TryGet(lastFired, key, now, out var last)
        || now - last >= SharedCooldown;

    /// <summary>
    /// Runs after a self-alert's fire (#4795), the twin of <c>DarlingWorker.AfterPgFire</c> and <c>AlertEngine.AfterFire</c> (#4752). Arms
    /// stamp their cooldown before sending, so when every channel failed this counts it and back-dates the stamp, reopening the gate after
    /// a delay (a minute, doubling, at most <paramref name="cooldown"/>). Any other result ends the streak.
    /// <para><paramref name="cooldown"/> is the interval the arm's gate compares against. Returns true when every channel failed, and an
    /// arm
    /// that advanced an "already reported" marker then puts it back.</para>
    /// </summary>
    private bool AfterSelfFire(
        string family, ConcurrentDictionary<string, DateTime> stamps, string key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery)
    {
        if (delivery?.HeldFor is { } heldFor)
        {
            _heldAlerts[(_selfFailedSends, StateRetryKey(family, key))] = new HeldAlert(heldFor, ToldBefore: false, Owed: true);
        }
        else
        {
            _heldAlerts.TryRemove((_selfFailedSends, StateRetryKey(family, key)), out _);
        }

        return DarlingWorker.AfterPgFireCore(
            _selfFailedSends, _logger ?? NullLogger.Instance, family, stamps, key, now, cooldown, delivery);
    }

    /// <summary>
    /// The gate of a fleet alert that repeats once a day: due on entry, once <paramref name="refire"/> passed, and on the first look
    /// after a digest rule's window that held its last send (#14646). The next daily repeat falls inside the same nightly window.
    /// </summary>
    private bool DailyAlertDue(
        string family, ConcurrentDictionary<string, DateTime> stamps, string key, DateTime now, TimeSpan refire)
    {
        var heldKey = StateRetryKey(family, key);
        if (!LastFiredStamp.TryGet(stamps, key, now, out var last))
        {
            /* A recovery drops the stamp, so a hold without one belongs to an occurrence that is over. */
            _heldAlerts.TryRemove((_selfFailedSends, heldKey), out _);
            return true;
        }

        return LookAtHold(_selfFailedSends, heldKey) switch
        {
            HoldLook.Held => false,
            HoldLook.Due => true,
            _ => now - last >= refire,
        };
    }

    /// <summary>
    /// The retry rule of <see cref="AfterSelfFire"/> for connection and availability group sends (#4795), recorded in
    /// <paramref name="tracker"/>. Returns true when every channel failed, so an arm that advanced an "already reported"
    /// marker before sending puts it back.
    /// <para>A send that a digest rule's window held is noted in <see cref="_heldAlerts"/>. <paramref name="toldBefore"/> says
    /// that this occurrence had an alert before this send.</para>
    /// </summary>
    private bool NoteRetrySend(
        FailedSendRetryTracker tracker, string retryKey, string metric, AlertDelivery? delivery, bool toldBefore = false)
    {
        if (delivery?.HeldFor is { } heldFor)
        {
            /* A send that was the retry of a failed one is still owed, whatever went out before it. */
            _heldAlerts[(tracker, retryKey)] = new HeldAlert(
                heldFor, toldBefore, Owed: !toldBefore || tracker.StampedDueUtc(retryKey) is not null);
        }
        else
        {
            _heldAlerts.TryRemove((tracker, retryKey), out _);
        }

        var failed = tracker.Record(retryKey, delivery, _utcNow(), SharedCooldown, out var delay, out var failures);
        if (!failed && delivery?.HeldFor is null)
        {
            _toldAlerts[(tracker, retryKey)] = true;
        }

        if (failed)
        {
            _logger?.LogInformation(
                "Every channel failed for {Metric} on {Key} (failure {Failures}); trying again in {Delay}",
                metric, retryKey, failures, delay);
        }

        return failed;
    }

    /// <summary>An alert about a lasting condition whose last send a digest rule's window held (#14646).</summary>
    /// <param name="Context">What the window is asked about.</param>
    /// <param name="ToldBefore">This occurrence had an alert before the held one, so its end is news.</param>
    /// <param name="Owed">The alert pages on the first look after the window, whatever the re-fire setting says.</param>
    private sealed record HeldAlert(AlertMuteContext Context, bool ToldBefore, bool Owed);

    /// <summary>The held alerts, by the tracker and key their failed sends are counted under. In memory only.</summary>
    private readonly ConcurrentDictionary<(object Tracker, string RetryKey), HeldAlert> _heldAlerts = new();

    /// <summary>The occurrences with a send that neither failed on every channel nor was held, keyed as <see cref="_heldAlerts"/>.</summary>
    private readonly ConcurrentDictionary<(object Tracker, string RetryKey), bool> _toldAlerts = new();

    private enum HoldLook
    {
        /// <summary>No window holds the alert, and its own policy decides.</summary>
        None,

        /// <summary>The window is still open: this look sends and records nothing.</summary>
        Held,

        /// <summary>The window is over and nobody was told: the alert pages as a first one.</summary>
        Due,
    }

    /// <summary>Asks, while the condition stands, whether the window that held its alert is still open. It writes no row.
    /// <paramref name="server"/> is the server as this look sees it, because a rule can match by a name that changed since the send.
    /// Null is a fleet alert, whose name never changes.</summary>
    private HoldLook LookAtHold(object tracker, string retryKey, (int Id, string Name)? server = null)
    {
        if (!_heldAlerts.TryGetValue((tracker, retryKey), out var held))
        {
            return HoldLook.None;
        }

        var context = server is { } seen
            ? new AlertMuteContext { ServerName = seen.Name, ServerId = seen.Id, MetricName = held.Context.MetricName }
            : held.Context;
        if (MuteJudgment.Judge(_isAlertMuted, _digestWindowReason, context).Hold is not null)
        {
            return HoldLook.Held;
        }

        if (held.Owed)
        {
            return HoldLook.Due;
        }

        _heldAlerts.TryRemove((tracker, retryKey), out _);
        return HoldLook.None;
    }

    /// <summary>The condition ended or its server is gone: nothing is left to send again. Returns true when its alert was only ever
    /// held, so nobody knows of it and its end is no news.</summary>
    private bool EndRetries(FailedSendRetryTracker tracker, string retryKey)
    {
        tracker.Clear(retryKey);
        _toldAlerts.TryRemove((tracker, retryKey), out _);
        return _heldAlerts.TryRemove((tracker, retryKey), out var held) && !held.ToldBefore;
    }

    internal const string CaptureDownMetric = "Capture Down";
    internal const string AgentDownMetric = "Agent Not Running";
    internal const string AgentAlertSetupMetric = "Agent Alert Gaps";
    internal const string AgentAlertSetupReadName = "agent-alert-setup self-alert";
    /// <summary>#14043: the Agent Alert Fired reads, as the read-failure counter names them.</summary>
    internal const string AgentAlertFiredReadName = "agent-alert-fired self-alert";
    /// <summary>#1119: the Report Failure read, as the read-failure counter names it.</summary>
    internal const string ReportFailureReadName = "report-failure self-alert";
    internal const string BackupOverdueMetric = "Backup Overdue";
    internal const string LogBackupOverdueMetric = "Log Backup Overdue";
    internal const string CheckDbOverdueMetric = "CHECKDB Overdue";
    internal const string DatabaseProtectionReadName = "database-protection self-alert";
    internal const string IdentityCapacityMetric = "Identity Capacity";
    internal const string IdentityCapacityReadName = "identity-capacity self-alert";

    /// <summary>
    /// #5493: retries of the lasting-state self-alerts, keyed by <see cref="StateRetryKey"/>. Collection Stopped and
    /// the connection and AG alerts keep their own trackers; every other state alert shares this one.
    /// </summary>
    private readonly FailedSendRetryTracker _stateRetries = new();

    private static string StateRetryKey(string metric, string grainKey) => metric + "|" + grainKey;

    /// <summary>
    /// #5493: the highest severity rank (1 warning, 2 critical) an alert with severity bands has sent in its current
    /// occurrence, keyed by <see cref="StateRetryKey"/>. <see cref="DecideStateAlert"/> sends a new entry when the
    /// condition rises past it; <see cref="EndStateAlert"/> forgets it on recovery.
    /// </summary>
    private readonly ConcurrentDictionary<string, int> _stateSeverityRank = new();

    /// <summary>The part of <see cref="_stateSeverityRank"/> that a send delivered. A rank whose send failed is still owed.</summary>
    private readonly ConcurrentDictionary<string, int> _stateDeliveredRank = new();

    /// <summary>The stamp and severity rank a state alert had before the send that <see cref="DecideStateAlert"/> just allowed, by
    /// <see cref="StateRetryKey"/>. <see cref="NoteStateSend"/> puts them back when a window held that send.</summary>
    private readonly ConcurrentDictionary<string, (ConcurrentDictionary<string, DateTime> Stamps, string Key, DateTime SentUtc, int Rank)>
        _stateBeforeSend = new();

    /// <summary>
    /// #5493: the decision for a lasting-state self-alert. <paramref name="stamps"/> holds when it was last sent, and no stamp means the
    /// first check that sees the condition (also after a restart) sends ONE alert. It repeats only when <c>connection_refire_minutes</c> is
    /// above 0 and passed, or to resend an alert no channel took (#4795), never per cooldown. A stamp ahead of the clock is replaced
    /// (#4732, <see cref="LastFiredStamp.TryGet"/>).
    /// </summary>
    private ConnectionAlertDecision DecideStateAlert(
        ConcurrentDictionary<string, DateTime> stamps, string key, string metric, string grainKey, DateTime now,
        out int refireMinutes, int severityRank = 0, int? refireMinutesOverride = null, (int Id, string Name)? server = null)
    {
        /* #12342: the distributed AG disconnect alert repeats on the AG disconnect re-fire setting, not the connection one. */
        refireMinutes = refireMinutesOverride ?? _connectionRefireMinutes();
        var rankKey = StateRetryKey(metric, grainKey);
        var hold = LookAtHold(_stateRetries, rankKey, server);
        if (hold == HoldLook.Held)
        {
            return ConnectionAlertDecision.None;
        }

        var known = LastFiredStamp.TryGet(stamps, key, now, out var last) && hold != HoldLook.Due;
        (ConcurrentDictionary<string, DateTime>, string, DateTime, int)? before =
            known ? (stamps, key, last, _stateSeverityRank.GetValueOrDefault(rankKey)) : null;
        if (!known)
        {
            /* A new occurrence, also of a server that was removed and added again: nothing of it was delivered yet. */
            _stateSeverityRank[rankKey] = severityRank;
            _stateDeliveredRank.TryRemove(rankKey, out _);
        }
        else if (severityRank > _stateSeverityRank.GetValueOrDefault(rankKey))
        {
            /* A rise to a higher severity inside one occurrence is news: one alert at the new severity, a new entry
               (its stamp and retry start over). A fall sends nothing, and the highest rank stays remembered until
               recovery so a flap between the two bands sends one alert per rise only. */
            _stateSeverityRank[rankKey] = severityRank;
            _stateRetries.Clear(rankKey);
            known = false;
        }

        var decision = ConnectionAlertPolicy.Decide(
            previousOnline: !known,
            online: false,
            alertWhenAlreadyDownAtFirstSight: false,
            refireInterval: refireMinutes > 0 ? TimeSpan.FromMinutes(refireMinutes) : null,
            lastDownAlertUtc: known ? last : null,
            nowUtc: now,
            retryDueUtc: _stateRetries.DueUtc(rankKey, now));
        if (decision == ConnectionAlertDecision.StillDown)
        {
            /* A repeat reports the severity of now, so a higher one whose send failed counts as a rise when it comes back. */
            _stateSeverityRank[rankKey] = Math.Max(severityRank, _stateDeliveredRank.GetValueOrDefault(rankKey));
        }

        if (before is { } sent && decision != ConnectionAlertDecision.None)
        {
            _stateBeforeSend[rankKey] = sent;
        }
        else
        {
            _stateBeforeSend.TryRemove(rankKey, out _);
        }

        return decision;
    }

    /// <summary>The sentence a repeated state alert leads its detail with; empty for the entry.</summary>
    /// <summary>
    /// The Retention Held remedy in the form that runs on the host (#6071): the Windows <c>.exe</c> or the
    /// <c>dotnet ...dll</c> form, so a Linux operator is not handed a command that does not exist there.
    /// </summary>
    internal static string RetentionHoldRemedy(bool isWindows) =>
        "run the --backfill-rollups operator action (" + OperatorVerbForm.Command("--backfill-rollups", isWindows) + ")";

    private static string StateRepeatNote(ConnectionAlertDecision decision, int refireMinutes) =>
        decision == ConnectionAlertDecision.Lost
            ? string.Empty
            : refireMinutes > 0
                ? $"Still the case (re-alerting every {refireMinutes} min). "
                : "Still the case (the previous alert reached no channel, so it is sent again). ";

    /// <summary>#5493: the answer to a state alert's send (#4795); true when every channel failed.</summary>
    private bool NoteStateSend(string metric, string grainKey, AlertDelivery? delivery)
    {
        var rankKey = StateRetryKey(metric, grainKey);
        var toldBefore = _stateBeforeSend.TryRemove(rankKey, out var before);
        var failed = NoteRetrySend(_stateRetries, rankKey, metric, delivery, toldBefore);
        if (delivery?.HeldFor is not null)
        {
            if (toldBefore)
            {
                /* The re-fire clock and the severity reported count from the alert that went out, not from the held one. */
                before.Stamps[before.Key] = before.SentUtc;
                _stateSeverityRank[rankKey] = before.Rank;
            }

            return false;
        }

        if (!failed && _stateSeverityRank.TryGetValue(rankKey, out var rank))
        {
            _stateDeliveredRank[rankKey] = rank;
        }

        return failed;
    }

    /// <summary>#5493: the condition ended; the next occurrence is a new entry with its own alert.</summary>
    private void EndStateAlert(
        ConcurrentDictionary<string, DateTime> stamps, string key, string metric, string grainKey)
    {
        stamps.TryRemove(key, out _);
        EndRetries(_stateRetries, StateRetryKey(metric, grainKey));
        _stateSeverityRank.TryRemove(StateRetryKey(metric, grainKey), out _);
        _stateDeliveredRank.TryRemove(StateRetryKey(metric, grainKey), out _);
    }

    /// <summary>
    /// #7068: the history rows that close each state alert's fire, by metric. A fire is open when none is as new, so the first sweep after
    /// a
    /// start tells a standing condition from one that cleared and came back (<see cref="SeedStandingStateAsync"/>).
    /// <para>Only metrics whose fire row can be found again are seeded. Per-server keys use <c>server_id</c>. Single-key fleet alerts are
    /// read
    /// from <c>server_id</c> 0 by name (<see cref="AlertHistoryServerIdentity.FleetSingleKeyMetrics"/>). Per-job alerts share
    /// <c>server_id</c> 0 and a server's cost alerts share its id, so they match on the exact <c>alert_key</c> (<see cref="KeyedFleetMetrics"/>, V234, #7076).</para>
    /// </summary>
    private static readonly Dictionary<string, string[]> StateAlertResolutionTitles =
        new Dictionary<string, string[]>(StringComparer.Ordinal)
        {
            ["Collection Stopped"] = new[] { "Collection Resumed" },
            [ServerUnreachableMetric] = new[] { "Server Restored" },
            [CaptureDownMetric] = PerformanceMonitor.Darling.Storage.AlertClosingTitles.CaptureDown,
            [AgentDownMetric] = new[] { "Agent Restarted" },
            [AgentAlertSetupMetric] = new[] { "Agent Alert Gaps Cleared" },
            [BackupOverdueMetric] = new[] { BackupOverdueMetric + " Cleared" },
            [LogBackupOverdueMetric] = new[] { LogBackupOverdueMetric + " Cleared" },
            [CheckDbOverdueMetric] = new[] { CheckDbOverdueMetric + " Cleared" },
            [IdentityCapacityMetric] = new[] { "Identity Capacity Cleared" },
            [AgSyncFellBehindMetric] = new[] { "AG Sync Recovered" },
            [AgDatabaseSuspendedMetric] = new[] { AgDataMovementResumedMetric },
            [DagLinkDisconnectedMetric] = new[] { DagAlertPolicy.LinkReconnectedMetric },
            [DagLinkNotHealthyMetric] = new[] { DagAlertPolicy.LinkHealthyMetric },
            [DagLagMetric] = new[] { DagAlertPolicy.LagRecoveredMetric },
            [CustomRuleHealthMetric] = new[] { CustomRuleHealthResolvedMetric },
            [ExternalAlertsUndeliveredMetric] = new[] { ExternalAlertsDeliveredAgainMetric },
            [FleetGateMetric] = new[] { FleetGateClearedMetric },
            [DiskPressureMetric] = new[] { DiskPressureResolvedMetric },
            [JobCadenceMetric] = new[] { "Store Job Cadence Recovered" },
            [RetentionHoldMetric] = new[] { RetentionHoldClearedMetric },
            [RawPurgeOverHorizonMetric] = new[] { RawPurgeOverHorizonClearedMetric },
            [ComposeHoursStuckMetric] = new[] { ComposeHoursStuckClearedMetric },
            [ToastSlackMetric] = new[] { ToastSlackClearedMetric },
            [NotificationChannelFailingMetric] = new[] { NotificationChannelRecoveredMetric },
            [PlanContentDefaultRowsMetric] = new[] { PlanContentDefaultRowsClearedMetric },
            [PlanContentExpiryHeldMetric] = new[] { PlanContentExpiryHeldClearedMetric },
            [PlanContentDanglingStampsMetric] = new[] { PlanContentDanglingStampsClearedMetric },
            [StoreSettingsMetric] = new[] { StoreSettingsResolvedMetric },
            [StaleMuteMetric] = new[] { StaleMuteResolvedMetric },
            [WebTlsCertExpiryMetric] = new[] { WebTlsCertRenewedMetric },
            [McpTlsCertExpiryMetric] = new[] { McpTlsCertRenewedMetric },
            [StoreGrowthMetric] = new[] { StoreGrowthResolvedMetric },
            [AutovacuumBehindMetric] = new[] { AutovacuumBehindResolvedMetric },
            [VacuumStalledMetric] = new[] { VacuumStalledResolvedMetric },
            [CheckpointerPressureMetric] = new[] { CheckpointerPressureRecoveredMetric },
            [CostRegressionMetric] = new[] { CostRegressionClearedTitle },
        };

    /// <summary>
    /// #7076: the alerts that share one metric name and <c>server_id</c> across many keys: a job or a policy under 0, a collector's
    /// cost under its server's id. Their fire and resolution rows carry the exact key in <c>alert_key</c> (V234), and the restart seed reads
    /// them by it. The single-key fleet alerts are not here: their metric name already is their key
    /// (<see cref="AlertHistoryServerIdentity.FleetSingleKeyMetrics"/>).
    /// </summary>
    private static readonly HashSet<string> KeyedFleetMetrics = new(StringComparer.Ordinal)
    {
        JobCadenceMetric, RetentionHoldMetric, RawPurgeOverHorizonMetric, ComposeHoursStuckMetric,
        NotificationChannelFailingMetric,
        CompressionJobMetric, RefreshJobStuckMetric, RetentionJobStuckMetric, DailyRollupStaleMetric, ToastSlackMetric,
        CostRegressionMetric,
    };

    /// <summary>
    /// #7076: the <c>alert_key</c> a row is stored with: the same key string the alert is delivered and tracked under
    /// (<paramref name="serverKey"/>) when <paramref name="firingMetric"/> is one of <see cref="KeyedFleetMetrics"/> or the server is
    /// an external source's unregistered one (<see cref="ExternalAlertDrain.UnregisteredKeyPrefix"/>), else null. A resolution row passes the metric it resolves, so a clear carries its fire's key.
    /// </summary>
    internal static string? StoredAlertKey(string serverKey, string firingMetric) =>
        !string.IsNullOrEmpty(serverKey)
        && (KeyedFleetMetrics.Contains(firingMetric) || serverKey.StartsWith(ExternalAlertDrain.UnregisteredKeyPrefix, StringComparison.Ordinal))
            ? serverKey
            : null;

    /// <summary>
    /// #7068: this process saw the condition clear (or not breach) before it saw it standing, so an open fire row in the
    /// history is not its own: nothing wrote the resolution while the service was down. Returns true so it can lead the
    /// clear branch's condition.
    /// </summary>
    private bool SawStateClear(string metric, string stampKey)
    {
        _standingSeedDone.TryAdd(StateRetryKey(metric, stampKey), true);
        return true;
    }

    /// <summary>The key an availability group alert is tracked under in <c>_agRetries</c>: the metric and the AG
    /// grain, so a failover and a disconnect on the same replica wait independently.</summary>
    private static string AgRetryKey(string metric, string grainKey) => metric + "|" + grainKey;

    /// <summary>
    /// Puts an "already reported" marker back to its value before a fire (#4795): the prior value, or no entry when the
    /// failed fire was the first. An arm that advanced the marker before its send calls this when
    /// <see cref="AfterSelfFire"/> says every channel failed, because the retry sweep would otherwise read the same
    /// reading as reported. Same prior-or-remove shape as <c>DarlingWorker.RestorePgPoisonCollectionTime</c>.
    /// </summary>
    private static void RestoreMarker<T>(ConcurrentDictionary<string, T> markers, string key, T? prior)
        where T : struct
    {
        if (prior is { } value)
        {
            markers[key] = value;
        }
        else
        {
            markers.TryRemove(key, out _);
        }
    }

    private static string Key(int serverId) => serverId.ToString(CultureInfo.InvariantCulture);

    /// <summary>Human-readable GiB for disk-pressure alert text (binary GiB, 2 dp).</summary>
    private static string FormatGb(long bytes) =>
        (bytes / 1024.0 / 1024.0 / 1024.0).ToString("0.##", CultureInfo.InvariantCulture) + " GB";
}
