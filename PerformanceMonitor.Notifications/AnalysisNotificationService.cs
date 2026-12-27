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
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Routes high-severity analysis findings to the notification channels: severity filter, per-finding dedup, then an
/// <see cref="IFindingAlertSender"/> (each app's <c>EmailAlertService</c>), which owns the record cadence.
/// Shared between Lite and Dashboard, which inject their own <c>serverId</c> resolver and sender.
/// <para>#3712: <see cref="FindingRouting.Classify(AnalysisFinding, FindingRoute, double)"/> pages only corroborated
/// incidents. Uncorroborated singles are persisted and recorded (<see cref="AlertDelivery.RoutedToDigest"/>) for the
/// daily digest, delivered to no channel (<see cref="IAlertSettings.UncorroboratedFindingRoute"/>). The two routes
/// cool in separate key namespaces, so a story that gains corroboration pages as a new firing.</para>
/// </summary>
public sealed class AnalysisNotificationService : IDisposable
{
    /// <summary>
    /// How long a paged incident is held (#3916), so pages raised in one window count together against
    /// <see cref="IAlertSettings.AnalysisPageCap"/>. It makes the cap fleet-wide, as Darling sweeps each server alone.
    /// <para>Must exceed <c>DarlingWorker.ColdStartSpreadSeconds</c> (#1581) plus a margin so a restart burst lands in one
    /// window. A queued page dropped at shutdown is unstamped and retried. No critical bypass:
    /// <see cref="CriticalSeverityCutoff"/> equals the notify threshold, so it would exempt every finding.</para>
    /// </summary>
    public static readonly TimeSpan PageHoldBackWindow = TimeSpan.FromMinutes(5);

    private readonly IFindingAlertSender _sender;
    private readonly IAlertSettings _settings;
    private readonly Func<AnalysisFinding, string> _resolveServerId;
    private readonly Func<string, bool>? _isServerSilenced;
    private readonly ILogger<AnalysisNotificationService> _logger;
    private readonly Action<string, string>? _showTrayNotification;
    private readonly Func<int, string, Task<bool>>? _isStoryMuted;
    private readonly Func<int, string, Task<IReadOnlyList<StoredStoryPath>>>? _getStoredStoryPaths;

    /* #8542: the host's read of the store's forcing and automatic-plan-correction state for a finding's
       force-plan targets (server id, targets). Null on a host with no such read: the advice T-SQL then
       renders from the finding alone. */
    private readonly Func<int, IReadOnlyList<ForcePlanTarget>, Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)>>? _readForcePlanTargetStates;
    private readonly TimeSpan _holdBack;
    private readonly Func<string, DateTime, Task<AlertAttachedToDto?>>? _findOpenEngineAlert;

    /// <summary>
    /// The hold-back queue (#3916), keyed by the lead's page bucket key, so a re-report inside the window replaces its
    /// entry. Guarded by <see cref="_pendingLock"/>. Buckets are stamped only by <see cref="FlushPendingAsync"/>.
    /// </summary>
    private Dictionary<string, PendingPage> _pending = new(StringComparer.Ordinal);
    private readonly object _pendingLock = new();
    private Timer? _flushTimer;
    private bool _disposed;
    private readonly SemaphoreSlim _flushGate = new(1, 1);

    /// <summary>One queued page: the composed alert, its lead, the resolved serverId, and every member with
    /// the bucket key it stamps once the flush delivers.</summary>
    private sealed record PendingPage(
        FindingAlert Alert,
        AnalysisFinding Lead,
        string ServerId,
        IReadOnlyList<(AnalysisFinding Member, string Key)> Members);

    /// <summary>
    /// Per-symptom notification state. A below-critical finding is keyed by incident (else StoryPathHash, so findings
    /// without an incident id do not collapse). A critical one has its own key (<see cref="CriticalBucketKey"/>), so it escalates past
    /// the incident dedup. Seeded lazily from the alert log, so suppression survives a restart.
    /// <para>#2054: a story re-notifies only if it worsens (<see cref="WorseningStep"/>) or resolves, meaning unseen for
    /// 2 x AnalysisNotifyCooldownMinutes. Pruning is by last seen, not last notified.</para>
    /// </summary>
    private readonly ConcurrentDictionary<string, BucketState> _cooldowns = new();

    /// <summary>One bucket's memory: when it last notified, at what severity, when its story was last SEEN
    /// (the prune horizon runs on this), and whether that notification was DELIVERED.
    /// <para>#3916: <c>Delivered</c> arms the #2054 steady-severity hold. A bucket stamped by a send that
    /// reached no one throttles re-attempts to one per cooldown but does not hold the story silent.</para></summary>
    private sealed record BucketState(DateTime LastNotified, double LastNotifiedSeverity, DateTime LastSeen, bool Delivered);

    /// <summary>
    /// Severity rise over the last notified level that re-notifies a still-firing story (#2054). A restart-seeded bucket
    /// has no stored severity and assumes the notify threshold.
    /// </summary>
    private const double WorseningStep = 0.25;

    /// <summary>
    /// Severity at or above which a finding is critical-band, the <c>&gt;= 1.5</c> cutoff the recommendation readers use
    /// (e.g. <c>RecommendationDeduper.FromEngineSeverity</c>). There is no shared constant to reference here.
    /// </summary>
    private const double CriticalSeverityCutoff = 1.5;

    /// <param name="sender">The per-app alert dispatcher (its <c>EmailAlertService</c>).</param>
    /// <param name="settings">Alert settings (severity threshold and cooldown, clamped per app).</param>
    /// <param name="serverIdResolver">
    /// The persistence <c>serverId</c> for a finding. Lite: <c>f =&gt; f.ServerId.ToString()</c>.
    /// Dashboard: the <c>IServerManager</c> GUID lookup with the int-id fallback.
    /// </param>
    /// <param name="logger">Diagnostic logger.</param>
    /// <param name="isServerSilenced">
    /// Optional predicate (by resolved <c>serverId</c>) that suppresses a silenced server. Dashboard passes
    /// <c>AlertStateService.IsAnySilencingActive</c>, Lite <c>AlertStateService.IsDeliverySilenced</c>.
    /// </param>
    /// <param name="showTrayNotification">
    /// Optional <c>(title, message)</c> sink for every finding that notifies, so a user with no channel still sees it.
    /// Dashboard uses <c>NotificationService.ShowNotification</c>, Lite leaves it null. A fault is logged.
    /// </param>
    /// <param name="isStoryMuted">
    /// Optional <c>(serverId, storyPathHash)</c> mute read (#3916), checked at flush time, so a mute written during the
    /// hold drops the page unstamped.
    /// </param>
    /// <param name="findOpenEngineAlert">
    /// Optional <c>(serverId, nowUtc)</c> read (#7084) of the newest delivered, unresolved CPU, blocking or deadlock alert
    /// in <see cref="OpenEngineAlerts.Window"/>. A paged incident that finds one is recorded as a digest row naming it.
    /// A throw still pages.
    /// </param>
    /// <param name="getStoredStoryPaths">
    /// Optional <c>(serverId, rootFactKey)</c> read of stored story paths across findings retention (#8012), to find an
    /// already paged wider path of the same root. Read at most once per server and root per <see cref="NotifyAsync"/>.
    /// </param>
    /// <param name="readForcePlanTargetStates">
    /// Optional <c>(serverId, targets)</c> read of the store's forcing and automatic plan correction state (#8542):
    /// states, or null and a reason. Blocked targets get no force statement. A throw is logged and the T-SQL says the
    /// store was not checked.
    /// </param>
    public AnalysisNotificationService(
        IFindingAlertSender sender,
        IAlertSettings settings,
        Func<AnalysisFinding, string> serverIdResolver,
        ILogger<AnalysisNotificationService> logger,
        Func<string, bool>? isServerSilenced = null,
        Action<string, string>? showTrayNotification = null,
        Func<int, string, Task<bool>>? isStoryMuted = null,
        Func<string, DateTime, Task<AlertAttachedToDto?>>? findOpenEngineAlert = null,
        Func<int, string, Task<IReadOnlyList<StoredStoryPath>>>? getStoredStoryPaths = null,
        Func<int, IReadOnlyList<ForcePlanTarget>, Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)>>? readForcePlanTargetStates = null)
        : this(sender, settings, serverIdResolver, logger, PageHoldBackWindow,
               isServerSilenced, showTrayNotification, isStoryMuted, findOpenEngineAlert, getStoredStoryPaths,
               readForcePlanTargetStates)
    {
    }

    /// <summary>Test seam (#3916): the same service with its hold-back window overridden, so the timer's own
    /// flush can be pinned with a short window.</summary>
    internal AnalysisNotificationService(
        IFindingAlertSender sender,
        IAlertSettings settings,
        Func<AnalysisFinding, string> serverIdResolver,
        ILogger<AnalysisNotificationService> logger,
        TimeSpan holdBack,
        Func<string, bool>? isServerSilenced = null,
        Action<string, string>? showTrayNotification = null,
        Func<int, string, Task<bool>>? isStoryMuted = null,
        Func<string, DateTime, Task<AlertAttachedToDto?>>? findOpenEngineAlert = null,
        Func<int, string, Task<IReadOnlyList<StoredStoryPath>>>? getStoredStoryPaths = null,
        Func<int, IReadOnlyList<ForcePlanTarget>, Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)>>? readForcePlanTargetStates = null)
    {
        _readForcePlanTargetStates = readForcePlanTargetStates;
        _sender = sender;
        _settings = settings;
        _resolveServerId = serverIdResolver;
        _logger = logger;
        _holdBack = holdBack;
        _isServerSilenced = isServerSilenced;
        _showTrayNotification = showTrayNotification;
        _isStoryMuted = isStoryMuted;
        _findOpenEngineAlert = findOpenEngineAlert;
        _getStoredStoryPaths = getStoredStoryPaths;
    }

    /// <summary>
    /// #8542: the forcing state of the finding's force-plan targets. A throw is logged and returned as a reason, so the
    /// notification still goes out and its T-SQL says the store was not checked.
    /// </summary>
    private async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)> ReadForcePlanTargetStatesAsync(AnalysisFinding finding)
    {
        if (_readForcePlanTargetStates is null)
            return (null, null);

        var targets = FactRemediation.ExtractPlanRegressionTargets(finding);
        if (targets.Count == 0)
            return (null, null);

        try
        {
            return await _readForcePlanTargetStates(finding.ServerId, targets).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "The forcing and automatic-plan-correction state read failed for server {ServerId}.", finding.ServerId);
            return (null, $"the forcing and automatic-plan-correction state read failed ({ex.GetType().Name}). Check get_plan_corrections and sys.query_store_plan before forcing.");
        }
    }

    /// <summary>
    /// Notifies at or above the configured severity, one e-mail per incident per cycle, led by the highest-severity member
    /// not cooling and naming the rest. A critical member (<see cref="CriticalSeverityCutoff"/>) has its own re-notify
    /// bucket. Never throws.
    /// </summary>
    public async Task NotifyAsync(IReadOnlyList<AnalysisFinding> findings)
    {
        if (findings is null || findings.Count == 0)
            return;

        // Bounds are enforced in the settings adapter (Dashboard clamps AnalysisNotifySeverity
        // to [0, 2] and AnalysisNotifyCooldownMinutes to [30, 10080]; Lite passes through);
        // the service consumes the already-clamped values.
        var threshold = _settings.AnalysisNotifySeverity;
        var cooldown = TimeSpan.FromMinutes(_settings.AnalysisNotifyCooldownMinutes);
        /* #3712: the one knob the routing gate takes — where a lone uncorroborated fact goes. Read once per
           batch like the threshold, so one cycle routes every incident by the same rule. */
        var uncorroboratedRoute = _settings.UncorroboratedFindingRoute;
        var now = DateTime.UtcNow;

        /* Drop entries UNSEEN for 2× cooldown so the dict stays bounded AND a resolved story becomes
           fresh again (#2054): last-SEEN, not last-notified — a standing ambient chain refreshes its
           bucket every cycle it fires and so never ages back into freshness while it persists, while
           a chain that genuinely stopped firing is forgotten and re-alerts on recurrence. If a key
           here also matches an incident in this batch, the per-incident seed below re-adds it from
           history; that's a wash, not a bug. Both key namespaces (page and digest, see BucketKey) age
           out through this one loop. */
        var pruneBefore = now - TimeSpan.FromTicks(cooldown.Ticks * 2);
        foreach (var stale in _cooldowns)
        {
            if (stale.Value.LastSeen < pruneBefore)
                _cooldowns.TryRemove(stale.Key, out _);
        }

        /* Group the notify-worthy findings by incident so co-firing symptoms collapse into ONE e-mail
           per cycle. The group token is the finding's IncidentId, falling back to its StoryPathHash
           when empty — a legacy or absolution finding has no incident id, and without the fallback
           every empty-id finding would collapse into a single bucket. ServerId is part of the key so
           two servers never share a bucket. GroupBy preserves first-seen order, keeping alert ordering
           stable. The severity floor stays UPSTREAM of the routing gate: a finding below it is not
           notify-worthy on any channel, and the gate only ever decides between the channels a
           notify-worthy finding may reach. */
        /* #7084: the measured-cost floors. A finding under its floor is a finding still (persisted, shown on every read
           surface) but not a page candidate, so it neither pages nor spends a bucket. The wait-profile cap is the one stateful
           floor: one page per server per story per 24 hours, read from this process's own stamp or, after a restart, from the
           alert log's last delivered page of that story (the seed read the page buckets use). */
        var eligible = new List<AnalysisFinding>();
        foreach (var f in findings)
        {
            if (f is null || f.Severity < threshold)
                continue;

            if (FindingPageFloor.HoldReason(f) is { } heldFor)
            {
                _logger.LogDebug($"AnalysisNotificationService: {f.RootFactKey} on {f.ServerName} not paged: {heldFor}");
                continue;
            }

            if (FindingPageFloor.IsCappedWaitProfile(f) && await IsCappedAsync(f, now))
            {
                _logger.LogDebug($"AnalysisNotificationService: {f.RootFactKey} on {f.ServerName} not paged: a page for this story went out in the last 24 hours.");
                continue;
            }

            eligible.Add(f);
        }

        /* #8012: the wider-path seed's store reads, shared by every member this call seeds. */
        var seedReads = new SeedReads();

        var incidents = eligible
            .GroupBy(f => $"{f.ServerId}:{IncidentToken(f)}");

        foreach (var incident in incidents)
        {
            /* Members ordered so the highest-severity finding leads and the rest are named as co-fired.
               Highest severity wins, root-key- then hash-tiebroken for a deterministic order (mirrors
               IncidentId.Compute's severity-desc, ordinal-root-key tiebreak). */
            var members = incident
                .OrderByDescending(f => f.Severity)
                .ThenBy(f => f.RootFactKey, StringComparer.Ordinal)
                .ThenBy(f => f.StoryPathHash, StringComparer.Ordinal)
                .ToList();

            /* ServerId is identical for every member (it is part of the group key); resolve once. */
            var serverId = _resolveServerId(members[0]);

            /* Honor per-server silencing (Dashboard "Silence All Alerts"). Checked after
               resolving serverId but before the cooldown seed/stamp, so a silenced server
               neither notifies nor consumes its cooldown — unsilencing resumes immediately. */
            if (_isServerSilenced is not null && _isServerSilenced(serverId))
                continue;

            /* #3712: confidence chooses the channel. Every member is classified on its corroboration
               COMPONENTS (a second fact in the chain, a matched co-fire check, or one of the two
               by-construction stories) — never on the confidence scalar — and the incident takes the
               PAGE road when any member earned it, the DIGEST road when none did. An uncorroborated
               single riding in a paging incident is named on the page as co-fired, exactly as before: it
               is accounted for by the corroborated finding it attached to, which is the "true and
               redundant" shape the live batch was made of. */
            var decisions = new Dictionary<AnalysisFinding, FindingRouteDecision>(ReferenceEqualityComparer.Instance);
            foreach (var m in members)
                decisions[m] = FindingRouting.Classify(m, uncorroboratedRoute, threshold);

            var anyPage = members.Any(m => decisions[m].Route == FindingRoute.Page);
            var route = anyPage ? FindingRoute.Page : FindingRoute.Digest;

            /* #7084 part 4: an engine alert already open on this server reached the operator, so a finding that would
               page attaches to it instead. The incident then takes the DIGEST road, which is exactly a held row: no channel,
               its own cooldown namespace (so the page buckets stay untouched and the finding pages as new the day the engine
               alert resolves), and one row per cooldown. */
            AlertAttachedToDto? attachedTo = null;
            if (route == FindingRoute.Page && _findOpenEngineAlert is not null)
            {
                try
                {
                    attachedTo = await _findOpenEngineAlert(serverId, now);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning($"AnalysisNotificationService: could not read the open engine alerts for {members[0].ServerName}: {ex.GetType().Name}: {ex.Message}");
                }

                if (attachedTo is not null)
                    route = FindingRoute.Digest;
            }

            /* Per-member re-notification bucket (escalate-on-CRITICAL): a CRITICAL-band member
               (severity >= the shared >= 1.5 cutoff) gets its OWN per-finding bucket
               (CriticalBucketKey), so a NEW critical symptom escalates past the incident dedup and e-mails
               even when the incident already alerted on another member. A below-critical member stays
               on the shared per-incident bucket, so co-fired non-critical symptoms remain one-e-mail-
               per-incident.

               #3712: the ROUTE is a key component. A digest-routed incident cools in its own namespace
               ("digest|…"), so the day its story gains corroboration — a fact joins the chain (a new
               hash, so a new key on either road) or a co-fire check starts matching (the SAME hash, a
               flipped route) — the page namespace holds no bucket for it and it pages as a NEW firing.
               Escalation is the corroboration event (design point 2); a digest entry must never be the
               cooldown that eats it. The page namespace keeps the pre-#3712 key text byte for byte. */
            string BucketKey(AnalysisFinding f)
            {
                var key = f.Severity >= CriticalSeverityCutoff
                    ? CriticalBucketKey(serverId, f)
                    : $"{serverId}:{IncidentToken(f)}";
                return route == FindingRoute.Digest ? DigestBucketPrefix + key : key;
            }

            /* Seed each not-yet-known PAGE bucket from the alert log on first lookup so a symptom that
               was DELIVERED shortly before an app restart is not re-fired afterward. The persisted
               equivalent is the latest DELIVERED-page row for that member's metric_name (which embeds the
               finding's hash) — #3916: a hold must be earned by a delivery. The seed used to read the
               latest row regardless of delivery, and a month-old undelivered row (no channel reached
               anyone) held one production story silent for 35 days; a row that reached no one now seeds
               nothing, so the story is heard on its next firing. Seeded buckets are Delivered by
               construction, because the read admits only delivered rows.
               History carries no severity, so the seed conservatively assumes the notify threshold —
               the minimum a notified finding can have had — and the first post-restart re-notify needs
               threshold + WorseningStep (#2054). Below-critical members share one bucket, so only the
               first (highest-severity) below-critical member — the one that would lead a
               below-critical e-mail — is looked up.

               #3712: the store's seed read EXCLUDES digest-routed rows (IAlertHistoryStore.GetLastDeliveredPageUtcAsync,
               every SKU), so a digest entry written before a restart cannot seed the page bucket of the
               escalation that follows it. The DIGEST namespace is deliberately NOT seeded: there is no
               route-filtered seed on the sender seam, and the cost of not having one is bounded and
               channel-free — after a restart a standing single is re-recorded in the ledger once, no
               channel is consulted, and the digest document reads distinct stories over its span rather
               than counting rows. */
            if (route == FindingRoute.Page)
            {
                foreach (var m in members)
                {
                    var seedKey = BucketKey(m);
                    if (_cooldowns.ContainsKey(seedKey))
                        continue;
                    var metricName = FindingMessageFormatter.MetricName(m);
                    var lastPersisted = FindingMessageFormatter.IncidentKey(m) is { } incidentKey
                        ? await _sender.GetLastIncidentPageUtcAsync(serverId, metricName, incidentKey)
                        : await _sender.GetLastDeliveredPageUtcAsync(serverId, metricName);
                    /* #8012: the page bucket is keyed on the story's hash, and the hash is the path, so a story that
                       LOSES a leaf (a fact falling off the chain, or an upgrade that moved an edge's bar) has a hash
                       with no bucket and no page row and would page as new, though it is less evidence than the
                       path already heard. A wider path of the same server and root with a delivered page row seeds
                       this bucket the same way a same-hash row does. A longer path or a different root finds
                       nothing here and still pages (#3712). */
                    if (!lastPersisted.HasValue && _getStoredStoryPaths is not null && m.Severity >= CriticalSeverityCutoff)
                        lastPersisted = await LastWiderPathPageUtcAsync(serverId, m, seedReads);
                    if (lastPersisted.HasValue)
                    {
                        /* #4732: a persisted notification time ahead of the clock (it stepped back across the restart)
                           seeds as this cycle's reading, the rule the gate below applies to an in-memory bucket. */
                        var seededAt = lastPersisted.Value > now ? now : lastPersisted.Value;
                        _cooldowns.TryAdd(seedKey, new BucketState(seededAt, threshold, now, Delivered: true));
                    }
                }
            }

            /* Lead = the highest-severity member whose bucket allows a notification (#2054
               fresh-or-worsening): a member with NO bucket is fresh and notifies; a member with a
               bucket re-notifies ONLY when it worsened by WorseningStep over the severity it last
               notified at AND its last notification is outside the cooldown (the cooldown keeps a
               rapidly-climbing story from e-mailing every analysis cycle; genuine escalation is
               band-jumping, and a new critical already gets its own fresh hash bucket). Steady
               severity holds forever while the story keeps firing — the whole point: an ambient
               fleet truth notifies once per server, not once per cooldown expiry. The whole incident
               is held only when EVERY member holds (send-if-any-fresh, unchanged).

               #3916: the steady-severity arm applies only to a bucket whose last send was DELIVERED. An
               undelivered story re-attempts once per cooldown (floor 30 min), not every cycle: every
               cycle would write a history row per story per analysis interval on a store with no channel
               configured — a row flood — and once per cooldown is the email family's effective bound.

               #3712: on the page road only a PAGE-routed member may lead — a digest-routed single in a
               paging incident is named as co-fired, never put at the head of a page it did not earn.
               On the digest road every member is digest-routed and any may lead. */
            AnalysisFinding? lead = null;
            foreach (var m in members)
            {
                if (route == FindingRoute.Page && decisions[m].Route != FindingRoute.Page)
                    continue;
                var gateKey = BucketKey(m);
                if (_cooldowns.TryGetValue(gateKey, out var state))
                {
                    /* #4732: a last-notified time AHEAD of the clock (it stepped back since the send) is replaced by
                       this cycle's reading and counted from there, so the cooldown holds one window from the first
                       cycle that sees the step, not the step plus the window. (This assembly does not reference
                       PerformanceMonitor.Common, where LastFiredStamp holds the rule for the stamps kept in maps.) */
                    if (state.LastNotified > now)
                    {
                        state = state with { LastNotified = now };
                        _cooldowns[gateKey] = state;
                    }

                    if (now - state.LastNotified < cooldown || (state.Delivered && m.Severity < state.LastNotifiedSeverity + WorseningStep))
                        continue;
                }
                lead = m;
                break;
            }

            if (lead is null)
            {
                /* Held entirely — still refresh every member's last-SEEN so a standing story keeps
                   its bucket alive (the prune horizon runs on LastSeen; see the field doc). */
                foreach (var m in members)
                {
                    if (_cooldowns.TryGetValue(BucketKey(m), out var held))
                        _cooldowns[BucketKey(m)] = held with { LastSeen = now };
                }

                continue;
            }

            try
            {
                /* #8542: the advice T-SQL gives no force statement for a plan the store blocks, and says so
                   when the store could not be read. */
                var (forcePlanStates, forcePlanStateNote) = await ReadForcePlanTargetStatesAsync(lead).ConfigureAwait(false);
                var context = FindingMessageFormatter.BuildContext(lead, threshold, forcePlanStates, forcePlanStateNote);

                /* #3712: the gate's decision rides the row on BOTH roads — a page says why it earned the
                   channel, a digest entry says why it did not — persisted as the trailing Routing member of
                   the context JSON, the way the fired tier rides for severity_source. Never rendered to a
                   channel: BuildContext's card is unchanged, and the digest road reaches no card. */
                var decision = decisions[lead];
                context.Routing = new AlertRoutingDto(decision.RouteText, decision.Reason);
                if (attachedTo is not null)
                {
                    context.Routing = new AlertRoutingDto(FindingRouting.RouteText(FindingRoute.Digest), OpenEngineAlerts.Reason(attachedTo));
                    context.AttachedTo = attachedTo;
                }

                /* Name the OTHER findings that co-fired in THIS incident, in the one message, so the
                   single alert still accounts for everything the incident surfaced. Reuses the shared
                   CoFiredSummary the viewer/MCP surfaces use, but with the INCIDENT-scoped lead-in so the
                   body matches the "Co-fired in this incident" heading (the default window wording would
                   be inaccurate here — these siblings are incident-scoped, not the whole run). Null (and
                   so no item) for a lone finding, leaving the message byte-identical to the pre-dedup
                   single-finding path. */
                var coFired = CoFiredSummary.Line(
                    CoFiredSummary.OtherTitles(FindingTitle(lead),
                        members.Select(m => (FindingTitle(m), m.Severity))),
                    leadIn: CoFiredSummary.IncidentLeadIn);
                if (coFired is not null)
                    context.Details.Add(new AlertDetailItem { Heading = "Co-fired in this incident", Body = coFired });

                /* SendFindingAlertAsync fans out to email + Slack + Teams and records the
                   alert per this app's cadence, and returns the AlertDelivery the row recorded
                   (#3916; null = the sender caught). Every send stamps the buckets' cooldown below —
                   that throttles a no-channel store to one re-attempt per cooldown rather than a row
                   per cycle — but only a DELIVERED send arms the #2054 hold. On the digest road
                   (#3712) the sender consults no channel and records the row with the digest
                   disposition; the same call, so the two roads cannot drift in what they persist. */
                var alert = new FindingAlert(
                    FindingMessageFormatter.MetricName(lead),
                    lead.ServerName,
                    FindingMessageFormatter.CurrentValue(lead),
                    threshold.ToString("F1"),
                    serverId,
                    context,
                    lead.Severity,
                    threshold,
                    FindingMessageFormatter.DetailText(lead, threshold),
                    /* The prose is not delivered, and the row still persists it. DetailText and
                       BuildContext's "Diagnosis" item are two renderings of the SAME values — story,
                       severity, notify threshold, confidence, fact count, database, window — so a channel
                       that renders the structured context and the prose prints every one of them twice.
                       They differ in labels ("Facts in chain" vs "Facts", one combined severity line vs
                       two fields) and in the window separator, so the textual equality in
                       AlertDetailText.ProseForDelivery cannot see that they are the same facts; the
                       producer has to say so. Delivery is the only half suppressed: DetailText remains
                       config_alert_log.detail_text, which is the sole copy of these facts on the surfaces
                       that render no structured context, and the input the mute pre-fill parses. */
                    DeliverDetailText: false,
                    Route: route,
                    /* #5632 Phase A: the metric name keeps eight characters of the hash; an investigation request
                       records the whole one. */
                    StoryPathHash: string.IsNullOrEmpty(lead.StoryPathHash) ? null : lead.StoryPathHash,
                    /* #6596: the request is held back only when EVERY member of the incident (the lead included) has a story the pass
                       labelled recurring at this hour. One page goes out per incident, so an unlabelled co-fired member is a
                       new problem and still needs its investigation. */
                    RecurringAtThisHour: members.All(m => RecurrenceLabeler.TryReadLabel(m.StoryText)?.RecurringAtThisHour == true),
                    IncidentKey: FindingMessageFormatter.IncidentKey(lead));

                /* #3916: the PAGE road queues. The page waits out the hold-back window with every other page
                   the fleet raises in it, and the flush decides — against the cap — whether it goes as its
                   own message or inside one summary. Keyed by the lead's page bucket key, so a re-report of
                   the same incident inside the window replaces its entry. NOTHING is stamped here: the
                   buckets are stamped by the flush, with what it delivered, and a page dropped at stop
                   leaves no trace to hold it. The tray balloon moved to the flush with the send. */
                if (route == FindingRoute.Page)
                {
                    var keyed = new List<(AnalysisFinding, string)>(members.Count);
                    foreach (var m in members)
                        keyed.Add((m, BucketKey(m)));
                    Enqueue(BucketKey(lead), new PendingPage(alert, lead, serverId, keyed));
                    continue;
                }

                /* The DIGEST road is unchanged and immediate: its delivery is the ledger row, it interrupts
                   no one, and it is not counted against the page cap. */
                var delivery = await _sender.SendFindingAlertAsync(alert);

                /* Stamp EVERY member's bucket (send-if-any-fresh, stamp-all): the e-mail named every
                   member, so none should re-fire until it WORSENS past what was just notified — the
                   just-led critical on its hash bucket, each co-fired critical on its own, and every
                   below-critical member on the shared incident bucket. Members arrive severity-DESC,
                   so the FIRST write to a shared bucket carries its highest member's severity; later
                   (lower) members must not overwrite it downward, or a mid-severity member would
                   spuriously "worsen" past the lowest next cycle. Stamped in the namespace of the road
                   taken (BucketKey), so a digest entry never occupies a page bucket. */
                /* #3916: what the hold is earned by. The page road is delivered when a channel sent
                   (email/webhook) OR a tray sink is wired — a wired sink is Dashboard's toast, raised just
                   above, and Dashboard is the only host that wires one (Lite and Darling wire none, so
                   there only a sent channel counts). The digest road is Delivered: its delivery IS the
                   ledger record — it never reaches a channel by design — and an undelivered digest bucket
                   would re-record a standing single every cooldown. */
                var delivered = route == FindingRoute.Digest
                    || delivery?.Sent == true
                    || _showTrayNotification is not null;

                var stamped = new HashSet<string>(StringComparer.Ordinal);
                foreach (var m in members)
                {
                    var key = BucketKey(m);
                    if (stamped.Add(key))
                        _cooldowns[key] = new BucketState(now, m.Severity, now, delivered);
                }
            }
            catch (Exception ex)
            {
                /* SendFindingAlertAsync is documented never to throw; this guards a
                   formatter defect so one bad incident cannot abort the rest. */
                _logger.LogError(ex, 
                    $"AnalysisNotificationService: failed to notify on incident {incident.Key}: {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    /// <summary>#7084: when each capped wait-profile story (server and story hash) last had a page DELIVERED, in this process
    /// (stamped by the flush with the buckets, never at enqueue). Seeded lazily
    /// from the alert log, so a restart does not open a second page inside the 24 hours.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _waitProfilePagedAt = new();

    private string CapKey(AnalysisFinding f) => $"{_resolveServerId(f)}|{f.StoryPathHash}";

    /// <summary>#7084: true when this capped story paged inside <see cref="FindingPageFloor.WaitProfileCap"/>. A first
    /// lookup in this process reads the last DELIVERED page from the alert log (digest rows excluded, as for the page buckets).</summary>
    private async Task<bool> IsCappedAsync(AnalysisFinding f, DateTime now)
    {
        var key = CapKey(f);
        if (!_waitProfilePagedAt.TryGetValue(key, out var last))
        {
            var persisted = await _sender.GetLastDeliveredPageUtcAsync(_resolveServerId(f), FindingMessageFormatter.MetricName(f));
            if (persisted is not { } p)
                return false;
            last = p > now ? now : p;
            _waitProfilePagedAt[key] = last;
        }

        if (now - last < FindingPageFloor.WaitProfileCap)
            return true;

        _waitProfilePagedAt.TryRemove(key, out _);
        return false;
    }

    /// <summary>Queues one page for the hold-back window (#3916); the first enqueue of a window arms the
    /// one-shot flush timer. A re-report of a queued key replaces its entry. Dropped after
    /// <see cref="Dispose"/>.</summary>
    private void Enqueue(string key, PendingPage page)
    {
        lock (_pendingLock)
        {
            if (_disposed)
                return;
            _pending[key] = page;
            _flushTimer ??= new Timer(_ => _ = FlushPendingAsync(), null, _holdBack, Timeout.InfiniteTimeSpan);
        }
    }

    /// <summary>
    /// Delivers every queued page (#3916). Internal so tests can flush. Serialized, never throws.
    /// <para>Each page is re-checked for silence and mute, and a dropped one is not stamped. Over
    /// <see cref="IAlertSettings.AnalysisPageCap"/>, one summary names every page and stamps every member. Pages are
    /// ordered newest analysis first, then severity.</para>
    /// </summary>
    internal async Task FlushPendingAsync()
    {
        await _flushGate.WaitAsync().ConfigureAwait(false);
        try
        {
            Dictionary<string, PendingPage> batch;
            lock (_pendingLock)
            {
                batch = _pending;
                _pending = new Dictionary<string, PendingPage>(StringComparer.Ordinal);
                _flushTimer?.Dispose();
                _flushTimer = null;
                if (_disposed)
                    return;
            }

            if (batch.Count == 0)
                return;

            var live = new List<PendingPage>(batch.Count);
            foreach (var page in batch.Values)
            {
                if (_isServerSilenced is not null && _isServerSilenced(page.ServerId))
                    continue;
                if (_isStoryMuted is not null && await IsMutedAsync(page).ConfigureAwait(false))
                    continue;
                live.Add(page);
            }

            if (live.Count == 0)
                return;

            live = live
                .OrderByDescending(p => p.Lead.AnalysisTime)
                .ThenByDescending(p => p.Lead.Severity)
                .ToList();

            var cap = Math.Max(1, _settings.AnalysisPageCap);
            if (live.Count <= cap)
            {
                foreach (var page in live)
                {
                    try
                    {
                        var delivery = await _sender.SendFindingAlertAsync(page.Alert).ConfigureAwait(false);

                        /* Always raise the tray balloon for a notify-worthy incident (user choice), the
                           same visible signal threshold alerts already pop — so a local-only user with no
                           email/webhook still sees it. No-op when the host wired no sink (Lite, Darling) or
                           tray notifications are disabled (the sink checks the pref). Page road only. */
                        if (_showTrayNotification is not null)
                        {
                            var (title, message) = FindingMessageFormatter.BalloonText(page.Lead);
                            _showTrayNotification(title, message);
                        }

                        Stamp(page, delivery?.Sent == true || _showTrayNotification is not null, DateTime.UtcNow);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, 
                            $"AnalysisNotificationService: failed to deliver a held page for {page.Alert.MetricName} on {page.Alert.ServerName}: {ex.GetType().Name}: {ex.Message}");
                    }
                }

                return;
            }

            /* Over the cap: ONE summary naming every page. The sender records one row per named incident,
               each carrying the summary's delivery, so the restart seed finds every named story. */
            var summaryDelivery = await _sender.SendFindingSummaryAsync(live.Select(p => p.Alert).ToList()).ConfigureAwait(false);
            if (_showTrayNotification is not null)
            {
                var servers = live.Select(p => p.ServerId).Distinct(StringComparer.Ordinal).Count();
                _showTrayNotification(
                    $"Analysis: {live.Count} findings on {servers} server{(servers == 1 ? "" : "s")}",
                    string.Join("; ", live.Take(3).Select(p => FindingMessageFormatter.BalloonText(p.Lead).Title))
                        + (live.Count > 3 ? $"; +{live.Count - 3} more" : ""));
            }

            var delivered = summaryDelivery?.Sent == true || _showTrayNotification is not null;
            var at = DateTime.UtcNow;
            foreach (var page in live)
                Stamp(page, delivered, at);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, $"AnalysisNotificationService: page flush failed: {ex.GetType().Name}: {ex.Message}");
        }
        finally
        {
            _flushGate.Release();
        }
    }

    /// <summary>The flush's mute re-check. Fails OPEN: a mute read that throws delivers the page, because a
    /// page lost to a read error is worse than one delivered past a rule written inside the window.</summary>
    private async Task<bool> IsMutedAsync(PendingPage page)
    {
        try
        {
            return await _isStoryMuted!(page.Lead.ServerId, page.Lead.StoryPathHash ?? string.Empty).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, $"AnalysisNotificationService: mute re-check failed for {page.Alert.MetricName}: {ex.GetType().Name}: {ex.Message}");
            return false;
        }
    }

    /// <summary>
    /// Stamps every member's bucket, since the page named them all. Members arrive severity-descending, so a shared bucket
    /// keeps the highest severity. <paramref name="delivered"/> arms the #2054 hold (#3916).
    /// </summary>
    private void Stamp(PendingPage page, bool delivered, DateTime at)
    {
        /* #7084: a capped wait-profile story's 24 hours start when its page was DELIVERED, the same stamp the #2054 hold
           follows, not when it was queued. A page that reached no channel leaves the story open to re-attempt after one
           cooldown, which is also what the restart seed (the last delivered page in the alert log) answers. */
        if (delivered && FindingPageFloor.IsCappedWaitProfile(page.Lead))
            _waitProfilePagedAt[CapKey(page.Lead)] = at;

        var stamped = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (m, key) in page.Members)
        {
            if (stamped.Add(key))
                _cooldowns[key] = new BucketState(at, m.Severity, at, delivered);
        }
    }

    /// <summary>
    /// Cancels the hold-back timer and DROPS every queued page unstamped and unrecorded (#3916). A page lost
    /// at stop leaves no row and no bucket, so nothing holds its story and the next run re-attempts it.
    /// </summary>
    public void Dispose()
    {
        lock (_pendingLock)
        {
            _disposed = true;
            _pending.Clear();
            _flushTimer?.Dispose();
            _flushTimer = null;
        }
    }

    /// <summary>
    /// The key prefix a digest-routed incident cools under (#3712). The page namespace has none, so restart-seeded and
    /// in-process page keys match. A pipe cannot occur in a serverId or StoryPathHash.
    /// </summary>
    private const string DigestBucketPrefix = "digest|";

    /// <summary>
    /// The store reads one <see cref="NotifyAsync"/> call makes for the wider-path seed (#8012): each (server, root)
    /// path list and each candidate's page row is read at most once per call, however many members ask.
    /// </summary>
    private sealed class SeedReads
    {
        public Dictionary<(int ServerId, string RootFactKey), IReadOnlyList<StoredStoryPath>> Paths { get; } = new();
        public Dictionary<(string ServerId, string MetricName), DateTime?> PageRows { get; } = new();
    }

    /// <summary>
    /// Newest delivered page time of a wider path (fact keys a strict superset of <paramref name="m"/>'s
    /// <see cref="AnalysisFinding.PathKeys"/>) for the same server and root (#8012), or null. Stored rows keep only the
    /// rendered path, so a candidate with more segments than facts is skipped. A failed read returns null and pages.
    /// </summary>
    private async Task<DateTime?> LastWiderPathPageUtcAsync(string serverId, AnalysisFinding m, SeedReads reads)
    {
        if (string.IsNullOrEmpty(m.RootFactKey) || m.PathKeys.Count == 0)
            return null;
        try
        {
            if (!reads.Paths.TryGetValue((m.ServerId, m.RootFactKey), out var stored))
            {
                stored = await _getStoredStoryPaths!(m.ServerId, m.RootFactKey).ConfigureAwait(false);
                reads.Paths[(m.ServerId, m.RootFactKey)] = stored;
            }

            DateTime? newest = null;
            foreach (var candidate in stored)
            {
                if (candidate.StoryPathHash == m.StoryPathHash)
                    continue;
                var candidateKeys = candidate.StoryPath.Split(StoryPathSeparator, StringSplitOptions.None);
                if (candidateKeys.Length != candidate.FactCount
                    || candidateKeys.Length <= m.PathKeys.Count
                    || !m.PathKeys.All(k => Array.IndexOf(candidateKeys, k) >= 0))
                    continue;

                var metricName = FindingMessageFormatter.MetricName(candidate.Category, candidate.StoryPathHash);
                if (!reads.PageRows.TryGetValue((serverId, metricName), out var page))
                {
                    page = await _sender.GetLastDeliveredPageUtcAsync(serverId, metricName);
                    reads.PageRows[(serverId, metricName)] = page;
                }
                if (page.HasValue && (newest is null || page.Value > newest.Value))
                    newest = page;
            }
            return newest;
        }
        catch (Exception ex)
        {
            _logger.LogError($"AnalysisNotificationService: wider-path lookup failed for {FindingMessageFormatter.MetricName(m)}: {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>The join string of a rendered story path (InferenceEngine.BuildStory), the one spelling a stored row keeps.</summary>
    private const string StoryPathSeparator = " → ";

    /// <summary>
    /// The batch/cooldown grouping token for a finding: its incident id, or its StoryPathHash when the incident
    /// id is empty (legacy and absolution findings), so those stay one bucket per finding.
    /// </summary>
    private static string IncidentToken(AnalysisFinding f) =>
        string.IsNullOrEmpty(f.IncidentId) ? f.StoryPathHash : f.IncidentId;

    /// <summary>
    /// A critical finding's page bucket. A same-statement pile-up's hash names the statement but not the database, and the
    /// queue keeps one page per key, so its key also holds the incident, which is one per statement and database (#13707).
    /// </summary>
    private static string CriticalBucketKey(string serverId, AnalysisFinding f) =>
        f.RootFactKey == SameStatementPileupDetector.RootFactKey
            ? $"{serverId}:{f.StoryPathHash}:{IncidentToken(f)}"
            : $"{serverId}:{f.StoryPathHash}";

    /// <summary>
    /// A finding's title for the co-fired cross-reference: its advice headline when the shared library has one,
    /// else its root fact key, finally its category. Matches the viewer and MCP co-fired surfaces.
    /// </summary>
    private static string FindingTitle(AnalysisFinding f) =>
        FactAdvice.GetForFinding(f)?.Headline
            ?? (string.IsNullOrEmpty(f.RootFactKey) ? FindingCategoryNames.DisplayName(f.Category) : f.RootFactKey);
}

/// <summary>
/// Composes the arguments for an analysis-finding notification. The engine never populates
/// <see cref="AnalysisFinding.StoryText"/>, so the message is built from the structured fields and drill-down.
/// </summary>
internal static class FindingMessageFormatter
{
    private const int FieldValueLimit = 300;

    /// <summary>
    /// Alert metric name. The "Analysis: " prefix groups these in the Alerts tab, and the short hash suffix makes
    /// each finding unique so the {serverId}:{metricName} cooldown cannot collapse two findings sharing a Category.
    /// </summary>
    public static string MetricName(AnalysisFinding finding) => MetricName(finding.Category, finding.StoryPathHash);

    /// <summary>The same name from a stored row's category and hash (#8012: the wider-path seed's page-row lookup).</summary>
    public static string MetricName(string? category, string? storyPathHash)
    {
        var hash = storyPathHash ?? string.Empty;
        var shortHash = hash.Length >= 8 ? hash[..8] : hash;
        return $"Analysis: {(string.IsNullOrEmpty(category) ? "finding" : category)} [{shortHash}]";
    }

    /// <summary>
    /// Headline value — the root fact and its value, plus baseline context for anomaly findings.
    /// </summary>
    public static string CurrentValue(AnalysisFinding finding)
    {
        var root = string.IsNullOrEmpty(finding.RootFactKey) ? FindingCategoryNames.DisplayName(finding.Category) : finding.RootFactKey;
        var sb = new StringBuilder(root);

        if (finding.RootFactValue.HasValue)
            sb.Append($" ({finding.RootFactValue.Value:F1})");

        if (finding.RootFactMetadata is { Count: > 0 })
        {
            var baseline = BaselineContextFormatter.FormatBaselineContext(finding.RootFactMetadata, plainWording: true);
            if (baseline is { Count: > 0 })
            {
                var parts = baseline.Select(kv => $"{Humanize(kv.Key)} {kv.Value}");
                sb.Append(" — ").Append(string.Join(", ", parts));
            }
        }

        return sb.ToString();
    }

    /// <summary>
    /// Tray-balloon title and message for a finding. Concise because balloons truncate. The title names the
    /// category and server. The message is the headline value, prefixed with the database when database-scoped.
    /// </summary>
    public static (string Title, string Message) BalloonText(AnalysisFinding finding)
    {
        var category = string.IsNullOrEmpty(finding.Category) ? "Performance finding" : FindingCategoryNames.DisplayName(finding.Category);
        var server = string.IsNullOrEmpty(finding.ServerName) ? "this server" : finding.ServerName;
        var title = $"Analysis: {category} on {server}";

        var message = CurrentValue(finding);
        if (!string.IsNullOrEmpty(finding.DatabaseName))
            message = $"{finding.DatabaseName}: {message}";

        return (title, message);
    }

    /// <summary>
    /// Plain-text detail block: the causal chain and supporting metadata. Used as the alert's <c>detailText</c>
    /// (Lite persists it on every analysis row, Dashboard on the no-channel "tray" fallback row).
    /// </summary>
    public static string DetailText(AnalysisFinding finding, double notifyThreshold)
    {
        var sb = new StringBuilder();
        sb.AppendLine($"  Story: {finding.StoryPath}");
        sb.AppendLine($"  Severity: {finding.Severity:F2} (notify threshold {notifyThreshold:F1})");
        sb.AppendLine($"  Confidence: {finding.Confidence:F2}");
        sb.AppendLine($"  Facts in chain: {finding.FactCount}");

        if (!string.IsNullOrEmpty(finding.DatabaseName))
            sb.AppendLine($"  Database: {finding.DatabaseName}");

        if (finding.TimeRangeStart.HasValue && finding.TimeRangeEnd.HasValue)
            sb.AppendLine($"  Window: {finding.TimeRangeStart.Value:u} - {finding.TimeRangeEnd.Value:u}");

        return sb.ToString().TrimEnd();
    }

    /// <summary>
    /// The <see cref="AlertContext"/> for the template: Diagnosis, then Advice/Remediation, then the drill-down.
    /// <para>#3612: order matters on Slack, which keeps the leading details that fit its 50-block budget and drops the
    /// rest. Add new items after anything more important.</para>
    /// </summary>
    /// <param name="forcePlanStates">#8542: forcing state of the force-plan targets. Null withholds no statement.</param>
    /// <param name="forcePlanStateUnavailableReason">Why that state could not be read, stated at the top of the T-SQL.</param>
    public static AlertContext BuildContext(
        AnalysisFinding finding,
        double notifyThreshold,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? forcePlanStates = null,
        string? forcePlanStateUnavailableReason = null)
    {
        var context = new AlertContext();

        /* Diagnosis summary — fits inside the 600px email template (label column 120px, value column ~480px). */
        var diagnosis = new AlertDetailItem { Heading = "Diagnosis" };
        diagnosis.Fields.Add(("Story", finding.StoryPath ?? string.Empty));
        diagnosis.Fields.Add(("Severity", finding.Severity.ToString("F2")));
        diagnosis.Fields.Add(("Notify threshold", notifyThreshold.ToString("F1")));
        diagnosis.Fields.Add(("Confidence", finding.Confidence.ToString("F2")));
        diagnosis.Fields.Add(("Facts", finding.FactCount.ToString()));
        if (!string.IsNullOrEmpty(finding.DatabaseName))
            diagnosis.Fields.Add(("Database", finding.DatabaseName));
        if (finding.TimeRangeStart.HasValue && finding.TimeRangeEnd.HasValue)
            diagnosis.Fields.Add(("Window", $"{finding.TimeRangeStart.Value:u} → {finding.TimeRangeEnd.Value:u}"));
        context.Details.Add(diagnosis);

        /* Advice (Investigation/Remediation prose) + generated remediation T-SQL, when the
           shared analysis library has a block for this finding's root fact-key. Inserted
           after Diagnosis and before the drill-down so every surface renders the same order:
           Diagnosis → Advice → Remediation T-SQL → drill-down. */
        var advice = FactAdvice.GetForFinding(finding, forcePlanStates, forcePlanStateUnavailableReason);
        if (advice is not null)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = advice.Headline,
                Body = $"Investigation: {advice.Investigation}\n\nRemediation: {advice.Remediation}"
            });

            if (!string.IsNullOrEmpty(advice.RemediationTsql))
            {
                context.Details.Add(new AlertDetailItem
                {
                    Heading = "Remediation T-SQL",
                    Body = advice.RemediationTsql,
                    IsCodeBlock = true,
                    /* Structured, typed payload for an in-app Apply (PR-B). Rides in the
                       persisted contextJson; may be null (e.g. PARAMETER_SENSITIVITY has
                       advice + prose but no force action), in which case no Apply affordance
                       is offered. Built from the same drill-down the preview rendered. */
                    Remediation = FactRemediation.BuildAction(finding)
                });
            }
        }

        /* B3 Phase 3 (PR-B): the DESTRUCTIVE "Enable RCSI (advanced)" affordance is a
           SEPARATE detail item from the always-safe DB-config Apply — a distinct view
           with its own singular Remediation (FactKey "RCSI"), so the two Apply buttons
           live on two views and can never cross. Emitted on ANY config_issues-bearing
           finding where RCSI is OFF + the §3.3 enrichment is present (BuildRcsiAction
           returns non-null); it is NOT gated behind the always-safe block's
           advice.RemediationTsql condition (a finding can offer RCSI even when no
           always-safe setting is wrong). The risk-of-not-changing figures are captured
           HERE (the finding is in hand) onto the action so the in-app dialog renders the
           REAL numbers at apply time; the in-app consent gate is what makes it live. */
        var rcsiAction = FactRemediation.BuildRcsiAction(finding);
        if (rcsiAction is not null)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = "Enable RCSI (advanced)",
                Body = FactRemediation.GenerateRcsiPreview(finding),
                IsCodeBlock = true,
                Remediation = rcsiAction
            });

            /* Cross-surface disclosure (§6): the two-sided risk renders as READ-ONLY
               prose on email (both bodies) / webhook (all flow from context.Details) —
               you cannot consent through an email, so there is NO checkbox gate off-app.
               The in-app dialog renders the SAME RiskDisclosure as acknowledge-each-risk
               checkboxes (the only surface that ENFORCES consent). Built from advice.Risks
               (FactAdvice.GetForFinding), which the MCP findings output also reads. */
            var risksBody = RenderRiskDisclosureBody(advice?.Risks);
            if (risksBody is not null)
            {
                context.Details.Add(new AlertDetailItem
                {
                    Heading = "RCSI — risks of changing / not changing",
                    Body = risksBody
                });
            }
        }

        /* Drill-down values are anonymous types behind object (a bare object, or a
           List<object> of them). Round-trip through System.Text.Json and walk as
           JsonElement — robust to any shape DrillDownCollector emits. */
        if (finding.DrillDown is { Count: > 0 })
        {
            foreach (var (key, value) in finding.DrillDown)
            {
                if (value is not null && DrillDownItem(key, value) is { } item)
                    context.Details.Add(item);
            }
        }

        /* #1140: derive dedup incidents from the drill-down so this (secondary, anomaly) alert path
           carries the SAME fingerprints as the live "Detected" path. Deadlock -> involved-object set,
           blocking -> contentious object / query pair, query/CPU -> query_hash. Appended after the
           detail items, so the existing Diagnosis->Advice->drill-down order is preserved. */
        AlertIncidentRenderer.Apply(context, BuildIncidents(finding));

        return context;
    }

    /// <summary>
    /// The dedup key of a finding whose metric name does not name its incident, else null. Only a same-statement pile-up has one:
    /// its metric name is the same for one statement in two databases (#13707, #13710).
    /// </summary>
    public static string? IncidentKey(AnalysisFinding finding) =>
        finding.RootFactKey == SameStatementPileupDetector.RootFactKey ? PileupIncident(finding)?.DedupKey : null;

    private static AlertIncident? PileupIncident(AnalysisFinding finding)
    {
        var database = finding.DatabaseName;
        return AlertFingerprint.ForKey(finding.ServerName ?? string.Empty, FindingSummary.IncidentKind, finding.IncidentId ?? string.Empty,
            string.IsNullOrEmpty(database) ? System.Array.Empty<string>() : new[] { database }, database: database);
    }

    /// <summary>
    /// #1140: dedup incidents from the drill-down, using the live builders' groupers and fingerprint so both paths produce
    /// the same key. Empty when nothing is fingerprintable.
    /// </summary>
    private static List<AlertIncident> BuildIncidents(AnalysisFinding finding)
    {
        var result = new List<AlertIncident>();

        if (finding.RootFactKey == SameStatementPileupDetector.RootFactKey)
        {
            if (PileupIncident(finding) is { } pileup)
                result.Add(pileup);
            return result;
        }

        if (finding.DrillDown is not { Count: > 0 })
            return result;

        /* Not ServerIdentity: finding.ServerName is the STORAGE name (host[:database][:RO]) on both Darling call
           sites and in Lite, and the store id is a hash of that same string, so it is already unique per
           registration. The display-name collision the alert engine suffixes for cannot occur here, and
           suffixing would re-key every live analysis incident for nothing. */
        var server = finding.ServerName ?? string.Empty;

        if (TryGetRows(finding.DrillDown, "top_deadlocks", out var deadlockRows))
        {
            var events = deadlockRows.Select(r =>
                new DeadlockIncidentGrouper.DeadlockEvent(SplitObjects(GetField(r, "objects"))));
            result.AddRange(DeadlockIncidentGrouper.Group(server, events).Select(g => g.Incident));
            return result;
        }

        if (TryGetRows(finding.DrillDown, "top_blocking_chains", out var blockingRows))
        {
            var events = blockingRows.Select(r => new BlockingIncidentGrouper.BlockedEvent(
                GetField(r, "database"), GetField(r, "contentious_object"),
                GetField(r, "blocked_sql"), GetField(r, "blocking_sql"), GetLongField(r, "wait_time_ms"),
                /* #4348: the withheld-chain key reads the lock mode, so this producer must pass it too (both
                   drill-down collectors emit lock_mode on every top_blocking_chains row), or one chain gets
                   one dedup key here and another from the live alert and get_blocking. */
                GetField(r, "lock_mode")));
            result.AddRange(BlockingIncidentGrouper.Group(server, events).Select(g => g.Incident));
            return result;
        }

        /* Query / CPU findings: one incident per distinct query_hash across any drill-down section. */
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, value) in finding.DrillDown)
        {
            if (value is null)
                continue;
            foreach (var row in AsRows(value))
            {
                var queryHash = GetField(row, "query_hash");
                if (string.IsNullOrEmpty(queryHash) || !seen.Add(queryHash))
                    continue;
                var db = GetField(row, "database");
                var incident = AlertFingerprint.ForKey(server, AlertFingerprint.Query, queryHash,
                    string.IsNullOrEmpty(db) ? System.Array.Empty<string>() : new[] { db });
                if (incident is not null)
                    result.Add(incident);
            }
        }
        return result;
    }

    private static bool TryGetRows(Dictionary<string, object> drillDown, string key, out List<JsonElement> rows)
    {
        rows = (drillDown.TryGetValue(key, out var value) && value is not null)
            ? AsRows(value)
            : new List<JsonElement>();
        return rows.Count > 0;
    }

    /// <summary>Round-trips a drill-down value (anonymous object or List&lt;object&gt;) through JSON and
    /// returns its object rows — the same robust shape-walk <see cref="FlattenInto"/> relies on.</summary>
    private static List<JsonElement> AsRows(object value)
    {
        var rows = new List<JsonElement>();
        try
        {
            var element = JsonSerializer.SerializeToElement(value);
            if (element.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in element.EnumerateArray())
                    if (item.ValueKind == JsonValueKind.Object)
                        rows.Add(item);
            }
            else if (element.ValueKind == JsonValueKind.Object)
            {
                rows.Add(element);
            }
        }
        catch { /* unexpected shape -> no rows */ }
        return rows;
    }

    private static string GetField(JsonElement row, string name) =>
        row.ValueKind == JsonValueKind.Object && row.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.String
            ? p.GetString() ?? string.Empty
            : string.Empty;

    private static long GetLongField(JsonElement row, string name) =>
        row.ValueKind == JsonValueKind.Object && row.TryGetProperty(name, out var p)
            && p.ValueKind == JsonValueKind.Number && p.TryGetInt64(out var v)
            ? v : 0L;

    private static string[] SplitObjects(string joined) =>
        string.IsNullOrWhiteSpace(joined)
            ? System.Array.Empty<string>()
            : joined.Split(", ", StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    /// <summary>
    /// The <see cref="RiskDisclosure"/> as prose for email and webhook, blank lines between sections so each is a
    /// paragraph. Null when there is nothing to disclose.
    /// </summary>
    private static string? RenderRiskDisclosureBody(RiskDisclosure? risks)
    {
        if (risks is null ||
            (risks.RisksOfChanging.Count == 0 && risks.RisksOfNotChanging.Count == 0))
            return null;

        var sb = new StringBuilder();
        sb.Append("Risks of CHANGING:");
        foreach (var r in risks.RisksOfChanging)
            sb.Append("\n\n• ").Append(r.Text);
        sb.Append("\n\nRisks of NOT changing:");
        foreach (var r in risks.RisksOfNotChanging)
            sb.Append("\n\n• ").Append(r.Text);
        return sb.ToString();
    }

    /// <summary>How many rows of an array-shaped drill-down reach the alert. The collectors write five;
    /// three is what a chat card can carry and still be read as a card.</summary>
    private const int DrillDownRowLimit = 3;

    /// <summary>
    /// One drill-down section as a detail item, or null when its shape is unexpected or empty. Shared with Darling's
    /// re-mask of stored finding alerts (#4005, #4012), so a rewritten row matches.
    /// </summary>
    internal static AlertDetailItem? DrillDownItem(string key, object value)
    {
        var item = new AlertDetailItem { Heading = DrillDownHeading(key) };
        try
        {
            FlattenInto(item, JsonSerializer.SerializeToElement(value));
        }
        catch
        {
            /* Unexpected value shape — skip this drill-down entry, keep the rest. */
            return null;
        }

        return item.Fields.Count > 0 ? item : null;
    }

    /// <summary>The heading a drill-down section's detail item carries: its key, humanized.</summary>
    internal static string DrillDownHeading(string key) => Humanize(key);

    /// <summary>
    /// Flattens a drill-down value into label/value fields. Arrays stop at <see cref="DrillDownRowLimit"/>.
    /// <para>#3644: an array of objects also fills <see cref="AlertDetailItem.Records"/>, because Slack's two-column grid
    /// would set one row's text beside the next row's hash.</para>
    /// </summary>
    private static void FlattenInto(AlertDetailItem item, JsonElement element)
    {
        var fields = item.Fields;
        switch (element.ValueKind)
        {
            case JsonValueKind.Array:
                var index = 0;
                var allObjects = true;
                foreach (var child in element.EnumerateArray())
                {
                    if (index >= DrillDownRowLimit)
                        break;
                    index++;

                    if (child.ValueKind == JsonValueKind.Object)
                    {
                        foreach (var prop in child.EnumerateObject())
                            fields.Add(($"#{index} {Humanize(prop.Name)}", ScalarText(prop.Value)));
                        item.Records.Add(ToRecord(index, child));
                    }
                    else
                    {
                        allObjects = false;
                        fields.Add(($"#{index}", ScalarText(child)));
                    }
                }

                if (!allObjects)
                    item.Records.Clear();
                break;

            case JsonValueKind.Object:
                foreach (var prop in element.EnumerateObject())
                    fields.Add((Humanize(prop.Name), ScalarText(prop.Value)));
                break;

            default:
                fields.Add(("value", ScalarText(element)));
                break;
        }
    }

    /// <summary>
    /// One drill-down row as an <see cref="AlertDetailRecord"/> (#3644): non-empty scalars as the summary, text properties
    /// whole in <see cref="AlertDetailRecord.Texts"/> because collectors bound them and Slack states its own cut.
    /// </summary>
    private static AlertDetailRecord ToRecord(int ordinal, JsonElement row)
    {
        var summary = new StringBuilder();
        var texts = new List<(string Label, string Text)>();
        foreach (var prop in row.EnumerateObject())
        {
            var label = Humanize(prop.Name);
            if (IsTextProperty(prop.Name) && prop.Value.ValueKind == JsonValueKind.String)
            {
                var text = prop.Value.GetString();
                if (!string.IsNullOrEmpty(text))
                    texts.Add((label, text));
                continue;
            }

            var value = prop.Value.ValueKind switch
            {
                JsonValueKind.Null => string.Empty,
                JsonValueKind.Number => SummaryNumber(prop.Value),
                _ => ScalarText(prop.Value)
            };
            if (value.Length == 0)
                continue;

            if (summary.Length > 0)
                summary.Append(" · ");
            summary.Append(label).Append(": ").Append(value);
        }

        return new AlertDetailRecord(ordinal, summary.ToString(), texts);
    }

    /// <summary>
    /// Whether a drill-down property carries SQL text (#3644). Collectors name these by suffix. A hash is a scalar.
    /// </summary>
    private static bool IsTextProperty(string name) =>
        name.EndsWith("_text", StringComparison.OrdinalIgnoreCase)
        || name.EndsWith("_sql", StringComparison.OrdinalIgnoreCase)
        || name.EndsWith("_statement", StringComparison.OrdinalIgnoreCase)
        || name.Equals("sql", StringComparison.OrdinalIgnoreCase)
        || name.Equals("text", StringComparison.OrdinalIgnoreCase);

    /// <summary>A JSON number for a summary line: integral values with group separators
    /// (<c>3,088,689</c>), fractional ones to at most two decimals (<c>14.2</c>, <c>221.37</c>), invariant
    /// culture. The flat field keeps the raw digits.</summary>
    private static string SummaryNumber(JsonElement number)
    {
        if (number.TryGetInt64(out var whole))
            return whole.ToString("N0", CultureInfo.InvariantCulture);
        if (number.TryGetDouble(out var real))
            return Math.Floor(real) == real && Math.Abs(real) < 1e15
                ? real.ToString("N0", CultureInfo.InvariantCulture)
                : real.ToString("#,##0.##", CultureInfo.InvariantCulture);
        return number.GetRawText();
    }

    /// <summary>Renders a single JSON value as truncated display text.</summary>
    private static string ScalarText(JsonElement element)
    {
        return element.ValueKind switch
        {
            JsonValueKind.String => Truncate(element.GetString() ?? string.Empty),
            JsonValueKind.Number => element.GetRawText(),
            JsonValueKind.True => "true",
            JsonValueKind.False => "false",
            JsonValueKind.Null => string.Empty,
            // Nested object/array — show compact raw JSON rather than recursing further.
            _ => Truncate(element.GetRawText())
        };
    }

    /// <summary>Turns a snake_case key into spaced Title Case ("top_blocking_chains" -> "Top Blocking Chains").</summary>
    private static string Humanize(string key)
    {
        if (string.IsNullOrEmpty(key))
            return key;

        var words = key.Replace('_', ' ').Split(' ', StringSplitOptions.RemoveEmptyEntries);
        return string.Join(' ', words.Select(w => char.ToUpperInvariant(w[0]) + w[1..]));
    }

    private static string Truncate(string text)
    {
        if (text.Length <= FieldValueLimit)
            return text;

        /* A cut that would end on the high half of a surrogate pair ends one character earlier (#11625). */
        var cut = char.IsHighSurrogate(text[FieldValueLimit - 1]) ? FieldValueLimit - 1 : FieldValueLimit;
        return text[..cut] + "…";
    }
}
