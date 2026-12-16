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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Evaluates user-authored custom alert rules (#3285) on the service sweep — one generic loop, not N
/// hardcoded checks. Called per server (like the self-alert pass) from ABOVE the connect gate, so a rule can
/// still evaluate the collected store for a server that is currently disconnected.
///
/// <para>For each enabled rule applicable to the server: compile the rule's Scalar compose metric scoped to
/// that server, run it on the VIEWER-role pool (which carries the <c>statement_timeout</c> cap and the
/// least-privilege ACL — never the worker's owner/superuser pool), apply the predicate + the shared
/// <see cref="AlertPersistenceGate"/>, and deliver a fire / resolve through the SAME
/// <see cref="IAlertDeliverer"/> the built-in alerts use, keyed on <c>metric_name = "Custom:&lt;rule_id&gt;"</c>
/// (rename-safe, collision-free with built-in metric names). Anti-flap is the persistence gate, not a cooldown:
/// firing is edge-triggered, so a still-true condition does not re-nag and needs no cooldown suppressant, and
/// the persisted state makes a restart not re-fire an already-open incident.</para>
///
/// <para>No-data (an empty window, or an always-NULL measure such as ACU headroom on a provisioned instance)
/// FREEZES the streak — it is never a breach and never a clear — so a data gap neither fires nor resolves.
/// The exception is a rule on a source whose rows exist only while something is happening (<c>running_jobs</c>,
/// <see cref="MeasureCatalog.RowsExistOnlyWhileActive"/>, #10193): there an empty window is a CLEAR sample, because
/// no rows is how that source says nothing is running, but only when that server's collector logged a successful run in the window
/// (<see cref="CollectorRanInWindowAsync"/>): a collector that timed out proves nothing, so that window freezes like any other gap. A rule that no longer parses (a measure drifted out of the catalog) is logged and skipped rather than
/// silently treated as healthy.</para>
/// </summary>
public sealed class CustomAlertEvaluator
{
    private readonly CustomAlertRuleStore _ruleStore;
    private readonly CustomAlertStateStore _stateStore;
    private readonly NpgsqlDataSource _viewer;
    private readonly IAlertDeliverer _deliverer;
    private readonly Func<AlertMuteContext, bool>? _isAlertMuted;
    private readonly Func<AlertMuteContext, string?>? _digestWindowReason;

    /// <summary>#3464: the master alerts switch, read live per sweep (the worker passes a closure over the
    /// same <c>config.Alerts.Enabled</c> every other family consults). REQUIRED, not optional-defaulting-on:
    /// an unwired master gate is exactly the bypass shape that issue measured twice, so a construction that
    /// cannot say where its master switch lives must not compile.</summary>
    private readonly Func<bool> _alertsEnabled;
    private readonly PgAlertHistoryStore _historyStore;
    private readonly int _defaultIntervalSeconds;
    private readonly ILogger _logger;

    private readonly TimeSpan _cacheTtl;
    private volatile IReadOnlyList<ParsedRule> _cache = Array.Empty<ParsedRule>();

    /// <summary>Broken rules found at the last cache refresh — re-parsed against the live catalog and no longer
    /// compiling. Surfaced (aggregated) as a service self-health alert (#3304). Refreshed alongside
    /// <see cref="_cache"/> in <see cref="GetEnabledRulesAsync"/>.</summary>
    private volatile IReadOnlyList<CustomAlertRuleHealthIssue> _brokenRules = Array.Empty<CustomAlertRuleHealthIssue>();

    /// <summary>Per-rule UTC instant the current unbroken no-data streak began (#3304). An in-memory heuristic —
    /// set the first time a rule returns no data, cleared the moment ANY in-scope server returns a value, so a
    /// rule with data anywhere never accrues. A rule whose entry is older than <see cref="NoDataFlagWindow"/> is
    /// flagged "armed but never fires" (an always-NULL measure, or a dead collector). Deliberately NOT persisted:
    /// a restart simply restarts the window, which is the right bias for an integrity heuristic (no false alarm
    /// across a restart) and keeps the slice migration-free.</summary>
    private readonly ConcurrentDictionary<long, DateTime> _noDataSinceUtc = new();

    /// <summary>
    /// #4795: the longest a custom rule waits before it sends an alert again after every channel failed to deliver
    /// it. A rule has no cooldown of its own, so this stands in for the cooldown a built-in alert has: it is the
    /// cap on the 1, 2, 4 ... minute wait <see cref="FailedSendBackoff"/> hands back.
    /// </summary>
    private static readonly TimeSpan FailedSendRetryCap = TimeSpan.FromMinutes(15);

    /// <summary>#4795: the run of failed sends per (rule, server) subject, keyed on the rule's metric name and the
    /// server id. In memory only: a restart starts every streak over, and the first retry after a restart is
    /// only ever earlier.</summary>
    private readonly FailedSendBackoff _failedSends = new();

    /// <summary>#4795: when each subject may be sent again after a send no channel took. An entry exists only for
    /// a subject whose rising edge or last severity change was not delivered, and is gone once a send goes out,
    /// the incident resolves or the process restarts. After a restart the table is empty, so the first due pass
    /// sends whatever was left undelivered.</summary>
    private readonly ConcurrentDictionary<(long RuleId, int ServerId), DateTime> _retryAtUtc = new();

    private DateTime _cacheRefreshedUtc = DateTime.MinValue;

    /// <summary>A parsed, enabled rule plus — for a tag-scoped rule (#3350) — the server-id set its tag currently
    /// resolves to (from <c>config.server_tag_map</c>, refreshed alongside the rule cache). <c>null</c> for an
    /// All/Servers rule (those are decided purely from the storage name); an EMPTY set for a tag that currently
    /// has no members, so the rule matches no server and never fires.</summary>
    private sealed record ParsedRule(
        CustomAlertRule Row, CustomAlertRuleDefinition Definition, IReadOnlySet<int>? TagServerIds)
    {
        /// <summary>Whether this rule evaluates the given monitored server, honoring tag scope.</summary>
        public bool AppliesToServer(int serverId, string storageName) =>
            RuleAppliesToServer(Definition, TagServerIds, serverId, storageName);
    }

    /// <summary>An empty tag→members map (an empty rule set, or when no rule is tag-scoped this pass).</summary>
    private static readonly IReadOnlyDictionary<int, IReadOnlySet<int>> EmptyTagMembers =
        new Dictionary<int, IReadOnlySet<int>>();

    /// <summary>The shared "matches no server" set for a tag that currently resolves to no member — read-only,
    /// so one shared instance is safe.</summary>
    private static readonly IReadOnlySet<int> EmptyServerIds = new HashSet<int>();

    /// <summary>
    /// Whether a rule applies to one monitored server, across ALL scope modes (#3350) — the single tag-aware
    /// gate the sweep, the reconcile teardown, and the never-firing check all route through. All/Servers is the
    /// pure <see cref="CustomAlertRuleDefinition.AppliesTo"/> over the storage name; <see cref="CustomAlertScopeMode.Tag"/>
    /// is membership of the resolved server-id set (<paramref name="tagServerIds"/>, resolved once per cache
    /// refresh from <c>config.server_tag_map</c>). A tag that resolves to no servers — empty, deleted, or
    /// renamed away — is a null/empty set, so the rule matches no server and never fires; that 0-server case is
    /// surfaced by the #3304 never-firing self-health check. Pure so it is unit-testable without a store.
    /// </summary>
    internal static bool RuleAppliesToServer(
        CustomAlertRuleDefinition definition, IReadOnlySet<int>? tagServerIds, int serverId, string storageName) =>
        definition.ScopeMode == CustomAlertScopeMode.Tag
            ? tagServerIds is not null && tagServerIds.Contains(serverId)
            : definition.AppliesTo(storageName);

    /// <summary>The resolved server-id set to attach to a parsed rule: for a tag-scoped rule, its tag's current
    /// members from <paramref name="tagMembers"/> (an EMPTY set when the tag has no members / is gone, so the
    /// rule matches nothing); <c>null</c> for an All/Servers rule (those are decided from the storage name).</summary>
    private static IReadOnlySet<int>? ResolveTagServers(
        CustomAlertRuleDefinition definition, IReadOnlyDictionary<int, IReadOnlySet<int>> tagMembers) =>
        definition.ScopeMode != CustomAlertScopeMode.Tag || definition.ScopeTagId is not int tagId
            ? null
            : tagMembers.TryGetValue(tagId, out var ids) ? ids : EmptyServerIds;

    public CustomAlertEvaluator(
        CustomAlertRuleStore ruleStore,
        CustomAlertStateStore stateStore,
        NpgsqlDataSource viewerDataSource,
        IAlertDeliverer deliverer,
        Func<AlertMuteContext, bool>? isAlertMuted,
        Func<bool> alertsEnabled,
        PgAlertHistoryStore historyStore,
        int defaultIntervalSeconds,
        TimeSpan cacheTtl,
        ILogger logger,
        Func<AlertMuteContext, string?>? digestWindowReason = null)
    {
        _digestWindowReason = digestWindowReason;
        _ruleStore = ruleStore ?? throw new ArgumentNullException(nameof(ruleStore));
        _stateStore = stateStore ?? throw new ArgumentNullException(nameof(stateStore));
        _viewer = viewerDataSource ?? throw new ArgumentNullException(nameof(viewerDataSource));
        _deliverer = deliverer ?? throw new ArgumentNullException(nameof(deliverer));
        _isAlertMuted = isAlertMuted;
        _alertsEnabled = alertsEnabled ?? throw new ArgumentNullException(nameof(alertsEnabled));
        _historyStore = historyStore ?? throw new ArgumentNullException(nameof(historyStore));
        _defaultIntervalSeconds = Math.Max(CustomAlertRuleDefinition.MinEvaluationIntervalSeconds, defaultIntervalSeconds);
        _cacheTtl = cacheTtl;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>The <c>config_alert_log</c> / mute / cooldown key for a rule — the immutable id, never the
    /// name, so a rename does not orphan history or break mute rules.</summary>
    public static string MetricNameFor(long ruleId) =>
        "Custom:" + ruleId.ToString(CultureInfo.InvariantCulture);

    /// <summary>An abuse bound on the description portion of the rendered <c>detail_text</c> (the column is
    /// unbounded text; the name has its own <see cref="CustomAlertRuleStore.MaxNameLength"/> bound).</summary>
    private const int MaxDetailDescriptionLength = 500;

    /// <summary>#10165: the cap on the <c>labelBy</c> value a fire names. A job or object name is short, and a longer one is monitored-server text
    /// that has no business filling an alert line.</summary>
    internal const int MaxLabelValueLength = 128;

    /// <summary>Length cap on a broken-rule catalog error / never-firing reason before it enters the aggregated
    /// self-health alert's detail_text — the same newline-strip + cap discipline as the rule name, since the
    /// error can echo a user-supplied measure key.</summary>
    private const int MaxHealthReasonLength = 300;

    /// <summary>
    /// How long a rule must produce NO data (across every in-scope server, continuously) before it is flagged
    /// "armed but never fires" (#3304). Chosen as a DURATION rather than a raw sweep count so it is independent
    /// of fleet size and per-rule cadence: a count would trip a large all-servers rule in a single sweep (many
    /// no-data evaluations at once) and would flag a just-created rule before its first window filled. At the
    /// ~60s custom-alert cadence this is ~20 minutes of continuous no-data — long enough to ride out a transient
    /// collector gap or a rule still awaiting its first sample, short enough to surface a permanently-NULL
    /// measure (ACU headroom on a provisioned instance) or a dead collector within the hour.
    /// </summary>
    internal static readonly TimeSpan NoDataFlagWindow = TimeSpan.FromMinutes(20);

    /// <summary>Makes a user-authored rule name/description safe to render and to write into <c>detail_text</c>; the
    /// body lives in <see cref="CustomAlertTeardown.SanitizeDisplayText"/> (the Viewer's delete shares it).</summary>
    public static string SanitizeDisplayText(string? value, int maxLength) =>
        CustomAlertTeardown.SanitizeDisplayText(value, maxLength);

    /// <summary>Invisible or reordering code points; see <see cref="CustomAlertTeardown.IsInvisibleOrReordering"/>.</summary>
    internal static bool IsInvisibleOrReordering(Rune rune) => CustomAlertTeardown.IsInvisibleOrReordering(rune);

    /// <summary>Evaluates every enabled rule applicable to one server. Failure-isolated per rule.
    /// Gated on the master alerts switch, like the engine sweep it is the user-authored twin of (#3464).</summary>
    public async Task EvaluateServerAsync(int serverId, string storageName, string displayName, CancellationToken cancellationToken)
    {
        /* #3464: the master-switch gate this sweep never had. A user-authored rule fires into the SAME
           channels the engine's fourteen built-ins do, and those built-ins stop evaluating the moment
           alerts_enabled goes false (AlertEngine.EvaluateServerAsync's early return) — so a rule the
           operator wrote was one of the paths that could still page through a fleet-wide mute. Master-off
           here means what it means for the engine: no rule load, no metric reads, no history rows, and the
           per-rule hysteresis/streak state frozen where it stands, resuming from the same persisted samples
           when the switch comes back. The per-rule Enabled flag stays the narrower knob (only enabled rules
           are swept at all), which makes this the established master-AND-family composition rather than a
           new semantics. ReconcileStateAsync is deliberately NOT gated: it is state hygiene for disabled
           and out-of-scope rules, its writes are history rows and never a channel, and leaving a mute
           unable to orphan state is part of what makes flipping the switch back on safe. */
        if (!_alertsEnabled())
        {
            return;
        }

        IReadOnlyList<ParsedRule> rules;
        try
        {
            rules = await GetEnabledRulesAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Custom alert rule load failed: {Message}", ex.Message);
            return;
        }

        var applicable = rules.Where(r => r.AppliesToServer(serverId, storageName)).ToList();
        if (applicable.Count == 0)
        {
            return;
        }

        RollupAvailability rollups;
        RollupCoverage coverage;
        int composedSeconds;
        try
        {
            (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(_viewer, cancellationToken);
            composedSeconds = await McpCommandDeadlines.ResolveComposedQuerySecondsAsync(_viewer, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("[{Server}] custom-alert store-availability probe failed: {Message}", displayName, ex.Message);
            return;
        }

        var now = DateTime.UtcNow;
        /* #5525: the scope lookup is per server, not per rule, so it runs once here and every rule below reuses the answer (an empty list
           means looked up, nothing unregistered). A fault answers with the storage name itself, the safe fallback the lookup documents. */
        var unregistered = await ComposeServerScope.FindUnregisteredAsync(_viewer, new[] { storageName }, cancellationToken, _logger)
            ?? (IReadOnlyList<string>)Array.Empty<string>();
        /* #10279: the storage name's registry ids, once per server as well; every rule below binds the same array. A fault answers null and
           each rule then resolves its own ids in its own transaction. */
        var serverIds = await ComposeServerScope.ResolveServerIdsAsync(_viewer, new[] { storageName }, cancellationToken, _logger);
        foreach (var (row, def, _) in applicable)
        {
            try
            {
                await EvaluateRuleForServerAsync(row, def, serverId, storageName, displayName, now, rollups, coverage, composedSeconds, unregistered, serverIds, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("[{Server}] custom alert rule {Id} '{Name}' evaluation failed: {Message}",
                    displayName, row.Id, row.Name, ex.Message);
            }
        }
    }

    /// <summary>
    /// Decides whether an ALREADY-OPEN incident's severity band changed on this observation (#3341), returning
    /// the new severity to deliver or <c>null</c> for no change. Pure so the escalate/de-escalate decision is
    /// unit-testable without a store. Only an open incident (<paramref name="firing"/>) that is STILL breaching
    /// (<paramref name="breaching"/>) and was already delivered (<paramref name="firedSeverity"/> non-null) can
    /// change band: a clearing value holds its severity until the resolve edge, and a subject not yet firing has
    /// no delivered band to change. Per the plan's Decision 3 a change in EITHER direction is delivered — a climb
    /// to Critical pages Critical, and a drop back to Warning is a severity change, not a resolve.
    /// </summary>
    internal static AlertSeverityLevel? ClassifySeverityChange(
        bool firing, bool breaching, AlertSeverityLevel currentSeverity, string? firedSeverity)
    {
        if (!firing || !breaching || firedSeverity is null)
        {
            return null;
        }

        return currentSeverity.ToString() != firedSeverity ? currentSeverity : null;
    }

    /// <summary>
    /// #4732: whether a (rule, server) subject is still waiting out its per-rule cadence, from the due time saved with
    /// its state (<paramref name="nextDueAt"/>, null for a subject that has never run, which is never waiting). The
    /// saved time is <c>now + interval</c> at the pass that stamped it, so a due time more than one
    /// <paramref name="interval"/> ahead of <paramref name="now"/> can only come from a wall clock that stepped
    /// backwards since (the state is persisted, so it survives a restart too). It counts as due now
    /// (<see cref="CollectorCadence.ClampDue"/>); left raw it skipped the rule on every sweep until the clock caught
    /// up. A due time up to one interval ahead is the normal wait and is honoured.
    /// </summary>
    internal static bool CadenceIsWaiting(DateTime? nextDueAt, DateTime now, TimeSpan interval) =>
        nextDueAt is DateTime due && now < CollectorCadence.ClampDue(due, now, interval);

    private async Task EvaluateRuleForServerAsync(
        CustomAlertRule row, CustomAlertRuleDefinition def, int serverId, string storageName, string displayName,
        DateTime now, RollupAvailability rollups, RollupCoverage coverage, int composedSeconds,
        IReadOnlyList<string> unregistered, IReadOnlyList<int>? serverIds, CancellationToken cancellationToken)
    {
        var state = await _stateStore.LoadAsync(row.Id, serverId, row.Version, cancellationToken);

        // Per-rule cadence over a single sweep: skip until this subject is due.
        var intervalSeconds = def.EvaluationIntervalSeconds ?? _defaultIntervalSeconds;
        if (CadenceIsWaiting(state.NextDueAt, now, TimeSpan.FromSeconds(intervalSeconds)))
        {
            return;
        }

        var nextDue = now.AddSeconds(intervalSeconds);

        var value = await RunScalarAsync(def, storageName, now, rollups, coverage, composedSeconds, unregistered, serverIds, cancellationToken);

        if (value is null && def.NoRowsIsClear
            && await CollectorRanInWindowAsync(_viewer, serverId, def.Plan.Measure.SourceTable, now.AddHours(-def.WindowHours), now, composedSeconds, cancellationToken))
        {
            // #10193: a source that stores rows only while something is happening (running_jobs) has no rows when nothing is, so
            // this window is a clear sample, not a gap, when its collector logged a successful run in the window. It also never raises
            // the no-data flag: no rows is that source's normal state. A collector that did not run (a timeout under heavy blocking, a
            // stall during a long job) leaves the same empty window and proves nothing, so it falls to the no-data freeze below.
            _noDataSinceUtc.TryRemove(row.Id, out _);
            var clearedState = await ApplyValueAsync(
                row, def, serverId, displayName, now, nextDue, null, state, cancellationToken);
            await _stateStore.SaveAsync(row.Id, serverId, clearedState, cancellationToken);
            return;
        }

        if (value is null)
        {
            // No-data: freeze the streak, just reschedule. Never a breach, never a clear.
            // #3304: remember when this rule's unbroken no-data run began (earliest instant kept) so the
            // fleet-global health check can flag a rule that is armed but has produced no data for too long.
            _noDataSinceUtc.GetOrAdd(row.Id, now);
            await _stateStore.SaveAsync(row.Id, serverId, state with { LastEvaluatedAt = now, NextDueAt = nextDue }, cancellationToken);
            return;
        }

        // #3304: any real value clears the no-data run; a rule with data on even one in-scope server is
        // firing-eligible and must never be flagged as never-firing.
        _noDataSinceUtc.TryRemove(row.Id, out _);

        var newState = await ApplyValueAsync(
            row, def, serverId, displayName, now, nextDue, value.Value, state, cancellationToken,
            def.LabelBy is null
                ? null
                : ct => ReadExtremeLabelAsync(_viewer, def, storageName, now, rollups, coverage, composedSeconds, _logger, ct, unregistered, serverIds));

        await _stateStore.SaveAsync(row.Id, serverId, newState, cancellationToken);
    }

    /// <summary>
    /// #10193: whether a collector that writes <paramref name="source"/> logged a SUCCESS or SKIPPED run on <paramref name="serverId"/> in
    /// [<paramref name="start"/>, <paramref name="end"/>], the same status words <c>last_success_time</c> reads in the collection-health
    /// rollup. One index probe on (server_id, collector_name, collection_time), run only for a window with no rows on a
    /// rows-only-while-active source. The cycle rows carry other collector names, so they never match.
    /// </summary>
    internal static async Task<bool> CollectorRanInWindowAsync(
        NpgsqlDataSource pool, int serverId, string source, DateTime start, DateTime end, int commandSeconds, CancellationToken cancellationToken)
    {
        await using var command = pool.CreateCommand(
            @"SELECT EXISTS (SELECT 1 FROM v_collection_log
                             WHERE server_id = $1 AND collector_name = ANY($2) AND status IN ('SUCCESS', 'SKIPPED')
                             AND   collection_time >= $3 AND collection_time <= $4)");
        command.CommandTimeout = commandSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(MeasureCatalog.CollectorNamesFor(source).ToArray());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// The backtest's twin of <see cref="CollectorRanInWindowAsync"/> (#10193): the times of every successful run of a collector that
    /// writes <paramref name="source"/> in [<paramref name="start"/>, <paramref name="end"/>], oldest first, in ONE read for the whole replay.
    /// </summary>
    internal static async Task<IReadOnlyList<DateTime>> ReadSuccessfulRunTimesAsync(
        NpgsqlDataSource pool, int serverId, string source, DateTime start, DateTime end, int commandSeconds, CancellationToken cancellationToken)
    {
        await using var command = pool.CreateCommand(
            @"SELECT collection_time FROM v_collection_log
              WHERE server_id = $1 AND collector_name = ANY($2) AND status IN ('SUCCESS', 'SKIPPED')
              AND   collection_time >= $3 AND collection_time <= $4
              ORDER BY collection_time");
        command.CommandTimeout = commandSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(MeasureCatalog.CollectorNamesFor(source).ToArray());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        var times = new List<DateTime>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            times.Add(DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc));
        }

        return times;
    }

    /// <summary>
    /// The decision half of one (rule, server) evaluation, split out of <see cref="EvaluateRuleForServerAsync"/> so a
    /// test can drive it without a store: given the loaded <paramref name="state"/> and one observed
    /// <paramref name="value"/>, it runs the persistence gate, sends the fire, the severity change or the resolve
    /// the gate calls for, and returns the state to save. The caller does the loading and the saving.
    /// </summary>
    internal async Task<CustomAlertRuleState> ApplyValueAsync(
        CustomAlertRule row, CustomAlertRuleDefinition def, int serverId, string displayName,
        DateTime now, DateTime nextDue, double? value, CustomAlertRuleState state, CancellationToken cancellationToken,
        Func<CancellationToken, Task<string?>>? readLabel = null)
    {
        /* #10193: a null value is a window with no rows on a source whose rows exist only while something happens: never a breach,
           so it runs the gate as a clear sample. Every value below is read only when breaching, which needs a value. */
        var breaching = value is double observed && def.IsBreaching(observed);
        var current = value.GetValueOrDefault();
        var evaluation = AlertPersistenceGate.Evaluate(state.Persistence, breaching, def.BreachSamples, def.ClearSamples);
        var newState = state with { Persistence = evaluation.State, LastEvaluatedAt = now, NextDueAt = nextDue };

        switch (evaluation.Outcome)
        {
            case PersistenceOutcome.Fire:
                // #4795: the rising edge counts as delivered only when a channel took it. When every channel failed
                // the incident is open but FiredSeverity stays null (opened, not delivered): the None arm sends the
                // fire again while the condition holds, after 1, 2, 4 ... minutes, and a resolve never goes out for
                // it. A muted or throttled fire, a partial failure and a null report all read as delivered.
                var severity = def.SeverityFor(current);
                var fireDelivery = await DeliverFireAsync(row, def, serverId, displayName, current, severity, cancellationToken, readLabel);
                newState = newState with
                {
                    FiredSeverity = RecordSendResult(row, serverId, displayName, now, fireDelivery) ? severity.ToString() : null,
                };
                break;

            case PersistenceOutcome.Resolve:
                // Only deliver a resolve for an incident that was actually delivered: a fire no channel took left
                // FiredSeverity null (#4795), so it gets none.
                if (state.FiredSeverity is not null)
                {
                    await DeliverResolveAsync(row, serverId, displayName, value);
                }

                newState = newState with { FiredSeverity = null };

                // #4795: the incident is over, so a later one starts a fresh failure streak at a minute.
                _failedSends.RecordDelivered(MetricNameFor(row.Id), ServerKey(serverId));
                _retryAtUtc.TryRemove((row.Id, serverId), out _);
                break;

            case PersistenceOutcome.None:
            default:
                if (newState.Persistence.Firing && breaching && state.FiredSeverity is null)
                {
                    // #4795: the condition holds on an open incident whose rising edge was never delivered: every
                    // channel failed, or the incident was saved before a restart. Send the fire again at the
                    // severity the value has now once the backoff wait is over (no wait is recorded after a
                    // restart, so the first pass sends). This pass sends nothing else: the severity-change branch
                    // below needs a delivered band to change.
                    if (RetryIsDue(row.Id, serverId, now))
                    {
                        var retrySeverity = def.SeverityFor(current);
                        var retryDelivery = await DeliverFireAsync(row, def, serverId, displayName, current, retrySeverity, cancellationToken, readLabel);
                        if (RecordSendResult(row, serverId, displayName, now, retryDelivery))
                        {
                            newState = newState with { FiredSeverity = retrySeverity.ToString() };
                        }
                    }
                }
                // #3341: severity is re-evaluated while an incident stays OPEN, not only on the rising Fire edge.
                // If the still-breaching value has crossed into a different band than the one delivered, deliver
                // the change on the SAME incident (Custom:<id>) and record the new band. Decision 3: a higher band
                // wins (Warning -> Critical pages Critical), and a drop back to Warning is a severity change, not a
                // resolve, so BOTH directions are delivered. No tier-change debounce yet: a value oscillating right
                // at a band boundary could re-deliver — low in practice (windowed aggregate, 60s cadence, tier
                // gap), tracked as a possible follow-up.
                // #4795: when every channel failed the change, FiredSeverity keeps the band the operator was last
                // told about, so the next pass still sees the change, and it is sent again only once the wait is over.
                else if (ClassifySeverityChange(
                        newState.Persistence.Firing, breaching, def.SeverityFor(current), state.FiredSeverity)
                    is { } changedSeverity
                    && RetryIsDue(row.Id, serverId, now))
                {
                    var changeDelivery = await DeliverFireAsync(row, def, serverId, displayName, current, changedSeverity, cancellationToken, readLabel);
                    if (RecordSendResult(row, serverId, displayName, now, changeDelivery))
                    {
                        newState = newState with { FiredSeverity = changedSeverity.ToString() };
                    }
                }

                break;
        }

        return newState;
    }

    /// <summary>The server id as the invariant text <see cref="_failedSends"/> keys it by.</summary>
    private static string ServerKey(int serverId) => serverId.ToString(CultureInfo.InvariantCulture);

    /// <summary>#4795: false while a subject is waiting out a failed send; true when it has no wait recorded (never
    /// failed, delivered since, or the process restarted) or the wait is over. #4732: a wait that ends more than
    /// <see cref="FailedSendRetryCap"/> ahead of <paramref name="now"/>, the longest wait <see cref="RecordSendResult"/>
    /// ever records, can only come from a wall clock that stepped backwards since, and counts as over
    /// (<see cref="CollectorCadence.ClampDue"/>) instead of holding the alert back until the clock catches up.</summary>
    private bool RetryIsDue(long ruleId, int serverId, DateTime now) =>
        !_retryAtUtc.TryGetValue((ruleId, serverId), out var retryAtUtc)
        || now >= CollectorCadence.ClampDue(retryAtUtc, now, FailedSendRetryCap);

    /// <summary>
    /// #4795: reads what the channels did with one fire or severity-change send. Returns false when EVERY channel
    /// failed (<see cref="FailedSendBackoff.EveryChannelFailed"/>): it counts the failure, notes when the next
    /// attempt is due (1, 2, 4 ... minutes, never past <see cref="FailedSendRetryCap"/>) and logs it. Anything
    /// else returns true, ends the subject's failure streak and drops its wait: delivered, a partial failure
    /// (a retry would send it a second time down the channel that worked), a muted, throttled or folded send, and
    /// a deliverer that reported nothing.
    /// </summary>
    private bool RecordSendResult(CustomAlertRule row, int serverId, string displayName, DateTime now, AlertDelivery? delivery)
    {
        var family = MetricNameFor(row.Id);
        var key = ServerKey(serverId);

        if (!FailedSendBackoff.EveryChannelFailed(delivery))
        {
            _failedSends.RecordDelivered(family, key);
            _retryAtUtc.TryRemove((row.Id, serverId), out _);
            return true;
        }

        var delay = _failedSends.RecordFailure(family, key, now, FailedSendRetryCap, out var failures);
        _retryAtUtc[(row.Id, serverId)] = now + delay;
        _logger.LogInformation(
            "[{Server}] custom alert rule {Id}: no channel delivered the alert (failure {Failures} in a row); sending it again in {DelayMinutes} min",
            displayName, row.Id, failures, delay.TotalMinutes);
        return false;
    }

    private Task<double?> RunScalarAsync(
        CustomAlertRuleDefinition def, string storageName, DateTime now, RollupAvailability rollups, RollupCoverage coverage,
        int composedSeconds, IReadOnlyList<string> unregistered, IReadOnlyList<int>? serverIds, CancellationToken cancellationToken) =>
        EvaluateScalarNowAsync(_viewer, def, storageName, now, rollups, coverage, composedSeconds, _logger, cancellationToken, unregistered, serverIds);

    /// <summary>
    /// Compiles the rule's Scalar metric scoped to ONE server and reads its current value on the given
    /// least-privilege pool — the SINGLE shared value computation the sweep and the <c>test_custom_alert_rule</c>
    /// evaluate-now tool (#3299) both call, so a "would fire" preview can never diverge from what the sweep
    /// actually computes. Returns null for no-data (an empty window, or an always-NULL measure) AND for a metric
    /// that no longer compiles (logged); the caller treats null as "no value", never a breach.
    /// <para><b>Pool discipline (Component 4 R2-SEC):</b> <paramref name="pool"/> MUST be a least-privilege role
    /// that carries the <c>statement_timeout</c> cap and the secret-column ACL — the worker's dedicated viewer
    /// pool on the sweep, or the MCP host's mcp-role pool from the tool — NEVER the owner/superuser pool.</para>
    /// <para><paramref name="resolvedUnregistered"/> (#5525): the sweep looks up once per server which of the scoped names the registry
    /// does not hold and passes the answer (an empty list for none) to every rule; the evaluate-now tool passes null and the lookup
    /// runs here.</para>
    /// </summary>
    public static async Task<double?> EvaluateScalarNowAsync(
        NpgsqlDataSource pool, CustomAlertRuleDefinition definition, string storageName, DateTime nowUtc,
        RollupAvailability rollups, RollupCoverage coverage, int composedQuerySeconds,
        ILogger? logger, CancellationToken cancellationToken, IReadOnlyList<string>? resolvedUnregistered = null,
        IReadOnlyList<int>? resolvedServerIds = null)
    {
        var unregistered = resolvedUnregistered ?? await ComposeServerScope.FindUnregisteredAsync(pool, new[] { storageName }, cancellationToken, logger)
            ?? Array.Empty<string>();
        var compiled = CompileScalar(definition, storageName, nowUtc, rollups, coverage, unregistered, resolvedServerIds, logger);
        if (compiled is null)
        {
            return null;
        }

        var scalar = compiled.FoldsAdHocHandles || compiled.ServerIdsParameter is { Value: null }
            ? await ReadScalarInTransactionAsync(pool, compiled, composedQuerySeconds, cancellationToken)
            : await ReadScalarAsync(pool.CreateCommand(compiled.Sql), compiled, composedQuerySeconds, cancellationToken);
        return scalar is null or DBNull ? null : Convert.ToDouble(scalar, CultureInfo.InvariantCulture);
    }

    /// <summary>The rule's Scalar metric compiled for ONE server as of <paramref name="nowUtc"/>, with the registry ids bound when the caller
    /// resolved them; null when it no longer compiles (logged). The one compile <see cref="EvaluateScalarNowAsync"/> and
    /// <see cref="EvaluateScalarSetAsync"/> share, so the two read the same statement.</summary>
    private static ComposeCompiled? CompileScalar(
        CustomAlertRuleDefinition definition, string storageName, DateTime nowUtc, RollupAvailability rollups, RollupCoverage coverage,
        IReadOnlyList<string> unregistered, IReadOnlyList<int>? resolvedServerIds, ILogger? logger)
    {
        var start = nowUtc.AddHours(-definition.WindowHours);
        /* #5525: the compiler scopes by server_id; a storage name with no registry row keeps matching on the row's stored name.
           #10279: the compiler scopes by the storage name's registry ids, so the planner knows them when it plans the fact scan. */
        var context = new ComposeRunContext(
            new[] { storageName }, start, nowUtc, ComposeRunContext.NoVariables, rollups, nowUtc, coverage, UnregisteredServers: unregistered, ScopeByResolvedIds: true);

        var (compiled, compileError) = ComposeCompiler.Compile(definition.Plan, context);
        if (compileError is not null || compiled is null)
        {
            logger?.LogWarning("Custom alert metric failed to compile: {Error}", compileError);
            return null;
        }

        /* A sweep and a backtest resolve the ids once per server and pass them (resolvedServerIds), so a rule's read is one autocommit
           statement, or the folded statement's own transaction. A caller that passes none (the evaluate-now tool) has its ids resolved
           ahead of the read, in the read's own read only transaction. */
        if (resolvedServerIds is not null)
        {
            ComposePanelRunner.BindServerIds(compiled, resolvedServerIds);
        }

        return compiled;
    }

    /// <summary>
    /// #11777: the values of <see cref="EvaluateScalarNowAsync"/> at many instants on ONE server, read in one statement per group of instants
    /// whose compiled text and parameters differ only in the window's two bounds (the naive-UTC <c>$1</c> and <c>$2</c> of the compiler's
    /// prelude). The group's statement unnests the bounds and runs the rule's own compiled statement once per pair under a LEFT JOIN LATERAL, so
    /// each pair reads the same rows the single read does, and a pair with no row reads null as the single read does. An instant the set cannot
    /// answer the same way is left out of the answer, and the caller reads it with <see cref="EvaluateScalarNowAsync"/>: one that does not
    /// compile, one whose statement needs its own transaction (a folded ad hoc handle, or server ids no caller resolved), and one whose compiled
    /// text or other parameters differ from every other instant's (a route that changes inside the span). The answer is keyed by the index into
    /// <paramref name="nowTimes"/>. A failed or timed out statement throws, and the caller falls back to the single reads for the server.
    /// <paramref name="composedQuerySeconds"/> is the deadline of the whole set, not of one read.
    /// </summary>
    public static async Task<IReadOnlyDictionary<int, double?>> EvaluateScalarSetAsync(
        NpgsqlDataSource pool, CustomAlertRuleDefinition definition, string storageName, IReadOnlyList<DateTime> nowTimes,
        RollupAvailability rollups, RollupCoverage coverage, int composedQuerySeconds,
        IReadOnlyList<string> resolvedUnregistered, IReadOnlyList<int>? resolvedServerIds, CancellationToken cancellationToken)
    {
        var groups = new Dictionary<string, (ComposeCompiled Compiled, List<int> Indexes)>(StringComparer.Ordinal);
        for (var i = 0; i < nowTimes.Count; i++)
        {
            var compiled = CompileScalar(definition, storageName, nowTimes[i], rollups, coverage, resolvedUnregistered, resolvedServerIds, logger: null);
            if (compiled is null || compiled.FoldsAdHocHandles || compiled.ServerIdsParameter is { Value: null }
                || compiled.Parameters.Count < 2 || compiled.Parameters[0] is not NpgsqlParameter<DateTime> || compiled.Parameters[1] is not NpgsqlParameter<DateTime>)
            {
                continue;
            }

            var key = SetGroupKey(compiled);
            if (groups.TryGetValue(key, out var group))
            {
                group.Indexes.Add(i);
            }
            else
            {
                groups[key] = (compiled, new List<int> { i });
            }
        }

        var answers = new Dictionary<int, double?>();
        var clock = System.Diagnostics.Stopwatch.StartNew();
        foreach (var (compiled, indexes) in groups.Values)
        {
            if (indexes.Count < 2)
            {
                continue; // one instant is no cheaper as a set
            }

            var starts = new DateTime[indexes.Count];
            var ends = new DateTime[indexes.Count];
            for (var k = 0; k < indexes.Count; k++)
            {
                /* naive UTC, as the compiler binds the single read's bounds */
                ends[k] = DateTime.SpecifyKind(nowTimes[indexes[k]], DateTimeKind.Unspecified);
                starts[k] = DateTime.SpecifyKind(nowTimes[indexes[k]].AddHours(-definition.WindowHours), DateTimeKind.Unspecified);
            }

            var count = compiled.Parameters.Count;
            /* $1 and $2 become the pair's columns and every later parameter moves down two places, so the rule's statement runs unchanged
               apart from where its bounds come from; the three arrays are the last parameters. */
            var body = System.Text.RegularExpressions.Regex.Replace(compiled.Sql, @"\$(\d+)", m =>
            {
                var n = int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture);
                return n == 1 ? "t.s" : n == 2 ? "t.e" : "$" + (n - 2).ToString(CultureInfo.InvariantCulture);
            });
            var sql = $"SELECT t.i, q.*\nFROM unnest(${count - 1}::timestamp[], ${count}::timestamp[]) WITH ORDINALITY AS t(s, e, i)\nLEFT JOIN LATERAL (\n{body}\n) AS q ON true";
            await using var command = pool.CreateCommand(sql);
            /* #11777: composedQuerySeconds is the whole set's deadline (the backtest bounds it by the time left on its cap), so a later
               group gets what the earlier groups left of it, never under a second (0 would mean no deadline). */
            command.CommandTimeout = Math.Max(1, composedQuerySeconds - (int)clock.Elapsed.TotalSeconds);
            for (var k = 2; k < count; k++)
            {
                command.Parameters.Add(compiled.Parameters[k]);
            }

            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = starts });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = ends });
            var seen = new HashSet<long>();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var ordinal = reader.GetInt64(0);
                if (!seen.Add(ordinal))
                {
                    continue; // a single read takes the first row only
                }

                answers[indexes[(int)ordinal - 1]] = reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture);
            }
        }

        return answers;
    }

    /// <summary>The key two instants share when their compiled statements differ only in the window bounds: the text, then each later
    /// parameter's type and value.</summary>
    private static string SetGroupKey(ComposeCompiled compiled)
    {
        var key = new StringBuilder(compiled.Sql);
        for (var k = 2; k < compiled.Parameters.Count; k++)
        {
            var parameter = compiled.Parameters[k];
            key.Append('\u0001').Append(parameter.NpgsqlDbType).Append('=');
            key.Append(parameter.Value is System.Collections.IEnumerable list and not string
                ? string.Join("\u0002", list.Cast<object?>().Select(v => Convert.ToString(v, CultureInfo.InvariantCulture)))
                : Convert.ToString(parameter.Value, CultureInfo.InvariantCulture));
        }

        return key.ToString();
    }

    /// <summary>
    /// #10165: reads the <see cref="CustomAlertRuleDefinition.LabelBy"/> value of the row that produced the rule's max or min on ONE server, with the
    /// rule's own source, window, filters and server scope (<see cref="EvaluateScalarNowAsync"/>'s context and compile). The rule's metric is
    /// compiled as a ranked panel grouped by the label dimension, which groups by the same value the scalar aggregates over, then read
    /// largest first for a max and smallest first for a min, NULL measures last, the label value ascending breaking a tie. The group
    /// holding the extreme row is the first group, and its label is the extreme row's label. Returns null when the read found no row or a NULL
    /// label. Call it only when the rule fires: it is one more read of the window.
    /// </summary>
    public static async Task<string?> ReadExtremeLabelAsync(
        NpgsqlDataSource pool, CustomAlertRuleDefinition definition, string storageName, DateTime nowUtc,
        RollupAvailability rollups, RollupCoverage coverage, int composedQuerySeconds,
        ILogger? logger, CancellationToken cancellationToken, IReadOnlyList<string>? resolvedUnregistered = null,
        IReadOnlyList<int>? resolvedServerIds = null)
    {
        if (definition.LabelBy is not { } dimension)
        {
            return null;
        }

        var start = nowUtc.AddHours(-definition.WindowHours);
        var servers = new[] { storageName };
        var unregistered = resolvedUnregistered ?? await ComposeServerScope.FindUnregisteredAsync(pool, servers, cancellationToken, logger);
        var context = new ComposeRunContext(
            servers, start, nowUtc, ComposeRunContext.NoVariables, rollups, nowUtc, coverage, UnregisteredServers: unregistered, ScopeByResolvedIds: true);

        /* Every group is kept (TopN is the int ceiling): a min reads the smallest group, which the compiler's own largest-first ranking
           would cut off under a small limit. */
        var ranked = definition.Plan with { Mode = PanelMode.Ranked, TopN = int.MaxValue, GroupBy = new[] { dimension } };
        var (compiled, compileError) = ComposeCompiler.Compile(ranked, context);
        if (compileError is not null || compiled is null)
        {
            logger?.LogWarning("Custom alert label read failed to compile: {Error}", compileError);
            return null;
        }

        var direction = definition.Plan.Aggregate == ComposeAggregate.Min ? "ASC" : "DESC";
        compiled = compiled with
        {
            Sql = $"SELECT {dimension.Name} FROM (\n{compiled.Sql}\n) AS ranked ORDER BY value {direction} NULLS LAST, {dimension.Name} ASC NULLS LAST LIMIT 1",
        };

        if (resolvedServerIds is not null)
        {
            ComposePanelRunner.BindServerIds(compiled, resolvedServerIds);
        }

        var label = compiled.FoldsAdHocHandles || compiled.ServerIdsParameter is { Value: null }
            ? await ReadScalarInTransactionAsync(pool, compiled, composedQuerySeconds, cancellationToken)
            : await ReadScalarAsync(pool.CreateCommand(compiled.Sql), compiled, composedQuerySeconds, cancellationToken);
        return label is null or DBNull ? null : Convert.ToString(label, CultureInfo.InvariantCulture);
    }

    /// <summary>Runs <paramref name="command"/> (the compiled statement, in autocommit or in the transaction it was built on) with the
    /// compose deadline and the compiled parameters, and disposes it.</summary>
    private static async Task<object?> ReadScalarAsync(
        NpgsqlCommand command, ComposeCompiled compiled, int composedQuerySeconds, CancellationToken cancellationToken)
    {
        await using (command)
        {
            command.CommandTimeout = composedQuerySeconds;
            foreach (var parameter in compiled.Parameters)
            {
                command.Parameters.Add(parameter);
            }

            return await command.ExecuteScalarAsync(cancellationToken);
        }
    }

    /// <summary>
    /// The compiled statement runs as the panel runner runs its own: on one connection of <paramref name="pool"/>, in a read only
    /// transaction that ends with a rollback. A statement comes here when its transaction carries something it needs ahead of it. A scoped
    /// storage name whose ids no caller resolved resolves to them on this connection (<see cref="ComposePanelRunner.BindServerIdsAsync"/>,
    /// #10279), so the planner knows the ids when it plans the fact scan. And a statement that folds the ad hoc handles of its module pre-aggregate
    /// (<see cref="ComposeCompiled.FoldsAdHocHandles"/>, #9960) has the runner's own <see cref="ComposePanelRunner.RaiseModuleKeyHashLimitAsync"/>
    /// raise <c>hash_mem_multiplier</c> for the transaction: without the raise, a store at a small <c>work_mem</c> scans the module keys
    /// once per fact row, the command times out, and the rule reads no value, which is never a breach. The rollback also drops the raised setting.
    /// </summary>
    private static async Task<object?> ReadScalarInTransactionAsync(
        NpgsqlDataSource pool, ComposeCompiled compiled, int composedQuerySeconds, CancellationToken cancellationToken)
    {
        await using var connection = await pool.OpenConnectionAsync(cancellationToken);
        await using var transaction = await ComposePanelRunner.BeginComposeReadOnlyTransactionAsync(connection, cancellationToken);
        await ComposePanelRunner.BindServerIdsAsync(connection, compiled, cancellationToken);
        await ComposePanelRunner.RaiseModuleKeyHashLimitAsync(connection, compiled, cancellationToken);
        return await ReadScalarAsync(new NpgsqlCommand(compiled.Sql, connection, transaction), compiled, composedQuerySeconds, cancellationToken);
    }

    /// <summary>
    /// Maps a one-shot scalar value to a would-fire verdict for the evaluate-now tool (#3299): no-data (null)
    /// and a non-breaching value both return <c>(false, null)</c>; a breaching value returns
    /// <c>(true, def.SeverityFor(value))</c> — the SAME predicate + severity tier the sweep applies. This is the
    /// INSTANTANEOUS half only: a real fire also requires the condition to hold across the rule's hysteresis
    /// (breach/clear samples) and per-server streak, which a one-shot cannot reproduce — the tool states so.
    /// </summary>
    public static (bool Breaching, AlertSeverityLevel? Severity) ClassifyTestValue(CustomAlertRuleDefinition definition, double? value)
    {
        if (value is not double v || !definition.IsBreaching(v))
        {
            return (false, null);
        }

        return (true, definition.SeverityFor(v));
    }

    /// <summary>
    /// Sends one fire or severity-change alert and returns what the channels did with it (#4795), so the caller can
    /// tell a delivery from a send no channel took: the report rides <c>DeliverAndReportAsync</c>, where
    /// <c>DeliverAsync</c> returns nothing. <c>null</c> is a deliverer with nothing to report and reads as delivered.
    /// </summary>
    private async Task<AlertDelivery?> DeliverFireAsync(
        CustomAlertRule row, CustomAlertRuleDefinition def, int serverId, string displayName, double value,
        AlertSeverityLevel severity, CancellationToken cancellationToken, Func<CancellationToken, Task<string?>>? readLabel = null)
    {
        var metricName = MetricNameFor(row.Id);
        var serverKey = serverId.ToString(CultureInfo.InvariantCulture);
        var label = await ReadFireLabelAsync(row, def, displayName, readLabel, cancellationToken);
        /* #7083: a mute rule wins; else a digest rule's open window holds the fire for the daily digest. */
        var mute = MuteJudgment.Judge(_isAlertMuted ?? (_ => false), _digestWindowReason,
            new AlertMuteContext { ServerName = displayName, ServerId = serverId, MetricName = metricName });

        return await _deliverer.DeliverAndReportAsync(
            BuildFireOutcome(row, def, serverKey, displayName, value, severity, mute.Muted, mute.Hold, label),
            cancellationToken);
    }

    /// <summary>#10165: the one extra read a fire of a <c>labelBy</c> rule makes (never an evaluation that does not fire). A read that fails or
    /// finds no row leaves the fire as it was and logs a warning: the label is a help for the reader, and the page it rides must still go out.
    /// A cancelled sweep still stops.</summary>
    private async Task<string?> ReadFireLabelAsync(
        CustomAlertRule row, CustomAlertRuleDefinition def, string displayName, Func<CancellationToken, Task<string?>>? readLabel,
        CancellationToken cancellationToken)
    {
        if (def.LabelBy is null || readLabel is null)
        {
            return null;
        }

        try
        {
            var label = await readLabel(cancellationToken);
            if (label is null)
            {
                _logger.LogDebug("[{Server}] custom alert rule {Id}: the labelBy read found no row, so the fire names no {Dimension}", displayName, row.Id, def.LabelBy.Name);
            }

            return label;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("[{Server}] custom alert rule {Id}: the labelBy read failed, so the fire names no {Dimension}: {Message}", displayName, row.Id, def.LabelBy.Name, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// Builds the <see cref="AlertOutcome"/> for one custom-rule fire — pure (no I/O), so the display-name
    /// wiring, the detail_text sanitization/separator, and the metric key are unit-testable without a store.
    /// The user-authored name/description are newline-stripped + length-capped (<see cref="SanitizeDisplayText"/>);
    /// the sanitized name rides <see cref="AlertOutcome.DisplayName"/> (rendered in titles/subjects) while
    /// <c>metric_name = "Custom:&lt;id&gt;"</c> stays the immutable history / mute / cooldown key.
    /// </summary>
    /// <param name="serverDisplayName">The monitored server's display name (<see cref="AlertOutcome.ServerName"/>).</param>
    /// <param name="label">#10165: the <see cref="CustomAlertRuleDefinition.LabelBy"/> value of the row behind the max or min, read when
    /// the rule fires, or null for a rule without <c>labelBy</c> or a read that found nothing. It is monitored-server text, so it goes
    /// through <see cref="SanitizeDisplayText"/> like the rule name before it enters the short message or the detail.</param>
    public static AlertOutcome BuildFireOutcome(
        CustomAlertRule row, CustomAlertRuleDefinition def, string serverKey, string serverDisplayName,
        double value, AlertSeverityLevel severity, bool muted, AlertHold? hold = null, string? label = null)
    {
        var metricName = MetricNameFor(row.Id);
        var currentText = value.ToString("0.###", CultureInfo.InvariantCulture);
        // Scalar ops render "<symbol> <bar>" with the crossed bar as the numeric twin; a range op renders its
        // band ("outside 10 - 100") with a null numeric twin. The definition is the single authority (#3351).
        var (thresholdText, thresholdValue) = def.FiredThreshold(severity);

        /* Sanitize the user-authored name/description before they enter any rendered string or the persisted
           detail_text: strip every line break + control char and cap the length so a crafted name cannot
           forge a "Database:"/"Query:" label line that the mute-from-history pre-fill would parse
           (AlertMuteContext.PopulateFromDetailText). safeName also rides AlertOutcome.DisplayName so the
           delivery layer renders the human name instead of the "Custom:<id>" metric key. */
        var safeName = SanitizeDisplayText(row.Name, CustomAlertRuleStore.MaxNameLength);
        var safeDescription = SanitizeDisplayText(row.Description, MaxDetailDescriptionLength);
        /* #10165: the label is text a monitored server supplied (a job name), so it gets the rule name's treatment: no line break or
           control char survives, so a value holding "Database: x" on its own line cannot become a label line the mute pre-fill parses. */
        var safeLabel = def.LabelBy is { } labelDimension && label is not null
            ? SanitizeDisplayText(label, MaxLabelValueLength)
            : string.Empty;
        var labelClause = safeLabel.Length == 0
            ? string.Empty
            : string.Create(CultureInfo.InvariantCulture, $"{def.LabelBy!.Name} {safeLabel}, ");
        var shortMessage = string.Create(CultureInfo.InvariantCulture,
            $"{safeName}: {def.MeasureDisplayName} {currentText} ({labelClause}threshold {thresholdText})");
        /* Plain " - " separator (never an em dash — a style tell to keep out of delivered text). */
        var detail = safeDescription.Length == 0 ? safeName : $"{safeName} - {safeDescription}";
        if (safeLabel.Length > 0)
        {
            /* The same one-line form as the short message, appended to the detail's single line (not a line of its own), so no label
               line exists for the mute pre-fill to read. */
            detail += string.Create(CultureInfo.InvariantCulture, $" - {def.LabelBy!.Name}: {safeLabel}");
        }

        return new AlertOutcome(
            serverKey,
            serverDisplayName,
            metricName,
            currentText,
            thresholdText,
            Context: null,
            DetailText: detail,
            NumericCurrentValue: value,
            NumericThresholdValue: thresholdValue,
            Muted: muted,
            Severity: severity,
            ShortMessage: shortMessage,
            DisplayName: safeName,
            Hold: hold);
    }

    /// <summary>A rule's operator-typed name, judged by the statement filter (#5320); the body lives in
    /// <see cref="CustomAlertTeardown.JudgedRuleName"/>.</summary>
    internal static string JudgedRuleName(string safeName) => CustomAlertTeardown.JudgedRuleName(safeName);

    private async Task DeliverResolveAsync(CustomAlertRule row, int serverId, string displayName, double? value)
    {
        var metricName = MetricNameFor(row.Id);
        var serverKey = serverId.ToString(CultureInfo.InvariantCulture);
        /* Same sanitization as the fire path: the resolution's Title becomes the history row's metric_name
           and its Message becomes detail_text, so a crafted rule name must be newline-stripped + capped here
           too or it re-opens the mute-pre-fill spoof on the recovery row. */
        var safeName = SanitizeDisplayText(row.Name, CustomAlertRuleStore.MaxNameLength);
        var title = JudgedRuleName(safeName) + " Resolved";
        /* #10193: a clear on a window with no rows has no value to show. */
        var message = string.Create(CultureInfo.InvariantCulture,
            $"{displayName}: {safeName} back within threshold ({(value is double now ? $"now {now:0.###}" : "no rows in the window")})");

        /* The local log line keeps the name as typed (L4, #5360): it never leaves the machine. */
        _logger.LogInformation("{Line}", AlertFiringLog.Resolved(displayName, safeName + " Resolved", message));

        try
        {
            var resolution = new AlertResolution(serverKey, displayName, metricName, title, message);
            /* #5825: a custom alert's clear follows the same setting as every other clear. */
            if (_deliverer is IAlertResolutionSender sender)
            {
                await sender.DeliverResolutionAsync(resolution);
            }
            else
            {
                await _historyStore.RecordAlertAsync(DarlingSelfAlertEvaluator.BuildResolutionRecord(resolution));
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Could not record custom alert resolution for {Server}/{Metric}: {Message}",
                displayName, metricName, ex.Message);
        }
    }

    /// <summary>The reason a firing (rule, server) subject is force-resolved when its rule is disabled (#3305).</summary>
    internal const string TeardownReasonDisabled = "the rule was disabled";

    /// <summary>The reason a firing (rule, server) subject is force-resolved when the server has left the rule's
    /// scope, or has been removed from monitoring entirely (#3305).</summary>
    internal const string TeardownReasonOutOfScope = "the server is no longer in the rule's scope";

    /// <summary>The reason a firing (rule, server) subject is force-resolved when its rule has passed its expiry (#6235).</summary>
    internal const string TeardownReasonExpired = CustomAlertTeardown.ReasonExpired;

    /// <summary>The reason a firing (rule, server) subject is force-resolved when the rule is deleted (#3305).</summary>
    internal const string TeardownReasonDeleted = CustomAlertTeardown.ReasonDeleted;

    /// <summary>Writes ONE teardown recovery row (#3305); the body lives in <see cref="CustomAlertTeardown"/>.</summary>
    public static Task WriteTeardownResolutionAsync(
        PgAlertHistoryStore historyStore, ILogger? logger,
        long ruleId, string ruleName, int serverId, string serverName, string reason) =>
        CustomAlertTeardown.WriteTeardownResolutionAsync(historyStore, logger, ruleId, ruleName, serverId, serverName, reason);

    /// <summary>Force-resolves any OPEN incident of a rule, then deletes it (#3305); the body lives in
    /// <see cref="CustomAlertTeardown.ResolveAndDeleteRuleAsync(NpgsqlDataSource, long, ILogger?, int, int, CancellationToken)"/>.
    /// The MCP delete tool holds only the owner pool, so this stays a static with the Service's deadlines.</summary>
    public static Task<CustomAlertRuleResult> ResolveAndDeleteRuleAsync(
        NpgsqlDataSource postgres, long ruleId, ILogger? logger, CancellationToken cancellationToken) =>
        CustomAlertTeardown.ResolveAndDeleteRuleAsync(
            postgres, ruleId, logger, McpCommandDeadlines.ReadSeconds, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, cancellationToken);

    /// <summary>The same resolve-then-delete over <paramref name="ruleStore"/> (#5915).</summary>
    internal static Task<CustomAlertRuleResult> ResolveAndDeleteRuleAsync(
        NpgsqlDataSource postgres, CustomAlertRuleStore ruleStore, long ruleId, ILogger? logger, CancellationToken cancellationToken) =>
        CustomAlertTeardown.ResolveAndDeleteRuleAsync(
            postgres, ruleStore, ruleId, logger, McpCommandDeadlines.ReadSeconds, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, cancellationToken);

    private async Task<IReadOnlyList<ParsedRule>> GetEnabledRulesAsync(CancellationToken cancellationToken)
    {
        // Lock-free by design: the refresh is an idempotent read of a tiny table, so a rare duplicate
        // refresh under concurrent server sweeps is harmless (last writer wins; both compute the same list).
        if (DateTime.UtcNow - _cacheRefreshedUtc < _cacheTtl)
        {
            return DropExpired(_cache);
        }

        var rows = ApplyEnabledCeiling(await _ruleStore.ListEnabledAsync(cancellationToken), _logger);
        var (parsedPairs, broken) = ClassifyRules(rows);

        foreach (var b in broken)
        {
            // #3304: a rule nobody ever "opens" must not fail silently. It is both logged here AND surfaced as
            // an aggregated service self-health alert (BuildHealthReportAsync -> DarlingSelfAlertEvaluator).
            _logger.LogWarning("Custom alert rule {Id} '{Name}' will NOT fire: {Reason}", b.RuleId, b.RuleName, b.Reason);
        }

        // #3350: resolve every tag-scoped rule's CURRENT server membership once per cache refresh (one round-trip
        // for all tags), so the per-server gate + the reconcile teardown honor the live tag assignment without a
        // per-server query. A store failure here propagates like a rule-load failure — the caller skips this tick
        // and the cache is not advanced, so the next tick retries; the previous good cache is not returned stale.
        var tagIds = parsedPairs
            .Where(p => p.Definition.ScopeMode == CustomAlertScopeMode.Tag && p.Definition.ScopeTagId is not null)
            .Select(p => p.Definition.ScopeTagId!.Value)
            .Distinct()
            .ToList();
        var tagMembers = tagIds.Count > 0
            ? await _ruleStore.ListTagMembersAsync(tagIds, cancellationToken)
            : EmptyTagMembers;

        var parsed = parsedPairs
            .Select(p => new ParsedRule(p.Row, p.Definition, ResolveTagServers(p.Definition, tagMembers)))
            .ToList();

        // Drop no-data bookkeeping for rules that are gone (disabled/deleted) or now broken, so the in-memory
        // map tracks only the currently-parsed, evaluable set and cannot grow without bound.
        var liveIds = new HashSet<long>(parsed.Select(p => p.Row.Id));
        foreach (var id in _noDataSinceUtc.Keys)
        {
            if (!liveIds.Contains(id))
            {
                _noDataSinceUtc.TryRemove(id, out _);
            }
        }

        _cache = parsed;
        _brokenRules = broken;
        _cacheRefreshedUtc = DateTime.UtcNow;
        return DropExpired(_cache);
    }

    /// <summary>
    /// #6235: a rule past its expiry is not evaluated and does not fire. The store's read already leaves an expired rule out, but the
    /// cache holds a rule for up to its TTL, so the expiry is checked again here against the clock on every read of the cache: a
    /// rule that expires while it is cached stops at its expiry, not at the next refresh.
    /// </summary>
    private static IReadOnlyList<ParsedRule> DropExpired(IReadOnlyList<ParsedRule> rules)
    {
        var now = DateTime.UtcNow;
        return rules.Any(r => r.Row.IsExpiredAt(now)) ? rules.Where(r => !r.Row.IsExpiredAt(now)).ToList() : rules;
    }

    /// <summary>
    /// The evaluator's HARD ceiling on how many enabled rules a sweep will ever evaluate (#3285, Round-2). The
    /// write path already caps enabled rules at <see cref="CustomAlertRuleStore.EnabledRuleCap"/>, so this is a
    /// defense-in-depth backstop: even if the table somehow holds more enabled rows than the cap (a direct SQL
    /// insert that bypassed the store, say), the sweep still evaluates at most the cap, in the deterministic
    /// id order <see cref="CustomAlertRuleStore.ListEnabledSql"/> reads them in. When the ceiling is actually hit
    /// it is logged (WARN) rather than silently trimmed, so an over-cap table is visible. The store reads one
    /// beyond the cap, so a hit here means "at least cap+1 enabled rows exist". Pure over its inputs so the trim
    /// is unit-testable without a store.
    /// </summary>
    internal static IReadOnlyList<CustomAlertRule> ApplyEnabledCeiling(IReadOnlyList<CustomAlertRule> enabledRows, ILogger? logger)
    {
        if (enabledRows.Count <= CustomAlertRuleStore.EnabledRuleCap)
        {
            return enabledRows;
        }

        logger?.LogWarning(
            "Custom alert rule enabled-count ceiling hit: at least {Count} enabled rules exist but only the first {Cap} (by id) will be evaluated. The write-path cap should prevent this — a rule was likely inserted bypassing the store; disable the excess.",
            enabledRows.Count, CustomAlertRuleStore.EnabledRuleCap);
        return enabledRows.Take(CustomAlertRuleStore.EnabledRuleCap).ToList();
    }

    /// <summary>
    /// Re-parses every enabled rule against the LIVE <see cref="MeasureCatalog"/> (via
    /// <see cref="CustomAlertRuleDefinition.TryParse"/>) and splits the rows into the ones that still compile
    /// and the ones that no longer do (#3304, Component 4 step 0 "compile-check on load"). A broken rule is not
    /// silently skipped: it is returned as a <see cref="CustomAlertRuleHealthIssue"/> carrying the sanitized
    /// name + the sanitized catalog error (NEVER any compiled SQL — the error is the parser/validator message).
    /// Pure and static so the drift-surfacing is unit-testable without a store.
    /// </summary>
    internal static (
        List<(CustomAlertRule Row, CustomAlertRuleDefinition Definition)> Parsed,
        List<CustomAlertRuleHealthIssue> Broken) ClassifyRules(IReadOnlyList<CustomAlertRule> rows)
    {
        var parsed = new List<(CustomAlertRule, CustomAlertRuleDefinition)>(rows.Count);
        var broken = new List<CustomAlertRuleHealthIssue>();
        foreach (var row in rows)
        {
            var (definition, error) = CustomAlertRuleDefinition.TryParse(row.DefinitionJson, enforcePerfmonRate: false);
            if (error is not null || definition is null)
            {
                broken.Add(new CustomAlertRuleHealthIssue(
                    row.Id,
                    SanitizeDisplayText(row.Name, CustomAlertRuleStore.MaxNameLength),
                    SanitizeDisplayText(error ?? "its definition no longer validates", MaxHealthReasonLength)));
                continue;
            }

            parsed.Add((row, definition));
        }

        return (parsed, broken);
    }

    /// <summary>
    /// Classifies whether a rule that DOES compile is nonetheless "armed but never fires" (#3304) — the cases
    /// that pass the compile-check yet can never deliver: a rule whose scope matches no currently-monitored
    /// server (a 'servers' scope naming only unmonitored servers, or a #3350 tag scope whose tag is empty /
    /// deleted / holds only unmonitored servers — <paramref name="tagServerIds"/> is that tag's resolved set),
    /// and a rule that has produced no data for longer than <see cref="NoDataFlagWindow"/> (an always-NULL
    /// measure, or a dead collector). Returns the issue, or null when the rule is firing-eligible. Pure so every
    /// case is unit-testable with controlled inputs.
    /// </summary>
    internal static CustomAlertRuleHealthIssue? ClassifyNeverFiring(
        CustomAlertRule row, CustomAlertRuleDefinition definition, IReadOnlySet<int>? tagServerIds,
        string sanitizedName, IReadOnlyCollection<(int ServerId, string StorageName)> monitoredServers,
        DateTime? noDataSinceUtc, DateTime nowUtc)
    {
        // A server- or tag-scoped rule that matches no CURRENTLY-monitored server never enters any server's
        // applicable set, so it is evaluated zero times and can never fire. (An "all"-scoped rule always applies
        // to whatever fleet exists, so an empty fleet is not a per-rule defect and is not flagged.) Both the
        // 'servers'-scope case and the #3350 tag-scope 0-server case flow through the SAME tag-aware gate.
        if (definition.ScopeMode != CustomAlertScopeMode.All
            && !monitoredServers.Any(s => RuleAppliesToServer(definition, tagServerIds, s.ServerId, s.StorageName)))
        {
            var reason = definition.ScopeMode == CustomAlertScopeMode.Tag
                ? "armed but its tag currently matches no monitored server (the tag is empty, was deleted, or none of its servers are monitored), so it never evaluates"
                : "armed but scoped only to servers that are not currently monitored, so it never evaluates";
            return new CustomAlertRuleHealthIssue(row.Id, sanitizedName, reason);
        }

        // Produced no data continuously for longer than the window: an always-NULL measure for every in-scope
        // server (e.g. ACU headroom on a provisioned instance) or a collector that is not producing rows.
        if (noDataSinceUtc is DateTime since && nowUtc - since >= NoDataFlagWindow)
        {
            return new CustomAlertRuleHealthIssue(
                row.Id, sanitizedName,
                $"armed but has produced no data for over {(int)NoDataFlagWindow.TotalMinutes} minutes; the measure may be NULL for every in-scope server, or their collector is not producing rows");
        }

        return null;
    }

    /// <summary>When this rule's current no-data run began, or null when it has none (#3304). The tests read it to see whether a
    /// sweep started the run that <see cref="NoDataFlagWindow"/> turns into a "produces no data" flag.</summary>
    internal DateTime? NoDataSince(long ruleId) => _noDataSinceUtc.TryGetValue(ruleId, out var since) ? since : null;

    /// <summary>
    /// Builds the fleet-global custom-alert-rule health report (#3304): the broken rules found at the last
    /// cache refresh, plus every compiling rule that is "armed but never fires" (0-server scope, or no data for
    /// <see cref="NoDataFlagWindow"/>). Refreshes the rule cache first (respecting its TTL). The caller
    /// (<c>DarlingWorker</c>) hands the report to <see cref="DarlingSelfAlertEvaluator.EvaluateCustomRuleHealthAsync"/>,
    /// which raises ONE aggregated self-health alert. Returns NULL (not an empty report) when the rule load
    /// fails, so the caller HOLDS the standing alert rather than resolving it on a transient store blip — an
    /// empty report would read as "all healthy" and clear a real broken-rule alert.
    /// </summary>
    public async Task<CustomAlertHealthReport?> BuildHealthReportAsync(
        IReadOnlyCollection<(int ServerId, string StorageName)> monitoredServers, CancellationToken cancellationToken)
    {
        IReadOnlyList<ParsedRule> parsed;
        try
        {
            parsed = await GetEnabledRulesAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            // Load failed: return null so the caller leaves the standing alert as-is (hold), never resolves
            // it on uncertainty. (This evaluator's store reads sit outside #3013's counted alert-pass census,
            // like its sibling EvaluateServerAsync/RunScalarAsync catches.)
            _logger.LogWarning("Custom alert rule-health check: rule load failed: {Message}", ex.Message);
            return null;
        }

        var now = DateTime.UtcNow;
        var neverFiring = new List<CustomAlertRuleHealthIssue>();
        foreach (var p in parsed)
        {
            var since = _noDataSinceUtc.TryGetValue(p.Row.Id, out var s) ? s : (DateTime?)null;
            var issue = ClassifyNeverFiring(
                p.Row, p.Definition, p.TagServerIds, SanitizeDisplayText(p.Row.Name, CustomAlertRuleStore.MaxNameLength),
                monitoredServers, since, now);
            if (issue is not null)
            {
                neverFiring.Add(issue);
            }
        }

        return new CustomAlertHealthReport(_brokenRules, neverFiring);
    }

    /// <summary>
    /// Decides whether one persisted (rule, server) state row should be TORN DOWN (#3305): a disabled rule's
    /// state is orphaned (the evaluator's <c>ListEnabledAsync</c> skips it, so its incident never resolves on its
    /// own), and an enabled rule's state for a server that has left its scope — or left monitoring entirely
    /// (<paramref name="serverStorageName"/> null) — is stale. Scope is the tag-aware
    /// <see cref="RuleAppliesToServer"/>, so a server that has LEFT a tag-scoped rule's tag (#3350) — its id no
    /// longer in <paramref name="tagServerIds"/> — is torn down exactly like one that left a 'servers' scope.
    /// Returns the teardown reason, or null to KEEP the row. Conservative on uncertainty: an enabled rule whose
    /// definition is not currently in the cache (<paramref name="definition"/> null — just enabled, or a stale
    /// cache) is left alone rather than torn down. Pure so every teardown case is unit-testable without a store.
    /// </summary>
    internal static string? ClassifyStateTeardown(
        bool ruleEnabled, CustomAlertRuleDefinition? definition, IReadOnlySet<int>? tagServerIds,
        int serverId, string? serverStorageName, bool ruleExpired = false)
    {
        if (!ruleEnabled)
        {
            return TeardownReasonDisabled;
        }

        /* #6235: an expired rule is no longer evaluated, so an incident it left open would never resolve on its own, the
           same orphan a disabled rule leaves. Disabled wins when both hold: the operator's switch is the stronger fact. */
        if (ruleExpired)
        {
            return TeardownReasonExpired;
        }

        if (definition is null)
        {
            // Enabled but its definition is not in the cache this pass — don't tear down on uncertainty.
            return null;
        }

        if (serverStorageName is null
            || !RuleAppliesToServer(definition, tagServerIds, serverId, serverStorageName))
        {
            return TeardownReasonOutOfScope;
        }

        return null;
    }

    /// <summary>
    /// Reconciles <c>custom_alert_state</c> against the live rules + monitored fleet (#3305): force-resolves and
    /// cleans the state of DISABLED rules and of servers that have left a rule's scope. Deleted rules need no
    /// handling here — their state cascaded away and their open incidents were resolved on the delete path
    /// (<see cref="ResolveAndDeleteRuleAsync"/>). Runs on the fleet-global health cadence. Failure-isolated per
    /// row and at each load, so a bad row or a store blip never stops the sweep (it only ever propagates
    /// cancellation).
    /// </summary>
    /// <param name="monitoredServers">The current fleet: server id → (storage name for the scope check, display
    /// name for the resolution row). A server absent from this map has left monitoring.</param>
    public async Task ReconcileStateAsync(
        IReadOnlyDictionary<int, (string StorageName, string DisplayName)> monitoredServers,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<ParsedRule> parsed;
        try
        {
            parsed = await GetEnabledRulesAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Custom alert reconcile: rule load failed: {Message}", ex.Message);
            return;
        }

        var parsedById = parsed.ToDictionary(p => p.Row.Id, p => p);

        IReadOnlyList<CustomAlertStateRow> rows;
        try
        {
            rows = await _stateStore.ListAllWithRuleAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Custom alert reconcile: state load failed: {Message}", ex.Message);
            return;
        }

        foreach (var row in rows)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var storageName = monitoredServers.TryGetValue(row.ServerId, out var server) ? server.StorageName : null;
            var parsedRule = parsedById.TryGetValue(row.RuleId, out var pr) ? pr : null;
            var reason = ClassifyStateTeardown(
                row.RuleEnabled, parsedRule?.Definition, parsedRule?.TagServerIds, row.ServerId, storageName, row.RuleExpired);
            if (reason is null)
            {
                continue;
            }

            try
            {
                if (row.Firing)
                {
                    var serverName = monitoredServers.TryGetValue(row.ServerId, out var s)
                        ? s.DisplayName
                        : row.ServerId.ToString(CultureInfo.InvariantCulture);
                    await WriteTeardownResolutionAsync(_historyStore, _logger, row.RuleId, row.RuleName, row.ServerId, serverName, reason);
                }

                await _stateStore.DeleteAsync(row.RuleId, row.ServerId, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Custom alert reconcile: teardown of rule {Rule} on server {Server} failed: {Message}",
                    row.RuleId, row.ServerId, ex.Message);
            }
        }
    }
}

/// <summary>One unhealthy custom-alert rule for the #3304 self-health surface: its id, its sanitized name, and
/// a sanitized human reason (a catalog parse error, or why it never fires). All strings are newline-stripped +
/// length-capped so they are safe to render into the aggregated alert's <c>detail_text</c>.</summary>
public sealed record CustomAlertRuleHealthIssue(long RuleId, string RuleName, string Reason);

/// <summary>
/// The fleet-global custom-alert-rule health snapshot (#3304): rules that no longer compile
/// (<see cref="BrokenRules"/>) and compiling rules that can never fire (<see cref="NeverFiringRules"/>).
/// <see cref="DarlingSelfAlertEvaluator"/> raises ONE aggregated self-alert when this has any issues and
/// resolves it when it clears.
/// </summary>
public sealed record CustomAlertHealthReport(
    IReadOnlyList<CustomAlertRuleHealthIssue> BrokenRules,
    IReadOnlyList<CustomAlertRuleHealthIssue> NeverFiringRules)
{
    public static readonly CustomAlertHealthReport Empty =
        new(Array.Empty<CustomAlertRuleHealthIssue>(), Array.Empty<CustomAlertRuleHealthIssue>());

    /// <summary>Total unhealthy rules across both categories.</summary>
    public int TotalIssues => BrokenRules.Count + NeverFiringRules.Count;

    /// <summary>True when at least one rule is broken or never-firing.</summary>
    public bool HasIssues => TotalIssues > 0;
}
