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
/// Evaluates user-authored custom alert rules (#3285) on the service sweep, per server and above the connect
/// gate, so a disconnected server's stored data is still evaluated. Metrics run on the viewer-role pool
/// (<c>statement_timeout</c> cap, least-privilege ACL). <c>metric_name = "Custom:&lt;rule_id&gt;"</c> survives a rename.
/// <para>No data freezes the streak, so a gap neither fires nor resolves. For a source whose rows exist only while
/// something happens (<see cref="MeasureCatalog.RowsExistOnlyWhileActive"/>, #10193), an empty window is a clear
/// sample only if that server's collector logged a successful run in it (<see cref="CollectorRanInWindowAsync"/>).</para>
/// <para>Anti-flap is the persistence gate, not a cooldown. A rule that does not parse is skipped, not healthy.</para>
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

    /// <summary>Per-rule UTC instant the current unbroken no-data streak began (#3304). Cleared the moment any in-scope server
    /// returns a value. A rule whose entry is older than <see cref="NoDataFlagWindow"/> is flagged "armed but never fires".
    /// Not persisted, so a restart restarts the window and raises no false alarm.</summary>
    private readonly ConcurrentDictionary<long, DateTime> _noDataSinceUtc = new();

    /// <summary>The rules that gave a value, or a proven empty window, since the start: only these are known to bring data.</summary>
    private readonly ConcurrentDictionary<long, bool> _provenRules = new();

    /// <summary>
    /// #4795: the longest a custom rule waits before it sends an alert again after every channel failed to deliver
    /// it. A rule has no cooldown, so this caps the 1, 2, 4 ... minute wait <see cref="FailedSendBackoff"/> hands back.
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

    /// <summary>The definition each subject's state was last saved under. In memory only: after a restart an edit made before it
    /// is not seen, and the open alert waits for data.</summary>
    private readonly ConcurrentDictionary<(long RuleId, int ServerId), string> _evaluatedDefinitions = new();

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
    /// Whether a rule applies to one monitored server, across all scope modes (#3350). All/Servers is
    /// <see cref="CustomAlertRuleDefinition.AppliesTo"/> over the storage name. <see cref="CustomAlertScopeMode.Tag"/>
    /// is membership of the resolved server-id set (<paramref name="tagServerIds"/>, from <c>config.server_tag_map</c>). A tag that
    /// resolves to no servers is a null or empty set, so the rule matches nothing, and the #3304 never-firing check surfaces it.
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

    /// <summary>How often the worker sweeps a server's custom rules, and so the interval of a rule that names none.</summary>
    internal static readonly TimeSpan SweepInterval = TimeSpan.FromSeconds(60);

    /// <summary>The <c>config_alert_log</c> / mute / cooldown key for a rule — the immutable id, never the
    /// name, so a rename does not orphan history or break mute rules.</summary>
    public static string MetricNameFor(long ruleId) =>
        CustomAlertTeardown.MetricPrefix + ruleId.ToString(CultureInfo.InvariantCulture);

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
    /// How long a rule must produce no data (across every in-scope server) before it is flagged "armed but never fires" (#3304).
    /// A duration and not a sweep count, so it does not depend on fleet size or cadence and does not flag a just-created rule
    /// before its first window fills.
    /// </summary>
    internal static readonly TimeSpan NoDataFlagWindow = TimeSpan.FromMinutes(20);

    /// <summary>Makes a user-authored rule name/description safe to render and to write into <c>detail_text</c>; the
    /// body lives in <see cref="CustomAlertTeardown.SanitizeDisplayText"/> (the Viewer's delete shares it).</summary>
    public static string SanitizeDisplayText(string? value, int maxLength) =>
        CustomAlertTeardown.SanitizeDisplayText(value, maxLength);

    /// <summary>Evaluates every enabled rule applicable to one server. Failure-isolated per rule.
    /// Gated on the master alerts switch, like the engine sweep it is the user-authored twin of (#3464).</summary>
    public async Task EvaluateServerAsync(int serverId, string storageName, string displayName, CancellationToken cancellationToken)
    {
        /* #3464: master-switch gate. A custom rule fires into the same channels as the built-ins, which stop evaluating
           when alerts_enabled goes false (AlertEngine.EvaluateServerAsync), so without this a rule could page through a
           fleet-wide mute. Master-off means no rule load, no metric reads, no history rows, and the streak state frozen.
           ReconcileStateAsync leaves a delivered alert open for the same reason, and closes it once alerts are back on. */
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
    /// Returns the new severity to deliver when an open, still-breaching, already-delivered incident changes band
    /// (#3341), else null. A drop back to Warning is a severity change, not a resolve.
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
    /// its state (<paramref name="nextDueAt"/>, null for a subject that has never run). A due time more than one
    /// <paramref name="interval"/> ahead of <paramref name="now"/> can only come from a wall clock that stepped backwards,
    /// and counts as due now (<see cref="CollectorCadence.ClampDue"/>) so the rule is not skipped until the clock catches up.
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
            _provenRules[row.Id] = true;
            var clearedState = await ApplyValueAsync(
                row, def, serverId, displayName, now, nextDue, null, state, cancellationToken);
            await _stateStore.SaveAsync(row.Id, serverId, clearedState, cancellationToken);
            _evaluatedDefinitions[(row.Id, serverId)] = row.DefinitionJson;
            return;
        }

        if (value is null)
        {
            // No-data: freeze the streak, just reschedule. Never a breach, never a clear.
            // #3304: remember when this rule's unbroken no-data run began (earliest instant kept) so the
            // fleet-global health check can flag a rule that is armed but has produced no data for too long.
            _noDataSinceUtc.GetOrAdd(row.Id, now);
            if (state.Persistence.Firing
                && _evaluatedDefinitions.TryGetValue((row.Id, serverId), out var evaluated) && evaluated != row.DefinitionJson)
            {
                /* The open alert was raised by a definition that is gone, and the new one has no data that could clear it.
                   The rule's version cannot tell this: a new name, description or expiry raises it too. */
                await EndAlertAsync(row.Id, row.Name, serverId, displayName, state.FiredSeverity, TeardownReasonChanged);
                state = CustomAlertRuleState.Fresh(row.Version);
            }

            await _stateStore.SaveAsync(row.Id, serverId, state with { LastEvaluatedAt = now, NextDueAt = nextDue }, cancellationToken);
            _evaluatedDefinitions[(row.Id, serverId)] = row.DefinitionJson;
            return;
        }

        // #3304: any real value clears the no-data run; a rule with data on even one in-scope server is
        // firing-eligible and must never be flagged as never-firing.
        _noDataSinceUtc.TryRemove(row.Id, out _);
        _provenRules[row.Id] = true;

        var newState = await ApplyValueAsync(
            row, def, serverId, displayName, now, nextDue, value.Value, state, cancellationToken,
            def.LabelBy is null
                ? null
                : ct => ReadExtremeLabelAsync(_viewer, def, storageName, now, rollups, coverage, composedSeconds, _logger, ct, unregistered, serverIds));

        try
        {
            await _stateStore.SaveAsync(row.Id, serverId, newState, cancellationToken);
        }
        catch (PostgresException ex) when (
            ex.SqlState == PostgresErrorCodes.ForeignKeyViolation && newState.Persistence.Firing && !state.Persistence.Firing)
        {
            /* The rule was deleted during the send. The delete saw no firing state, so its closing row is written here. */
            await WriteTeardownResolutionAsync(
                _historyStore, _logger, row.Id, row.Name, serverId, displayName, CustomAlertTeardown.DeletedReasonFor(row.Id));
            return;
        }

        _evaluatedDefinitions[(row.Id, serverId)] = row.DefinitionJson;
    }

    /// <summary>
    /// #10193: whether a collector that writes <paramref name="source"/> logged a SUCCESS or SKIPPED run on <paramref name="serverId"/> in
    /// [<paramref name="start"/>, <paramref name="end"/>], the same status words <c>last_success_time</c> reads in the collection-health
    /// rollup. Run only for a window with no rows on a rows-only-while-active source.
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
    /// test can drive it without a store. It runs the persistence gate, sends what the gate calls for, and returns the
    /// state to save. The caller loads and saves.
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
                    /* #10193: a clear on a window with no rows has no value to show. */
                    var safeName = SanitizeDisplayText(row.Name, CustomAlertRuleStore.MaxNameLength);
                    await DeliverResolveAsync(row.Id, safeName, serverId, displayName, string.Create(CultureInfo.InvariantCulture,
                        $"{displayName}: {safeName} back within threshold ({(value is double measured ? $"now {AlertMetricClassifier.FormatMeasurement(measured)}" : "no rows in the window")})"));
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
                    // #4795: the condition holds on an open incident whose rising edge was never delivered (every
                    // channel failed, or the incident was saved before a restart). Send the fire again once the
                    // backoff wait is over. Nothing else is sent this pass, since the severity-change branch needs a delivered band.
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
                // #3341: severity is re-evaluated while an incident stays open. A still-breaching value in a different band
                // than the one delivered is delivered on the same incident, in both directions (a drop back to Warning is a
                // severity change, not a resolve). There is no tier-change debounce, so a value at a band boundary could re-deliver.
                // #4795: when every channel failed the change, FiredSeverity keeps the last band the operator was told about,
                // so the next pass sees the change again and sends it once the wait is over.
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

    /// <summary>#4795: false while a subject is waiting out a failed send, true when it has no wait recorded or the wait is over.
    /// #4732: a wait ending more than <see cref="FailedSendRetryCap"/> ahead of <paramref name="now"/> can only come from a
    /// clock that stepped backwards, and counts as over (<see cref="CollectorCadence.ClampDue"/>).</summary>
    private bool RetryIsDue(long ruleId, int serverId, DateTime now) =>
        !_retryAtUtc.TryGetValue((ruleId, serverId), out var retryAtUtc)
        || now >= CollectorCadence.ClampDue(retryAtUtc, now, FailedSendRetryCap);

    /// <summary>
    /// #4795: returns false when every channel failed one send, and schedules the retry (1, 2, 4 ... minutes, capped at
    /// <see cref="FailedSendRetryCap"/>). A partial failure counts as delivered: a retry would send the working
    /// channel twice.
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
    /// Reads the rule's current Scalar value for one server. The sweep and <c>test_custom_alert_rule</c> (#3299) share
    /// it. Null means no data or a metric that does not compile, never a breach.
    /// <para><paramref name="pool"/> must be a least-privilege role with the <c>statement_timeout</c> cap and the
    /// secret-column ACL, never the owner or superuser pool.</para>
    /// <para><paramref name="resolvedUnregistered"/> (#5525): the sweep's once-per-server lookup of scoped names the
    /// registry does not hold. Null runs the lookup here.</para>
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
            new[] { storageName }, start, nowUtc, ComposeRunContext.NoVariables, rollups, nowUtc, coverage, UnregisteredServers: unregistered, ScopeByResolvedIds: true) { ByStoredTime = true };

        /* #12845: a saved rule with a groupBy has one row per group. It compiles as a ranked panel that keeps every group, and the
           outer select returns the value of the one group the rule's operator puts first. */
        var grouped = definition.Plan.GroupBy.Count > 0;
        var plan = grouped ? definition.Plan with { Mode = PanelMode.Ranked, TopN = int.MaxValue } : definition.Plan;
        var (compiled, compileError) = ComposeCompiler.Compile(plan, context);
        if (compileError is not null || compiled is null)
        {
            logger?.LogWarning("Custom alert metric failed to compile: {Error}", compileError);
            return null;
        }

        if (grouped)
        {
            compiled = compiled with { Sql = $"SELECT value FROM (\n{compiled.Sql}\n) AS grouped ORDER BY {definition.GroupOrderSql()} LIMIT 1" };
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
    /// #11777: <see cref="EvaluateScalarNowAsync"/> at many instants on one server, one statement per group of instants
    /// whose compiled text and non-window parameters match. An instant the set cannot answer identically is left out
    /// (no compile, needs its own transaction, different text or parameters) and the caller reads it singly. The
    /// result is keyed by index into <paramref name="nowTimes"/>. A failed statement throws.
    /// <paramref name="composedQuerySeconds"/> is the deadline of the whole set.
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
    /// #10165: reads the <see cref="CustomAlertRuleDefinition.LabelBy"/> value of the row that produced the rule's max or min on one server,
    /// with the rule's own source, window, filters and scope. The metric is compiled as a ranked panel grouped by the label dimension,
    /// largest first for a max and smallest first for a min, NULL measures last, the label ascending breaking a tie. The first group's label
    /// is the extreme row's label. Null when no row or a NULL label. Call it only when the rule fires, since it is one more read of the window.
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

        /* #12845: the label read ranks every row of the scope. On a grouped rule that is the checked group's row only when the
           aggregate and the operator point the same way, so otherwise the fire names nothing. */
        var sameDirection = definition.Plan.Aggregate == ComposeAggregate.Max
            ? definition.Op is CustomAlertOp.GreaterThan or CustomAlertOp.GreaterOrEqual
            : definition.Op is CustomAlertOp.LessThan or CustomAlertOp.LessOrEqual;
        if (definition.Plan.GroupBy.Count > 0 && !sameDirection)
        {
            return null;
        }

        var start = nowUtc.AddHours(-definition.WindowHours);
        var servers = new[] { storageName };
        var unregistered = resolvedUnregistered ?? await ComposeServerScope.FindUnregisteredAsync(pool, servers, cancellationToken, logger);
        var context = new ComposeRunContext(
            servers, start, nowUtc, ComposeRunContext.NoVariables, rollups, nowUtc, coverage, UnregisteredServers: unregistered, ScopeByResolvedIds: true) { ByStoredTime = true };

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
    /// Runs the compiled statement in a read-only transaction that always rolls back. Unresolved storage names resolve
    /// here so the planner knows the server ids (#10279). A statement folding ad hoc handles gets a raised
    /// <c>hash_mem_multiplier</c> (#9960), or its fact rows spill at a small <c>work_mem</c>. The rollback drops it.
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
    /// Maps a one-shot scalar value to a would-fire verdict for the evaluate-now tool (#3299): null and a non-breaching value return
    /// <c>(false, null)</c>, and a breaching value returns <c>(true, def.SeverityFor(value))</c>. This is the instantaneous half only,
    /// since a real fire also needs the rule's breach samples and per-server streak, which the tool states.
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
    /// Sends one fire or severity-change alert and returns what the channels did with it (#4795), through
    /// <c>DeliverAndReportAsync</c> because <c>DeliverAsync</c> returns nothing. <c>null</c> is a deliverer with nothing to report and reads as delivered.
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
    /// Builds the <see cref="AlertOutcome"/> for one custom-rule fire. The sanitized name rides
    /// <see cref="AlertOutcome.DisplayName"/>. <c>metric_name = "Custom:&lt;id&gt;"</c> stays the history, mute and cooldown key.
    /// </summary>
    /// <param name="serverDisplayName">The monitored server's display name (<see cref="AlertOutcome.ServerName"/>).</param>
    /// <param name="label">#10165: the <see cref="CustomAlertRuleDefinition.LabelBy"/> value of the max or min row, or null.
    /// It is monitored-server text and is sanitized like the rule name.</param>
    public static AlertOutcome BuildFireOutcome(
        CustomAlertRule row, CustomAlertRuleDefinition def, string serverKey, string serverDisplayName,
        double value, AlertSeverityLevel severity, bool muted, AlertHold? hold = null, string? label = null)
    {
        var metricName = MetricNameFor(row.Id);
        var currentText = AlertMetricClassifier.FormatMeasurement(value);
        // Scalar ops render "<symbol> <bar>" with the crossed bar as the numeric twin; a range op renders its
        // band ("outside 10 - 100") with a null numeric twin. The definition is the single authority (#3351).
        var (thresholdText, thresholdValue) = def.FiredThreshold(severity);

        /* Sanitize the user-authored name and description before they enter any rendered string or the persisted detail_text:
           strip line breaks and control chars and cap the length, so a crafted name cannot forge a "Database:" or "Query:" label
           line that the mute pre-fill parses (AlertMuteContext.PopulateFromDetailText). */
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

    /// <summary>
    /// Ends the open alert of a rule that cannot clear it any more. A delivered alert's resolution is sent the way a natural clear is.
    /// One that reached no channel (<paramref name="firedSeverity"/> null) is closed in the history only.
    /// </summary>
    private async Task EndAlertAsync(
        long ruleId, string ruleName, int serverId, string displayName, string? firedSeverity, string reason)
    {
        if (firedSeverity is null || _deliverer is not IAlertResolutionSender)
        {
            await WriteTeardownResolutionAsync(_historyStore, _logger, ruleId, ruleName, serverId, displayName, reason);
        }
        else
        {
            var safeName = SanitizeDisplayText(ruleName, CustomAlertRuleStore.MaxNameLength);
            await DeliverResolveAsync(ruleId, safeName, serverId, displayName, $"{displayName}: {JudgedRuleName(safeName)} resolved because {reason}");
        }

        _failedSends.RecordDelivered(MetricNameFor(ruleId), ServerKey(serverId));
        _retryAtUtc.TryRemove((ruleId, serverId), out _);
    }

    /// <param name="safeName">The rule's name, sanitized: it becomes the history row's metric_name, and with
    /// <paramref name="message"/> its detail_text, so a raw name would re-open the mute-pre-fill spoof.</param>
    private async Task DeliverResolveAsync(long ruleId, string safeName, int serverId, string displayName, string message)
    {
        var metricName = MetricNameFor(ruleId);
        var serverKey = serverId.ToString(CultureInfo.InvariantCulture);
        var title = JudgedRuleName(safeName) + " Resolved";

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

    /// <summary>The reason an open alert ends when its rule was edited and the new definition gives no value.</summary>
    internal const string TeardownReasonChanged = "the rule was changed";

    /// <summary>The reason an open alert ends when its rule's stored definition cannot be read.</summary>
    internal const string TeardownReasonBroken = "the rule cannot be read";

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
        /* A negative age means the wall clock stepped back, so the cache reads as stale. */
        var cacheAge = DateTime.UtcNow - _cacheRefreshedUtc;
        if (cacheAge >= TimeSpan.Zero && cacheAge < _cacheTtl)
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

        /* #13492: a rule can hold a server's display name, so its scope is resolved to stored names once per refresh. */
        var registry = parsedPairs.Any(p => p.Definition.ScopeMode == CustomAlertScopeMode.Servers)
            ? await _ruleStore.ListRegisteredServersAsync(cancellationToken)
            : Array.Empty<RegisteredServer>();

        var parsed = parsedPairs
            .Select(p => new ParsedRule(p.Row, p.Definition.WithStoredServerNames(registry), ResolveTagServers(p.Definition, tagMembers)))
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

        foreach (var id in _provenRules.Keys)
        {
            if (!liveIds.Contains(id))
            {
                _provenRules.TryRemove(id, out _);
            }
        }

        foreach (var subject in _evaluatedDefinitions.Keys)
        {
            if (!liveIds.Contains(subject.RuleId))
            {
                _evaluatedDefinitions.TryRemove(subject, out _);
            }
        }

        _cache = parsed;
        _brokenRules = broken;
        _cacheRefreshedUtc = DateTime.UtcNow;
        return DropExpired(_cache);
    }

    /// <summary>
    /// #6235: a rule past its expiry is not evaluated. The cache holds a rule for up to its TTL, so the expiry is checked again
    /// here on every read of the cache.
    /// </summary>
    private static IReadOnlyList<ParsedRule> DropExpired(IReadOnlyList<ParsedRule> rules)
    {
        var now = DateTime.UtcNow;
        return rules.Any(r => r.Row.IsExpiredAt(now)) ? rules.Where(r => !r.Row.IsExpiredAt(now)).ToList() : rules;
    }

    /// <summary>
    /// The hard ceiling on how many enabled rules a sweep evaluates (#3285). The write path already caps enabled rules at
    /// <see cref="CustomAlertRuleStore.EnabledRuleCap"/>, so this backstops a direct SQL insert that bypassed the store. It evaluates
    /// at most the cap in <see cref="CustomAlertRuleStore.ListEnabledSql"/>'s id order and logs a warning when hit. The store reads one
    /// beyond the cap, so a hit means at least cap+1 enabled rows exist.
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
    /// Re-parses every enabled rule against the live <see cref="MeasureCatalog"/> (<see cref="CustomAlertRuleDefinition.TryParse"/>) and
    /// splits the rows into those that still compile and those that no longer do (#3304). A broken rule is returned as a
    /// <see cref="CustomAlertRuleHealthIssue"/> carrying the sanitized name and the sanitized catalog error, never compiled SQL.
    /// </summary>
    internal static (
        List<(CustomAlertRule Row, CustomAlertRuleDefinition Definition)> Parsed,
        List<CustomAlertRuleHealthIssue> Broken) ClassifyRules(IReadOnlyList<CustomAlertRule> rows)
    {
        var parsed = new List<(CustomAlertRule, CustomAlertRuleDefinition)>(rows.Count);
        var broken = new List<CustomAlertRuleHealthIssue>();
        foreach (var row in rows)
        {
            var (definition, error) = CustomAlertRuleDefinition.TryParse(row.DefinitionJson, enforceWriteRules: false);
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
    /// Classifies whether a rule that compiles is still "armed but never fires" (#3304): its scope matches no currently-monitored
    /// server (a 'servers' scope naming only unmonitored servers, or a #3350 tag scope whose resolved set <paramref name="tagServerIds"/>
    /// is empty or holds only unmonitored servers), or it has produced no data for longer than <see cref="NoDataFlagWindow"/>.
    /// Returns the issue, or null when the rule can fire.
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
        var noDataWindow = NoDataWindowFor(definition);
        if (noDataSinceUtc is DateTime since && nowUtc - since >= noDataWindow)
        {
            return new CustomAlertRuleHealthIssue(
                row.Id, sanitizedName,
                $"armed but has produced no data for over {(int)noDataWindow.TotalMinutes} minutes; the measure may be NULL for every in-scope server, or their collector is not producing rows");
        }

        return null;
    }

    /// <summary><see cref="NoDataFlagWindow"/>, or two of the rule's evaluation intervals when that is longer: one empty evaluation is
    /// never enough, and the next one can still clear the run.</summary>
    private static TimeSpan NoDataWindowFor(CustomAlertRuleDefinition definition)
    {
        var twoIntervals = TimeSpan.FromSeconds(2.0 * (definition.EvaluationIntervalSeconds ?? 0));
        return twoIntervals > NoDataFlagWindow ? twoIntervals : NoDataFlagWindow;
    }

    /// <summary>When this rule's current no-data run began, or null when it has none (#3304). The tests read it to see whether a
    /// sweep started the run that <see cref="NoDataFlagWindow"/> turns into a "produces no data" flag.</summary>
    internal DateTime? NoDataSince(long ruleId) => _noDataSinceUtc.TryGetValue(ruleId, out var since) ? since : null;

    /// <summary>
    /// Builds the fleet-global custom-alert-rule health report (#3304): the broken rules from the last cache refresh, plus every
    /// compiling rule that is "armed but never fires". The caller (<c>DarlingWorker</c>) hands it to
    /// <see cref="DarlingSelfAlertEvaluator.EvaluateCustomRuleHealthAsync"/>. Returns null, not an empty report, when the rule load
    /// fails, so the caller holds the standing alert and an empty report does not read as "all healthy".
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
        var everyRuleJudged = true;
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
            else if (!_provenRules.ContainsKey(p.Row.Id))
            {
                everyRuleJudged = false;
            }
        }

        return new CustomAlertHealthReport(_brokenRules, neverFiring) { EveryRuleJudged = everyRuleJudged };
    }

    /// <summary>
    /// Returns why one (rule, server) state row must be torn down (#3305, scope is tag-aware, #3350), or null to keep it.
    /// A disabled rule's state is orphaned: its incident would never resolve. So is that of a rule whose definition was read and
    /// does not parse (<paramref name="ruleBroken"/>). Any other enabled rule with no cached <paramref name="definition"/> is left alone.
    /// </summary>
    internal static string? ClassifyStateTeardown(
        bool ruleEnabled, CustomAlertRuleDefinition? definition, IReadOnlySet<int>? tagServerIds,
        int serverId, string? serverStorageName, bool ruleExpired = false, bool ruleBroken = false)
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

        if (definition is null && ruleBroken)
        {
            return TeardownReasonBroken;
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
    /// Ends the alerts and cleans <c>custom_alert_state</c> of disabled, expired and unreadable rules and out-of-scope servers (#3305).
    /// Deleted rules are handled by <see cref="ResolveAndDeleteRuleAsync"/> and <see cref="TeardownResolutionSender"/>. Failures are isolated per row and load.
    /// </summary>
    /// <param name="monitoredServers">The current fleet by server id (storage name, display name). A server absent
    /// from it has left monitoring.</param>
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
        var brokenIds = _brokenRules.Select(b => b.RuleId).ToHashSet();
        var alertsEnabled = _alertsEnabled();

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
                row.RuleEnabled, parsedRule?.Definition, parsedRule?.TagServerIds, row.ServerId, storageName, row.RuleExpired,
                brokenIds.Contains(row.RuleId));
            /* With alerts off nothing is sent, so a delivered alert waits for its resolution. */
            if (reason is null || (!alertsEnabled && row.Firing && row.FiredSeverity is not null))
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
                    await EndAlertAsync(row.RuleId, row.RuleName, row.ServerId, serverName, row.FiredSeverity, reason);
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
/// <see cref="DarlingSelfAlertEvaluator"/> raises one aggregated self-alert while it has issues.
/// </summary>
public sealed record CustomAlertHealthReport(
    IReadOnlyList<CustomAlertRuleHealthIssue> BrokenRules,
    IReadOnlyList<CustomAlertRuleHealthIssue> NeverFiringRules)
{
    public static readonly CustomAlertHealthReport Empty =
        new(Array.Empty<CustomAlertRuleHealthIssue>(), Array.Empty<CustomAlertRuleHealthIssue>());

    /// <summary>False while a rule without an issue has given no value since the start, so its no-data window is still open and an
    /// empty report does not prove that every rule is healthy.</summary>
    public bool EveryRuleJudged { get; init; } = true;

    /// <summary>Total unhealthy rules across both categories.</summary>
    public int TotalIssues => BrokenRules.Count + NeverFiringRules.Count;

    /// <summary>True when at least one rule is broken or never-firing.</summary>
    public bool HasIssues => TotalIssues > 0;
}
