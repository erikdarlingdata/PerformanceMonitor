/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>One Availability Group alert this sweep decided to raise. WPF-free, so MainWindow delivers it.</summary>
/// <param name="MetricName">An <see cref="AgAlertPolicy"/> metric-name const, a webhook key, identical to Darling's.</param>
/// <param name="CurrentValue">The alert's "current" column, matching Darling's.</param>
/// <param name="ThresholdValue">The alert's "expected" column.</param>
/// <param name="DetailText">The operator-facing explanation.</param>
/// <param name="IsResolution">True for the reconnect notice, which renders green rather than as a page.</param>
/// <param name="Context">The key that gives each subject its own cooldown and incident (#14102), and the facts of a
/// database-scoped alert (#2109).</param>
/// <param name="RefireStampKey">Non-null when delivery opens a re-fire window (#2426). <see cref="AgAlertEvaluator.NoteSent"/>
/// stamps it unless every channel failed, so a silenced server never consumes a window.</param>
/// <param name="RetryKey">Non-null when an undelivered alert is retried (#4795), null on resolutions.
/// <see cref="AgAlertEvaluator.NoteSent"/> restores the "already reported" marker on failure.</param>
public readonly record struct AgAlert(
    string MetricName,
    string CurrentValue,
    string ThresholdValue,
    string DetailText,
    bool IsResolution,
    AlertContext? Context = null,
    string? RefireStampKey = null,
    string? RetryKey = null)
{
    /// <summary>The server this alert was decided for (#4795). Set by the evaluator when it returns the alert, and
    /// read back by <see cref="AgAlertEvaluator.NoteSent"/> and <see cref="AgAlertEvaluator.NoteDelivered"/> to find
    /// the server's current <see cref="Generation"/>.</summary>
    public int ServerId { get; init; }

    /// <summary>The name of <see cref="ServerId"/> on a distributed AG alert (#14114). Empty on the others.</summary>
    public string ServerName { get; init; } = "";

    /// <summary>How many times the evaluator had forgotten <see cref="ServerId"/> when it decided this alert (#4795).
    /// The send takes time, and the server can be removed while it runs: an answer that arrives with a generation
    /// the server has since moved past belongs to a server that is gone, and is dropped rather than recorded.</summary>
    public int Generation { get; init; }

    /// <summary>#12638: true when the decision that raised this distributed AG alert is what marked its condition active.
    /// <see cref="DagAlertEvaluator.NoteSuppressed"/> takes that mark back.</summary>
    public bool MarkedActive { get; init; }

    /// <summary>True on the recovery of an alert that ended long before this start (<see cref="AlertHistoryStanding.OldOpenFireAge"/>):
    /// its row is written, and nobody gets a message.</summary>
    public bool HistoryOnly { get; init; }
}

/// <summary>
/// Lite's Availability Group alert state machine (#1696), sharing <see cref="PerformanceMonitor.Common.AgAlertPolicy"/> with
/// Darling. State is unlocked because Lite's alert loop is single-threaded.
/// <para>The key separator is U+001F because AG, database and replica names may hold any printable character.</para>
/// </summary>
public sealed class AgAlertEvaluator
{
    private const char KeySeparator = '\u001f';

    private const string DataMovementResumedMetric = "AG Data Movement Resumed";
    private const string SyncRecoveredMetric = "AG Sync Recovered";

    private readonly Dictionary<string, string> _replicaRole = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _replicaConnectedState = new(StringComparer.Ordinal);
    private readonly Dictionary<string, bool> _databaseSuspended = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastSyncBehindAlert = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastDisconnectAlert = new(StringComparer.Ordinal);
    private readonly HashSet<string> _activeSyncBehind = new(StringComparer.Ordinal);

    /// <summary>The databases, per alert, whose open alert from before the start ended long ago. Their recovery is not sent.</summary>
    private readonly HashSet<(string Metric, string Key)> _endedLongAgo = new();

    /// <summary>When an alert that no channel delivered is due again (#4795), by <see cref="AgAlert.RetryKey"/>.</summary>
    private readonly FailedSendRetryTracker _retries = new();

    /// <summary>How to put an alert's "already reported" marker back if its send reaches no channel (#4795): the
    /// prior value, or no entry when there was none. Registered when the alert is decided, run or dropped by
    /// <see cref="NoteSent"/>.</summary>
    private readonly Dictionary<string, Action> _putBack = new(StringComparer.Ordinal);

    /// <summary>#12638: how to put a standing condition's marker back when <see cref="NoteSuppressed"/> gets the alert, by
    /// <see cref="AgAlert.RetryKey"/>. A failover has none: it is a past event and is not announced late.</summary>
    private readonly Dictionary<string, Action> _unannounce = new(StringComparer.Ordinal);

    /// <summary>How many times each server has been forgotten (#4795), 0 when never. An alert carries the value it was decided under
    /// (<see cref="AgAlert.Generation"/>), which tells an answer arriving after <see cref="Forget"/> from one for a later alert.
    /// Per server, so removing one does not discard another's answers. Checking for remaining state would not do: a re-added
    /// server's first sweep recreates it before the old answer arrives.</summary>
    private readonly Dictionary<int, int> _generations = new();

    private readonly Func<DateTime> _utcNow;

    /// <summary>#7068: the alert history the standing "AG Sync Fell Behind" seed reads, or null for none (a test, or a host with no store).</summary>
    private readonly IAlertHistoryStore? _history;

    /// <summary>#7068: when this evaluator was built. Rows at or after it are this process's own, so the seed reads only earlier ones.</summary>
    private readonly DateTime _startUtc;

    /// <summary>#7068: the history read of each server and alert, taken once per process start (a failed read is kept as empty, so it is not retried every sweep).</summary>
    private readonly Dictionary<(int ServerId, string Metric), AlertHistoryStanding> _standing = new();

    /// <summary>#7068: the database grains whose seed has been decided this process: seeded from an open row, or seen caught up first.</summary>
    private readonly HashSet<string> _seeded = new(StringComparer.Ordinal);

    /// <summary>#12592: the replicas whose first reading this process has seen (kept through a forget, so the history answers once),
    /// each server's open-disconnect history, and the replicas the next evaluation reports as reconnected from that history.</summary>
    private readonly HashSet<string> _replicaBaselined = new(StringComparer.Ordinal);
    private readonly Dictionary<int, AlertHistoryStanding> _disconnectStanding = new();
    private readonly HashSet<string> _reconnectedUnseen = new(StringComparer.Ordinal);

    /// <summary>#13872: per replica, the incident identity its open disconnect was sent under. An incident opened before the identity
    /// held the group id is repeated and closed under the one it has.</summary>
    private readonly Dictionary<string, string> _openDisconnectIdentity = new(StringComparer.Ordinal);

    public AgAlertEvaluator(Func<DateTime>? utcNow = null, IAlertHistoryStore? history = null)
    {
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _history = history;
        _startUtc = _utcNow();
    }

    /// <summary>
    /// Seeds "already announced" from the history's open "AG Sync Fell Behind" and "AG Database Suspended" rows, so a restart does
    /// not re-announce a standing lag (#7068), and data movement that resumed while Lite was closed still gets its end. Call before <see cref="EvaluateDatabases"/> each sweep. A failed read is not retried.
    /// </summary>
    public async Task SeedStandingAsync(
        int serverId,
        IReadOnlyList<AgDatabaseReading> databases,
        int lagThresholdSeconds,
        long redoThresholdKb,
        int? sweepGeneration = null,
        CancellationToken cancellationToken = default)
    {
        if (_history is null || databases is null || (sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId)))
        {
            return;
        }

        await SeedSuspendedAsync(serverId, databases, sweepGeneration, cancellationToken);

        var undecided = new List<(string Key, AgDatabaseReading Database, AgSyncJudgement Judgement)>();
        foreach (var database in databases)
        {
            var key = DatabaseKey(serverId, database.AgName, database.DatabaseName, database.ReplicaServerName);
            if (_seeded.Contains(key))
            {
                continue;
            }

            var judgement = AgAlertPolicy.JudgeSync(database, lagThresholdSeconds, redoThresholdKb, out _);
            if (judgement is AgSyncJudgement.Behind or AgSyncJudgement.CaughtUp)
            {
                undecided.Add((key, database, judgement));
            }
        }

        if (undecided.Count == 0)
        {
            return;
        }

        if (await StandingAsync(
                serverId, AgAlertPolicy.SyncFellBehindMetric, SyncRecoveredMetric, sweepGeneration, cancellationToken) is not { } standing)
        {
            return;
        }

        foreach (var (key, database, judgement) in undecided)
        {
            if (!_seeded.Add(key))
            {
                continue;
            }

            var open = standing.OpenFor(
                fire => AgAlertContexts.OwnsDatabaseFire(fire.ContextJson, database.AgName, database.DatabaseName, database.ReplicaServerName),
                clear => AgAlertContexts.OwnsSyncClear(clear.DetailText, database.AgName, database.DatabaseName, database.ReplicaServerName));
            if (open is null)
            {
                continue;
            }

            if (judgement == AgSyncJudgement.Behind)
            {
                _lastSyncBehindAlert.TryAdd(key, open.FireAtUtc);
            }
            else
            {
                NoteIfEndedLongAgo(AgAlertPolicy.SyncFellBehindMetric, key, open);
            }

            /* #12638: the history holds an open row, so a recovery is owed whenever the database catches up. */
            _activeSyncBehind.Add(key);
        }
    }

    private void NoteIfEndedLongAgo(string metric, string key, AlertHistoryFire open)
    {
        if (_utcNow() - open.FireAtUtc > AlertHistoryStanding.OldOpenFireAge)
        {
            _endedLongAgo.Add((metric, key));
        }
    }

    private async Task SeedSuspendedAsync(
        int serverId, IReadOnlyList<AgDatabaseReading> databases, int? sweepGeneration, CancellationToken cancellationToken)
    {
        foreach (var database in databases)
        {
            var key = DatabaseKey(serverId, database.AgName, database.DatabaseName, database.ReplicaServerName);
            if (database.IsSuspended is null || _databaseSuspended.ContainsKey(key))
            {
                continue;
            }

            if (await StandingAsync(
                    serverId, AgAlertPolicy.DatabaseSuspendedMetric, DataMovementResumedMetric, sweepGeneration, cancellationToken) is not { } standing)
            {
                return;
            }

            if (standing.OpenFor(
                    fire => AgAlertContexts.OwnsDatabaseFire(fire.ContextJson, database.AgName, database.DatabaseName, database.ReplicaServerName),
                    clear => AgAlertContexts.OwnsResumedClear(clear.DetailText, database.AgName, database.DatabaseName, database.ReplicaServerName))
                is { } open)
            {
                _databaseSuspended[key] = true;
                if (database.IsSuspended == false)
                {
                    NoteIfEndedLongAgo(AgAlertPolicy.DatabaseSuspendedMetric, key, open);
                }
            }
        }
    }

    /// <summary>The history's rows of one alert before this start, read once per server and start. A failed read is kept as empty.
    /// Null when the server was removed while the read ran.</summary>
    private async Task<AlertHistoryStanding?> StandingAsync(
        int serverId, string metric, string endMetric, int? sweepGeneration, CancellationToken cancellationToken)
    {
        if (_standing.TryGetValue((serverId, metric), out var standing))
        {
            return standing;
        }

        try
        {
            standing = await _history!.GetStandingAsync(
                serverId.ToString(CultureInfo.InvariantCulture), metric, new[] { endMetric }, null, _startUtc);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            AppLogger.Warn("AgAlerts", $"Could not read the open {metric} incidents for server {serverId} from alert history. After this restart a standing one may be announced again, and one that ended while Lite was closed is not announced: {ex.Message}");
            standing = AlertHistoryStanding.Empty;
        }

        if (sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId))
        {
            return null;
        }

        _standing[(serverId, metric)] = standing;
        return standing;
    }

    /// <summary>
    /// #12592: the last connected state is only in memory, so a replica that came back while Lite was closed reads as a first
    /// sighting. Call it before <see cref="EvaluateReplicas"/> on each sweep: a replica whose first reading says CONNECTED, and
    /// whose newest "AG Replica Disconnected" history row has no later "AG Replica Reconnected", is evaluated as the reconnect
    /// it is. One still DISCONNECTED raises nothing here, and only the identity of its open incident is kept (#13872). The history
    /// is read once per server per process start. A failed read keeps the silent baseline.
    /// </summary>
    public async Task SeedReplicasAsync(
        int serverId,
        IReadOnlyList<AgReplicaReading> replicas,
        int? sweepGeneration = null,
        CancellationToken cancellationToken = default)
    {
        if (_history is null || replicas is null || (sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId)))
        {
            return;
        }

        var first = new List<(string Key, AgReplicaReading Replica)>();
        foreach (var replica in replicas)
        {
            var key = ReplicaKey(serverId, replica.AgName, replica.ReplicaServerName);
            if (!string.IsNullOrEmpty(replica.ConnectedStateDesc)
                && _replicaBaselined.Add(key)
                && !_replicaConnectedState.ContainsKey(key))
            {
                first.Add((key, replica));
            }
        }

        if (first.Count == 0)
        {
            return;
        }

        if (!_disconnectStanding.TryGetValue(serverId, out var standing))
        {
            try
            {
                standing = await _history.GetStandingAsync(
                    serverId.ToString(CultureInfo.InvariantCulture), AgAlertPolicy.ReplicaDisconnectedMetric,
                    new[] { AgAlertPolicy.ReplicaReconnectedMetric }, _startUtc - AgAlertContexts.ReplicaDisconnectLookBack, _startUtc);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                AppLogger.Warn("AgAlerts", $"Could not read the open AG Replica Disconnected incidents for server {serverId} from alert history; a replica that reconnected while Lite was closed is not announced: {ex.Message}");
                standing = AlertHistoryStanding.Empty;
            }

            /* The server was removed while the read ran: keep nothing for it. */
            if (sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId))
            {
                return;
            }

            _disconnectStanding[serverId] = standing;
        }

        foreach (var (key, replica) in first)
        {
            if (AgAlertContexts.OpenReplicaDisconnectIdentity(
                    standing, replica.AgName, replica.ReplicaServerName, replica.GroupId) is not { } openIdentity)
            {
                continue;
            }

            _openDisconnectIdentity[key] = openIdentity;
            if (string.Equals(replica.ConnectedStateDesc, "CONNECTED", StringComparison.OrdinalIgnoreCase))
            {
                _replicaConnectedState[key] = "DISCONNECTED";
                _reconnectedUnseen.Add(key);
            }
        }
    }

    /// <summary>The replica conditions for one server: "AG Failover" and disconnect/reconnect. First sighting is silent.</summary>
    /// <param name="disconnectRefireInterval">#2426: re-announce interval. Null is one alert per outage. When set, a replica
    /// down at first sighting announces, since state is in memory and a restart would silence a standing outage.</param>
    /// <param name="sweepGeneration">#4795: <see cref="GenerationOf"/> captured before reading. A server forgotten since
    /// returns and records nothing.</param>
    public List<AgAlert> EvaluateReplicas(
        int serverId,
        IReadOnlyList<AgReplicaReading> replicas,
        TimeSpan? disconnectRefireInterval = null,
        int? sweepGeneration = null)
    {
        var alerts = new List<AgAlert>();
        if (sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId))
        {
            return alerts;
        }

        if (replicas is null)
        {
            return alerts;
        }

        foreach (var replica in replicas)
        {
            var key = ReplicaKey(serverId, replica.AgName, replica.ReplicaServerName);

            if (!string.IsNullOrEmpty(replica.RoleDesc))
            {
                _replicaRole.TryGetValue(key, out var previousRole);
                bool failover = AgAlertPolicy.IsFailover(previousRole, replica.RoleDesc);

                /* #4795: the role marker moves to the new role when the alert is decided. If the send then
                   reaches no channel, NoteSent puts it back to the prior role so the next sweep sees the change
                   again; until the failed-send delay is up the marker stays put and the alert is held back. */
                var failoverRetryKey = RetryKeyFor(key, AgAlertPolicy.FailoverMetric);
                bool failoverHeld = failover && _retries.RetryPending(failoverRetryKey, _utcNow());
                if (!failoverHeld)
                {
                    _replicaRole[key] = replica.RoleDesc!;
                }

                if (!failover)
                {
                    _retries.Clear(failoverRetryKey);
                }

                /* #3653 A5 asked whether this edge should also forget the server's delta baselines, and the
                   answer is no, deliberately — the same answer as Darling's twin. A role change is a fact about
                   the REPLICA the row names, judged from whichever monitored connection can see the
                   AG; it is not a fact about which instance THIS server_id's connection reaches. A registration
                   pointed at a node directly keeps reading that node's cumulative DMVs through a failover —
                   the counters are continuous and a forget would throw one honest interval away on every
                   replica that can see the role change. A registration pointed at the LISTENER does land on a
                   different instance after a failover, and that instance reports a different @@SERVERNAME
                   and sqlserver_start_time, which is exactly the pair the identity-epoch carrier
                   (CpuUtilizationCollector -> ServerEpoch) compares every minute: the forget happens there,
                   named for the mechanism that actually moved the counters, and this edge stays what it is
                   — an alert about a role. */
                if (failover && !failoverHeld)
                {
                    _putBack[failoverRetryKey] = () => _replicaRole[key] = previousRole!;
                    alerts.Add(new AgAlert(
                        AgAlertPolicy.FailoverMetric,
                        replica.RoleDesc!,
                        previousRole!,
                        $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} changed role from " +
                        $"{previousRole} to {replica.RoleDesc}. A role change is either a failover somebody performed or " +
                        "an automatic one the cluster performed after a health-check timeout. If nobody initiated it, " +
                        "the previous primary had a problem worth finding. Confirm the new primary is the node you want " +
                        "serving the workload, check the WSFC cluster log for the failover reason, and verify that " +
                        "backups, index maintenance and integrity checks run against the new primary.",
                        IsResolution: false,
                        Context: Keyed(
                            new AlertContext(), serverId, AgAlertPolicy.FailoverMetric,
                            AgAlertContexts.FailoverSubject(replica.AgName)),
                        RetryKey: failoverRetryKey));
                }
            }

            if (!string.IsNullOrEmpty(replica.ConnectedStateDesc))
            {
                _replicaConnectedState.TryGetValue(key, out var previousState);
                var disconnectRetryKey = RetryKeyFor(key, AgAlertPolicy.ReplicaDisconnectedMetric);
                /* #4732: one clock reading is the policy's "now" and the "now" the retry's due time is clamped against. */
                var nowUtc = _utcNow();
                var decision = AgAlertPolicy.DecideConnection(
                    previousState,
                    replica.ConnectedStateDesc,
                    disconnectRefireInterval,
                    /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading, not waited out. */
                    LastFiredStamp.TryGet(_lastDisconnectAlert, key, nowUtc, out var lastDisconnect) ? lastDisconnect : null,
                    nowUtc,
                    _retries.DueUtc(disconnectRetryKey, nowUtc));
                _replicaConnectedState[key] = replica.ConnectedStateDesc!;

                var incident = AgAlertContexts.ForReplica(replica.AgName, replica.ReplicaServerName, replica.GroupId);
                bool incidentOpen = _openDisconnectIdentity.TryGetValue(key, out var sentUnder);
                if (incidentOpen)
                {
                    incident.AgReplicaIdentity = sentUnder;
                }

                if (decision is AgConnectionDecision.Disconnected or AgConnectionDecision.StillDisconnected)
                {
                    _openDisconnectIdentity[key] = incident.AgReplicaIdentity!;
                    _unannounce[disconnectRetryKey] = () =>
                    {
                        if (!incidentOpen)
                        {
                            _openDisconnectIdentity.Remove(key);
                        }

                        if (previousState is not null)
                        {
                            _replicaConnectedState[key] = previousState;
                        }
                        else if (!incidentOpen)
                        {
                            /* With an open incident from before this start the state stays, so its reconnect is still told. */
                            _replicaConnectedState.Remove(key);
                        }
                    };

                    /* #2426: a re-fire is the SAME metric name and the same guidance — webhook automation
                       keyed on it is what the re-fire exists to re-trigger — and differs only in saying so,
                       because an operator reading the alert history has no other way to tell a fresh outage
                       from the sixth hour of one. The wording matches the connection re-fire's. */
                    /* #4795: with re-fire off a still-disconnected decision can only be the retry of an alert no
                       channel delivered, and "re-alerting every 0 min" would be false. */
                    var opening = decision == AgConnectionDecision.StillDisconnected
                        ? disconnectRefireInterval is TimeSpan every && every > TimeSpan.Zero
                            ? $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is STILL " +
                              $"DISCONNECTED from the primary (re-alerting every " +
                              $"{((int)every.TotalMinutes).ToString(CultureInfo.InvariantCulture)} min)."
                            : $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is STILL " +
                              "DISCONNECTED from the primary (the previous alert reached no channel, so it is sent again)."
                        : $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is DISCONNECTED " +
                          "from the primary.";

                    alerts.Add(new AgAlert(
                        AgAlertPolicy.ReplicaDisconnectedMetric,
                        replica.ConnectedStateDesc!,
                        "CONNECTED",
                        opening +
                        " A disconnected replica receives no log at all, so it falls further behind " +
                        "every second and cannot be failed over to without losing whatever the primary has committed " +
                        "since. If it is a synchronous-commit replica, the primary also loses its automatic-failover " +
                        "partner. Check the replica's SQL Server service, the availability endpoint (TCP 5022 by " +
                        "default) and its firewall rule, the WSFC quorum, and the network between the nodes.",
                        IsResolution: false,
                        /* The pair's incident identity rides the alert, so a PagerDuty resolve lands on it. Only this
                           pair carries it — every other grain's incidents answer through fingerprints already. */
                        Context: incident,
                        RefireStampKey: key,
                        RetryKey: disconnectRetryKey));
                }
                else if (decision == AgConnectionDecision.Reconnected)
                {
                    /* The clock is cleared on the RECONNECT decision rather than on the resolution's
                       delivery: once the replica is back there is nothing left to re-announce, so a stamp
                       surviving a suppressed reconnect notice could only mis-date the NEXT outage — which
                       announces on its own edge regardless. */
                    _lastDisconnectAlert.Remove(key);
                    _openDisconnectIdentity.Remove(key);
                    _retries.Clear(disconnectRetryKey);
                    alerts.Add(new AgAlert(
                        AgAlertPolicy.ReplicaReconnectedMetric,
                        replica.ConnectedStateDesc!,
                        "CONNECTED",
                        $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is connected to " +
                        "the primary again. It is still behind by whatever accumulated while it was gone. Watch the " +
                        "send and redo queues until they drain before you count it as a failover target again." +
                        (_reconnectedUnseen.Remove(key) ? AgAlertContexts.ReconnectTimeUnknownNote : ""),
                        IsResolution: true,
                        /* Same incident identity as the firing, on both edges: the pair is one incident. */
                        Context: incident));
                }
            }
        }

        return Stamp(alerts, serverId);
    }

    /// <summary>
    /// The database conditions for one server: "AG Database Suspended" and "AG Sync Fell Behind" (#5493).
    /// <para>Recovery is driven off databases measured as caught up: a suspended or quorum-loss database stops breaching
    /// without recovering. Resolutions come back as <see cref="AgAlert.IsResolution"/> notices.</para>
    /// </summary>
    /// <param name="refireInterval">#5493: wait before a standing sync-behind alert repeats, <c>connection_refire_minutes</c>.
    /// Zero or less is off. An undelivered alert is retried regardless (#4795).</param>
    /// <param name="sweepGeneration">#4795: as on <see cref="EvaluateReplicas"/>.</param>
    public List<AgAlert> EvaluateDatabases(
        int serverId,
        IReadOnlyList<AgDatabaseReading> databases,
        int lagThresholdSeconds,
        long redoThresholdKb,
        TimeSpan refireInterval,
        int? sweepGeneration = null)
    {
        var alerts = new List<AgAlert>();
        if (sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId))
        {
            return alerts;
        }

        if (databases is null)
        {
            return alerts;
        }

        var now = _utcNow();
        var measuredCaughtUp = new List<(string Key, AgDatabaseReading Database, string Subject)>();

        foreach (var database in databases)
        {
            var key = DatabaseKey(serverId, database.AgName, database.DatabaseName, database.ReplicaServerName);
            var subject = AgAlertContexts.DatabaseSubject(database.AgName, database.DatabaseName, database.ReplicaServerName);

            if (database.IsSuspended is bool suspended)
            {
                bool seen = _databaseSuspended.TryGetValue(key, out var wasSuspended);
                var decision = AgAlertPolicy.DecideSuspension(seen ? wasSuspended : null, suspended);

                /* #4795: the same put-back-and-hold as the failover marker. */
                var suspendedRetryKey = RetryKeyFor(key, AgAlertPolicy.DatabaseSuspendedMetric);
                bool suspensionHeld = decision == AgSuspensionDecision.Suspended
                    && _retries.RetryPending(suspendedRetryKey, now);
                if (!suspensionHeld)
                {
                    _databaseSuspended[key] = suspended;
                }

                if (decision != AgSuspensionDecision.Suspended)
                {
                    _retries.Clear(suspendedRetryKey);
                }

                if (decision == AgSuspensionDecision.Suspended && !suspensionHeld)
                {
                    Action restore = () =>
                    {
                        if (seen)
                        {
                            _databaseSuspended[key] = wasSuspended;
                        }
                        else
                        {
                            _databaseSuspended.Remove(key);
                        }
                    };
                    _putBack[suspendedRetryKey] = restore;
                    _unannounce[suspendedRetryKey] = restore;

                    var suspendReason = string.IsNullOrWhiteSpace(database.SuspendReasonDesc)
                        ? "no reason reported"
                        : database.SuspendReasonDesc!;
                    alerts.Add(new AgAlert(
                        AgAlertPolicy.DatabaseSuspendedMetric,
                        suspendReason,
                        "SYNCHRONIZING",
                        $"Availability Group '{database.AgName}': data movement for database " +
                        $"{database.DatabaseName} on replica {database.ReplicaServerName} is SUSPENDED " +
                        $"({suspendReason}). While movement is suspended the secondary receives nothing AND the " +
                        "primary cannot truncate its transaction log, so the primary's log grows until its disk " +
                        "fills. This is a primary-side outage risk, not just a secondary-side one. Fix the " +
                        $"underlying cause, then resume it with ALTER DATABASE [{database.DatabaseName.Replace("]", "]]")}] SET HADR RESUME.",
                        IsResolution: false,
                        Context: Keyed(
                            AgAlertContexts.ForDatabase(
                                database.DatabaseName, database.AgName, database.ReplicaServerName,
                                ("Suspend Reason", suspendReason)),
                            serverId, AgAlertPolicy.DatabaseSuspendedMetric, subject),
                        RetryKey: suspendedRetryKey));
                }
                else if (decision == AgSuspensionDecision.Resumed)
                {
                    alerts.Add(new AgAlert(
                        DataMovementResumedMetric,
                        "resumed",
                        "SYNCHRONIZING",
                        $"Availability Group '{database.AgName}': data movement for {database.DatabaseName} on " +
                        $"replica {database.ReplicaServerName} has resumed.",
                        IsResolution: true,
                        Context: Keyed(new AlertContext(), serverId, DataMovementResumedMetric, subject))
                    { HistoryOnly = _endedLongAgo.Remove((AgAlertPolicy.DatabaseSuspendedMetric, key)) });
                }
            }

            var judgement = AgAlertPolicy.JudgeSync(database, lagThresholdSeconds, redoThresholdKb, out var behindReason);
            if (judgement == AgSyncJudgement.CaughtUp)
            {
                measuredCaughtUp.Add((key, database, subject));
            }
            else if (judgement == AgSyncJudgement.Behind)
            {
                var markedActive = _activeSyncBehind.Add(key);
                var syncRetryKey = RetryKeyFor(key, AgAlertPolicy.SyncFellBehindMetric);
                /* #5493: the shape "Server Unreachable" has (ConnectionAlertPolicy). A database with no stamp is the
                   entry: one alert. While it stays behind it repeats only when the refire interval is on and has
                   passed, or to send again an alert no channel delivered (#4795, the due time below). A stamp ahead
                   of the clock (it stepped back) is replaced by this sweep's reading and counted from there (#4732). */
                var hadStamp = LastFiredStamp.TryGet(_lastSyncBehindAlert, key, now, out var last);
                var decision = ConnectionAlertPolicy.Decide(
                    previousOnline: !hadStamp,
                    online: false,
                    alertWhenAlreadyDownAtFirstSight: false,
                    refireInterval: refireInterval > TimeSpan.Zero ? refireInterval : null,
                    lastDownAlertUtc: hadStamp ? last : null,
                    nowUtc: now,
                    retryDueUtc: _retries.DueUtc(syncRetryKey, now));
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastSyncBehindAlert[key] = now;
                    _unannounce[syncRetryKey] = () =>
                    {
                        /* The time of the alert that was sent stays, or the end of the silence would repeat it. */
                        if (hadStamp)
                        {
                            _lastSyncBehindAlert[key] = last;
                        }
                        else
                        {
                            _lastSyncBehindAlert.Remove(key);
                        }

                        if (markedActive)
                        {
                            _activeSyncBehind.Remove(key);
                        }
                    };

                    /* The stamp stays at this send even when no channel took it: the retry is brought back by its due
                       time, not by a stamp that looks old. */
                    var repeatNote = decision == ConnectionAlertDecision.Lost
                        ? string.Empty
                        : refireInterval > TimeSpan.Zero
                            ? "Still behind (re-alerting every " +
                              ((int)refireInterval.TotalMinutes).ToString(CultureInfo.InvariantCulture) + " min). "
                            : "Still behind (the previous alert reached no channel, so it is sent again). ";
                    alerts.Add(new AgAlert(
                        AgAlertPolicy.SyncFellBehindMetric,
                        behindReason,
                        "caught up",
                        repeatNote + behindReason + " A secondary that trails the primary is a data-loss window: an automatic " +
                        "failover cannot complete until it catches up, and a forced failover throws away everything " +
                        "still queued. Look at the network throughput between the replicas, the secondary's redo " +
                        "thread, and whether something on the primary (an index rebuild, a bulk load, a long " +
                        "transaction) is generating log faster than the secondary can consume it. Read the figures " +
                        "for what they measure: the lag seconds are how STALE the secondary's last hardened log is, " +
                        "not how much data is queued behind it, so on a quiet group a large value can simply mean " +
                        "nothing has been written recently.",
                        IsResolution: false,
                        Context: Keyed(
                            AgAlertContexts.ForDatabase(database.DatabaseName, database.AgName, database.ReplicaServerName),
                            serverId, AgAlertPolicy.SyncFellBehindMetric, subject),
                        RetryKey: syncRetryKey));
                }
            }
        }

        foreach (var (key, database, subject) in measuredCaughtUp)
        {
            _lastSyncBehindAlert.Remove(key);
            _retries.Clear(RetryKeyFor(key, AgAlertPolicy.SyncFellBehindMetric));
            if (_activeSyncBehind.Remove(key))
            {
                alerts.Add(new AgAlert(
                    SyncRecoveredMetric,
                    "caught up",
                    "caught up",
                    $"Database {database.DatabaseName} in AG {database.AgName} on replica {database.ReplicaServerName} " +
                    "has caught up with the primary.",
                    IsResolution: true,
                    Context: Keyed(new AlertContext(), serverId, SyncRecoveredMetric, subject))
                { HistoryOnly = _endedLongAgo.Remove((AgAlertPolicy.SyncFellBehindMetric, key)) });
            }
        }

        return Stamp(alerts, serverId);
    }

    /// <summary>
    /// Opens the re-fire window for an alert the caller actually SENT (#2426). Not stamped at decision time, or sweeps of a
    /// silenced server would use up the window.
    /// </summary>
    public void NoteDelivered(AgAlert alert)
    {
        /* #4795: an alert decided before its server was removed opens no window. The server is gone, and a re-add
           would inherit the stamp, which is what Forget exists to prevent. */
        if (alert.RefireStampKey is string key && !IsStale(alert))
        {
            _lastDisconnectAlert[key] = _utcNow();
        }
    }

    /// <summary>
    /// Called after a send, in place of <see cref="NoteDelivered"/> (#4795). If every channel failed, the window stays
    /// closed, the "already reported" marker is restored and the alert is held for a doubling delay capped at
    /// <paramref name="cap"/>. An answer for a server since forgotten is dropped, so it cannot bring back state.
    /// </summary>
    public void NoteSent(AgAlert alert, AlertDelivery? delivery, TimeSpan cap)
    {
        if (IsStale(alert))
        {
            return;
        }

        if (alert.RetryKey is string retryKey)
        {
            if (_retries.Record(retryKey, delivery, _utcNow(), cap))
            {
                if (_putBack.Remove(retryKey, out var putBack))
                {
                    putBack();
                }

                return;
            }

            _putBack.Remove(retryKey);
        }

        NoteDelivered(alert);
    }

    /// <summary>What the sweep calls, in place of <see cref="NoteSent"/>, for an alert it did not send because the server is
    /// silenced (#12638). A disconnected, suspended or lagging condition is then decided again on the next sweep, and one
    /// that ends first raises no recovery unless it was already announced.</summary>
    public void NoteSuppressed(AgAlert alert)
    {
        if (IsStale(alert) || alert.RetryKey is not string retryKey)
        {
            return;
        }

        _putBack.Remove(retryKey);
        if (_unannounce.Remove(retryKey, out var unannounce))
        {
            unannounce();
        }
    }

    private static string RetryKeyFor(string grainKey, string metric) => grainKey + KeySeparator + metric;

    /// <summary>Drops all AG state for a server removed from the monitored list, so a re-add starts at a fresh baseline
    /// instead of inheriting a stale role and paging a phantom failover. That includes the server's pending retries and
    /// put-backs (#4795), which would otherwise page a still-disconnected replica on the re-add's first sweep, and a failed-send streak
    /// that would lengthen its next outage's waits. Every retry key starts with the server's prefix. It also moves the server to its
    /// next generation, so <see cref="NoteSent"/> drops the answer of a send still running for an older alert.</summary>
    public void Forget(int serverId)
    {
        _generations[serverId] = GenerationOf(serverId) + 1;
        var prefix = ServerPrefix(serverId);
        ForgetByPrefix(_replicaRole, prefix);
        ForgetByPrefix(_replicaConnectedState, prefix);
        ForgetByPrefix(_databaseSuspended, prefix);
        ForgetByPrefix(_lastSyncBehindAlert, prefix);
        _standing.Remove((serverId, AgAlertPolicy.SyncFellBehindMetric));
        _standing.Remove((serverId, AgAlertPolicy.DatabaseSuspendedMetric));
        _seeded.RemoveWhere(k => k.StartsWith(prefix, StringComparison.Ordinal));
        ForgetByPrefix(_lastDisconnectAlert, prefix);
        ForgetByPrefix(_openDisconnectIdentity, prefix);
        _activeSyncBehind.RemoveWhere(k => k.StartsWith(prefix, StringComparison.Ordinal));
        _endedLongAgo.RemoveWhere(e => e.Key.StartsWith(prefix, StringComparison.Ordinal));
        _retries.ClearPrefix(prefix);
        ForgetByPrefix(_putBack, prefix);
        ForgetByPrefix(_unannounce, prefix);
    }

    /// <summary>How many times the server has been forgotten (#4795). A sweep captures it before its first await and
    /// passes it to both evaluations, so a sweep that was reading when its server was removed records nothing.</summary>
    public int GenerationOf(int serverId) => _generations.TryGetValue(serverId, out var generation) ? generation : 0;

    /// <summary>True for an alert decided before its server was last forgotten (#4795). A hand-built alert carries
    /// server 0 and generation 0, which is current until server 0 is forgotten.</summary>
    private bool IsStale(AgAlert alert) => alert.Generation != GenerationOf(alert.ServerId);

    /// <summary>Marks every alert an evaluation returns with the server and generation it was decided under (#4795).
    /// Done once where both evaluations finish, so an alert added to either later cannot go out unmarked.</summary>
    private List<AgAlert> Stamp(List<AgAlert> alerts, int serverId)
    {
        var generation = GenerationOf(serverId);
        for (var i = 0; i < alerts.Count; i++)
        {
            alerts[i] = alerts[i] with { ServerId = serverId, Generation = generation };
        }

        return alerts;
    }

    private static void ForgetByPrefix<TValue>(Dictionary<string, TValue> state, string prefix)
    {
        var doomed = new List<string>();
        foreach (var key in state.Keys)
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal))
            {
                doomed.Add(key);
            }
        }

        foreach (var key in doomed)
        {
            state.Remove(key);
        }
    }

    private static string ServerPrefix(int serverId) =>
        serverId.ToString(CultureInfo.InvariantCulture) + KeySeparator;

    private static string ReplicaKey(int serverId, string agName, string replicaServerName) =>
        ServerPrefix(serverId) + agName + KeySeparator + replicaServerName;

    private static string DatabaseKey(int serverId, string agName, string databaseName, string replicaServerName) =>
        ServerPrefix(serverId) + agName + KeySeparator + databaseName + KeySeparator + replicaServerName;

    /// <summary>Gives an alert its own cooldown and incident per subject (#14102). The server id only feeds the key's hash.</summary>
    internal static AlertContext Keyed(AlertContext context, int serverId, string metric, string subject)
    {
        AlertContextBuilders.KeyBySubject(context, serverId.ToString(CultureInfo.InvariantCulture), metric, subject);
        return context;
    }
}
