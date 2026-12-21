/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>One replica's Availability Group state from the latest <c>ag_replica_states</c> snapshot, only the
/// columns the alerts judge. <c>AgName</c>/<c>ReplicaServerName</c> are non-null because they key the alert state and
/// the reader drops a row that cannot be keyed. Every other column is nullable because under WSFC quorum loss the AG
/// catalog views serve only cached metadata, so any state string can read NULL.</summary>
/// <param name="IsLocal">Whether this row describes the replica the collector is connected to. Null on a store that
/// predates the column. Prefers one node's view when the same AG is monitored from several nodes, see
/// <see cref="AgAlertPolicy"/>.</param>
public readonly record struct AgReplicaReading(
    string AgName,
    string ReplicaServerName,
    string? RoleDesc,
    string? ConnectedStateDesc,
    bool? IsLocal = null);

/// <summary>One database-on-one-replica's AG state from the latest <c>ag_database_replica_states</c>
/// snapshot. <c>RedoQueueSizeKb</c> is the DMV's <c>redo_queue_size</c>, which is KILOBYTES.</summary>
public readonly record struct AgDatabaseReading(
    string AgName,
    string DatabaseName,
    string ReplicaServerName,
    long? SecondaryLagSeconds,
    long? RedoQueueSizeKb,
    bool? IsSuspended,
    string? SuspendReasonDesc);

/// <summary>The outcome of <see cref="AgAlertPolicy.JudgeSync"/>. The third case is the one that matters:
/// "we could not measure this" is NOT "this is fine", and conflating them is how a standing alert gets
/// resolved by the very event that made it worse.</summary>
public enum AgSyncJudgement
{
    /// <summary>Nothing trustworthy to judge on — both thresholds off, the columns NULL (the primary's own
    /// row, or WSFC quorum loss), or a SUSPENDED row that is not over any threshold. No signal: neither fire
    /// nor clear.</summary>
    NotMeasurable,

    /// <summary>Measured, and within threshold.</summary>
    CaughtUp,

    /// <summary>Measured, and past a threshold.</summary>
    Behind,
}

/// <summary>What one replica-state observation should announce about connectivity, if anything.</summary>
public enum AgConnectionDecision
{
    /// <summary>Steady state, an unreadable value, or a silent first-sighting baseline.</summary>
    None,

    /// <summary>Crossed into DISCONNECTED from a known-connected state.</summary>
    Disconnected,

    /// <summary>Came back to CONNECTED from a known-disconnected state.</summary>
    Reconnected,

    /// <summary>A standing disconnect re-announcement (#1696, opt-in): the replica is still
    /// DISCONNECTED and the re-fire interval has elapsed since the last disconnect alert. Callers deliver
    /// this under the SAME metric name as <see cref="Disconnected"/> — webhook automation matches on the
    /// metric name, and re-triggering it is the entire point of a re-fire.</summary>
    StillDisconnected,
}

/// <summary>What one <c>is_suspended</c> observation should announce, if anything.</summary>
public enum AgSuspensionDecision
{
    /// <summary>Steady state, no reading, or a silent first-sighting baseline.</summary>
    None,

    /// <summary>Data movement stopped (false → true).</summary>
    Suspended,

    /// <summary>Data movement resumed (true → false).</summary>
    Resumed,
}

/// <summary>How good one monitored server's view of a given Availability Group is (#1696). Every replica in
/// an AG is visible from every node, so a fully-monitored 3-node AG yields three views of the same replica —
/// and judging all three reports one failover three times. Ranked so the best available view wins.</summary>
public enum AgVantage
{
    /// <summary>This server's snapshot says nothing about the AG.</summary>
    None,

    /// <summary>The AG appears, but no row is flagged local — either a pre-#1696 store whose rows predate
    /// the <c>is_local</c> column, or a genuinely remote-only view. Usable, but the weakest evidence.</summary>
    Remote,

    /// <summary>This server is one of the AG's replicas, but not its primary.</summary>
    Local,

    /// <summary>This server is the AG's PRIMARY. The best vantage by a distance: a SECONDARY's
    /// <c>sys.dm_hadr_*</c> carries only its OWN row, so only the primary sees the whole group.</summary>
    LocalPrimary,
}

/// <summary>
/// The single definition of when an Availability Group alert fires, shared by Darling's headless self-alert
/// evaluator and Lite's alert path (#991, #1696), as <see cref="ConnectionAlertPolicy"/> does: pure decisions live here,
/// each app owns its edge state and its delivery.
///
/// <para>1. A first sighting is a silent baseline. Only a transition from a known state announces anything, so a
/// service start does not page "failover" or "disconnected".</para>
///
/// <para>2. NULL is never a transition. Under WSFC quorum loss the AG catalog views return only cached metadata and any
/// column can read NULL, so treating it as an edge would spray alerts when the cluster is already in trouble.</para>
///
/// <para>3. A SUSPENDED row may raise an alarm but may never clear one. Every measured signal on a suspended replica
/// fails in the reassuring direction: lag can sit at 0 because it never latched, the redo queue freezes, the
/// <c>*_time</c> columns freeze, and a drain-time ratio holds a healthy-looking constant. A reading that fails in one
/// direction can be gated by this rule. One that fails in both (see <see cref="JudgeSync"/> on commit deltas) has to be
/// abandoned, because gating turns a silent failure into a noisy one.</para>
/// </summary>
public static class AgAlertPolicy
{
    /// <summary>The alert metric names. These are WEBHOOK AUTOMATION KEYS — downstream automation matches on
    /// them — so both apps take them from here rather than spelling them inline, and they must stay stable
    /// across releases. Each is registered in the shared severity map so a renderer that reaches the map
    /// without an explicit override styles it correctly instead of falling through to INFO-blue.</summary>
    public const string FailoverMetric = "AG Failover";

    /// <inheritdoc cref="FailoverMetric"/>
    public const string ReplicaDisconnectedMetric = "AG Replica Disconnected";

    /// <inheritdoc cref="FailoverMetric"/>
    public const string ReplicaReconnectedMetric = "AG Replica Reconnected";

    /// <inheritdoc cref="FailoverMetric"/>
    public const string SyncFellBehindMetric = "AG Sync Fell Behind";

    /// <inheritdoc cref="FailoverMetric"/>
    public const string DatabaseSuspendedMetric = "AG Database Suspended";

    /// <summary>The <c>connected_state_desc</c> value that means the replica is not talking to the primary.
    /// Compared EXACTLY (not "anything that is not CONNECTED") so an unexpected DMV value can never page an
    /// operator for a state the product never learned to interpret.</summary>
    private const string DisconnectedState = "DISCONNECTED";

    /// <summary>Whether a <c>connected_state_desc</c> reading means the replica is not talking to the
    /// primary. See <see cref="DisconnectedState"/> for why an unrecognized value reads as connected.</summary>
    public static bool IsDisconnected(string? connectedStateDesc) =>
        string.Equals(connectedStateDesc, DisconnectedState, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// How good this snapshot's view of <paramref name="agName"/> is (#1696), for choosing one monitored server to judge
    /// each Availability Group from. Without it a monitored 3-node AG reports every failover once per node. The primary's
    /// view is preferred because a secondary's <c>sys.dm_hadr_*</c> returns only that replica's own row.
    ///
    /// <para>A row whose <c>IsLocal</c> is NULL counts as <see cref="AgVantage.Remote"/>, not as "not local": rows from
    /// before the column do not know, and treating unknown as not-local could drop the alert entirely.</para>
    /// </summary>
    public static AgVantage ClassifyVantage(IReadOnlyList<AgReplicaReading>? snapshot, string agName)
    {
        if (snapshot is null)
        {
            return AgVantage.None;
        }

        var best = AgVantage.None;
        foreach (var replica in snapshot)
        {
            if (!string.Equals(replica.AgName, agName, StringComparison.Ordinal))
            {
                continue;
            }

            if (replica.IsLocal == true)
            {
                if (string.Equals(replica.RoleDesc, "PRIMARY", StringComparison.OrdinalIgnoreCase))
                {
                    return AgVantage.LocalPrimary;
                }

                best = AgVantage.Local;
            }
            else if (best == AgVantage.None)
            {
                best = AgVantage.Remote;
            }
        }

        return best;
    }

    /// <summary>
    /// Whether a replica's role changed since the previous sweep, the "AG Failover" trigger. Any change counts, including a
    /// move into RESOLVING. Returns false when either role is missing: a first sighting
    /// (<paramref name="previousRoleDesc"/> null) or a quorum-loss NULL reading.
    /// </summary>
    public static bool IsFailover(string? previousRoleDesc, string? currentRoleDesc) =>
        !string.IsNullOrEmpty(previousRoleDesc)
        && !string.IsNullOrEmpty(currentRoleDesc)
        && !string.Equals(previousRoleDesc, currentRoleDesc, StringComparison.Ordinal);

    /// <summary>
    /// What a <c>connected_state_desc</c> observation should announce. A missing current reading is no signal. A missing
    /// previous one is the silent first-sighting baseline, including for a replica already disconnected when monitoring
    /// began, whose reconnect still reports.
    /// </summary>
    public static AgConnectionDecision DecideConnection(string? previousStateDesc, string? currentStateDesc)
    {
        if (string.IsNullOrEmpty(currentStateDesc) || string.IsNullOrEmpty(previousStateDesc))
        {
            return AgConnectionDecision.None;
        }

        bool was = IsDisconnected(previousStateDesc);
        bool now = IsDisconnected(currentStateDesc);

        if (now && !was)
        {
            return AgConnectionDecision.Disconnected;
        }

        return !now && was ? AgConnectionDecision.Reconnected : AgConnectionDecision.None;
    }

    /// <summary>
    /// The connection decision with the #1696 re-fire folded in. Without a re-fire, "AG Replica Disconnected" is a pure
    /// edge, so a week-long outage reads like a blip in the alert history. Both apps call this overload so the combination
    /// (a re-fire must not double up with the edge that just fired, and an unrecognized state string must not count as down)
    /// is written once.
    ///
    /// <para>With re-fire on, a first sighting of an already-disconnected replica returns
    /// <see cref="AgConnectionDecision.StillDisconnected"/> instead of the silent baseline of rule 1. Both apps hold edge
    /// state in memory, so a restart during an outage would otherwise silence it for good. It is the AG equivalent of
    /// <see cref="ConnectionAlertDecision.AlreadyDownAtFirstSight"/>, folded into the one knob. With re-fire off, a first
    /// sighting is silent.</para>
    /// </summary>
    /// <param name="refireInterval">How often to re-announce a still-disconnected replica. Null or non-positive is off,
    /// which is the two-argument overload's edge-only behavior.</param>
    /// <param name="lastDisconnectAlertUtc">When this replica's disconnect was last announced, or null. Callers stamp it on
    /// every Disconnected / StillDisconnected they deliver, never on the decision (a suppressed alert must not consume the
    /// window), and clear it on Reconnected so a later outage starts a fresh episode.</param>
    /// <param name="nowUtc">The caller's clock, injected so the decision pins under test.</param>
    /// <param name="retryDueUtc">#4795: when a disconnect alert that reached no channel is due again, or null when none is
    /// pending. While one is pending, due is <see cref="AgConnectionDecision.StillDisconnected"/> whatever the re-fire
    /// setting says, and not yet due is <see cref="AgConnectionDecision.None"/> even when the re-fire window is open, so a
    /// lasting channel failure is retried at the failed-send delays rather than every sweep.</param>
    public static AgConnectionDecision DecideConnection(
        string? previousStateDesc,
        string? currentStateDesc,
        TimeSpan? refireInterval,
        DateTime? lastDisconnectAlertUtc,
        DateTime nowUtc,
        DateTime? retryDueUtc = null)
    {
        var edge = DecideConnection(previousStateDesc, currentStateDesc);

        /* A real transition wins outright: the Disconnected edge already announces, and a Reconnected one
           means there is nothing left to re-announce. Only the quiet cases can become a re-fire, and only
           when the current reading is one this product recognizes as down. */
        if (edge != AgConnectionDecision.None || !IsDisconnected(currentStateDesc))
        {
            return edge;
        }

        if (retryDueUtc is DateTime due)
        {
            return nowUtc >= due ? AgConnectionDecision.StillDisconnected : AgConnectionDecision.None;
        }

        return AlertRefireWindow.IsDue(refireInterval, lastDisconnectAlertUtc, nowUtc)
            ? AgConnectionDecision.StillDisconnected
            : AgConnectionDecision.None;
    }

    /// <summary>
    /// What an <c>is_suspended</c> observation should announce. A NULL current reading is no signal: it neither fires nor
    /// overwrites the remembered state, so a later false-to-true still reads as an edge. A missing previous reading is the
    /// silent baseline.
    /// </summary>
    public static AgSuspensionDecision DecideSuspension(bool? previousSuspended, bool? currentSuspended)
    {
        if (currentSuspended is not bool now || previousSuspended is not bool was)
        {
            return AgSuspensionDecision.None;
        }

        if (now && !was)
        {
            return AgSuspensionDecision.Suspended;
        }

        return !now && was ? AgSuspensionDecision.Resumed : AgSuspensionDecision.None;
    }

    /// <summary>
    /// How far behind a secondary is, the "AG Sync Fell Behind" trigger. Two independent triggers, each disabled by a zero
    /// threshold:
    /// <list type="bullet">
    /// <item><b>Lag seconds</b>: <c>secondary_lag_seconds &gt;= lagThresholdSeconds</c>.</item>
    /// <item><b>Redo queue</b>: <c>redo_queue_size &gt;= redoThresholdKb</c> (KB).</item>
    /// </list>
    /// <para>MS Learn says <c>secondary_lag_seconds</c> shows as 0 when data movement is suspended. Measured on a live
    /// clusterless AG, it reports the staleness of the last hardened log (roughly <c>now - last_hardened_time</c>), and on a
    /// quiet group it may never latch: it read 0 at every sample across a 60-second suspend with no writes. A lag threshold
    /// alone cannot detect suspended data movement, so <see cref="DatabaseSuspendedMetric"/> owns that case.</para>
    /// <para>Hence rule 3: a suspended row may fire but never returns <see cref="AgSyncJudgement.CaughtUp"/>. A flat 0 is
    /// under the threshold and yields NotMeasurable, so it cannot resolve a standing alert. The redo value freezes while
    /// suspended: frozen and over the threshold is a real backlog, frozen and under it is stale data.</para>
    /// <para>Do not add a lag derived from commit times. <c>now - last_commit_time</c> stops growing on a suspended row and
    /// grows without bound on a quiet healthy replica, so no directional gate makes it safe.</para>
    /// </summary>
    public static AgSyncJudgement JudgeSync(
        AgDatabaseReading reading, int lagThresholdSeconds, long redoThresholdKb, out string reason)
    {
        bool secondsUsable = lagThresholdSeconds > 0 && reading.SecondaryLagSeconds.HasValue;
        bool redoUsable = redoThresholdKb > 0 && reading.RedoQueueSizeKb.HasValue;

        if (secondsUsable && reading.SecondaryLagSeconds!.Value >= lagThresholdSeconds)
        {
            long lagSeconds = reading.SecondaryLagSeconds!.Value;
            reason = $"Availability Group '{reading.AgName}': database {reading.DatabaseName} on replica " +
                $"{reading.ReplicaServerName} is {lagSeconds.ToString(CultureInfo.InvariantCulture)} seconds behind " +
                $"the primary (threshold {lagThresholdSeconds.ToString(CultureInfo.InvariantCulture)}).";
            return AgSyncJudgement.Behind;
        }

        if (redoUsable && reading.RedoQueueSizeKb!.Value >= redoThresholdKb)
        {
            long redoKb = reading.RedoQueueSizeKb!.Value;
            reason = $"Availability Group '{reading.AgName}': database {reading.DatabaseName} on replica " +
                $"{reading.ReplicaServerName} has a {redoKb.ToString(CultureInfo.InvariantCulture)} KB redo queue " +
                $"(threshold {redoThresholdKb.ToString(CultureInfo.InvariantCulture)} KB) still to be applied.";
            return AgSyncJudgement.Behind;
        }

        reason = "";

        /* Under no threshold. A SUSPENDED row stops here rather than clearing — see rule 3. */
        if (reading.IsSuspended == true)
        {
            return AgSyncJudgement.NotMeasurable;
        }

        return secondsUsable || redoUsable ? AgSyncJudgement.CaughtUp : AgSyncJudgement.NotMeasurable;
    }
}
