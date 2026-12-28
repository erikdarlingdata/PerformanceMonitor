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
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Common;

/// <summary>One replica's Availability Group state from the latest <c>ag_replica_states</c> snapshot. <c>AgName</c> and
/// <c>ReplicaServerName</c> key the alert state, so the reader drops rows without them. Other columns are nullable because under WSFC
/// quorum loss the AG views serve cached metadata.</summary>
/// <param name="IsLocal">Whether this row is the connected replica. Null on stores predating the column. It picks one node's view when
/// several nodes are monitored (<see cref="AgAlertPolicy"/>).</param>
/// <param name="GroupId">The group's id, the same text on every node. Two different groups can share a name, and without a cluster the id
/// too (<see cref="AgAlertPolicy.IdSaysOnlyTheName"/>). Null on rows stored before the column existed.</param>
public readonly record struct AgReplicaReading(
    string AgName,
    string ReplicaServerName,
    string? RoleDesc,
    string? ConnectedStateDesc,
    bool? IsLocal = null,
    string? GroupId = null);

/// <summary>One database-on-one-replica's AG state from the latest <c>ag_database_replica_states</c>
/// snapshot. <c>RedoQueueSizeKb</c> is the DMV's <c>redo_queue_size</c>, which is KILOBYTES. <c>GroupId</c> is as on
/// <see cref="AgReplicaReading"/>.</summary>
public readonly record struct AgDatabaseReading(
    string AgName,
    string DatabaseName,
    string ReplicaServerName,
    long? SecondaryLagSeconds,
    long? RedoQueueSizeKb,
    bool? IsSuspended,
    string? SuspendReasonDesc,
    string? GroupId = null);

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
/// The single definition of when an Availability Group alert fires, shared by Darling and Lite (#991, #1696). Decisions are pure, and
/// each app owns its edge state and delivery.
/// <para>1. A first sighting is a silent baseline, so a service start does not page.</para>
/// <para>2. NULL is never a transition, or quorum loss would spray alerts.</para>
/// <para>3. A SUSPENDED row may raise an alarm but never clear one, because its measured signals fail in the reassuring direction
/// (lag stays 0, queues and times freeze). A signal that fails both ways (<see cref="JudgeSync"/> commit deltas) is abandoned.</para>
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

    /// <summary>Whether <paramref name="groupId"/> is only a hash of the group's name (#13889): SQL Server makes it so for a group with
    /// CLUSTER_TYPE = NONE, so two unrelated groups that share their name share the id.</summary>
    public static bool IdSaysOnlyTheName(string? agName, string? groupId)
    {
        if (agName is null || !Guid.TryParse(groupId, out var id))
        {
            return false;
        }

        try
        {
            /* MD5 is what the engine uses here. Nothing is protected by it. */
#pragma warning disable CA5351
            return id == new Guid(MD5.HashData(Encoding.Unicode.GetBytes(agName.ToLowerInvariant())));
#pragma warning restore CA5351
        }
        catch (CryptographicException)
        {
            /* A Linux host in FIPS mode refuses MD5. The group's alerts must still work there. */
            return false;
        }
    }

    /// <summary>
    /// How good this snapshot's view of <paramref name="agName"/> is (#1696), to pick one monitored server per AG so a 3-node AG does not
    /// report each failover three times. The primary is preferred, since a secondary sees only its own row. A NULL <c>IsLocal</c> counts
    /// as <see cref="AgVantage.Remote"/>, or old rows could drop the alert.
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
    /// The connection decision with the #1696 re-fire folded in, so both apps avoid doubling up with the edge that just fired or counting
    /// an
    /// unknown state as down. With re-fire on, a first sighting of a disconnected replica returns
    /// <see cref="AgConnectionDecision.StillDisconnected"/>, since in-memory state would otherwise silence an outage across a restart.
    /// </summary>
    /// <param name="refireInterval">How often to re-announce a still-disconnected replica. Null or non-positive is off.</param>
    /// <param name="lastDisconnectAlertUtc">Last announcement or null. Callers stamp it only on a delivered alert and clear it on
    /// Reconnected.</param>
    /// <param name="nowUtc">The caller's clock, injected so the decision is testable.</param>
    /// <param name="retryDueUtc">#4795: when an alert that reached no channel is due again, or null. While pending it overrides the re-fire
    /// setting, so a broken channel is retried at the failed-send delays.</param>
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
    /// How far behind a secondary is, the "AG Sync Fell Behind" trigger. Two triggers, each disabled by a zero threshold: lag seconds
    /// (<c>secondary_lag_seconds</c>) and redo queue (KB). On a suspended replica the lag can read 0 and never latch, so a lag threshold
    /// cannot detect suspended data movement, and <see cref="DatabaseSuspendedMetric"/> owns that case.
    /// <para>Hence rule 3: a suspended row may fire but never returns <see cref="AgSyncJudgement.CaughtUp"/>. A frozen redo value over the
    /// threshold is a real backlog, under it stale data.</para>
    /// <para>Do not add a lag derived from commit times: it freezes on a suspended row and grows without bound on a quiet healthy
    /// one.</para>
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
