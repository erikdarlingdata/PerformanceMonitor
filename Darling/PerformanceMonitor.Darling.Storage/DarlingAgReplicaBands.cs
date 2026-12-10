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
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one banding of an Availability Group replica (#10161). get_ag_health, the AG page, the web fleet card and the WPF Viewer's Fleet and Overview cards all
/// grade a replica by these rules, so a replica the AG page calls unhealthy is the one every card names. The five column rules moved here from
/// <c>DarlingAgReader</c> (the Service) because the Viewer has no route to the Service assembly.
/// </summary>
public static class DarlingAgReplicaBands
{
    /* ─────────────────────────── the column rules ─────────────────────────── */

    /// <summary>Bands a replica's <c>synchronization_health_desc</c> — the one health column the DMV populates for
    /// EVERY replica, not just the local one, which is why it anchors the group's badge.</summary>
    internal static HealthSeverity SynchronizationHealthSeverity(string? healthDesc) =>
        Normalize(healthDesc) switch
        {
            "HEALTHY" => HealthSeverity.Healthy,
            "PARTIALLY_HEALTHY" => HealthSeverity.Warning,
            "NOT_HEALTHY" => HealthSeverity.Critical,
            _ => HealthSeverity.Unknown,
        };

    /// <summary>Bands <c>connected_state_desc</c>. Only meaningful on the primary's row for its own replicas;
    /// NULL elsewhere, which bands Unknown.</summary>
    internal static HealthSeverity ConnectedStateSeverity(string? connectedDesc) =>
        Normalize(connectedDesc) switch
        {
            "CONNECTED" => HealthSeverity.Healthy,
            "DISCONNECTED" => HealthSeverity.Critical,
            _ => HealthSeverity.Unknown,
        };

    /// <summary>
    /// Bands <c>operational_state_desc</c>, whose documented values are exactly PENDING_FAILOVER / PENDING /
    /// ONLINE / OFFLINE / FAILED / FAILED_NO_QUORUM / NULL. The DMV reports it for the LOCAL replica only
    /// (<c>NULL</c> = "replica isn't local"), so a remote replica's NULL bands Unknown rather than reading as a
    /// problem. A failover in progress is a warning (the AG is transitioning, not broken); a failed or
    /// quorum-less replica is critical. <c>ONLINE_IN_PROGRESS</c> deliberately does NOT appear here — it belongs
    /// to <see cref="RecoveryHealthSeverity"/>, not this column.
    /// </summary>
    internal static HealthSeverity OperationalStateSeverity(string? operationalDesc) =>
        Normalize(operationalDesc) switch
        {
            "ONLINE" => HealthSeverity.Healthy,
            "PENDING" or "PENDING_FAILOVER" => HealthSeverity.Warning,
            "OFFLINE" or "FAILED" or "FAILED_NO_QUORUM" => HealthSeverity.Critical,
            _ => HealthSeverity.Unknown,
        };

    /// <summary>
    /// Bands <c>recovery_health_desc</c> — documented as exactly ONLINE_IN_PROGRESS / ONLINE / NULL. It rolls up
    /// the replica's databases' <c>database_state</c>: ONLINE means every joined database is online, and
    /// ONLINE_IN_PROGRESS means at least one is still coming up, which is a transitional warning rather than a
    /// failure. NULL when the replica is not local, like <see cref="OperationalStateSeverity"/>.
    /// </summary>
    internal static HealthSeverity RecoveryHealthSeverity(string? recoveryDesc) =>
        Normalize(recoveryDesc) switch
        {
            "ONLINE" => HealthSeverity.Healthy,
            "ONLINE_IN_PROGRESS" => HealthSeverity.Warning,
            _ => HealthSeverity.Unknown,
        };

    /// <summary>
    /// Bands <c>role_desc</c> — PRIMARY / SECONDARY / RESOLVING. RESOLVING is the one role that is itself a
    /// finding: the replica holds neither role, which is what a replica looks like while the AG is failing over or
    /// has lost quorum (it is also the only role under which operational_state can read PENDING_FAILOVER or
    /// FAILED_NO_QUORUM). A healthy replica is in one of the two real roles.
    /// </summary>
    internal static HealthSeverity RoleSeverity(string? roleDesc) =>
        Normalize(roleDesc) switch
        {
            "PRIMARY" or "SECONDARY" => HealthSeverity.Healthy,
            "RESOLVING" => HealthSeverity.Warning,
            _ => HealthSeverity.Unknown,
        };

    /// <summary>A replica's severity: the worst of its five column bands.</summary>
    internal static HealthSeverity ReplicaSeverity(
        HealthSeverity syncHealth, HealthSeverity connected, HealthSeverity operational, HealthSeverity recovery, HealthSeverity role) =>
        new[] { syncHealth, connected, operational, recovery, role }.Max();

    /// <summary>Upper-cases and collapses the DMVs' two spellings (spaces vs underscores) to one form, so the
    /// switch arms match either grain's verbatim text.</summary>
    internal static string Normalize(string? value) =>
        string.IsNullOrWhiteSpace(value)
            ? ""
            : value.Trim().Replace(' ', '_').ToUpperInvariant();

    /// <summary>The state that makes a replica grade Warning or worse (the column that tripped its band), or null when the replica is Healthy or Unknown.</summary>
    internal static string? UnhealthyState(DarlingAgStatesReader.ReplicaStateRow row)
    {
        var sync = SynchronizationHealthSeverity(row.SynchronizationHealthDesc);
        var connected = ConnectedStateSeverity(row.ConnectedStateDesc);
        var operational = OperationalStateSeverity(row.OperationalStateDesc);
        var recovery = RecoveryHealthSeverity(row.RecoveryHealthDesc);
        var role = RoleSeverity(row.RoleDesc);
        if (ReplicaSeverity(sync, connected, operational, recovery, role) < HealthSeverity.Warning)
        {
            return null;
        }

        if (connected >= HealthSeverity.Warning)
        {
            return row.ConnectedStateDesc;
        }

        if (sync >= HealthSeverity.Warning)
        {
            return row.SynchronizationHealthDesc;
        }

        if (operational >= HealthSeverity.Warning)
        {
            return row.OperationalStateDesc;
        }

        return recovery >= HealthSeverity.Warning ? "recovery " + row.RecoveryHealthDesc : row.RoleDesc;
    }

    /* ─────────────────────────── per server ─────────────────────────── */

    /// <summary>Per server: the replicas graded Warning or worse (<see cref="UnhealthyState"/>) in the server's newest sample, for each AG
    /// it is the primary of (its own PRIMARY row is local). A sample older than the offline mark bands nothing, the freshness rule get_ag_health labels "Stale" with.
    /// A server with no unhealthy replica is absent.</summary>
    internal static Dictionary<int, FleetAgReplicaProblems> Of(IReadOnlyList<DarlingAgStatesReader.ReplicaStateRow> rows, DateTime nowUtc)
    {
        var map = new Dictionary<int, FleetAgReplicaProblems>();
        foreach (var server in rows.Where(r => nowUtc - r.CollectionTime <= ServerHealthThresholds.OfflineThreshold).GroupBy(r => r.ServerId))
        {
            var problems = new List<string>();
            foreach (var ag in server.GroupBy(r => r.AgName ?? "", StringComparer.OrdinalIgnoreCase))
            {
                if (!ag.Any(r => r.IsLocal == true && string.Equals(r.RoleDesc, "PRIMARY", StringComparison.OrdinalIgnoreCase)))
                {
                    continue;
                }

                foreach (var replica in ag.OrderBy(r => r.ReplicaServerName, StringComparer.OrdinalIgnoreCase))
                {
                    if (UnhealthyState(replica) is { } state)
                    {
                        problems.Add($"AG {(string.IsNullOrEmpty(ag.Key) ? "(unnamed)" : ag.Key)} replica {replica.ReplicaServerName ?? "(unnamed)"} {state}");
                    }
                }
            }

            if (problems.Count > 0)
            {
                var collectedAt = server.Max(r => r.CollectionTime).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
                map[server.Key] = new FleetAgReplicaProblems(problems.Count, problems, collectedAt);
            }
        }

        return map;
    }

    /// <summary>The fleet read (or one server's, with <paramref name="serverIdFilter"/>): <see cref="Of"/> over only the samples fresh enough to band, so a server whose AG
    /// snapshot is older than the offline mark costs no second statement (<see cref="DarlingAgStatesReader.GetCurrentReplicaStatesAsync"/>).</summary>
    public static async Task<Dictionary<int, FleetAgReplicaProblems>> ReadAsync(
        NpgsqlDataSource postgres, int? serverIdFilter, DateTime nowUtc, CancellationToken cancellationToken = default) =>
        Of(await DarlingAgStatesReader.GetCurrentReplicaStatesAsync(postgres, serverIdFilter, nowUtc, ServerHealthThresholds.OfflineThreshold, cancellationToken), nowUtc);
}

/// <summary>#10161: the unhealthy replicas under one availability group primary, as a fleet card carries them. Each problem reads "AG name replica name STATE".</summary>
public sealed record FleetAgReplicaProblems(
    [property: JsonPropertyName("count")] int Count,
    [property: JsonPropertyName("problems")] IReadOnlyList<string> Problems,
    [property: JsonPropertyName("collected_at")] string? CollectedAt = null)
{
    /// <summary>How many problems the reason names before "and N more".</summary>
    private const int ReasonNamed = 2;

    /// <summary>The Needs attention clause: the first problems by name, then a count of the rest.</summary>
    [JsonIgnore] public string Reason =>
        string.Join(", ", Problems.Take(ReasonNamed)) + (Count > ReasonNamed ? string.Create(CultureInfo.InvariantCulture, $" and {Count - ReasonNamed} more") : "");
}
