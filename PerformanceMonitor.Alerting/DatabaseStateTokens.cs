/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The <c>sys.databases.state_desc</c> tokens the database-state alert uses, shared by the engine, both apps' stores and their
/// override editors. The alert fires when the state differs from the expected one. <see cref="SeverityFor"/> grades it.
/// </summary>
public static class DatabaseStateTokens
{
    public const string Online = "ONLINE";
    public const string Offline = "OFFLINE";
    public const string Restoring = "RESTORING";
    public const string Recovering = "RECOVERING";
    public const string RecoveryPending = "RECOVERY_PENDING";
    public const string Suspect = "SUSPECT";
    public const string Emergency = "EMERGENCY";

    /// <summary>
    /// A synthetic effective-state token, not a raw <c>state_desc</c>: the stores compose it for a read-only log-shipping
    /// secondary (<c>is_in_standby = 1</c>), which otherwise reports ONLINE but flips through RESTORING on every log
    /// restore, so it baselines as one stable STANDBY. Non-critical.
    /// </summary>
    public const string Standby = "STANDBY";

    /// <summary>
    /// Sentinel <c>expected_state</c> meaning "never alert on this database's state", the per-database opt-out. Not a
    /// real <c>state_desc</c> (parenthesised, lower-case), so it cannot collide with a genuine state.
    /// </summary>
    public const string Ignore = "(ignore)";

    /// <summary>What an editor shows for a database with no expected state. Never stored.</summary>
    public const string NotSetText = "(not set)";

    /// <summary>The metric name every database-state alert fires under (the AlertSeverity map key).</summary>
    public const string MetricName = "Database State";

    /// <summary>
    /// The integrity states as a SQL IN-list, for both stores' arm that alerts a database with no baseline yet. Built from the
    /// constants, so a typo cannot silently never match. NARROWER than <see cref="NeverBaselinedSqlList"/> on purpose: a transient
    /// state such as RESTORING must not page with no baseline, or every restore would.
    /// </summary>
    public const string CriticalSqlList = "'" + Suspect + "', '" + RecoveryPending + "', '" + Emergency + "'";

    /// <summary>
    /// The states a first observation must never be baselined from, as a SQL IN-list: integrity plus transient (#2189). Learning
    /// RESTORING inverts the alert, because the database then deviates by being healthy. It stays pending until it settles, so a
    /// NORECOVERY log-shipping secondary stays quiet while the pending arm still covers the integrity states. An explicit expected
    /// state overrides. STANDBY is absent on purpose: it is synthetic and stable, so worth learning.
    /// </summary>
    public const string NeverBaselinedSqlList = CriticalSqlList + ", '" + Restoring + "', '" + Recovering + "'";

    /// <summary>
    /// Whether one snapshot's state is not the expected one, for the editors and the MCP read. With no expected state only an integrity state
    /// deviates, as in the alert's <see cref="CriticalSqlList"/> arm (#13515).
    /// </summary>
    public static bool Deviates(string currentState, string? expectedState) =>
        string.IsNullOrEmpty(expectedState) || string.Equals(expectedState, NotSetText, StringComparison.Ordinal)
            ? SeverityFor(currentState) == AlertSeverityLevel.Critical
            : !string.Equals(expectedState, Ignore, StringComparison.Ordinal) && !string.Equals(currentState, expectedState, StringComparison.Ordinal);

    /// <summary>
    /// The fixed severity for a given <c>state_desc</c>: CRITICAL for the integrity-failure states
    /// (SUSPECT / RECOVERY_PENDING / EMERGENCY), WARNING for everything else. Case-insensitive.
    /// </summary>
    public static AlertSeverityLevel SeverityFor(string? stateDesc) =>
        (stateDesc?.Trim().ToUpperInvariant()) switch
        {
            Suspect or RecoveryPending or Emergency => AlertSeverityLevel.Critical,
            _ => AlertSeverityLevel.Warning
        };

    /// <summary>
    /// Whether repeating the alert adds nothing (#2166). OFFLINE, RESTORING and the like are usually chosen states, so they alert
    /// on the transition only. The integrity states are never chosen and keep re-firing on the cooldown.
    /// </summary>
    public static bool RepeatsAreNoise(string? stateDesc) =>
        (stateDesc?.Trim().ToUpperInvariant()) switch
        {
            Offline or Restoring or Recovering or Standby => true,
            _ => false
        };

    /// <summary>A human-friendly rendering of a state token (RECOVERY_PENDING → "RECOVERY PENDING").</summary>
    public static string Humanize(string? stateDesc) =>
        string.IsNullOrWhiteSpace(stateDesc) ? "UNKNOWN" : stateDesc.Trim().Replace('_', ' ');
}
