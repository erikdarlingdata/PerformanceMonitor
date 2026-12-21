/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The canonical <c>sys.databases.state_desc</c> tokens the database-state alert reasons about, so the engine, both apps'
/// stores and their override editors share one spelling. The alert fires when a database's current state differs from its
/// expected state, so these tokens populate the override editor's dropdown. The severity split
/// (<see cref="SeverityFor"/>) is fixed here: SUSPECT, RECOVERY_PENDING and EMERGENCY are integrity problems (CRITICAL),
/// while OFFLINE, RESTORING and RECOVERING are normal or transient (WARNING).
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

    /// <summary>The metric name every database-state alert fires under (the AlertSeverity map key).</summary>
    public const string MetricName = "Database State";

    /// <summary>
    /// The integrity-failure states as a SQL IN-list literal, for the arm of both stores' deviation reads that alerts a
    /// database with no baseline yet. Composed from the constants above so a typo cannot silently never match in SQL.
    ///
    /// <para>NARROWER than <see cref="NeverBaselinedSqlList"/> on purpose: this is "bad enough to page about with no
    /// baseline", the other is "must never be LEARNED as normal". A transient state such as RESTORING belongs only in the
    /// second, or every restore in progress would page.</para>
    /// </summary>
    public const string CriticalSqlList = "'" + Suspect + "', '" + RecoveryPending + "', '" + Emergency + "'";

    /// <summary>
    /// The effective states a first observation must never be baselined from, as a SQL IN-list literal: the integrity
    /// states plus the transient ones (#2189). Learning one inverts the alert permanently, because a database observed
    /// mid-restore baselined RESTORING and then deviated by being HEALTHY, forever.
    ///
    /// <para>A database in one of these stays pending (no row) until it settles. That keeps a NORECOVERY log-shipping
    /// secondary quiet while the pending arm still covers the integrity states. An explicit expected state is an override
    /// and wins over anything inferred.</para>
    ///
    /// <para>STANDBY is absent on purpose: it is synthetic and stable by construction, so it is worth learning.</para>
    /// </summary>
    public const string NeverBaselinedSqlList = CriticalSqlList + ", '" + Restoring + "', '" + Recovering + "'";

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
    /// Whether repetition carries information for this state (#2166).
    ///
    /// <para>OFFLINE and RESTORING are usually CHOSEN states (maintenance, a soft-delete park, a log-shipping secondary),
    /// so re-firing tells the operator nothing new. They get edge semantics: alert on the transition, then stay quiet until
    /// the state changes.</para>
    ///
    /// <para>The integrity states are never chosen, so continued repetition IS the signal and they keep re-firing on the
    /// cooldown.</para>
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
