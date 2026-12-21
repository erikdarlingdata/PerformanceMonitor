/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Watermark and edge-trigger state persistence for the shared alert engine: the state that must survive a host
/// restart so the first sweep after it does not re-alert (and re-post to Teams/Slack) conditions the user already
/// saw (#1145). One of the three engine seams, with <see cref="IAlertEngineSettings"/> and <see cref="IAlertDeliverer"/>.
/// <para>
/// Modeled on Lite's <c>DuckDbAlertHistoryStore</c> watermark methods, with a string <paramref name="serverKey"/> so
/// any host identity fits (Lite: the storage-name hash as a string, Darling: its server key, Dashboard: its GUID).
/// Loads are per-key where Lite's are bulk-at-startup, so a bulk-loading store can cache if saves are
/// read-your-writes within the sweep loop.
/// </para>
/// <para>
/// Lite = the DuckDB <c>config_edge_trigger_watermarks</c> table (INSERT OR REPLACE). Darling = Postgres
/// (INSERT ... ON CONFLICT). Dashboard = the <c>UserPreferences</c> ticks dictionary (<c>FailedJobAlertWatermarkTicks</c>).
/// Saves are on-change only and low-frequency.
/// </para>
/// </summary>
public interface IAlertStateStore
{
    /// <summary>
    /// Loads the persisted rolling-count edge-trigger watermark (#1091/#1145: the highest already-alerted rolling-window
    /// count) for one server/metric, or <c>null</c> when none is persisted. The engine seeds its in-memory watermark from
    /// this at startup so lingering blocked-process reports and deadlocks do not re-alert on the first sweep.
    /// <para>#7295: <c>null</c> means "read and holds no row", nothing else. A store that could not be read THROWS, so a
    /// caller leaves its server unseeded and reads again next pass instead of running from a watermark of 0 that a page
    /// may already have been carried past. Only cancellation is not a failed read.</para>
    /// </summary>
    Task<int?> LoadEdgeTriggerWatermarkAsync(string serverKey, string metricName);

    /// <summary>
    /// Upserts one rolling-count edge-trigger watermark. Called on-change only — a low-frequency
    /// write (Lite piggybacks it on the alert-store write lock; Darling upserts a Postgres row).
    /// </summary>
    Task SaveEdgeTriggerWatermarkAsync(string serverKey, string metricName, int watermark);

    /// <summary>
    /// Loads the persisted failed-job watermark, the server-local instant the newest already-alerted failure ended
    /// (<see cref="FailedJobInfo.FailureInstant"/>, #10162), or <c>null</c> when none is persisted. It is stored and returned
    /// in server-local time, never coerced to UTC, so it compares directly against <see cref="FailedJobInfo.FailureInstant"/>:
    /// mixing bases re-fires or eats alerts by the timezone offset.
    /// <para>#7295: <c>null</c> means "read and holds no row", nothing else. A store that could not be read THROWS, and the
    /// engine leaves the failed-job check unseeded and reads again next sweep.</para>
    /// </summary>
    Task<DateTime?> LoadFailedJobWatermarkAsync(string serverKey);

    /// <summary>
    /// Upserts the failed-job watermark for one server (time basis: see <see cref="LoadFailedJobWatermarkAsync"/>).
    /// Called on-change only, after a failed-job alert fires and not when every channel failed to deliver it (#4752),
    /// so a saved value never covers an undelivered failure.
    /// </summary>
    Task SaveFailedJobWatermarkAsync(string serverKey, DateTime watermark);

    /// <summary>
    /// Records the effective state a database was just alerted about (#2166), so the next evaluation can tell a new
    /// deviation from the same one already reported. Called on-fire only, a low-frequency write.
    /// <para>Persistence is required: the case is a database deliberately parked OFFLINE for weeks, and in-memory state
    /// would re-fire every parked database on every service restart.</para>
    /// <para>A host that does not persist may no-op. Every deviation then reads as new and only the cooldown throttles repeats.</para>
    /// </summary>
    Task SaveDatabaseStateAlertedAsync(string serverKey, string databaseName, string effectiveState);

    /// <summary>
    /// Forgets what <see cref="SaveDatabaseStateAlertedAsync"/> recorded, called when a database returns to its expected
    /// state (#2166). The falling edge: without it each database announces once, and a second parking in the same state
    /// (the repeat soft-delete workflow) would be swallowed.
    /// <para>Same no-op fallback as its sibling for hosts that do not persist.</para>
    /// </summary>
    Task ClearDatabaseStateAlertedAsync(string serverKey, string databaseName);

    /// <summary>
    /// Loads the per-fingerprint occurrence accounting for one server/metric (#2216), keyed by #1140 dedup fingerprint:
    /// the state <see cref="IncidentOccurrenceAccumulator"/> needs to turn the groupers' window gauge into a monotonic
    /// total. Returns an empty map when nothing is persisted.
    /// <para>Persistence is required: the counter's value is surviving throttling, and one reset by each service restart
    /// is a second gauge. A host that cannot persist may return an empty map and no-op the save, and the accumulator
    /// then reports the total equal to the window count.</para>
    /// </summary>
    Task<IReadOnlyDictionary<string, IncidentOccurrenceState>> LoadIncidentOccurrencesAsync(
        string serverKey, string metricName);

    /// <summary>
    /// Replaces the persisted occurrence set for one server/metric with <paramref name="states"/> (#2216): rows in the map
    /// are upserted, and rows held for this (server, metric) that are not in the map are deleted. An empty map clears the
    /// metric, which records the falling edge.
    /// <para>Replace, not upsert-each-row, because absence carries meaning: a fingerprint with no events left in the window
    /// has a finished incident, and its leftover row would make the next incident read as a continuation (an undercount
    /// with a stale start time). The accumulator's staleness horizon only backstops rows a crash stranded.</para>
    /// <para>Called once per delivered alert (cooldown-gated), a low-frequency write. Implementations should make the
    /// upsert-and-delete atomic: a partial set can strand a row.</para>
    /// </summary>
    Task SaveIncidentOccurrencesAsync(
        string serverKey, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states);

    /// <summary>
    /// Loads one subject's persisted <see cref="AlertPersistenceGate"/> state (#3282): the built-in gauge alerts' counters
    /// for how long a condition has held, keyed (server, metric) like the watermarks. Returns <c>null</c> when nothing is
    /// persisted, which the caller reads as <see cref="AlertPersistenceRecord.Initial"/>.
    /// <para>Persistence buys two things. The <c>Firing</c> flag stops a restart re-announcing an incident the operator
    /// already has open, and the counters stop a restart mid-excursion from discarding a streak about to fire.</para>
    /// <para>#7295: <c>null</c> means "read and holds no row". A store that could not be read THROWS, and the engine leaves
    /// that gate's check unseeded and reads again next sweep. Null for both would restart the streak from zero and lose an
    /// open incident's <c>Firing</c> bit.</para>
    /// <para>A host that cannot persist may return <c>null</c> and no-op the save: the gate then lives one process
    /// lifetime, so a restart re-arms a sustained condition from zero and it fires N samples later, never "never".</para>
    /// </summary>
    Task<AlertPersistenceRecord?> LoadAlertPersistenceAsync(string serverKey, string metricName);

    /// <summary>
    /// Upserts one subject's <see cref="AlertPersistenceGate"/> state (#3282).
    /// <para>Not on-change-only: it runs on every observation that advances the gate, because an unpersisted streak is
    /// lost on restart. Still low frequency (one small upsert per server per gauge sample, about one a minute), and the
    /// caller skips the write when the record is unchanged (<see cref="AlertPersistenceRecord"/> has value equality).</para>
    /// <para>Implementations absorb their own failures like the watermark writes. A dropped save costs the streak on a
    /// restart, never a missed or duplicated alert, since the gate decided this observation from the in-memory record.</para>
    /// </summary>
    Task SaveAlertPersistenceAsync(string serverKey, string metricName, AlertPersistenceRecord record);
}
