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
/// Watermark and edge-trigger state of the shared alert engine, persisted so a restart does not re-post conditions
/// already seen (#1145). String <paramref name="serverKey"/> fits any host identity. Loads are per-key, so a
/// bulk-loading store can cache if saves are read-your-writes within the sweep loop.
/// </summary>
public interface IAlertStateStore
{
    /// <summary>
    /// Loads the rolling-count edge-trigger watermark (#1091/#1145: highest already-alerted count), or <c>null</c>.
    /// <para>#7295: <c>null</c> means "read and holds no row" only. A store that could not be read THROWS, so the
    /// caller reads again next pass instead of running from 0. Only cancellation is not a failed read.</para>
    /// </summary>
    Task<int?> LoadEdgeTriggerWatermarkAsync(string serverKey, string metricName);

    /// <summary>
    /// Upserts one rolling-count edge-trigger watermark. Called on-change only — a low-frequency
    /// write (Lite piggybacks it on the alert-store write lock; Darling upserts a Postgres row).
    /// </summary>
    Task SaveEdgeTriggerWatermarkAsync(string serverKey, string metricName, int watermark);

    /// <summary>
    /// Loads the failed-job watermark (<see cref="FailedJobWatermark"/>: failure end and msdb history row id), or <c>null</c>.
    /// The time is server-local, never coerced to UTC: it compares against <see cref="FailedJobInfo.FailureInstant"/>, and
    /// mixed bases re-fire or eat alerts by the timezone offset. A row with no saved id loads as id 0.
    /// <para>#7295: <c>null</c> means "read and holds no row" only. An unreadable store THROWS.</para>
    /// </summary>
    Task<FailedJobWatermark?> LoadFailedJobWatermarkAsync(string serverKey);

    /// <summary>
    /// Upserts the failed-job watermark for one server (time basis: see <see cref="LoadFailedJobWatermarkAsync"/>).
    /// Called on-change only, after a failed-job alert fires and not when every channel failed to deliver it (#4752),
    /// so a saved value never covers an undelivered failure.
    /// </summary>
    Task SaveFailedJobWatermarkAsync(string serverKey, FailedJobWatermark watermark);

    /// <summary>
    /// Records the state a database was just alerted about (#2166). Persistence is required: a database parked OFFLINE
    /// for weeks would otherwise re-fire on every restart. A non-persisting host may no-op, leaving the cooldown.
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
    /// Loads the per-fingerprint occurrence accounting for one server/metric (#2216, keyed by #1140 dedup
    /// fingerprint), empty when none. A host that cannot persist may return empty and no-op the save: the total then
    /// equals the window count. A failed read throws, never an empty or partial map.
    /// </summary>
    Task<IReadOnlyDictionary<string, IncidentOccurrenceState>> LoadIncidentOccurrencesAsync(
        string serverKey, string metricName);

    /// <summary>
    /// Replaces the persisted occurrence set for one server/metric with <paramref name="states"/> (#2216), deleting
    /// rows not in the map (empty map = falling edge). Absence means the incident finished: a leftover row would make
    /// the next one read as a continuation. Make the upsert-and-delete atomic: a partial set can strand a row.
    /// </summary>
    Task SaveIncidentOccurrencesAsync(
        string serverKey, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states);

    /// <summary>
    /// Loads one subject's <see cref="AlertPersistenceGate"/> state (#3282), keyed (server, metric). <c>null</c> reads
    /// as <see cref="AlertPersistenceRecord.Initial"/>. It keeps a restart from re-announcing an open incident
    /// (<c>Firing</c>) or discarding a streak.
    /// <para>#7295: <c>null</c> means "read and holds no row". An unreadable store THROWS, so the engine reads again
    /// next sweep instead of losing the streak and the <c>Firing</c> bit.</para>
    /// <para>A non-persisting host may return <c>null</c> and no-op the save: a restart re-arms from zero.</para>
    /// </summary>
    Task<AlertPersistenceRecord?> LoadAlertPersistenceAsync(string serverKey, string metricName);

    /// <summary>
    /// Upserts one subject's <see cref="AlertPersistenceGate"/> state (#3282) on every observation that advances the
    /// gate, since an unpersisted streak is lost on restart. The caller skips unchanged records.
    /// <para>Implementations absorb their own failures: a dropped save costs only the streak on a restart.</para>
    /// </summary>
    Task SaveAlertPersistenceAsync(string serverKey, string metricName, AlertPersistenceRecord record);
}
