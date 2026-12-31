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
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Lite's <see cref="IAlertStateStore"/>: the engine's restart-surviving watermarks (#1145) over <see cref="DuckDbAlertHistoryStore"/>.
/// <para>DuckDB.NET's I/O is synchronous under its async facade and the engine runs on the WPF dispatcher, so every call goes through
/// <c>Task.Run</c> (#1202). The engine loads before first use, so a restart cannot re-alert events still in the rolling window.</para>
/// <para><c>serverKey</c> is Lite's storage-name hash as a string, mapped back to the DuckDB <c>server_id</c> int.</para>
/// </summary>
public sealed class LiteAlertStateStore : IAlertStateStore
{
    private readonly DuckDbAlertHistoryStore _store;

    public LiteAlertStateStore(DuckDbAlertHistoryStore store)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
    }

    public Task<int?> LoadEdgeTriggerWatermarkAsync(string serverKey, string metricName)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(async () =>
        {
            var rows = await _store.LoadEdgeTriggerWatermarksAsync();
            foreach (var (rowServerId, rowMetric, watermark) in rows)
            {
                if (rowServerId == serverId && rowMetric == metricName)
                {
                    return (int?)watermark;
                }
            }
            return null;
        });
    }

    public Task SaveEdgeTriggerWatermarkAsync(string serverKey, string metricName, int watermark)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(() => _store.SaveEdgeTriggerWatermarkAsync(serverId, metricName, watermark));
    }

    public Task<FailedJobWatermark?> LoadFailedJobWatermarkAsync(string serverKey)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(async () =>
        {
            var rows = await _store.LoadFailedJobWatermarksAsync();
            foreach (var (rowServerId, watermark) in rows)
            {
                if (rowServerId == serverId)
                {
                    /* Server-local basis preserved end-to-end — see the store's doc comment. */
                    return (FailedJobWatermark?)watermark;
                }
            }
            return null;
        });
    }

    public Task SaveFailedJobWatermarkAsync(string serverKey, FailedJobWatermark watermark)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(() => _store.SaveFailedJobWatermarkAsync(serverId, watermark));
    }

    /// <summary>
    /// #2203: records the state a database was alerted about, so a new deviation is told from a reported one.
    /// <para>UPDATE, never upsert (#2166): an INSERT would have to fill the NOT NULL <c>expected_state</c> with the alerted state, so a
    /// database first seen SUSPECT would baseline as SUSPECT and never alert again. A database with no baseline is in an integrity state,
    /// which is never edge-suppressed.</para>
    /// </summary>
    public Task SaveDatabaseStateAlertedAsync(string serverKey, string databaseName, string effectiveState)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(() => _store.SaveDatabaseStateAlertedAsync(serverId, databaseName, effectiveState));
    }

    /// <summary>
    /// #2203: forgets the alerted state on the falling edge, or a database parked, restored and parked again stays silent. This runs off
    /// the engine's in-memory active set, which is empty after a restart, so
    /// <c>LocalDataService.GetDatabaseStateDeviationsAsync</c> owns the clear across restarts.
    /// </summary>
    public Task ClearDatabaseStateAlertedAsync(string serverKey, string databaseName)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(() => _store.ClearDatabaseStateAlertedAsync(serverId, databaseName));
    }

    /// <summary>
    /// #2216: loads the per-fingerprint occurrence accounting for one server/metric.
    /// </summary>
    public Task<IReadOnlyDictionary<string, IncidentOccurrenceState>> LoadIncidentOccurrencesAsync(
        string serverKey, string metricName)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(async () =>
        {
            var rows = await _store.LoadIncidentOccurrencesAsync(serverId, metricName);
            var states = new Dictionary<string, IncidentOccurrenceState>(rows.Count, StringComparer.Ordinal);
            foreach (var row in rows)
            {
                states[row.DedupKey] = new IncidentOccurrenceState(
                    row.TotalOccurrences, row.ObservedWindowCount, row.IncidentStartedUtc, row.LastObservedUtc);
            }
            return (IReadOnlyDictionary<string, IncidentOccurrenceState>)states;
        });
    }

    /// <summary>
    /// #2216: replaces the persisted occurrence set for one server/metric. See the store method for why it replaces the
    /// set and why an empty set is the falling edge.
    /// </summary>
    public Task SaveIncidentOccurrencesAsync(
        string serverKey, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states)
    {
        var serverId = ParseServerKey(serverKey);
        var rows = new List<(string, long, int, DateTime, DateTime)>(states?.Count ?? 0);
        if (states is not null)
        {
            foreach (var entry in states)
            {
                rows.Add((
                    entry.Key,
                    entry.Value.TotalOccurrences,
                    entry.Value.ObservedWindowCount,
                    entry.Value.IncidentStartedUtc,
                    entry.Value.LastObservedUtc));
            }
        }

        return Task.Run(() => _store.SaveIncidentOccurrencesAsync(serverId, metricName, rows));
    }

    /// <summary>
    /// #3282: the built-in persistence-gate record over <c>config_alert_persistence_state</c>, Lite's twin of Darling's
    /// V118 table, so the shared engine's CPU gate behaves the same on both SKUs.
    /// </summary>
    public Task<AlertPersistenceRecord?> LoadAlertPersistenceAsync(string serverKey, string metricName)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(async () =>
        {
            var row = await _store.LoadAlertPersistenceAsync(serverId, metricName);
            if (row is null)
            {
                return (AlertPersistenceRecord?)null;
            }

            return new AlertPersistenceRecord(
                new PersistenceState(row.Value.Breaches, row.Value.Clears, row.Value.Firing),
                row.Value.LastObservedSampleUtc);
        });
    }

    /// <summary>#3282: upserts the persistence-gate record — see the store method for why it writes the
    /// whole row rather than an <c>INSERT OR REPLACE</c> over a partial column list.</summary>
    public Task SaveAlertPersistenceAsync(string serverKey, string metricName, AlertPersistenceRecord record)
    {
        var serverId = ParseServerKey(serverKey);
        return Task.Run(() => _store.SaveAlertPersistenceAsync(
            serverId,
            metricName,
            record.State.ConsecutiveBreaches,
            record.State.ConsecutiveClears,
            record.State.Firing,
            record.LastObservedSampleUtc));
    }

    private static int ParseServerKey(string serverKey) =>
        int.Parse(serverKey, CultureInfo.InvariantCulture);
}
