/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services
{
    /// <summary>
    /// Per-server silences (stop delivery and hide the badge) and acknowledgements (hide the badge only), persisted to a JSON file.
    /// Both are keyed by <see cref="ServerConnection.Id"/>, never by the store's server id.
    /// Thread-safe: all operations hold _lock.
    /// </summary>
    public class AlertStateService
    {
        private readonly object _lock = new();
        private readonly string _stateFilePath;

        private readonly HashSet<string> _silencedServers;

        /* Acknowledged alerts: serverId → UTC time of acknowledgement. The badge stays hidden until a newer event. */
        private readonly Dictionary<string, DateTime> _acknowledgedAlerts;

        public event EventHandler? SuppressionStateChanged;

        public AlertStateService(string? stateFilePath = null)
        {
            _stateFilePath = stateFilePath ?? Path.Combine(App.DataDirectory, "alert_state.json");
            _silencedServers = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            _acknowledgedAlerts = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
            Load();
        }

        /// <summary>
        /// Whether this server's alerts must not be delivered. Only a silence does that: an acknowledgement has no time limit
        /// and would swallow later CPU and availability group alerts (#12638). Takes the server so the store id can't be passed.
        /// </summary>
        public bool IsDeliverySilenced(ServerConnection? server) => server != null && IsServerSilenced(server.Id);

        /// <summary>
        /// Updates alert counts and returns whether the badge should be shown. Clears the acknowledgement only when latestEventTime is
        /// newer than the ack timestamp, so a time-range change alone does not. The badge also shows for a standing low-disk breach or
        /// a failed Agent job in the lookback window (#754/#749).
        /// </summary>
        public bool UpdateAlertCounts(string serverId, int blockingCount, int deadlockCount, bool hasLowDisk, bool hasFailedJob, DateTime? latestEventTimeUtc)
        {
            lock (_lock)
            {
                if (latestEventTimeUtc.HasValue
                    && _acknowledgedAlerts.TryGetValue(serverId, out var ackTime)
                    && latestEventTimeUtc.Value > ackTime)
                {
                    /* Event newer than acknowledgement — clear it */
                    _acknowledgedAlerts.Remove(serverId);
                    Save();
                }

                bool hasAny = (blockingCount + deadlockCount) > 0 || hasLowDisk || hasFailedJob;
                return hasAny && ShouldShowAlertsInternal(serverId);
            }
        }

        /// <summary>
        /// Acknowledges alerts for a specific server. Persisted across restarts.
        /// The badge stays hidden until new events arrive. Alerts are still delivered.
        /// </summary>
        public void AcknowledgeAlert(string serverId)
        {
            lock (_lock)
            {
                _acknowledgedAlerts[serverId] = DateTime.UtcNow;
                Save();
            }
            SuppressionStateChanged?.Invoke(this, EventArgs.Empty);
        }

        /// <summary>
        /// Clears a server's acknowledgement when a new low-disk breach or failed Agent job appears. Those booleans carry no event
        /// timestamp, so the clear in <see cref="UpdateAlertCounts"/> never fires for them. The caller detects the false-&gt;true
        /// transition and calls this so the badge re-lights, matching the Dashboard (#1128).
        /// </summary>
        public void ClearAcknowledgementForNewCondition(string serverId) => RemoveAcknowledgement(serverId);

        /// <summary>Drops the acknowledgement and keeps any silence: a closed tab's server is still monitored.</summary>
        public void RemoveAcknowledgement(string serverId)
        {
            bool changed;
            lock (_lock)
            {
                changed = _acknowledgedAlerts.Remove(serverId);
                if (changed) Save();
            }
            if (changed) SuppressionStateChanged?.Invoke(this, EventArgs.Empty);
        }

        /// <summary>
        /// Silences a server entirely (no badges and no delivery until unsilenced). Persisted across restarts.
        /// </summary>
        public void SilenceServer(string serverId)
        {
            lock (_lock)
            {
                _silencedServers.Add(serverId);
                Save();
            }
            SuppressionStateChanged?.Invoke(this, EventArgs.Empty);
        }

        /// <summary>
        /// Unsilences a server.
        /// </summary>
        public void UnsilenceServer(string serverId)
        {
            lock (_lock)
            {
                _silencedServers.Remove(serverId);
                Save();
            }
            SuppressionStateChanged?.Invoke(this, EventArgs.Empty);
        }

        /// <summary>
        /// Checks if a server is silenced.
        /// </summary>
        public bool IsServerSilenced(string serverId)
        {
            lock (_lock)
            {
                return _silencedServers.Contains(serverId);
            }
        }

        /// <summary>
        /// Removes all state for a server (call when it is removed from monitoring).
        /// </summary>
        public void RemoveServerState(string serverId)
        {
            lock (_lock)
            {
                _silencedServers.Remove(serverId);
                _acknowledgedAlerts.Remove(serverId);
                Save();
            }
        }

        /* Internal check without re-acquiring lock */
        private bool ShouldShowAlertsInternal(string serverId)
        {
            if (_silencedServers.Contains(serverId))
                return false;
            if (_acknowledgedAlerts.ContainsKey(serverId))
                return false;
            return true;
        }

        private static readonly JsonSerializerOptions s_writeOptions = new()
        {
            WriteIndented = true
        };

        private void Save()
        {
            try
            {
                var state = new AlertStatePersisted
                {
                    SilencedServers = _silencedServers.ToList(),
                    AcknowledgedAlerts = _acknowledgedAlerts.ToDictionary(kv => kv.Key, kv => kv.Value)
                };
                var json = JsonSerializer.Serialize(state, s_writeOptions);
                File.WriteAllText(_stateFilePath, json);
            }
            catch
            {
                /* Best effort — don't crash if file write fails */
            }
        }

        private void Load()
        {
            try
            {
                if (!File.Exists(_stateFilePath)) return;

                var json = File.ReadAllText(_stateFilePath);
                var state = JsonSerializer.Deserialize<AlertStatePersisted>(json);
                if (state == null) return;

                if (state.SilencedServers != null)
                {
                    foreach (var s in state.SilencedServers)
                        _silencedServers.Add(s);
                }

                if (state.AcknowledgedAlerts != null)
                {
                    foreach (var kv in state.AcknowledgedAlerts)
                        _acknowledgedAlerts[kv.Key] = kv.Value;
                }
            }
            catch
            {
                /* Best effort — start fresh if file is corrupted */
            }
        }

        private class AlertStatePersisted
        {
            public List<string>? SilencedServers { get; set; }
            public Dictionary<string, DateTime>? AcknowledgedAlerts { get; set; }
        }
    }
}
