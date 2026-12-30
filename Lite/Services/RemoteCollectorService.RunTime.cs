/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #4938: the last run of every daily collector is read from collection_log (and its archive) once per server, and the server's clock from
/// its newest server_properties row. The scheduler then works from memory.
/// </summary>
public partial class RemoteCollectorService
{
    /// <summary>One start-up read per server, shared by the scheduled sweep and the tab-open run, so a tab opened at
    /// launch waits for the same read instead of racing it. A read that failed is dropped, and the next call tries again.</summary>
    private readonly ConcurrentDictionary<string, Task<bool>> _runTimeReady = new();

    /// <summary>
    /// Reads once per server each daily collector's last run and the server clock for the scheduler, so a restart or tab open
    /// does not re-run today's. Every status but CANCELLED counts (#14060): a run the app's close cut off is owed again, and Darling
    /// logs no row for one, so <c>DarlingWorker.ReadCollectorWatermarksAsync</c> has the same rule. Runs older than
    /// the collector's interval plus a day are dropped (<see cref="ScheduleManager.LastRunFloor"/>, shared with
    /// get_collection_health). A store failure leaves them never run and never stops the sweep.
    /// </summary>
    internal async Task EnsureRunTimeReadyAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        var ready = _runTimeReady.GetOrAdd(server.Id, _ => PrepareRunTimeAsync(server));
        var ok = await ready.WaitAsync(cancellationToken);
        if (!ok)
        {
            _runTimeReady.TryRemove(new KeyValuePair<string, Task<bool>>(server.Id, ready));
        }
    }

    private async Task<bool> PrepareRunTimeAsync(ServerConnection server)
    {
        var storageId = GetServerId(server);
        try
        {
            var clock = await ReadServerClockAsync(storageId, CancellationToken.None);
            _scheduleManager.SetServerRunContext(server.Id, storageId, server.DisplayName, clock);

            var daily = _scheduleManager.GetDailyCollectorIntervalsForServer(server.Id);
            if (daily.Count > 0)
            {
                /* The read reaches back as far as the longest floor; each collector then keeps a run only from inside
                   its own (interval plus a day), the floor get_collection_health applies, so the two name the same next run. */
                var lookback = ScheduleManager.LastRunFloor(daily.Values.Max());
                var lastRuns = await ReadCollectorLastRunsAsync(storageId, daily.Keys, lookback, CancellationToken.None);
                if (daily.Keys.Any(name => !lastRuns.ContainsKey(name)))
                {
                    await AddArchivedLastRunsAsync(storageId, server.DisplayName, daily.Keys, lastRuns);
                }

                var nowUtc = DateTime.UtcNow;
                var withinFloor = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
                foreach (var (name, ran) in lastRuns)
                {
                    if (ScheduleManager.LastRunWithinFloor(ran, nowUtc, daily[name]) is DateTime kept)
                    {
                        withinFloor[name] = kept;
                    }
                }

                _scheduleManager.SeedLastRunsForServer(server.Id, withinFloor);
            }

            return true;
        }
        catch (Exception ex)
        {
            _logger?.LogDebug("Reading the last runs and the clock for server '{Server}' failed: {Message}", server.DisplayName, ex.Message);

            /* The stable id still goes in, so a run time's spread is the same whether or not the read worked. */
            _scheduleManager.SetServerRunContext(server.Id, storageId, server.DisplayName, clock: null);
            return false;
        }
    }

    /// <summary>
    /// Reads the server's clock again after a new server_properties row, and gives it to the scheduler. No row, or a
    /// failed read, keeps the clock already known.
    /// </summary>
    internal async Task RefreshRunTimeClockAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        try
        {
            var storageId = GetServerId(server);
            var clock = await ReadServerClockAsync(storageId, cancellationToken);
            if (clock is not null)
            {
                _scheduleManager.SetServerRunContext(server.Id, storageId, server.DisplayName, clock);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug("Refreshing the clock for server '{Server}' failed: {Message}", server.DisplayName, ex.Message);
        }
    }

    /// <summary>The newest server_properties row's clock (the statement the Lite tabs read with), or null when no row
    /// carries an offset yet.</summary>
    private async Task<ServerClock?> ReadServerClockAsync(int storageServerId, CancellationToken cancellationToken)
    {
        using var readLock = _duckDb.AcquireReadLock(cancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = LocalDataService.ServerClockSqlFor(await LocalDataService.ServerPropertiesWithOffsetRelationAsync(connection, storageServerId));
        command.Parameters.Add(new DuckDBParameter { Value = storageServerId });

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var offset = reader.IsDBNull(0) ? (int?)null : Convert.ToInt32(reader.GetValue(0));
        var zoneId = reader.IsDBNull(1) ? null : reader.GetString(1);
        return offset.HasValue ? ServerClock.Resolve(zoneId, offset) : null;
    }

    /// <summary>
    /// #14072: a size reset moves the whole log to Parquet, so a collector the hot log does not name is looked up there. The later run
    /// wins. A failed read keeps the hot answer and is not tried again on every sweep: those collectors read as never run.
    /// </summary>
    private async Task AddArchivedLastRunsAsync(
        int storageServerId, string displayName, IEnumerable<string> collectors, Dictionary<string, DateTime> lastRuns)
    {
        try
        {
            var archived = await ReadArchivedLastRunsAsync(CancellationToken.None);
            foreach (var name in collectors)
            {
                if (archived.TryGetValue((storageServerId, name.ToLowerInvariant()), out var ran)
                    && (!lastRuns.TryGetValue(name, out var hot) || hot < ran))
                {
                    lastRuns[name] = ran;
                }
            }
        }
        catch (Exception ex)
        {
            _logger?.LogDebug("Reading the archived last runs for server '{Server}' failed: {Message}", displayName, ex.Message);
        }
    }

    /// <summary>
    /// The newest run that was not cancelled per server and collector in <c>v_collection_log</c>, from one read for all servers per
    /// archive generation. The bound only moves forward, so a kept answer holds every run a later caller's own floor lets through.
    /// The interval is in the key: a longer one needs a read that reaches further back.
    /// </summary>
    private async Task<Dictionary<(int ServerId, string Collector), DateTime>> ReadArchivedLastRunsAsync(CancellationToken cancellationToken)
    {
        var longestInterval = _scheduleManager.GetLongestDailyIntervalMinutes();
        var map = await ReadArchiveAsync(
            "collection_log", $"lastruns|{longestInterval}", 0,
            async (conn, token) =>
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $@"
SELECT server_id, collector_name, MAX(collection_time)
FROM v_collection_log
WHERE collection_time >= $1
AND   status <> '{CancelledStatus}'
GROUP BY server_id, collector_name";
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow - ScheduleManager.LastRunFloor(longestInterval) });
                var rows = new Dictionary<(int ServerId, string Collector), DateTime>();
                using var reader = await cmd.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    if (!reader.IsDBNull(0) && !reader.IsDBNull(1) && !reader.IsDBNull(2))
                    {
                        rows[(Convert.ToInt32(reader.GetValue(0)), reader.GetString(1).ToLowerInvariant())] =
                            DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
                    }
                }

                return rows;
            }, cancellationToken);
        return (Dictionary<(int ServerId, string Collector), DateTime>)map!;
    }

    /// <summary>The newest collection_time per collector in the hot log for a server within <paramref name="lookback"/>, for the
    /// named collectors, any status but CANCELLED. The log's naive UTC time is relabeled UTC (a relabel, not a shift).</summary>
    private async Task<Dictionary<string, DateTime>> ReadCollectorLastRunsAsync(
        int storageServerId, IEnumerable<string> collectors, TimeSpan lookback, CancellationToken cancellationToken)
    {
        var wanted = new HashSet<string>(collectors, StringComparer.OrdinalIgnoreCase);
        var lastRuns = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);

        using var readLock = _duckDb.AcquireReadLock(cancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT collector_name, MAX(collection_time)
FROM collection_log
WHERE server_id = $1
AND   collection_time >= $2
AND   status <> '{CancelledStatus}'
GROUP BY collector_name";
        command.Parameters.Add(new DuckDBParameter { Value = storageServerId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow - lookback });

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(1))
            {
                continue;
            }

            var name = reader.GetString(0);
            if (wanted.Contains(name))
            {
                lastRuns[name] = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
            }
        }

        return lastRuns;
    }
}
