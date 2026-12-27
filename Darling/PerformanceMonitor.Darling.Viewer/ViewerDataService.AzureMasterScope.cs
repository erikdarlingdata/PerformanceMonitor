/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// An Azure SQL Database <c>master</c> registration collects blocked-process reports and deadlocks for every database on its
/// logical server, so a database also monitored as its own target would count each event twice in the fleet totals. The Viewer
/// has no worker or registry snapshot, so it derives the service's list (<see cref="AzureMasterScope"/>) from the store.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The monitored targets (identity columns only, never a credential column), one row per target.</summary>
    public const string SeparatelyMonitoredTargetsSql = @"
SELECT
    c.server_id,
    c.host,
    c.database,
    c.is_enabled,
    c.read_only_intent
FROM config_monitored_servers c";

    /// <summary>
    /// Whether server $1 is an Azure SQL Database master by the service's rule: <c>servers.sql_engine_edition</c> is 5 AND the
    /// newest stored <c>server_properties.engine_edition</c> is 5 (the service's <c>StoredEngineEditionSql</c>). Any other case (not
    /// registered, no properties row, another edition such as a managed instance's 8) is not one. The cheap <c>servers</c> test comes
    /// first, so no other server reads the properties history.
    /// </summary>
    public const string IsAzureMasterSql = @"
SELECT 1
FROM servers s
WHERE s.server_id = $1
  AND s.sql_engine_edition = 5
  AND (SELECT sp.engine_edition FROM server_properties sp WHERE sp.server_id = s.server_id ORDER BY sp.collection_time DESC LIMIT 1) = 5";

    /// <summary>
    /// The enabled servers that are Azure SQL Database masters by the same rule as <see cref="IsAzureMasterSql"/>.
    /// </summary>
    public const string FleetMasterCandidatesSql = @"
SELECT s.server_id
FROM servers s
WHERE s.is_enabled
  AND s.sql_engine_edition = 5
  AND (SELECT sp.engine_edition FROM server_properties sp WHERE sp.server_id = s.server_id ORDER BY sp.collection_time DESC LIMIT 1) = 5";

    /// <summary>
    /// A seam for tests: called with the name of each scope read ("registry", "blocking", "deadlocks", "unscoped")
    /// just before it runs, so a test can make one throw and count how often the registry is read. Null in production.
    /// </summary>
    internal Func<string, Task>? ScopeReadHookForTests { get; set; }

    private Task ScopeReadStageAsync(string stage) => ScopeReadHookForTests?.Invoke(stage) ?? Task.CompletedTask;

    /// <summary>
    /// The note a master tab's Blocking and Deadlocks grids carry for this resolved list: the shared sentence when the
    /// list is non-empty, null (no note) when it is empty, which is every non-master target and a master with no siblings.
    /// </summary>
    public static string? SeparatelyMonitoredListNoteFor(IReadOnlyList<string> separatelyMonitored) =>
        separatelyMonitored.Count > 0 ? AzureMasterScope.SeparatelyMonitoredListNote : null;

    /// <summary>
    /// The databases a master registration should skip because they are monitored as their own targets. Empty always means
    /// unscoped (not a master, no such sibling, not registered, or the lookup failed), so a failure shows the unscoped counts and
    /// loses no event.
    /// </summary>
    public async Task<IReadOnlyList<string>> GetSeparatelyMonitoredAsync(int serverId, CancellationToken cancellationToken = default)
    {
        try
        {
            await using (var command = _dataSource.CreateCommand(IsAzureMasterSql))
            {
                command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                if (await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) is null)
                {
                    return Array.Empty<string>();
                }
            }

            var registry = await ReadScopeRegistryAsync(cancellationToken);
            return SeparatelyMonitoredFrom(serverId, registry);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            ViewerLogger.Warn("ViewerDataService", $"Separately monitored lookup failed for server {serverId}; showing unscoped counts: {ex.Message}");
            return Array.Empty<string>();
        }
    }

    /// <summary>The monitored targets, read once; the master's own host and database come from the same rows.</summary>
    private async Task<List<(int Id, string Host, string? Database, bool Enabled, bool ReadOnly)>> ReadScopeRegistryAsync(
        CancellationToken cancellationToken)
    {
        await ScopeReadStageAsync("registry");
        var rows = new List<(int, string, string?, bool, bool)>();
        await using var command = _dataSource.CreateCommand(SeparatelyMonitoredTargetsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((
                reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                !reader.IsDBNull(3) && reader.GetBoolean(3),
                !reader.IsDBNull(4) && reader.GetBoolean(4)));
        }

        return rows;
    }

    private static IReadOnlyList<string> SeparatelyMonitoredFrom(
        int serverId, List<(int Id, string Host, string? Database, bool Enabled, bool ReadOnly)> registry)
    {
        var id = serverId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var targets = registry
            .Select(r => new AlertTargetIdentity(
                r.Id.ToString(System.Globalization.CultureInfo.InvariantCulture), r.Host, r.Database, r.Enabled, r.ReadOnly))
            .ToList();
        foreach (var r in registry)
        {
            if (r.Id == serverId)
            {
                return AzureMasterScope.SeparatelyMonitoredDatabases(true, id, r.Host, r.Database, targets);
            }
        }

        return Array.Empty<string>();
    }

    /// <summary>
    /// The master's windowed blocking without the separately monitored databases
    /// (<see cref="AzureMasterBlockingSql.ScopedBlockingSql"/>, the read the service's server summary uses).
    /// </summary>
    private async Task<(int XeCount, long XeMaxWaitMs, int DmvCount, long DmvMaxWaitMs, long PeakSnapshotWaitMs)> ReadScopedBlockingAsync(
        int serverId, DateTime start, DateTime end, IReadOnlyList<string> separate, CancellationToken cancellationToken)
    {
        await ScopeReadStageAsync("blocking");
        await using var command = _dataSource.CreateCommand(AzureMasterBlockingSql.ScopedBlockingSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = separate.ToArray() });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(start) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (0, 0, 0, 0, 0);
        }

        return (
            reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0)),
            reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1)),
            reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2)),
            reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
            reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)));
    }

    /// <summary>The master's windowed deadlock count without the deadlocks wholly in the separately monitored databases.</summary>
    private async Task<long> ReadScopedDeadlocksAsync(
        int serverId, DateTime start, DateTime end, IReadOnlyList<string> separate, CancellationToken cancellationToken)
    {
        await ScopeReadStageAsync("deadlocks");
        await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
        return await PgFactCollector.CountDeadlocksSkippingSeparateAsync(
            connection, PgFactCollector.DeadlockOutsideCountSql, PgFactCollector.DeadlockGraphsSql,
            serverId, start, end, separate, cancellationToken, ViewerCommandDeadlines.CurrentInteractiveReadSeconds);
    }

    /* #5644 W1: waits, not report rows (BlockingWaits.WaitsCteSql), so it subtracts like for like from the fleet totals. */
    private static readonly string FleetMasterUnscopedSql = @"
WITH " + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "xe_waits",
        @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms, " + SnapshotSessionScope.OfRow("") + @" AS session_scope FROM v_blocked_process_reports
    WHERE server_id = $1 AND event_time > $2 AND event_time <= $3 AND collection_time >= $4", new[] { "session_scope" }) + "," + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "dmv_waits",
        @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms, " + SnapshotSessionScope.OfRow("") + @" AS session_scope FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND event_time > $2 AND event_time <= $3 AND collection_time >= $4", new[] { "session_scope" }) + @"
SELECT
    " + BlockingWaits.ChosenWaitCountSql("xe_waits", "dmv_waits", new[] { "session_scope" }) + @",
    (SELECT COUNT(*) FROM v_deadlocks WHERE server_id = $1 AND deadlock_time > $2 AND deadlock_time <= $3 AND collection_time >= $4)";

    /// <summary>
    /// What the fleet totals over-count for Azure SQL Database masters with separately monitored databases: per master, its unscoped
    /// blocking waits and deadlocks minus its scoped ones.
    /// </summary>
    private async Task<(long Blocking, long Deadlocks)> ReadFleetMasterOvercountAsync(
        DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var masters = new List<int>();
        List<(int Id, string Host, string? Database, bool Enabled, bool ReadOnly)> registry;
        try
        {
            await using (var command = _dataSource.CreateCommand(FleetMasterCandidatesSql))
            {
                command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                while (await reader.ReadAsync(cancellationToken))
                {
                    masters.Add(reader.GetInt32(0));
                }
            }

            /* The registry is read once for the whole call, and only when there is a master to scope. */
            if (masters.Count == 0)
            {
                return (0, 0);
            }

            registry = await ReadScopeRegistryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("ViewerDataService", $"Fleet master over-count lookup failed; totals stay unscoped: {ex.Message}");
            return (0, 0);
        }

        long blocking = 0;
        long deadlocks = 0;
        foreach (var id in masters)
        {
            var separate = SeparatelyMonitoredFrom(id, registry);
            if (separate.Count == 0)
            {
                continue;
            }

            /* A master whose scoped reads fail keeps its unscoped contribution (a zero over-count), the same
               fallback its own card takes; the other masters are still scoped. */
            try
            {
                long waits, dead;
                await ScopeReadStageAsync("unscoped");
                await using (var command = _dataSource.CreateCommand(FleetMasterUnscopedSql))
                {
                    command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                    command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = id });
                    command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
                    command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
                    command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
                    await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                    if (!await reader.ReadAsync(cancellationToken))
                    {
                        continue;
                    }

                    waits = Convert.ToInt64(reader.GetValue(0));
                    dead = Convert.ToInt64(reader.GetValue(1));
                }

                var scoped = await ReadScopedBlockingAsync(id, startUtc, endUtc, separate, cancellationToken);
                var scopedDead = await ReadScopedDeadlocksAsync(id, startUtc, endUtc, separate, cancellationToken);
                /* The fleet totals' statement and these reads are separate statements, so an event landing
                   between them can make one master's term briefly off by that event. The caller clamps the final total at
                   zero, so a race can shave a count by an event but never drive a total below zero. */
                blocking += waits - scoped.XeCount - scoped.DmvCount;
                deadlocks += dead - scopedDead;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                ViewerLogger.Warn("ViewerDataService", $"Scoped read failed for master {id}; its fleet share stays unscoped: {ex.Message}");
            }
        }

        return (blocking, deadlocks);
    }
}
