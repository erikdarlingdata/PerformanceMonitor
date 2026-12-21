/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// What the store says about which collectors have ever run for one server. Empty-state notes ask <see cref="NeverRan"/> and <see cref="NotYetRunNote"/>.
/// </summary>
/// <param name="LoggedCollectors">Collectors with at least one collection_log row for the server, in all retained history.</param>
/// <param name="CollectorsWithData">In-scope collectors whose data table holds at least one row for the server.</param>
/// <param name="ServerHasAnyLogRow">Whether the server has a collection_log row from any collector.</param>
/// <param name="ServerLastCollectedUtc">The server's newest collection_log row from any collector, or null when there is none.</param>
/// <param name="ServerFirstCollectedUtc">The server's oldest collection_log row from any collector, or null when there is none.
/// With <paramref name="ServerLastCollectedUtc"/> it decides the first-run grace; null makes no grace claim.</param>
public sealed record CollectorRunHistory(
    IReadOnlySet<string> LoggedCollectors,
    IReadOnlySet<string> CollectorsWithData,
    bool ServerHasAnyLogRow,
    DateTime? ServerLastCollectedUtc,
    DateTime? ServerFirstCollectedUtc)
{
    /// <summary>No claim: nothing is known about this server, so nothing is said to have never run.</summary>
    public static CollectorRunHistory Empty { get; } = new(
        new HashSet<string>(StringComparer.Ordinal),
        new HashSet<string>(StringComparer.Ordinal),
        false,
        null,
        null);

    /// <summary>
    /// True when the server has collected something, this collector has no log row and no data row in all retained history, and its
    /// first-run grace is over (<see cref="CollectorRuntimePrecondition.IsInsideFirstRunGrace"/>). No time window: trace_flags runs once
    /// at load, so a window would call it never-run once that row ages out.
    /// </summary>
    public bool NeverRan(string collectorName) =>
        HasNoRun(collectorName)
        && !CollectorRuntimePrecondition.IsInsideFirstRunGrace(collectorName, ServerLastCollectedUtc, ServerFirstCollectedUtc);

    /// <summary>The shared "not run yet" sentence (<see cref="CollectorRuntimePrecondition.NotYetRunMessage"/>) for a collector with no run
    /// inside its first-run grace, else null.</summary>
    public string? NotYetRunNote(string serverName, string collectorName)
    {
        return HasNoRun(collectorName)
            ? CollectorRuntimePrecondition.NotYetRunMessage(serverName, collectorName, ServerLastCollectedUtc, ServerFirstCollectedUtc)
            : null;
    }

    /// <summary>The server has collected something, and this collector has no log row and no data row for it.</summary>
    private bool HasNoRun(string collectorName) =>
        ServerHasAnyLogRow && !LoggedCollectors.Contains(collectorName) && !CollectorsWithData.Contains(collectorName);

    /// <summary>
    /// The collectors whose empty surfaces ask <see cref="NeverRan"/>: the ones whose data table the read probes. Once every
    /// one of them has been seen to run, a further read cannot change an answer, so a refresh skips it (see <see cref="ReadAsync"/>).
    /// </summary>
    internal static readonly string[] SurfaceCollectors = ["server_config", "trace_flags", "memory_pressure_events", "database_states"];

    /// <summary>Whether every collector in <see cref="SurfaceCollectors"/> has a log row or a data row in what is known so far.</summary>
    public bool AllSurfaceCollectorsSeen
    {
        get
        {
            foreach (var collector in SurfaceCollectors)
            {
                if (!LoggedCollectors.Contains(collector) && !CollectorsWithData.Contains(collector))
                    return false;
            }

            return true;
        }
    }

    /// <summary>The union of what both reads saw. A collector that has run stays run even when its rows age out of a later read.
    /// The last collection is the later of the two, the first the earlier.</summary>
    public CollectorRunHistory Merge(CollectorRunHistory newer)
    {
        var logged = new HashSet<string>(LoggedCollectors, StringComparer.Ordinal);
        logged.UnionWith(newer.LoggedCollectors);

        var withData = new HashSet<string>(CollectorsWithData, StringComparer.Ordinal);
        withData.UnionWith(newer.CollectorsWithData);

        return new CollectorRunHistory(
            logged,
            withData,
            ServerHasAnyLogRow || newer.ServerHasAnyLogRow,
            Later(ServerLastCollectedUtc, newer.ServerLastCollectedUtc),
            Earlier(ServerFirstCollectedUtc, newer.ServerFirstCollectedUtc));
    }

    private static DateTime? Later(DateTime? one, DateTime? other)
    {
        if (one is null || other is null)
        {
            return one ?? other;
        }

        return one.Value >= other.Value ? one : other;
    }

    private static DateTime? Earlier(DateTime? one, DateTime? other)
    {
        if (one is null || other is null)
        {
            return one ?? other;
        }

        return one.Value <= other.Value ? one : other;
    }

    /// <summary>
    /// Merges one read into <paramref name="seen"/> for a tab refresh. Skips <paramref name="read"/> once every collector in
    /// <see cref="SurfaceCollectors"/> has been seen to run (log and data rows only appear), and on an Azure SQL Database where the engine
    /// rules out all of them (the engine note answers first). A failed read gives the empty history, which makes no claim and retries next refresh.
    /// </summary>
    internal static async Task<CollectorRunHistory> ReadAsync(
        CollectorRunHistory seen, Func<Task<CollectorRunHistory>> read, bool isAzureSqlDatabase = false)
    {
        if (seen.AllSurfaceCollectorsSeen)
            return seen;

        if (isAzureSqlDatabase && Array.TrueForAll(SurfaceCollectors, collector =>
                !CollectorEngineCapability.IsCollectedOnEngineEdition(collector, CollectorEngineCapability.AzureSqlDatabaseEngineEdition)))
            return seen;

        try
        {
            return seen.Merge(await read());
        }
        catch (Exception) when (!ReadScope.IsCancelled)
        {
            return Empty;
        }
    }
}

public partial class LocalDataService
{
    /// <summary>
    /// Reads, for one server, the collectors with a collection_log row in all retained history, whether any such row exists, the first and
    /// last collection, and which collectors behind the "not collected" surfaces have a data row. A data row proves a run after its log row ages out.
    ///
    /// <para>The log read goes through <c>v_collection_log</c> (hot table and archive): archival moves a log row out of the hot table after
    /// seven days, and a load-only collector such as trace_flags logs once. A false never-ran note needs those rows aged out of the archive
    /// (<see cref="RetentionService.ArchiveRetentionMonths"/> months) on a Lite not restarted since, on a surface already empty.</para>
    /// </summary>
    public async Task<CollectorRunHistory> GetCollectorRunHistoryAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();

        var logged = new HashSet<string>(StringComparer.Ordinal);
        var anyLogRow = false;
        DateTime? lastCollected = null;
        DateTime? firstCollected = null;

        using (var command = connection.CreateCommand())
        {
            /* The server's first and last collection come from the same statement as the collectors, so the first-run
               grace compares two instants of one read. */
            command.CommandText = $@"
SELECT collector_name,
       MIN(collection_time) AS first_collected,
       MAX(collection_time) AS last_collected
FROM v_collection_log
WHERE server_id = $1
AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
GROUP BY collector_name";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                anyLogRow = true;

                if (!reader.IsDBNull(0))
                {
                    logged.Add(reader.GetString(0));
                }

                if (!reader.IsDBNull(1))
                {
                    var first = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
                    firstCollected = firstCollected is { } earliest && earliest <= first ? earliest : first;
                }

                if (!reader.IsDBNull(2))
                {
                    var last = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
                    lastCollected = lastCollected is { } latest && latest >= last ? latest : last;
                }
            }
        }

        var withData = new HashSet<string>(StringComparer.Ordinal);

        using (var command = connection.CreateCommand())
        {
            command.CommandText = @"
SELECT 'server_config' AS collector_name
WHERE EXISTS (SELECT 1 FROM v_server_config WHERE server_id = $1)
UNION ALL
SELECT 'trace_flags'
WHERE EXISTS (SELECT 1 FROM v_trace_flags WHERE server_id = $1)
UNION ALL
SELECT 'memory_pressure_events'
WHERE EXISTS (SELECT 1 FROM v_memory_pressure_events WHERE server_id = $1)
UNION ALL
SELECT 'database_states'
WHERE EXISTS (SELECT 1 FROM v_database_states WHERE server_id = $1)";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                withData.Add(reader.GetString(0));
            }
        }

        return new CollectorRunHistory(logged, withData, anyLogRow, lastCollected, firstCollected);
    }
}
