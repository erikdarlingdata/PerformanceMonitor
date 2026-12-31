/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Services;

public sealed partial class LocalDataService
{
    /// <summary>How long a server's first collection read stands (#7386). The first collection only moves later, when archiving
    /// takes the oldest rows out of the hot table, and the archive guard in <see cref="GetServerDataStartAsync"/> covers that.</summary>
    internal static readonly TimeSpan ServerDataStartMaxAge = TimeSpan.FromMinutes(10);

    private readonly ConcurrentDictionary<int, (DateTime? First, DateTime ReadUtc)> _serverDataStarts = new();

    /// <summary>
    /// When the server was first collected, for the charts' X axis (#7386), or null when that cannot be said without reading the Parquet
    /// archive. One cheap read of the hot <c>collection_log</c>, kept per server for <see cref="ServerDataStartMaxAge"/>.
    /// <para>It never scans the archive. The hot table's oldest row is the first collection only when the archive holds nothing at or after
    /// <paramref name="windowStartUtc"/> (the span the window-floor probes use, <see cref="GetArchiveSpanAsync"/>, #7256). An archive that may
    /// hold rows in the window, or an unknown span, answers null.</para>
    /// </summary>
    public async Task<DateTime?> GetServerDataStartAsync(int serverId, DateTime windowStartUtc, CancellationToken cancellationToken = default)
    {
        var span = await GetArchiveSpanAsync("collection_log", "collection_time", cancellationToken);
        if (!ArchiveHoldsNothingFrom(span, windowStartUtc))
        {
            return null;
        }

        if (_serverDataStarts.TryGetValue(serverId, out var cached) && DateTime.UtcNow - cached.ReadUtc < ServerDataStartMaxAge)
        {
            return cached.First;
        }

        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT MIN(collection_time)
FROM collection_log
WHERE server_id = $1
AND   collector_name <> '{CollectionCycleSkip.CollectorName}'";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var value = await command.ExecuteScalarAsync(cancellationToken);
        DateTime? first = value is DateTime found ? DateTime.SpecifyKind(found, DateTimeKind.Utc) : null;
        _serverDataStarts[serverId] = (first, DateTime.UtcNow);
        return first;
    }

    private readonly ConcurrentDictionary<int, (long Generation, DateTime? Oldest, DateTime ReadUtc)> _oldestRetained = new();

    /// <summary>
    /// The oldest instant the store holds data from for <paramref name="serverId"/>, for the time range picker's "Data starts" note, or null
    /// when the server has no row yet. When the archive span (<see cref="GetArchiveSpanAsync"/>) holds none, the answer is the first hot collection
    /// (<see cref="GetServerDataStartAsync"/>). When the archive holds rows, the hot table's oldest row cannot say where this server's data starts,
    /// so it reads <c>MIN(collection_time)</c> over <c>v_collection_log</c>, cached per server per archive rows generation for at most
    /// <see cref="ServerDataStartMaxAge"/>. The generation is sampled before the read, so a change of rows mid-read leaves an entry the next call reads again.
    /// </summary>
    public async Task<DateTime?> GetOldestRetainedAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var span = await GetArchiveSpanAsync("collection_log", "collection_time", cancellationToken);
        if (span is { Oldest: null })
        {
            return await GetServerDataStartAsync(serverId, DateTime.MinValue, cancellationToken);
        }

        var generation = _duckDb.ArchiveRowsGeneration("collection_log");
        if (_oldestRetained.TryGetValue(serverId, out var cached)
            && cached.Generation == generation
            && DateTime.UtcNow - cached.ReadUtc < ServerDataStartMaxAge)
        {
            return cached.Oldest;
        }

        using var slot = await WaitForArchiveSlotAsync(timer: null, cancellationToken);
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT MIN(collection_time)
FROM v_collection_log
WHERE server_id = $1
AND   collector_name <> '{CollectionCycleSkip.CollectorName}'";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var value = await command.ExecuteScalarAsync(cancellationToken);
        DateTime? oldest = value is DateTime found ? DateTime.SpecifyKind(found, DateTimeKind.Utc) : null;
        _oldestRetained[serverId] = (generation, oldest, DateTime.UtcNow);
        return oldest;
    }
}
