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
using Microsoft.Extensions.Logging;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #6254, #6279: the Lite host's half of Query Store reads from a readable replica. The shared layer holds the rules (routing,
/// cutoff, ship guard, capturing-secondary tracker). This file holds the per-server state the runner keeps between runs and the
/// replica connection.
/// </summary>
public partial class RemoteCollectorService
{
    /// <summary>Supplies the REPLICA connection's readers (enumeration, version probe, redo, item reads) in tests. Null in production.</summary>
    internal Func<CollectorQuery, DbDataReader>? ReplicaReaderOverrideForTests { get; set; }

    /// <summary>How many replica connections the runner opened (a test supplying <see cref="ReplicaReaderOverrideForTests"/> opens none, but is counted).</summary>
    internal int QueryStoreReplicaConnectionsOpened => Volatile.Read(ref _queryStoreReplicaConnectionsOpened);

    private int _queryStoreReplicaConnectionsOpened;

    /// <summary>One server's Query Store look-back state: the ship guard, the capturing-secondary tracker, and whether the tracker was seeded from the store.</summary>
    internal sealed class QueryStoreServerState
    {
        public QueryStoreShipGuard Guard { get; } = new();
        public QueryStoreCapturingSecondaryTracker Tracker { get; } = new();
        public int Seeded;
    }

    private readonly ConcurrentDictionary<int, QueryStoreServerState> _queryStoreServerStates = new();

    internal QueryStoreServerState QueryStoreStateFor(int serverId) =>
        _queryStoreServerStates.GetOrAdd(serverId, static _ => new QueryStoreServerState());

    /// <summary>
    /// Seeds the capturing-secondary tracker once per process per server from the store: each database with a non-primary
    /// <c>replica_role</c> row in the last 24 hours, with its newest <c>collection_time</c>, read from the hot
    /// table and only the archive files that can hold a row of those hours (#14192). A failed read leaves the tracker to learn from the
    /// first reads and never blocks the run.
    /// </summary>
    internal async Task SeedQueryStoreTrackerAsync(int serverId, QueryStoreServerState state, DateTime nowUtc, CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref state.Seeded, 1) == 1)
        {
            return;
        }

        try
        {
            var windowStart = nowUtc - QueryStoreCapturingSecondaryTracker.Lapse;
            state.Tracker.Seed(await _duckDb.ReadWindowOverArchiveFilesAsync("query_store_stats", "collection_time", windowStart,
                relation => ReadCapturingSecondariesAsync(relation, serverId, windowStart, cancellationToken), cancellationToken, _archiveReadLimiter));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug("Query Store capturing-secondary seed for server {ServerId} failed; learning from reads instead: {Error}", serverId, ex.Message);
        }
    }

    /// <summary>The databases of <paramref name="relation"/> with a non-primary row after <paramref name="windowStart"/>, each with its newest
    /// one's time. A read that reaches the archive takes a slot first and the read lock after it (#5377).</summary>
    private async Task<List<(string Database, DateTime LastSeen)>> ReadCapturingSecondariesAsync(
        string relation, int serverId, DateTime windowStart, CancellationToken cancellationToken)
    {
        var readsArchive = relation != LiteTextDimensions.HotSource("query_store_stats");
        using var slot = readsArchive ? await _archiveReadLimiter.EnterAsync(cancellationToken) : null;
        if (readsArchive) ArchiveReadStepForTests?.Invoke("limiter");
        using var readLock = _duckDb.AcquireReadLock(cancellationToken);
        if (readsArchive) ArchiveReadStepForTests?.Invoke("readlock");
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $@"
                SELECT database_name, MAX(collection_time)
                FROM {relation}
                WHERE server_id = $1
                AND   collection_time > $2
                AND   replica_role IS NOT NULL
                AND   lower(replica_role) <> 'primary'
                GROUP BY database_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = windowStart });

        var seeds = new List<(string Database, DateTime LastSeen)>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            seeds.Add((reader.GetString(0), reader.GetDateTime(1)));
        }

        return seeds;
    }

    /// <summary>One database's read, held from the read until its write succeeds (the ship guard commits then).</summary>
    private sealed record QueryStoreItemRead(QueryStoreRouteDecision Decision, DateTime? NewWatermark, bool Cut);

    /// <summary>
    /// Opens the replica connection for one run: the server's own login at <see cref="ServerConnection.QueryStoreReplica"/> with
    /// <c>ApplicationIntent=ReadOnly</c>. Null when it cannot be opened, and the caller reads every database from the primary this
    /// run (<c>replica_unavailable</c>). A test supplying <see cref="ReplicaReaderOverrideForTests"/> gets an unopened stand-in.
    /// </summary>
    private async Task<SqlConnection?> TryOpenQueryStoreReplicaAsync(ServerConnection server, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _queryStoreReplicaConnectionsOpened);
        if (ReplicaReaderOverrideForTests is not null)
        {
            return new SqlConnection();
        }

        try
        {
            return await CreateConnectionAsync(server, cancellationToken, replica: true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug("Query Store replica connection for '{Server}' failed: {Error}", server.DisplayName, ex.Message);
            return null;
        }
    }
}
