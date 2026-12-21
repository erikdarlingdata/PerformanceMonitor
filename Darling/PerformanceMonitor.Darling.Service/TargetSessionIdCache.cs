/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The monitored target's session id for a collector run (#5132), cached per physical connection.
/// <para>The product connection string turns on MultipleActiveResultSets, which makes <c>SqlConnection.ServerProcessId</c> 0 at every point on
/// SQL Server. <c>ClientConnectionId</c> is stable across pool reuse, so it names the physical connection: the first run on one asks
/// <c>SELECT @@SPID</c> once and later runs reuse the answer.</para>
/// <para>Best-effort: any failure yields null (the store's NOT RECORDED), is logged at Debug and is not cached. PostgreSQL reads
/// <c>NpgsqlConnection.ProcessID</c>.</para>
/// </summary>
internal sealed class TargetSessionIdCache
{
    /// <summary>The most physical connections remembered; the oldest entry is evicted past this.</summary>
    internal const int Capacity = 4096;

    /// <summary>
    /// Deadline for the one-off lookup. Same value as the connect probe's: a healthy server answers
    /// <c>SELECT @@SPID</c> in a millisecond, so anything slower is a target not worth waiting on.
    /// </summary>
    internal const int LookupTimeoutSeconds = ConnectionFaultDisposition.ProbeSeconds;

    /// <summary>The process-wide instance the collector runner uses.</summary>
    internal static TargetSessionIdCache Shared { get; } = new(Capacity);

    private readonly object _gate = new();
    private readonly Dictionary<Guid, int> _byConnection = new();
    private readonly Queue<Guid> _order = new();
    private readonly int _capacity;
    private long _lookups;

    internal TargetSessionIdCache(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        _capacity = capacity;
    }

    /// <summary>How many times a lookup was actually issued (cache misses), for tests and diagnostics.</summary>
    internal long LookupCount => Interlocked.Read(ref _lookups);

    /// <summary>Entries currently held.</summary>
    internal int Count
    {
        get
        {
            lock (_gate)
            {
                return _byConnection.Count;
            }
        }
    }

    /// <summary>
    /// The session id for an open connection, before any reader exists on it, with the <c>ClientConnectionId</c> the answer is filed under.
    /// Spid is null when unknown.
    /// </summary>
    internal async Task<(int? Spid, Guid Key)> ResolveAsync(DbConnection connection, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        switch (connection)
        {
            case NpgsqlConnection npgsql:
                return (npgsql.ProcessID > 0 ? npgsql.ProcessID : null, Guid.Empty);

            case SqlConnection sql:
                if (sql.ServerProcessId > 0)
                {
                    return (sql.ServerProcessId, sql.ClientConnectionId);
                }

                return await ResolveAsync(
                    sql.ClientConnectionId,
                    async ct =>
                    {
                        using var command = new SqlCommand("SELECT @@SPID;", sql) { CommandTimeout = LookupTimeoutSeconds };
                        var value = await command.ExecuteScalarAsync(ct).ConfigureAwait(false);
                        return Convert.ToInt32(value, System.Globalization.CultureInfo.InvariantCulture);
                    },
                    logger,
                    cancellationToken,
                    () => sql.ClientConnectionId).ConfigureAwait(false);

            default:
                return (null, Guid.Empty);
        }
    }

    /// <summary>
    /// Forgets one physical connection's answer, for a connection that turned out to have been replaced
    /// after it was resolved.
    /// </summary>
    internal void Evict(Guid connectionId)
    {
        lock (_gate)
        {
            if (_byConnection.Remove(connectionId))
            {
                var kept = new Queue<Guid>();
                foreach (var queued in _order)
                {
                    if (queued != connectionId)
                    {
                        kept.Enqueue(queued);
                    }
                }

                _order.Clear();
                foreach (var queued in kept)
                {
                    _order.Enqueue(queued);
                }
            }
        }
    }

    /// <summary>
    /// True, after evicting <paramref name="keyAtOpen"/>, when the connection's current id differs from the one the session id was resolved
    /// under: SqlClient replaced the physical connection (idle connection resiliency). No round trip.
    /// </summary>
    internal bool DiscardIfReplaced(Guid keyAtOpen, Guid currentKey)
    {
        if (keyAtOpen == Guid.Empty || keyAtOpen == currentKey)
        {
            return false;
        }

        Evict(keyAtOpen);
        return true;
    }

    /// <summary>
    /// The cache core: a hit returns without calling <paramref name="lookup"/>. A miss calls it once and stores a positive answer under the id
    /// <paramref name="keyAfterLookup"/> reports once the lookup has run (a transparent reconnect during the command answers for the new
    /// physical connection), defaulting to <paramref name="connectionId"/>. A throw or non-positive answer yields a null Spid and stores
    /// nothing. A real cancellation propagates.
    /// </summary>
    internal async Task<(int? Spid, Guid Key)> ResolveAsync(
        Guid connectionId, Func<CancellationToken, Task<int>> lookup, ILogger? logger, CancellationToken cancellationToken,
        Func<Guid>? keyAfterLookup = null)
    {
        ArgumentNullException.ThrowIfNull(lookup);

        if (connectionId == Guid.Empty)
        {
            return (null, Guid.Empty);
        }

        lock (_gate)
        {
            if (_byConnection.TryGetValue(connectionId, out var cached))
            {
                return (cached, connectionId);
            }
        }

        try
        {
            Interlocked.Increment(ref _lookups);
            var spid = await lookup(cancellationToken).ConfigureAwait(false);
            var key = keyAfterLookup?.Invoke() ?? connectionId;
            if (spid <= 0 || key == Guid.Empty)
            {
                return (null, key);
            }

            lock (_gate)
            {
                if (_byConnection.TryAdd(key, spid))
                {
                    _order.Enqueue(key);
                    while (_byConnection.Count > _capacity && _order.TryDequeue(out var oldest))
                    {
                        _byConnection.Remove(oldest);
                    }
                }
            }

            return (spid, key);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogDebug(ex, "Target session id lookup failed; the run records none (#5132)");
            return (null, connectionId);
        }
    }
}
