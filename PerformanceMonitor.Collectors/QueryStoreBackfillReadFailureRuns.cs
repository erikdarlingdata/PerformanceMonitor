/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Concurrent;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which Query Store backfill store reads are failing, shared by both products' workers (#4772). A failed read means "no
/// work": the candidate read drops every hole and tail on the server, the floor read drops that database.
/// <para>Warn once per run of failures, then Debug. In memory, so a restart may repeat one Warning.</para>
/// </summary>
public sealed class QueryStoreBackfillReadFailureRuns
{
    /// <summary>The key of a read that is not tied to one database (the candidate list). A database name can never
    /// be empty, so it cannot collide with a per-database read.</summary>
    private const string ServerWide = "";

    private readonly ConcurrentDictionary<(int ServerId, string Database), byte> _failing = new();

    /// <summary>Notes a failed server-wide read (the candidate list). True when it is the first failure of a run,
    /// which is the one to log at Warning; false while the run continues.</summary>
    public bool RecordFailure(int serverId) => RecordFailure(serverId, ServerWide);

    /// <summary>Notes a failed per-database read (the stored floor). True when it is the first failure of a run
    /// for that database, which is the one to log at Warning; false while the run continues.</summary>
    public bool RecordFailure(int serverId, string database) => _failing.TryAdd((serverId, database), 0);

    /// <summary>A server-wide read that completed ends its run, so the next failure warns again.</summary>
    public void RecordSuccess(int serverId) => RecordSuccess(serverId, ServerWide);

    /// <summary>A per-database read that completed ends that database's run, so its next failure warns again.</summary>
    public void RecordSuccess(int serverId, string database) => _failing.TryRemove((serverId, database), out _);
}
