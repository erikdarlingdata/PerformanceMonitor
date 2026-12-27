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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The rows each database gave in the last pass that read it, so that a pass which did not read every database still stores a
/// total of the whole server (#13667). For a collector with <see cref="ICollectorDefinition{TRow}.CompletesPartialPass"/>. In
/// process memory only: it is empty after a restart. Safe to call from several threads.
/// </summary>
public sealed class PassRowMemory
{
    /// <summary>How long the rows of a database may stand for it.</summary>
    public static readonly TimeSpan RowsUsableFor = TimeSpan.FromMinutes(30);

    /// <summary>How long a server without a pass is remembered.</summary>
    public static readonly TimeSpan ServerKeptFor = TimeSpan.FromHours(2);

    private readonly object _gate = new();
    private readonly Dictionary<(string Collector, int ServerId), Server> _servers = [];

    /// <summary>
    /// Remembers what this pass read and answers with the remembered rows of the databases it did not read. The rows are as read,
    /// before <see cref="ICollectorDefinition{TRow}.MergePassRows"/>. <c>MayStore</c> is false when the pass read no database, or
    /// when its time budget ended before a database that has no usable rows and did not fail within <see cref="RowsUsableFor"/>.
    /// </summary>
    /// <param name="collector">The collector's name.</param>
    /// <param name="serverId">The server the pass ran on.</param>
    /// <param name="listed">Every database of the pass. The others are forgotten.</param>
    /// <param name="read">The rows of each database the pass read. A database with zero rows is in it too.</param>
    /// <param name="failed">The databases the pass started and could not read. One without usable rows is left out of the total.</param>
    /// <param name="collectionTime">The collection time of the pass.</param>
    public (List<TRow> RememberedRows, bool MayStore) Complete<TRow>(
        string collector,
        int serverId,
        IReadOnlyCollection<string> listed,
        IReadOnlyDictionary<string, List<TRow>> read,
        IEnumerable<string> failed,
        DateTime collectionTime)
    {
        ArgumentNullException.ThrowIfNull(listed);
        ArgumentNullException.ThrowIfNull(read);
        ArgumentNullException.ThrowIfNull(failed);

        lock (_gate)
        {
            foreach (var key in _servers.Where(s => collectionTime - s.Value.LastPass > ServerKeptFor).Select(s => s.Key).ToList())
            {
                _servers.Remove(key);
            }

            if (!_servers.TryGetValue((collector, serverId), out var server))
            {
                _servers[(collector, serverId)] = server = new Server();
            }

            server.LastPass = collectionTime;

            var names = new HashSet<string>(listed, StringComparer.OrdinalIgnoreCase);
            foreach (var gone in server.Databases.Keys.Where(d => !names.Contains(d)).ToList())
            {
                server.Databases.Remove(gone);
            }

            foreach (var gone in server.Failed.Keys.Where(d => !names.Contains(d)).ToList())
            {
                server.Failed.Remove(gone);
            }

            foreach (var (database, rows) in read)
            {
                server.Databases[database] = (rows, collectionTime);
                names.Remove(database);
            }

            foreach (var database in failed)
            {
                server.Failed[database] = collectionTime;
            }

            var remembered = new List<TRow>();
            var mayStore = read.Count > 0;
            foreach (var database in names)
            {
                if (server.Databases.TryGetValue(database, out var last) && collectionTime - last.CollectionTime <= RowsUsableFor)
                {
                    remembered.AddRange((List<TRow>)last.Rows);
                }
                else if (!server.Failed.TryGetValue(database, out var failedAt) || collectionTime - failedAt > RowsUsableFor)
                {
                    mayStore = false;
                }
            }

            return (remembered, mayStore);
        }
    }

    private sealed class Server
    {
        public DateTime LastPass { get; set; }

        public Dictionary<string, (object Rows, DateTime CollectionTime)> Databases { get; } = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>When each database last failed.</summary>
        public Dictionary<string, DateTime> Failed { get; } = new(StringComparer.OrdinalIgnoreCase);
    }
}
