/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The in-memory sightings buffer (#5985), shared by every collector and server under one lock, so the per-batch write path makes no store
/// round trip. Entries fold by stored identity (kind, key, application, login, host, database), summing <c>seen_count</c> and keeping the
/// first text sample, cut to <see cref="QueryTagSightingWriter.TextSampleChars"/>. <see cref="QueryTagMapBuilder.RunMapPassAsync"/> calls
/// <see cref="FlushAsync"/> first, and a full buffer (<see cref="SightingBufferCap"/>) flushes at the next append.
///
/// <para>A failed flush is logged and never fails a collection cycle or a map pass. A failure that can pass by itself keeps entries for
/// the next flush (#13111). Any other drops them (a lost sighting is tagged when its query is seen again). A flush cancelled
/// by a stop puts back what it had not written, and <see cref="FlushOnShutdownAsync"/> makes one last flush. A flush skips the identities in <see cref="Seen"/>, whose row is complete
/// and whose stamp is not due (#10224).</para>
/// </summary>
public sealed class QueryTagSightingBuffer
{
    /// <summary>
    /// The most distinct sightings held before the next append flushes. A memory bound: 10,000 entries of
    /// <see cref="QueryTagSightingWriter.TextSampleChars"/> characters is about 80 MB of UTF-16, reached only when the map step has
    /// stalled, since it flushes every minute.
    /// </summary>
    public const int SightingBufferCap = 10_000;

    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;
    private readonly int _cap;
    private readonly int _commandTimeoutSeconds;
    private readonly object _gate = new();
    private Dictionary<int, QueryTagSightingWriter.SightingSet> _byServer = new();
    private int _entries;

    public QueryTagSightingBuffer(
        NpgsqlDataSource postgres,
        ILogger? logger = null,
        int cap = SightingBufferCap,
        QueryTagSightingSeenCache? seen = null,
        int commandTimeoutSeconds = QueryTagSightingWriter.CommandTimeoutSeconds)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
        _cap = cap > 0 ? cap : SightingBufferCap;
        _commandTimeoutSeconds = commandTimeoutSeconds;
        Seen = seen ?? new QueryTagSightingSeenCache();
    }

    /// <summary>
    /// The identities the store's rows already say a flush would leave alone (#10224), so a flush sends the store only the others.
    /// One per buffer, so one per service. The purge clears it before and after its pass (<see cref="InvalidateSeen"/>).
    /// </summary>
    public QueryTagSightingSeenCache Seen { get; }

    /// <summary>
    /// Forgets every identity the seen cache holds and discards what a flush in progress would learn. The retention purge calls it
    /// before and after its pass over <c>collect.query_tag_sightings</c>, so an identity whose row the purge moved is probed and
    /// inserted again by its next sighting.
    /// </summary>
    public void InvalidateSeen() => Seen.Clear();

    /// <summary>How many distinct sightings are waiting to be flushed.</summary>
    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _entries;
            }
        }
    }

    /// <summary>
    /// Adds a batch's sightings for one server. Memory only, and a no-op for an empty list. When the buffer already holds
    /// <see cref="SightingBufferCap"/> entries it flushes first, which is the only time this touches the store.
    /// </summary>
    public async Task AppendAsync(int serverId, IReadOnlyList<QueryTagSighting> sightings, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(sightings);
        if (sightings.Count == 0)
        {
            return;
        }

        if (Count >= _cap)
        {
            await FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        lock (_gate)
        {
            if (!_byServer.TryGetValue(serverId, out var set))
            {
                set = new QueryTagSightingWriter.SightingSet(serverId);
                _byServer[serverId] = set;
            }

            int before = set.Count;
            foreach (var sighting in sightings)
            {
                set.Add(sighting);
            }

            _entries += set.Count - before;
        }
    }

    /// <summary>
    /// Writes what is buffered and empties the buffer. Opens no connection when empty. Entries are taken out under the lock, so two flushes
    /// never write one twice, and upserted in the seven-part identity order, so overlapping flushes lock rows in one order and never wait
    /// on each other. A store failure logs without throwing: one that can pass by itself puts unwritten entries back, up to half the
    /// cap, and any other drops them (#13111). A cancellation throws, after every unwritten entry goes back (counts summed, first
    /// sample kept).
    /// </summary>
    /// <param name="cancellationToken">Cancels the flush.</param>
    /// <param name="stopNotice">Passed only by the shutdown flush (#9794): entries a stopping store refused are added to it instead of
    /// being logged as a failed write.</param>
    /// <returns>How many distinct sightings were written.</returns>
    public async Task<int> FlushAsync(CancellationToken cancellationToken, StoreStopNotice? stopNotice = null)
    {
        List<QueryTagSightingWriter.CollapsedSighting> rows;
        lock (_gate)
        {
            if (_entries == 0)
            {
                return 0;
            }

            rows = new List<QueryTagSightingWriter.CollapsedSighting>(_entries);
            foreach (var set in _byServer.Values)
            {
                rows.AddRange(set.Items);
            }

            _byServer = new Dictionary<int, QueryTagSightingWriter.SightingSet>();
            _entries = 0;
        }

        QueryTagSightingWriter.SortByIdentity(rows);
        var progress = new QueryTagSightingWriter.WriteProgress();
        try
        {
            int written = await QueryTagSightingWriter.WriteAsync(
                _postgres, rows, _logger, cancellationToken, progress, stopNotice, Seen, _commandTimeoutSeconds).ConfigureAwait(false);
            if (progress.PassingFailure is not null)
            {
                KeepForNextFlush(rows, written, progress.PassingFailure);
            }

            return written;
        }
        catch (OperationCanceledException)
        {
            PutBack(rows, progress.Written, int.MaxValue);
            throw;
        }
    }

    /// <summary>Puts back what a failed flush did not write and logs how much was kept and dropped (#13111).</summary>
    private void KeepForNextFlush(List<QueryTagSightingWriter.CollapsedSighting> rows, int written, string message)
    {
        /* Half the cap: a buffer put back full would make every collector's append wait on the slow store. */
        int kept = PutBack(rows, written, _cap / 2);
        int dropped = rows.Count - written - kept;
        if (dropped == 0)
        {
            _logger?.LogWarning("Query-tag sightings: a write failed; {Kept} sighting(s) are kept for the next flush: {Message}", kept, message);
            return;
        }

        _logger?.LogWarning(
            "Query-tag sightings: a write failed; {Kept} sighting(s) are kept for the next flush and {Dropped} are dropped and tagged when next sighted: {Message}",
            kept, dropped, message);
    }

    /// <summary>
    /// The longest the shutdown flush may take. The host allows a stop 30 seconds and in-flight collection bodies have used up to 15
    /// of them. Long enough to land a normal buffer, short enough that a store that stopped answering cannot hold the stop open.
    /// </summary>
    public static readonly TimeSpan ShutdownFlushLimit = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The last flush before the service stops (#5985), with its own time limit because the service's token is already cancelled.
    /// Rows a timed-out flush keeps are lost with the process. Never throws. <paramref name="stopNotice"/> (#9794) takes the sightings a
    /// stopping store did not accept, instead of a failed-write log. Tried once.
    /// </summary>
    /// <returns>How many distinct sightings were written.</returns>
    public async Task<int> FlushOnShutdownAsync(TimeSpan limit, StoreStopNotice? stopNotice = null)
    {
        using var timeout = new CancellationTokenSource(limit);
        try
        {
            return await FlushAsync(timeout.Token, stopNotice).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            _logger?.LogWarning("Query-tag sightings: the shutdown flush did not finish within {Limit}; the sightings still buffered are lost with the process", limit);
            return 0;
        }
    }

    /// <summary>Folds the rows from <paramref name="written"/> on back in until the buffer holds <paramref name="limit"/> entries.</summary>
    /// <returns>How many rows went back.</returns>
    private int PutBack(List<QueryTagSightingWriter.CollapsedSighting> rows, int written, int limit)
    {
        lock (_gate)
        {
            int i = written;
            for (; i < rows.Count && _entries < limit; i++)
            {
                var row = rows[i];
                if (!_byServer.TryGetValue(row.ServerId, out var set))
                {
                    set = new QueryTagSightingWriter.SightingSet(row.ServerId);
                    _byServer[row.ServerId] = set;
                }

                int before = set.Count;
                set.Merge(row);
                _entries += set.Count - before;
            }

            return i - written;
        }
    }
}
