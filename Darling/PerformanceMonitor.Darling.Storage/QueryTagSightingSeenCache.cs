/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #10224: the query-tag sightings whose next flush would change nothing, so the writer skips the store probes of
/// <see cref="QueryTagSightingWriter.UpsertSql"/> and <see cref="QueryTagSightingStamps.StampSql"/>.
/// <para>An entry says the identity has a sighting row, whether it has an object name and a text sample (<see cref="Misses"/>),
/// and that the stamp is not due before a known time. The store would filter a covered row out of both statements.</para>
/// <para>Entries come only from a store read after the batch's own writes (<see cref="ReadSql"/>, <see cref="LearnAsync"/>),
/// never from the flush's contents. The time to the stamp is measured on the store's clock, added to a host monotonic reading
/// taken before the read, and shortened by <see cref="EarlyBy"/>, so an entry ends before its stamp is due.</para>
/// <para>Last-seen only moves forward, so a due time can only be too early. The purge (<see cref="QueryTagSlimSightings.MoveSliceSql"/>)
/// is the one writer that removes sighting rows. It calls <see cref="Clear"/> before and after its pass, and a flush that began
/// before a clear (<see cref="Generation"/>) learns nothing, so no entry survives a purge that could delete its row.</para>
/// <para>An entry is keyed by a truncated SHA-256 of the identity (NUL-separated, empty and missing fields alike, as the unique
/// index reads them), capped at <see cref="MaxEntries"/>. A full cache drops expired entries, never a live one, then stops
/// learning. A collision lasts only until that entry ends.</para>
/// </summary>
public sealed class QueryTagSightingSeenCache
{
    /// <summary>The most identities held. A full cache drops its expired entries and then learns nothing new until some end.</summary>
    public const int MaxEntries = 1_000_000;

    /// <summary>
    /// How much sooner than the stamp's due time an entry ends, covering the store clock against the host's monotonic clock over the
    /// refresh width and the gap between the two reads. An early end costs one more full-path probe.
    /// </summary>
    public static readonly TimeSpan EarlyBy = TimeSpan.FromMinutes(2);

    private const byte HasObjectFlag = 1;
    private const byte HasTextFlag = 2;

    private static readonly TimeSpan SweepEvery = TimeSpan.FromMinutes(1);

    private readonly record struct Entry(long EndsAt, byte Flags);

    private readonly object _gate = new();
    private readonly Dictionary<UInt128, Entry> _entries = new();
    private readonly TimeProvider _time;
    private readonly int _maxEntries;
    private long _generation;
    private long _lastSweep;

    public QueryTagSightingSeenCache()
        : this(TimeProvider.System, MaxEntries)
    {
    }

    /// <param name="time">The monotonic clock the entries are timed on.</param>
    /// <param name="maxEntries">The most identities held; <see cref="MaxEntries"/> in the service.</param>
    public QueryTagSightingSeenCache(TimeProvider time, int maxEntries)
    {
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _maxEntries = maxEntries > 0 ? maxEntries : MaxEntries;
        _lastSweep = time.GetTimestamp();
    }

    /// <summary>
    /// Reads one row per flushed identity that has a sighting row. The parameters are the unique index's parts in the stamp
    /// statement's order. <c>GREATEST</c> skips a missing stamp, and the store's clock is returned so the due time is a duration
    /// inside it. Read only, after the batch's writes have committed.
    /// </summary>
    public const string ReadSql = """
SELECT u.ord, s.object_name IS NOT NULL, s.text_sample IS NOT NULL, GREATEST(s.last_seen, p.last_seen), clock_timestamp()
FROM unnest($1::integer[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[])
    WITH ORDINALITY AS u(server_id, key_kind, key, database_name, application_name, login_name, host_name, ord)
CROSS JOIN LATERAL (
    SELECT w.object_name, w.text_sample, w.last_seen
    FROM collect.query_tag_sightings AS w
    WHERE w.server_id = u.server_id AND w.key_kind = u.key_kind AND w.key = u.key
      AND COALESCE(w.application_name, '') = COALESCE(u.application_name, '')
      AND COALESCE(w.login_name, '') = COALESCE(u.login_name, '')
      AND COALESCE(w.host_name, '') = COALESCE(u.host_name, '')
      AND COALESCE(w.database_name, '') = COALESCE(u.database_name, '')
    LIMIT 1) AS s
LEFT JOIN LATERAL (
    SELECT q.last_seen
    FROM collect.query_tag_sighting_stamps AS q
    WHERE q.server_id = u.server_id AND q.key_kind = u.key_kind AND q.key = u.key
      AND COALESCE(q.application_name, '') = COALESCE(u.application_name, '')
      AND COALESCE(q.login_name, '') = COALESCE(u.login_name, '')
      AND COALESCE(q.host_name, '') = COALESCE(u.host_name, '')
      AND COALESCE(q.database_name, '') = COALESCE(u.database_name, '')
    LIMIT 1) AS p ON true
""";

    /// <summary>How many identities are held, expired ones included until they are looked up or swept.</summary>
    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>
    /// Advances at every <see cref="Clear"/>. A flush reads it before it looks identities up and hands it back to
    /// <see cref="LearnAsync"/>, which learns nothing when a clear came between.
    /// </summary>
    public long Generation
    {
        get
        {
            lock (_gate)
            {
                return _generation;
            }
        }
    }

    /// <summary>Forgets every identity and invalidates every flush in progress. The purge calls it before and after its pass.</summary>
    public void Clear()
    {
        lock (_gate)
        {
            _entries.Clear();
            _generation++;
        }
    }

    /// <summary>
    /// The rows of <paramref name="rows"/> (from <paramref name="start"/>, <paramref name="length"/> of them) the store must still be
    /// asked about, in their own order: every row the cache does not cover. A covered row has a held identity, an entry that has not
    /// ended, and a row with the object name and text sample the flush row carries.
    /// </summary>
    internal List<QueryTagSightingWriter.CollapsedSighting> Misses(IReadOnlyList<QueryTagSightingWriter.CollapsedSighting> rows, int start, int length)
    {
        var ids = new UInt128[length];
        for (int i = 0; i < length; i++)
        {
            ids[i] = Identify(rows[start + i]);
        }

        var misses = new List<QueryTagSightingWriter.CollapsedSighting>(length);
        long now = _time.GetTimestamp();
        lock (_gate)
        {
            for (int i = 0; i < length; i++)
            {
                var row = rows[start + i];
                if (_entries.TryGetValue(ids[i], out var entry))
                {
                    if (entry.EndsAt <= now)
                    {
                        _entries.Remove(ids[i]);
                    }
                    else if (((entry.Flags & HasObjectFlag) != 0 || row.ObjectName is null)
                          && ((entry.Flags & HasTextFlag) != 0 || row.TextSample is null))
                    {
                        continue;
                    }
                }

                misses.Add(row);
            }
        }

        return misses;
    }

    /// <summary>
    /// Reads the store's state of <paramref name="length"/> rows of <paramref name="rows"/> (from <paramref name="start"/>) on
    /// <paramref name="connection"/>, which has just committed their writes, and holds each with a sighting row whose stamp is not due
    /// within <see cref="EarlyBy"/>. <paramref name="generation"/> is <see cref="Generation"/> as read before the batch's lookups: after
    /// a later clear (the purge) this learns nothing. A store failure does not throw (those identities take the full path next
    /// flush). A cancellation escapes.
    /// </summary>
    internal async Task LearnAsync(
        NpgsqlConnection connection, IReadOnlyList<QueryTagSightingWriter.CollapsedSighting> rows, int start, int length,
        long generation, ILogger? logger, CancellationToken cancellationToken)
    {
        if (length == 0 || Generation != generation)
        {
            return;
        }

        try
        {
            long before = _time.GetTimestamp();
            await using var command = new NpgsqlCommand(ReadSql, connection) { CommandTimeout = QueryTagSightingWriter.CommandTimeoutSeconds };
            QueryTagSightingWriter.AddIdentityParameters(command, rows, start, length);
            var learned = new List<(UInt128 Id, byte Flags, long EndsAt)>(length);
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    int index = checked((int)reader.GetInt64(0) - 1);
                    var lastStamp = reader.GetFieldValue<DateTime>(3);
                    var storeNow = reader.GetFieldValue<DateTime>(4);

                    /* The stamp statement writes when the later of the two stamps is older than the backdate plus the width, so the
                       key is due that long after it, less the time the store's clock has already run since. */
                    var dueIn = lastStamp - storeNow + QueryTagSightingWriter.ReSightingBackdate + QueryTagSightingWriter.ReSightingRefreshWidth;
                    if (dueIn <= EarlyBy)
                    {
                        continue;
                    }

                    byte flags = (byte)((reader.GetBoolean(1) ? HasObjectFlag : 0) | (reader.GetBoolean(2) ? HasTextFlag : 0));
                    long endsAt = before + (long)((dueIn - EarlyBy).TotalSeconds * _time.TimestampFrequency);
                    learned.Add((Identify(rows[start + index]), flags, endsAt));
                }
            }

            Remember(learned, generation);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The entries are an optimisation: a failed read leaves them unlearned and the identities take the full path again. */
            logger?.LogDebug("Query-tag sightings: the seen-cache read failed; the batch's identities are probed again next flush: {Message}", ex.Message);
        }
    }

    private void Remember(List<(UInt128 Id, byte Flags, long EndsAt)> learned, long generation)
    {
        lock (_gate)
        {
            if (_generation != generation || learned.Count == 0)
            {
                return;
            }

            long now = _time.GetTimestamp();
            foreach (var (id, flags, endsAt) in learned)
            {
                if (_entries.Count >= _maxEntries && !_entries.ContainsKey(id))
                {
                    SweepExpired(now);
                    if (_entries.Count >= _maxEntries)
                    {
                        continue;
                    }
                }

                _entries[id] = new Entry(endsAt, flags);
            }
        }
    }

    /* Drops the entries that have ended, at most once a minute: a full cache of live entries would otherwise scan itself on every learn. */
    private void SweepExpired(long now)
    {
        if (now - _lastSweep < SweepEvery.TotalSeconds * _time.TimestampFrequency)
        {
            return;
        }

        _lastSweep = now;
        foreach (var pair in _entries)
        {
            if (pair.Value.EndsAt <= now)
            {
                _entries.Remove(pair.Key);
            }
        }
    }

    /// <summary>
    /// The 128-bit hash of a row's stored identity: server, kind, key, application, login, host and database, each separated by a NUL
    /// (the writer strips NULs from every part), an empty field and a missing one the same as the unique index reads them.
    /// </summary>
    internal static UInt128 Identify(QueryTagSightingWriter.CollapsedSighting row)
    {
        string text = string.Concat(row.Kind, "\0", row.Key, "\0", row.Application, "\0", row.Login, "\0", row.Host, "\0", row.Database);
        byte[] buffer = ArrayPool<byte>.Shared.Rent(sizeof(int) + Encoding.UTF8.GetMaxByteCount(text.Length));
        try
        {
            BinaryPrimitives.WriteInt32LittleEndian(buffer, row.ServerId);
            int written = Encoding.UTF8.GetBytes(text, 0, text.Length, buffer, sizeof(int));
            Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
            SHA256.HashData(buffer.AsSpan(0, sizeof(int) + written), hash);
            return new UInt128(BinaryPrimitives.ReadUInt64LittleEndian(hash[8..]), BinaryPrimitives.ReadUInt64LittleEndian(hash));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
