/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The stored contract of the Query Store backfill worker (#2022/#2058): the collector_state identity and the
/// hole-range codec, shared by both SKUs' workers and both hosts' clamp-site recording so rows written by one build
/// decode in the next. Lives beside <see cref="WatermarkPolicy"/> because it is watermark-shaped state.
/// <para>The worker stays per-SKU: each host owns its tick, connections and HORIZON (Darling's from its raw retention
/// tier, Lite's from its resolved query_store retention). Only what is persisted is shared.</para>
/// </summary>
public static class QueryStoreBackfillState
{
    /// <summary>The collector_state owner name for the worker's rows — distinct from the
    /// query_store definition on purpose, so the definition keeps declaring NO state keys and the
    /// state-contract pins stay honest.</summary>
    public const string StateCollectorName = "query_store_backfill";

    /// <summary>State key prefix marking a database's first-contact tail as drained (value: when).</summary>
    public const string DoneKeyPrefix = "done:";

    /// <summary>State key prefix for a recorded clamp hole (value: <see cref="EncodeHole"/>).</summary>
    public const string HoleKeyPrefix = "hole:";

    /// <summary>State key prefix for the last clamped read a database landed (#9359, value: <see cref="EncodeLanded"/>). It
    /// carries the in-memory clamp memory across a restart, so an idle database's first clamp after one opens no hole.</summary>
    public const string LandedKeyPrefix = "landed:";

    /// <summary>
    /// The widest window a single backfill slice may hand the per-database query (#2102), matched to
    /// <see cref="WatermarkPolicy.MaxCatchup"/> so no path windows wider than the steady state. The backfill query
    /// aggregates and sorts its whole window before the byte budget can bound anything, so an unchunked wide hole on a
    /// big database times out forever instead of draining.
    /// </summary>
    public static readonly TimeSpan MaxSliceSpan = TimeSpan.FromHours(1);

    /// <summary>
    /// How recently the live path may have failed a server's query_store collection before the backfill worker yields
    /// that server's slice (#2111). Two poll cycles: a backfill slice scanning the same QS internal tables on a
    /// MAXDOP-1 replica is the contention that keeps the live path struggling. Holes wait, live recovers, backfill
    /// resumes.
    /// </summary>
    public static readonly TimeSpan YieldToLiveWindow = TimeSpan.FromMinutes(10);

    /// <summary>
    /// True when the backfill worker should skip a server's slice this tick because its live query_store collection
    /// failed within <see cref="YieldToLiveWindow"/> (#2111). Server-grain: the contention is server-wide.
    /// </summary>
    public static bool ShouldYieldToLive(DateTime? lastLiveFailureUtc, DateTime nowUtc)
        => lastLiveFailureUtc is DateTime failure && nowUtc - failure < YieldToLiveWindow;

    /// <summary>
    /// The narrowest window the adaptive shrink may reach (#2111): a member whose 1h window exceeds the command timeout
    /// halves per consecutive failure toward this floor. Anything narrower than a flush interval would mostly return
    /// empty.
    /// </summary>
    public static readonly TimeSpan MinAdaptiveSpan = TimeSpan.FromMinutes(15);

    /// <summary>
    /// How many consecutive failed slices one database may have before the backfill loop skips it for the databases
    /// behind it. The candidate list is ordered the same every tick and a slice runs once per server per tick, so a
    /// database whose slices always fail would otherwise be first forever.
    /// <para>Why 3: the window narrows per server (<see cref="QueryStoreBackfillSliceSpans"/>), so a database first in
    /// line on a server at the full span attempts the full span (0 failures), half of it (1) and
    /// <see cref="MinAdaptiveSpan"/> (2). The third failure is the first at the narrowest span, so a database whose
    /// slices merely time out gets one attempt there before it is skipped. Pinned against <see cref="AdaptiveSpan"/>.</para>
    /// <para>A skipped database goes to the back of the line and is retried on any tick where no other database has
    /// work. A completed slice clears its count.</para>
    /// </summary>
    public const int SkipAfterConsecutiveSliceFailures = 3;

    /// <summary>
    /// How many completed slices in a row a server needs before its slice span widens by one halving step (#4771),
    /// never above <see cref="MaxSliceSpan"/>. Each probe that does not fit costs one full command-timeout read, so
    /// with 3 the waste is at most one read in four. See <see cref="QueryStoreBackfillSliceSpans"/>.
    /// </summary>
    public const int WidenAfterConsecutiveSuccesses = 3;

    /// <summary>
    /// The window a member gets after <paramref name="consecutiveFailures"/> straight failures: the full span halved per
    /// failure, floored at <see cref="MinAdaptiveSpan"/> (the exponent is capped so the shift cannot wrap). The live
    /// path resets the counter on success. The backfill keeps the span that worked and widens it after a run of
    /// successes (<see cref="QueryStoreBackfillSliceSpans"/>, #4771). Both paths share the halving.
    /// </summary>
    public static TimeSpan AdaptiveSpan(TimeSpan fullSpan, int consecutiveFailures)
    {
        if (consecutiveFailures <= 0)
        {
            return fullSpan;
        }

        var halvings = Math.Min(consecutiveFailures, 6);
        var shrunk = TimeSpan.FromTicks(fullSpan.Ticks >> halvings);
        return shrunk < MinAdaptiveSpan ? MinAdaptiveSpan : shrunk;
    }

    /// <summary>
    /// Bounds one newest-first slice to the top <see cref="MaxSliceSpan"/> of the remaining range: returns the floor the
    /// slice should query. The caller tells "chunk exhausted" (result &gt; <paramref name="floorUtc"/>: an empty slice
    /// means only this chunk is quiet, so shrink the ceiling and keep walking) from "range exhausted" (result ==
    /// <paramref name="floorUtc"/>: an empty slice is terminal).
    /// </summary>
    public static DateTime BoundSliceFloor(DateTime floorUtc, DateTime ceilingUtc)
        => BoundSliceFloor(floorUtc, ceilingUtc, MaxSliceSpan);

    /// <summary>The adaptive form (#2111 promoted): the caller passes
    /// <see cref="AdaptiveSpan"/>'s result so a server whose slices keep timing out digs in
    /// progressively narrower chunks until one fits its command timeout.</summary>
    public static DateTime BoundSliceFloor(DateTime floorUtc, DateTime ceilingUtc, TimeSpan span)
    {
        var chunkFloor = ceilingUtc - span;
        return chunkFloor > floorUtc ? chunkFloor : floorUtc;
    }

    /// <summary>Encodes a hole range as <c>from|to</c> in round-trip format — deliberately not
    /// JSON, so the state row stays greppable and the codec dependency-free.</summary>
    public static string EncodeHole(DateTime fromUtc, DateTime toUtc)
        => fromUtc.ToString("o", CultureInfo.InvariantCulture) + "|" + toUtc.ToString("o", CultureInfo.InvariantCulture);

    /// <summary>Encodes a landed clamped read as <c>raw|readThrough</c> in the same round-trip format as <see cref="EncodeHole"/> (#9359).</summary>
    public static string EncodeLanded(DateTime rawUtc, DateTime readThroughUtc)
        => rawUtc.ToString("o", CultureInfo.InvariantCulture) + "|" + readThroughUtc.ToString("o", CultureInfo.InvariantCulture);

    /// <summary>Decodes <see cref="EncodeLanded"/>; false on any malformed value, which reads as "no entry": the first clamp after
    /// a restart then reports as it did before the memory was stored (#9359).</summary>
    public static bool TryDecodeLanded(string? encoded, out DateTime rawUtc, out DateTime readThroughUtc)
    {
        rawUtc = default;
        readThroughUtc = default;

        var split = encoded?.Split('|');
        return split is { Length: 2 }
            && DateTime.TryParseExact(split[0], "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out rawUtc)
            && DateTime.TryParseExact(split[1], "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out readThroughUtc);
    }

    /// <summary>Decodes <see cref="EncodeHole"/>; false on any malformed value, which the scan
    /// treats as "no hole recorded" — the conservative direction (the tail logic still runs).</summary>
    public static bool TryDecodeHole(string encoded, out DateTime fromUtc, out DateTime toUtc)
    {
        fromUtc = default;
        toUtc = default;

        var split = encoded.Split('|');
        if (split.Length != 2)
        {
            return false;
        }

        return DateTime.TryParseExact(split[0], "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out fromUtc)
            && DateTime.TryParseExact(split[1], "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out toUtc)
            && fromUtc < toUtc;
    }

    /// <summary>Separates the holes of a multi-hole value. A value of two or more holes has more than
    /// one <c>|</c>, so <see cref="TryDecodeHole"/> (all an older build has) reads it as malformed, which the
    /// scan treats as "no hole recorded": that build loses the backfill opportunity and writes nothing wrong.</summary>
    public const char HoleSeparator = ',';

    /// <summary>Decodes a hole value written by <see cref="EncodeHoles"/> (one hole or several), newest first.
    /// False on any malformed part, the same "no hole recorded" verdict as <see cref="TryDecodeHole"/>.</summary>
    public static bool TryDecodeHoles(string? encoded, out List<(DateTime FromUtc, DateTime ToUtc)> holes)
    {
        holes = [];
        if (string.IsNullOrEmpty(encoded))
        {
            return false;
        }

        foreach (var part in encoded.Split(HoleSeparator))
        {
            if (!TryDecodeHole(part, out var from, out var to))
            {
                holes = [];
                return false;
            }

            holes.Add((from, to));
        }

        holes.Sort((a, b) => b.ToUtc.CompareTo(a.ToUtc));
        return true;
    }

    /// <summary>The value for a set of holes: the <see cref="EncodeHole"/> text for one (so a single hole reads
    /// exactly as it always did, on an older build too), the holes joined by <see cref="HoleSeparator"/> for
    /// several. Null for none, which the caller turns into a deleted key.</summary>
    public static string? EncodeHoles(IReadOnlyList<(DateTime FromUtc, DateTime ToUtc)> holes)
    {
        if (holes.Count == 0)
        {
            return null;
        }

        var parts = new List<string>(holes.Count);
        foreach (var (from, to) in holes.OrderByDescending(h => h.ToUtc))
        {
            parts.Add(EncodeHole(from, to));
        }

        return string.Join(HoleSeparator, parts);
    }

    /// <summary>The newest hole of a recorded value, the one the dig services first. Its ceiling is the highest of
    /// the set, so a caller that finds it at or below the horizon knows the whole value expired.</summary>
    public static bool TryDecodeNewestHole(string encoded, out DateTime fromUtc, out DateTime toUtc)
    {
        fromUtc = default;
        toUtc = default;
        if (!TryDecodeHoles(encoded, out var holes))
        {
            return false;
        }

        (fromUtc, toUtc) = holes[0];
        return true;
    }

    /// <summary>
    /// Adds a newly clamped hole to whatever is already recorded (#9352). The dig works a hole from its ceiling down and
    /// saves the ceiling as it goes, so a hole mid-dig has filled everything above its ceiling. When a clamp hole's floor
    /// is at or above a pending hole's saved ceiling, the span between is already stored. It is kept apart, because
    /// widening one hole over both would store a second copy of every row in that span. A hole that overlaps or touches a
    /// pending one is merged with it. A malformed existing value counts as none.
    /// </summary>
    public static string AddHole(string? existingEncoded, DateTime fromUtc, DateTime toUtc)
    {
        var holes = new List<(DateTime FromUtc, DateTime ToUtc)>();
        if (existingEncoded is not null)
        {
            TryDecodeHoles(existingEncoded, out holes);
        }

        var from = fromUtc;
        var to = toUtc;
        var kept = new List<(DateTime FromUtc, DateTime ToUtc)>(holes.Count + 1);
        foreach (var hole in holes)
        {
            if (from <= hole.ToUtc && hole.FromUtc <= to)
            {
                from = hole.FromUtc < from ? hole.FromUtc : from;
                to = hole.ToUtc > to ? hole.ToUtc : to;
            }
            else
            {
                kept.Add(hole);
            }
        }

        kept.Add((from, to));
        return EncodeHoles(kept)!;
    }

    /// <summary>
    /// Takes a range the dig just finished out of the recorded holes (#9352): <c>[dugFromUtc, dugToUtc]</c> is removed
    /// from the hole it lies in, so a hole the live collector recorded while the slice ran keeps the part the slice did
    /// not dig. What is left below the range is cut at <paramref name="floorUtc"/> and dropped when it ends at or below
    /// it. Other holes are kept. Returns the value to save, or null when no hole is left and the key should go.
    /// </summary>
    public static string? RemoveDugRange(string? existingEncoded, DateTime dugFromUtc, DateTime dugToUtc, DateTime floorUtc)
    {
        if (existingEncoded is null || !TryDecodeHoles(existingEncoded, out var holes))
        {
            return null;
        }

        var remaining = new List<(DateTime FromUtc, DateTime ToUtc)>(holes.Count + 1);
        foreach (var (from, to) in holes)
        {
            if (to <= dugFromUtc || from >= dugToUtc)
            {
                remaining.Add((from, to));
                continue;
            }

            if (from < dugFromUtc && dugFromUtc > floorUtc)
            {
                remaining.Add((from > floorUtc ? from : floorUtc, dugFromUtc));
            }

            if (to > dugToUtc)
            {
                remaining.Add((dugToUtc, to));
            }
        }

        return EncodeHoles(remaining);
    }

    /// <summary>
    /// #4197: the candidate-database union both SKUs' workers apply after their bounded store read, one shared rule.
    /// <para>The bounded read (<c>collection_time &gt; floorLimit</c>) cannot find a database that has gone fully quiet,
    /// because its rows are all older than <c>floorLimit</c>, yet a hole key still names it. That key is already loaded
    /// into <paramref name="state"/>. Sorted ordinal, matching the store's <c>ORDER BY database_name</c>, so the walk
    /// order the worker's loop depends on stays deterministic.</para>
    /// </summary>
    public static List<string> MergeHoleDatabases(IEnumerable<string> candidateDatabases, IReadOnlyDictionary<string, string> state)
    {
        var merged = new SortedSet<string>(candidateDatabases, StringComparer.Ordinal);

        foreach (var key in state.Keys)
        {
            if (key.StartsWith(HoleKeyPrefix, StringComparison.Ordinal))
            {
                merged.Add(key.Substring(HoleKeyPrefix.Length));
            }
        }

        return new List<string>(merged);
    }

    /// <summary>
    /// #5483: the newest <c>database_states</c> snapshot for one server, bounded below at the backfill floor:
    /// <c>$1</c> server_id, <c>$2</c> floor. One row per database (<c>database_name</c>, <c>collection_time</c>), none
    /// when no snapshot newer than the floor exists. The same text runs on PostgreSQL and DuckDB. It is the unfiltered
    /// <c>sys.databases</c> snapshot the orphan prune judges by (see <see cref="QueryStorePerDatabaseState"/>), not
    /// query_store's filtered enumeration.
    /// </summary>
    public const string NewestSnapshotSql =
        "SELECT database_name, collection_time FROM database_states WHERE server_id = $1 AND collection_time = (SELECT MAX(collection_time) FROM database_states WHERE server_id = $1 AND collection_time > $2)";

    /// <summary>
    /// #5633 review M2: <see cref="NewestSnapshotSql"/> for a historical read: the newest snapshot AT OR BEFORE <c>$3</c> (the read's
    /// as_of), still newer than <c>$2</c>. The same text otherwise, on PostgreSQL and on DuckDB.
    /// </summary>
    public const string NewestSnapshotAtOrBeforeSql =
        "SELECT database_name, collection_time FROM database_states WHERE server_id = $1 AND collection_time = (SELECT MAX(collection_time) FROM database_states WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3)";

    /// <summary>
    /// #5633: when each database was last named by a <c>database_states</c> snapshot of one server since a look-back
    /// floor: <c>$1</c> server_id, <c>$2</c> floor. A database whose last stamp is older than the newest stamp overall
    /// disappeared between the two. A name that never appears is never judged dropped. The same text runs on PostgreSQL
    /// and DuckDB.
    /// </summary>
    public const string LastSeenPerDatabaseSql =
        "SELECT database_name, MAX(collection_time) FROM database_states WHERE server_id = $1 AND collection_time > $2 GROUP BY database_name";

    /// <summary>
    /// #5633 review: <see cref="LastSeenPerDatabaseSql"/> for a historical read: only snapshots AT OR BEFORE <c>$3</c> (the read's as_of).
    /// </summary>
    public const string LastSeenPerDatabaseAtOrBeforeSql =
        "SELECT database_name, MAX(collection_time) FROM database_states WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 GROUP BY database_name";

    /// <summary>
    /// #5483: is there a collected query_store row for one database at or after the snapshot's time:
    /// <c>$1</c> server_id, <c>$2</c> database, <c>$3</c> the snapshot's collection_time. A hit proves the database was
    /// alive after the snapshot, so its absence from it means "created since", not "dropped". The same text runs on
    /// PostgreSQL and DuckDB.
    /// </summary>
    public const string RowAtOrAfterSnapshotSql =
        "SELECT 1 FROM query_store_stats WHERE server_id = $1 AND database_name = $2 AND collection_time >= $3 LIMIT 1";

    /// <summary>
    /// #5483: the candidates the newest <c>database_states</c> snapshot does not name, in candidate order. Compared
    /// ordinally, as the orphan prune compares a state key to <c>prefix || database_name</c>: PostgreSQL and DuckDB both
    /// compare text case-sensitively.
    /// <para>Not a verdict by itself: a database created after the snapshot is absent and alive, so the caller asks
    /// <see cref="RowAtOrAfterSnapshotSql"/> about each name before it drops one.</para>
    /// </summary>
    public static List<string> AbsentFromSnapshot(IEnumerable<string> candidates, ISet<string> snapshotDatabases)
    {
        var absent = new List<string>();
        foreach (var candidate in candidates)
        {
            if (!snapshotDatabases.Contains(candidate))
            {
                absent.Add(candidate);
            }
        }

        return absent;
    }

    /// <summary>#5483: the shortest a <c>database_states</c> snapshot may be before the gone-database check stops
    /// trusting it, however fast the collector runs.</summary>
    public static readonly TimeSpan MinimumSnapshotStaleness = TimeSpan.FromHours(1);

    /// <summary>#5483: a snapshot is stale once it is older than this many times the collector's own interval.</summary>
    public const int SnapshotStalenessIntervals = 3;

    /// <summary>
    /// #5483: how old a <c>database_states</c> snapshot may be and still decide that a database is gone: three times the
    /// collector's interval for that server (<paramref name="intervalMinutes"/>), never under
    /// <see cref="MinimumSnapshotStaleness"/>. A zero, negative or unknown interval gives the floor.
    /// </summary>
    public static TimeSpan SnapshotStalenessBound(int intervalMinutes)
    {
        var scaled = TimeSpan.FromMinutes((double)Math.Max(0, intervalMinutes) * SnapshotStalenessIntervals);
        return scaled > MinimumSnapshotStaleness ? scaled : MinimumSnapshotStaleness;
    }

    /// <summary>
    /// #5483: true when the snapshot taken at <paramref name="snapshotTime"/> (a store timestamp, UTC) is older than
    /// <see cref="SnapshotStalenessBound"/> at <paramref name="nowUtc"/>. A stale snapshot is unknown, the same as no
    /// snapshot: it still names a database dropped after it. A snapshot exactly at the bound is fresh.
    /// </summary>
    public static bool IsSnapshotStale(DateTime snapshotTime, DateTime nowUtc, int intervalMinutes)
        => nowUtc - snapshotTime > SnapshotStalenessBound(intervalMinutes);
}
